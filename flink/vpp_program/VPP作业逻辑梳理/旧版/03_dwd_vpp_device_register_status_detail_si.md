# 03 dwd_vpp_device_register_status_detail_si 作业逻辑梳理

> 面向面试准备。所有结论尽量附「文件:行号」，推断内容标注「推断」。
>
> 文件路径缩写（均相对仓库根 `bigdata-realtime-warehouse-service`）：
>
> | 缩写 | 实际路径 |
> |---|---|
> | `Job` | `bigdata-realtime-warehouse-dwd/src/main/java/com/fwh/bigdata/realtime/warehouse/dwd/app/vpp_unregistered_device/DwdVppUnregisteredDeviceDetailJob.java` |
> | `Dedup` | `.../vpp_unregistered_device/func/LatestCreateTimeFilterFunction.java` |
> | `DimBC` | `.../vpp_unregistered_device/func/UnregisteredDeviceDimBroadcastFunction.java` |
> | `DimAsync` | `.../vpp_unregistered_device/func/UnregisteredDeviceDimFunction.java`（已不再使用） |
> | `BaseDimBC` | `bigdata-realtime-warehouse-common/.../common/func/DimBroadcastFunction.java` |
> | `DimSrc` | `bigdata-realtime-warehouse-common/.../common/func/DimBroadcastSource.java` |
> | `Base` | `bigdata-realtime-warehouse-common/.../common/base/BaseFlinkApp.java` |
> | `EnvConfig` | `bigdata-realtime-warehouse-common/.../common/config/EnvConfig.java` |
> | `KafkaUtils` | `bigdata-realtime-warehouse-common/.../common/utils/FlinkKafkaConnectorUtils.java` |
> | `SRUtils` | `bigdata-realtime-warehouse-common/.../common/utils/FlinkStarRocksConnectorUtils.java` |
> | `conf` | `bigdata-realtime-warehouse-dwd/src/main/resources/rt_ods_dwd_vpp_unregistered_device_detail_si_prod.conf` |
> | `sh` | `script/job-startup-commands/prod/rt_ods_dwd_vpp_unregistered_device_detail_si.sh` |

---

## 0. 命名说明：表名和类名为什么对不上

| 维度 | 名字 |
|---|---|
| 实际写入的 StarRocks 表 | `dwd_vpp_device_register_status_detail_si`（`Job:55`，`conf:24`） |
| 入口类 | `DwdVppUnregisteredDeviceDetailJob`（`Job:50`） |
| Flink 作业名 / 启动脚本 / conf 名 | `rt_ods_dwd_vpp_unregistered_device_detail_si`（`Job:61`，`sh:47`） |
| 公共模块里的表结构类 | `DwdVppUnregisteredDeviceDetailSiTbl`，注解写的表名是 `dwd_vpp_unregistered_device_detail_si`，并注明 "Table may not exist yet"（`DwdVppUnregisteredDeviceDetailSiTbl.java:12-16`） |

**解释（推断）**：作业最初的需求是「只维护已激活但未注册 VPP 的设备列表」（类注释 `Job:29-33`），所以按 unregistered 命名。后来口径扩成「所有已激活设备 + 各自的注册状态」，落表改成了 `dwd_vpp_device_register_status_detail_si`，但类名、脚本名、checkpoint 目录（`conf:41`、`sh:7` 仍是 `rt_dwd_vpp_unregistered_device_detail_si`）都没改。改名会动到 checkpoint 路径和运维脚本，成本高，所以保留旧名。

面试时可以这么说：**「名字叫未注册设备，实际产出的是全量已激活设备的注册状态表，`program_attending_status` 为 NULL 的就是未注册设备。」**

---

## 1. 一句话说明

**作业消费两个 ODS CDC Kafka topic（设备-项目注册关系 `program_device_unify`、网关 `iot_gateway`），按 `gateway_id` 去重保留最新一条注册记录，再用广播维表补齐网关地理信息、额定功率/容量、项目/合作伙伴信息、国家/州/城市英文名，最终以 Stream Load 主键 upsert/delete 写入 StarRocks 表 `dwd_vpp_device_register_status_detail_si`。**

- **输入源**：
  - Kafka topic `ods_hes_rds_program_device_unify_si`（设备注册/退出 CDC，`Job:74-75`，`conf:21`）
  - Kafka topic `ods_hes_rds_iot_gateway_si`（网关变更 CDC，`Job:107-108`；conf 中未配置，取 `EnvConfig:150-151` 的默认值）
  - 自定义 Source `DimBroadcastSource`：每 120 秒全量查询 StarRocks 中 7 张 ODS 表作为维表（`Job:159-162`）
  - 启动时一次性 JDBC：`initFullData` 的 `INSERT INTO ... SELECT`（`Job:71`、`Job:188-248`）
- **输出**：StarRocks 主键模型表 `dwd_vpp_device_register_status_detail_si`，主键 `gateway_id`（StarRocks `SHOW CREATE TABLE` 结果：`PRIMARY KEY(gateway_id)`，`DISTRIBUTED BY HASH(gateway_id) BUCKETS 4`）
- **业务含义**：一行代表一台**已激活**（`iot_gateway.active_status = 1`）的设备，记录它当前（按 `enroll_commit_time DESC, id DESC` 取第一条）参与的 VPP 项目及注册状态：
  - `program_attending_status`：1 审核中、2 已接受、3 已拒绝、4 重新提交、5 注销（DDL 注释）；
  - **`program_attending_status IS NULL` = 未注册**（从未注册，或注册记录在源库被删除，`Job:85-91`）。

---

## 2. 整体数据流图

```text
 ┌──────────────────────────── 启动阶段（main 线程，作业图提交前执行一次）────────────────────────────┐
 │  initFullData()  Job:188-248                                                                     │
 │  JDBC: INSERT INTO dwd_vpp_device_register_status_detail_si                                      │
 │        SELECT ... FROM ods_iot_gateway g LEFT JOIN world_* / cap / pdu(rn=1) / program_unify     │
 │        WHERE g.active_status=1 AND UPPER(g.id) NOT LIKE '%TEST%'                                  │
 └──────────────────────────────────────────────────────────────────────────────────────────────────┘

 ┌────────────────────────────┐            ┌────────────────────────────┐
 │ KafkaSource                │            │ KafkaSource                │
 │ ods_hes_rds_program_       │            │ ods_hes_rds_iot_gateway_si │
 │ device_unify_si            │            │ group: ..._0000003_gateway │
 │ group: ..._0000003         │            │ Job:107-110                │
 │ Job:74-77                  │            └─────────────┬──────────────┘
 └─────────────┬──────────────┘                          │
               │ filter 非空                              │ filter 非空
               │ map 解析 CDC (op=d → 取 before,           │ map 解析 CDC (gateway_id=id,
               │   program_attending_status=null)         │   _source=gateway, op=d → _is_delete)
               │ filter gateway_id 非空且不含 TEST         │ filter gateway_id 非空且不含 TEST
               │ Job:78-104                               │ Job:111-141
               ▼                                          ▼
          cdcStream ─────────────── union ─────────── gatewayStream
                                 Job:144
                                    │
                                    ▼ keyBy(gateway_id)   ← hash 重分区
                    ┌───────────────────────────────────────────┐
                    │ KeyedProcessFunction                      │
                    │ LatestCreateTimeFilterFunction  Job:147-150│
                    │ ValueState: latest-update-time            │
                    │ ValueState: latest-top1-id                │
                    │ open(): 预加载 ODS rn=1 排序键            │
                    │ 网关消息透传；注册消息按                    │
                    │ (enroll_commit_time,id) 单调水位线去重     │
                    └───────────────────┬───────────────────────┘
                                        │ dedupStream（forward）
                                        ▼
 ┌───────────────────────────┐   ┌───────────────────────────────────────────┐
 │ DimBroadcastSource (p=1)  │   │ BroadcastProcessFunction                  │
 │ 每 120s 查 7 张维表        │──▶│ UnregisteredDeviceDimBroadcastFunction    │
 │ → 一个 JSON 字符串         │bc │ Job:167-170                               │
 │ Job:159-162               │   │ open(): 冷启动加载 7 张维表 + 已存在      │
 └───────────────────────────┘   │         gateway_id 集合                   │
   .broadcast(DIM_STATE_DESC)    │ 删除 → {gateway_id, __op=1}               │
   Job:164-165                   │ 注册流 → 查 iot_gateway 缓存, 须 active=1 │
                                 │ 网关流 → 已存在则跳过; 新设备 active=1     │
                                 │         才写, 注册信息查 pdu 缓存         │
                                 │ 拼 cap/program_unify/world_* → __op=0     │
                                 └───────────────────┬───────────────────────┘
                                                     │
                                                     ▼ map(JSONObject → String)  Job:173-177
                                 ┌───────────────────────────────────────────┐
                                 │ StarRocksSink (Stream Load, JSON)         │
                                 │ getStarRocksSinkWithDelete  Job:178       │
                                 │ __op=0 upsert / __op=1 delete             │
                                 │ flush: 15s / 64000 行 / 90MB              │
                                 └───────────────────┬───────────────────────┘
                                                     ▼
                         StarRocks: fwh_bigdata.dwd_vpp_device_register_status_detail_si
                                   (PRIMARY KEY gateway_id)
```

---

## 3. 输入源逐个说明

> 注意：本作业**没有直接使用 MySQL CDC Source**。MySQL binlog 由上游 ODS 作业采集后写入 Kafka（推断：消息格式 `{"op":..., "data":{...}, "before":{...}}`，与 `KafkaUtils:1063-1088` 的标准消息格式一致），本作业只消费 Kafka。conf 里的 `mysql.*` 参数（`conf:30-34`）本作业代码中没有用到。

### 3.1 Kafka：`ods_hes_rds_program_device_unify_si`（主流）

| 项 | 内容 |
|---|---|
| 代码 | `Job:74-77` |
| topic | `envConfig.getTopicOdsHesRdsProgramDeviceUnifySi()`，配置 `conf:21` |
| groupId | `dwd_vpp_unregistered_device_group_0000003`（`Job:53`） |
| 构造方式 | `FlinkKafkaConnectorUtils.getIamKafkaSource(config, topic, groupId)`（`KafkaUtils:258-260`），新版 `KafkaSource`（FLIP-27），SASL_SSL + AWS IAM 认证（`KafkaUtils:268-272`） |
| 启动位点 | `OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST)`（`KafkaUtils:259`）：有已提交 offset 从提交处继续，没有就从最早开始 |
| offset 提交 | `enable.auto.commit=false`（`KafkaUtils:282`），由 checkpoint 完成时提交 |
| 水位线 | `WatermarkStrategy.noWatermarks()`（`Job:77`），作业不用事件时间 |
| 业务含义 | 设备报名 VPP 项目的关系表，一台设备可对应多条（多个项目/多次报名） |

**为什么这样选**：
- `committedOffsets + EARLIEST`：从 checkpoint 恢复时，Flink 以 **checkpoint 里保存的 split offset** 为准（KafkaSource 的状态），这个 initializer 只在**无状态的全新启动**时生效。全新启动时如果 groupId 已提交过 offset 就续上，否则从头消费，保证不漏。groupId 尾号 `0000003` 说明改过几次（推断：每次想从头重放就换一个 groupId）。
- `noWatermarks`：业务只关心「最新状态」，乱序用业务字段 `enroll_commit_time` 在 KeyedProcessFunction 里处理，不需要窗口和事件时间。

### 3.2 Kafka：`ods_hes_rds_iot_gateway_si`（网关流）

| 项 | 内容 |
|---|---|
| 代码 | `Job:107-110` |
| topic | `envConfig.getTopicOdsHesRdsIotGatewaySi()`，prod conf 未配置，默认值 `ods_hes_rds_iot_gateway_si`（`EnvConfig:150-151`） |
| groupId | `dwd_vpp_unregistered_device_group_0000003_gateway`（`Job:108`） |
| 启动位点 | 同上 |
| 作用 | ① **新激活的设备**第一次写入结果表；② 网关被删除时，从结果表物理删除 |

**为什么需要这条流**：只靠注册流的话，一台从没报名过 VPP 的设备永远不会产生注册事件，就永远进不了表——而「未注册设备」恰恰是这张表最初要统计的对象。所以必须监听网关表，设备一激活就写一条 `program_attending_status = NULL` 的记录。

**为什么两个 Source 用不同 groupId**：两个独立的 KafkaSource 实例，各自管理 offset，用不同 groupId 避免在 Kafka 侧提交 offset 互相覆盖（推断）。

### 3.3 自定义 Source：`DimBroadcastSource`（维表刷新）

| 项 | 内容 |
|---|---|
| 代码 | `Job:159-162`，实现 `DimSrc` |
| API | `env.addSource(RichSourceFunction)`，老版 SourceFunction API（已 deprecated，`Job:65` 用 `@SuppressWarnings("deprecation")` 压警告） |
| 并行度 | 显式 `setParallelism(1)`（`Job:162`）：只需要一个实例查库，再广播给下游所有并行实例 |
| 刷新间隔 | `120_000L` 毫秒 = 2 分钟（`Job:160`） |
| 逻辑 | `while(running)` 循环：查全部维表 → 组装 `Map<表名, Map<主键, 行>>` → `JSON.toJSONString` → `ctx.collect(jsonStr)`；然后按 1 秒一片 sleep，便于 cancel 及时退出（`DimSrc:45-66`） |
| 为什么发 String | 避免 Kryo 序列化 `JSONObject` 的体积膨胀（`DimSrc:19-20`、`DimSrc:49-50`） |
| 查询失败 | 只打日志，不抛异常，不影响作业（`DimSrc:55-57`） |

维表清单（`DimBC:67-84`）：

| 逻辑名 | 来源表 | 主键字段 | 取的列 |
|---|---|---|---|
| `iot_gateway` | `ods_hes_rds_iot_gateway_si` | `id` | active_status, country(_id), province(_id), post_code, sys_hd_version, city_id, latitude, longitude |
| `program_device_cap` | `ods_hes_rds_program_device_cap_si` | `gateway_id` | rtg_max_discharge_rate_w, rtg_max_charge_rate_w, rtg_max_wh |
| `program_unify` | `ods_hes_rds_program_unify_si` | `id` | partner_id, partner_name, program_id, partner_program_id, program_name, utility |
| `program_device_unify` | `ods_hes_rds_program_device_unify_si` 的 **rn=1** 行 | `gateway_id` | 注册状态及各时间字段 |
| `world_countries` | `ods_hes_rds_world_countries_si` | `id` | country_en |
| `world_provinces` | `ods_hes_rds_world_provinces_si` | `id` | latitude, longitude, province_en |
| `world_cities` | `ods_hes_rds_world_cities_si` | `id` | latitude, longitude, city_en |

### 3.4 启动时一次性全量初始化（不是 Flink Source）

`initFullData`（`Job:188-248`）在 `handle()` 里、构建数据流**之前**直接用 `DriverManager` 连 StarRocks 执行一条 `INSERT INTO <sinkTable> SELECT ...`（`Job:240-243`），由 StarRocks 自己把 ODS 表 join 出全量结果写入结果表。详见 §5.3。

---

## 4. 算子逐个讲解（按数据流顺序）

### 4.1 注册流：filter → map → filter（`parse-device-unify-cdc`）

- **代码位置**：`Job:76-104`
- **API**：`DataStream.filter(FilterFunction)`、`map(MapFunction)`（lambda 形式）
- **API 原理**：都是无状态的一对一/过滤算子。并行度相同、分区方式为 forward 的相邻算子会被 Flink **算子链（Operator Chain）** 合并到同一个 Task 线程里执行，记录之间直接方法调用传递，没有序列化和网络开销。这里 Source → filter → map → filter 会链在一起（推断：均为默认并行度 2、forward 连接，满足 chain 条件）。
- **本作业具体做了什么**：
  1. 过滤空消息（`Job:78`）
  2. 解析 CDC JSON（`Job:79-101`）：
     - `op = "d"`：设备退出 VPP（源库删除该报名记录）→ 取 `before`（没有则取 `data`），并把 `program_attending_status` 置为 `null`（`Job:85-91`）。**注意：没有打 `_is_delete` 标记**，所以下游会当作一次 upsert，保留这行记录、状态清空——即「变回未注册」。
     - 其他（c/u/r）：直接取 `data`（`Job:92-95`）
     - 解析异常返回 `null` 并打 warn（`Job:97-100`）
  3. 过滤：`data != null`、`gateway_id != null`、`gateway_id` 大写后不含 `TEST`（`Job:102-103`）——剔除测试设备
- **为什么这样设计**：注册记录被删 ≠ 设备消失，设备仍是已激活设备，只是不再参与项目，所以不能物理删除，要「保留记录、清空状态」。

### 4.2 网关流：filter → map → filter（`parse-gateway-cdc`）

- **代码位置**：`Job:109-141`
- **API**：同 4.1
- **本作业具体做了什么**：
  - `op = "d"`：取 `before`，补 `gateway_id = id`、`_source = "gateway"`、`_is_delete = true`（`Job:116-125`）→ 下游会生成物理删除
  - 其他：取 `data`，补 `gateway_id = id`、`_source = "gateway"`（`Job:127-133`）
  - 同样过滤 null 与 TEST 设备（`Job:139-140`）
- **为什么这样设计**：
  - 网关表主键叫 `id`，注册表里叫 `gateway_id`，**统一字段名**后两条流才能 union 并按同一个 key 做 keyBy。
  - `_source`、`_is_delete` 是**流内打标**：union 之后数据类型一样（都是 JSONObject），下游靠标记区分来源和操作类型。

### 4.3 union

- **代码位置**：`Job:144`
- **API**：`DataStream.union(DataStream...)`
- **API 原理**：把多条**同类型**的流合成一条逻辑流，不做任何 join、不改数据，也不保证两条流之间的相对顺序。与 `connect` 的区别：`connect` 允许两条流类型不同，并且下游用 `CoProcessFunction` 分别处理两条输入、可以共享状态；`union` 要求类型相同、可以合并多于两条流。
- **本作业**：两条流都是 `JSONObject`，统一后交给同一个 keyBy + 去重算子，处理逻辑靠 `_source` 字段分支。
- **为什么用 union 而不是 connect**：类型一致、下游逻辑都在一个函数内按标记分支即可，union 更简单。

### 4.4 keyBy(gateway_id) + KeyedProcessFunction：`LatestCreateTimeFilterFunction`（`dedup-latest-create-time`）

- **代码位置**：`Job:147-150`；实现 `Dedup:43-244`
- **API**：`keyBy(KeySelector)` + `process(KeyedProcessFunction<String, JSONObject, JSONObject>)`；`ValueState`；`RichFunction.open()`
- **API 原理**：
  - `keyBy` 按 key 的 hash 把数据重分区（经过 key group 映射到下游并行实例），**同一个 key 的数据一定落到同一个并行实例**，并且在同一条上游输入通道上保持先后顺序。
  - `KeyedProcessFunction` 是 DataStream API 最底层的处理函数，可以访问 **Keyed State**（状态自动按当前 key 隔离，代码里 `state.value()` 拿到的就是当前 key 的值）、定时器（`ctx.timerService()`）、当前 key（`ctx.getCurrentKey()`）。
  - Keyed State 存在状态后端（本作业是 RocksDB，§7），随 checkpoint 持久化，故障恢复后还原。
- **本作业具体做了什么**：
  - **key**：`gateway_id`（`Job:148`）
  - **状态**（`Dedup:59-67`、`Dedup:79-82`）：
    | 状态名 | 类型 | 含义 |
    |---|---|---|
    | `latest-update-time` | `ValueState<Long>` | 该设备当前「水位线」行的 `enroll_commit_time`（毫秒） |
    | `latest-top1-id` | `ValueState<Long>` | 同一行的源表主键 `id`，仅时间并列时参与比较 |
  - **TTL**：**没有配置 State TTL**；**定时器**：**没有使用 timer**。状态规模 = 设备数 × 2 个 Long，可控。
  - **非状态的本地缓存**：`initSortKeyMap`（`transient Map<String,long[]>`，`Dedup:70`），在 `open()` 中查 StarRocks 预加载每个 gateway 的 rn=1 排序键（`Dedup:84`、`Dedup:178-200`）。
  - **处理逻辑**（`Dedup:89-146`）：
    1. 网关来源消息：不去重，直接透传；如果是网关删除，顺带 `clearState()`（`Dedup:91-97`）
    2. 带 `_is_delete` 的注册消息：清状态并透传（`Dedup:100-104`）——**实际上注册流的 map 不会打这个标记，这个分支对注册流走不到，见 §10 疑点**
    3. 解析 `enroll_commit_time` 成毫秒（兼容 `yyyy-MM-dd HH:mm:ss` 和 ISO `T` 格式，截掉小数秒，`Dedup:225-243`）；解析失败则**透传且不推进水位线**，非空解析失败打 warn（`Dedup:106-117`）
    4. 状态为空时，用预加载的 rn=1 排序键初始化状态（`Dedup:123-134`）
    5. 若「新记录排序键 ≥ 当前水位线」则更新状态并输出，否则丢弃（`Dedup:136-145`）
  - **比较规则** `notOlderThan`（`Dedup:155-165`）：二元组 `(enroll_commit_time, id)` 字典序比较——先比时间，时间相等比 id（大者胜），完全相等也放行（同一行重放要幂等，不能丢）；缺 id 时并列放行。
- **为什么这样设计**：
  - **问题**：一台设备可能参与多个项目，源表里有多行；CDC 消息到达顺序不一定等于业务先后（`Dedup:20-21`）。结果表主键是 `gateway_id`，后到的旧行会把新行覆盖掉。
  - **解决**：在 Flink 侧复刻 SQL 口径 `ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY enroll_commit_time DESC, id DESC) = 1`（`Dedup:24-29`），只让「不比已输出过的更旧」的记录通过。加 id 作为第二排序键，是为了时间并列时结果确定、可重放（`Dedup:30-31`）。
  - **预加载 rn=1**：作业刚启动时状态为空，如果来了一条旧消息会直接通过并覆盖 `initFullData` 写入的正确值；所以先从 ODS 表把每个设备的最新排序键读进来当初始水位线（`Dedup:33-35`）。
  - **单独开第二个 ValueState 而不是改原 state 类型**：为了 checkpoint 兼容——从旧 checkpoint 恢复时新 state 为 null，退化为旧行为，后续自愈（`Dedup:61-66`）。这是一个很好的「状态演进」面试点。
  - **已知局限**（代码注释自己写了，`Dedup:37-41`）：只保存一条单调水位线，不保存全部行。所以 Top1 行被删后次优行无法「顶上来」；`enroll_commit_time` 被改小后该设备会卡住。彻底方案是用 `MapState` 保存行集合（参考同仓库 `DwdProgramDeviceTop1Filter`）。

### 4.5 DimBroadcastSource → broadcast

- **代码位置**：`Job:158-165`
- **API**：`DataStream.broadcast(MapStateDescriptor...)` 得到 `BroadcastStream`
- **API 原理**：广播流的每条数据会**复制发送给下游算子的每一个并行实例**（与 keyBy 的「按 key 发一个」相反）。配合 `BroadcastProcessFunction` 使用时，Flink 提供 **Broadcast State**（一种 MapState，所有并行实例内容一致、随 checkpoint 保存）。典型用途：规则/配置/小维表下发。
- **本作业**：描述符 `DIM_STATE_DESC = MapStateDescriptor<Void, String>("dim-broadcast-state")`（`BaseDimBC:38-39`）。每 2 分钟一条全量维表 JSON 字符串广播到 `DimBC` 的所有并行实例。
- **关键细节**：**描述符虽然声明了，但 `BaseDimBC` 并没有往 Broadcast State 里写数据**——`processBroadcastElement` 只是更新 `transient` 的本地 HashMap `localCaches`（`BaseDimBC:44`、`BaseDimBC:92-109`）。也就是说维表**不进 checkpoint**，恢复时靠 `open()` 重新查库重建（`BaseDimBC:56-66`）。
- **为什么这么做**：维表数据可以随时从 StarRocks 重查，没有必要放进 checkpoint 让状态变大；`open()` 冷启动加载也解决了「广播流第一条数据到达前，主流数据先到、查不到维表」的时序问题（`BaseDimBC:26`）。

### 4.6 connect + BroadcastProcessFunction：`UnregisteredDeviceDimBroadcastFunction`（`dim-broadcast-join-device-info`）

- **代码位置**：`Job:167-170`；实现 `DimBC:21-287`，父类 `BaseDimBC:31-165`
- **API**：`DataStream.connect(BroadcastStream).process(BroadcastProcessFunction<IN1, IN2, OUT>)`
- **API 原理**：
  - `processElement(value, ReadOnlyContext, out)`：处理主流，**对 Broadcast State 只读**（因为各实例收到的主流数据不同，如果允许写，各实例的广播状态会不一致）。
  - `processBroadcastElement(value, Context, out)`：处理广播流，可以读写 Broadcast State，Flink 要求每个实例做相同的确定性更新以保证一致。
  - 主流是非 keyed 流时用 `BroadcastProcessFunction`；是 keyed 流时用 `KeyedBroadcastProcessFunction`（可额外用 Keyed State 和定时器）。这里 `dedupStream` 是 `process()` 的输出，已不是 KeyedStream，所以用前者。
- **本作业具体做了什么**：
  - **open()**：
    - 父类：对 7 张维表逐张冷启动加载，单表为空则每 5 秒重试，共 5 次，仍为空则**抛异常拒绝启动**（`BaseDimBC:56-89`）——宁可起不来，也不产出大量 NULL。
    - 子类：查 `SELECT gateway_id FROM dwd_vpp_device_register_status_detail_si`，构造 `existingGatewayIds`（`transient HashSet`，`DimBC:35`、`DimBC:49-64`），记录结果表里已有的设备。
  - **processBroadcastElement**：解析 JSON 字符串，逐表替换本地缓存；**某张表新结果为空则保留旧缓存**（防止查询失败把缓存清空，`BaseDimBC:92-109`）。
  - **processElement → lookupAndJoin**（`BaseDimBC:112-118`，`DimBC:87-286`），返回 null 就不输出：
    1. `_is_delete = true`（网关删除）→ 输出 `{gateway_id, __op: 1}`，并从 `existingGatewayIds` 移除（`DimBC:91-98`）
    2. 来自**网关流**（`_source = gateway`，`DimBC:101`）：
       - 设备已在结果表 → **跳过**（`DimBC:117-120`）。理由：网关流触发时注册信息只能从维表缓存拿，缓存最多滞后 2 分钟，可能用旧注册状态覆盖注册流写入的正确值；所以已存在设备的注册状态「完全由 program_device_unify CDC 流维护」（`DimBC:115-116`）。
       - 新设备且 `active_status != 1` → 丢弃（`DimBC:122-126`）
       - 新设备且已激活 → 地理字段直接取消息本身（`DimBC:127-135`），注册信息查 `program_device_unify` 维表缓存（`DimBC:175-189`）
    3. 来自**注册流**：
       - 查 `iot_gateway` 缓存，查不到 → warn 并丢弃（`DimBC:138-142`）；`active_status != 1` → 丢弃（`DimBC:143-147`）
       - 地理字段取缓存（`DimBC:148-156`），注册信息直接取消息（`DimBC:190-204`）
    4. 公共补齐：
       - `program_device_cap` → `rated_discharge_power / rated_charge_power / capacity`（`DimBC:159`、`DimBC:216-220`）
       - `zip_code = post_code`（`DimBC:226`）
       - `program_unify`（按 `program_unify_id`）→ partner/program/utility 等（`DimBC:234-242`）
       - `world_countries / world_provinces / world_cities`（按 `country_id / province_id / city_id`）→ 英文名和州/城市经纬度（`DimBC:245-267`）
       - `__op = 0`（upsert，`DimBC:280`），并把 gateway_id 加入 `existingGatewayIds`（`DimBC:283`）
  - **状态**：没有使用 Keyed State，也没有实际写 Broadcast State；`localCaches` 和 `existingGatewayIds` 都是 `transient` 的普通 Java 集合，不进 checkpoint，重启时 `open()` 重建。
- **为什么这样设计**：
  - 维表都是小表、变化慢，全量广播到每个实例的内存里做 **hash 查找**，单条记录 O(1)，不需要每条记录发起一次外部查询。
  - 对比旧方案：`AsyncDataStream.unorderedWait(..., UnregisteredDeviceDimFunction, 60s, 20)` 的异步 I/O 查 StarRocks（`Job:153-156` 注释保留可回滚，`DimAsync:19-93`）。广播方案去掉了每条记录一次的 JDBC 往返，代价是维表最多有 2 分钟延迟、每个实例都要占一份内存。
  - **existingGatewayIds 为什么按实例维护也能正确**（推断）：`dedupStream → DimBC` 两端并行度相同（都是 2）且没有重分区，是 forward 连接；上游 keyBy 已保证同一 gateway_id 总在同一个去重实例，所以也总进入同一个 `DimBC` 实例。另外每个实例 `open()` 时都加载了全量已存在 gateway_id，即使分配有变化也正确。

### 4.7 map(JSONObject → String) + StarRocksSink

- **代码位置**：`Job:173-179`
- **API**：`map`（匿名内部类，即 `Job$1.class`）+ `addSink(SinkFunction<String>)`
- **本作业**：`toJSONString()` 后交给 `FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, sinkTable)`，详见 §6。

---

## 5. 关键业务逻辑

### 5.1 「最新一条注册记录」规则（去重口径）

- 口径：每个 `gateway_id` 只取 `ORDER BY enroll_commit_time DESC, id DESC` 的第一条。
- 这个口径在**三处保持一致**：
  1. 全量初始化 SQL：`Job:231-234`
  2. 维表 `program_device_unify` 的查询：`DimBC:75-76`
  3. 实时去重算子的排序键比较：`Dedup:155-165`，预加载 SQL：`Dedup:181-187`
- 时间统一按 UTC 解析成毫秒（`Dedup:239`），只用于比大小，时区一致即可。
- 注：类名叫 `LatestCreateTimeFilterFunction`，但实际比较的是 **`enroll_commit_time`**，不是 `create_time`（`Dedup:106`，`Job:146` 注释也写的 enroll_commit_time）。

### 5.2 注册状态判定规则

结果表只保留**已激活**设备，状态由 `program_attending_status` 表达：

| 场景 | 触发 | 结果 | 代码 |
|---|---|---|---|
| 设备激活、从未报名 | 网关流（新设备、active_status=1） | upsert，`program_attending_status` 取 pdu 维表，查不到为 NULL → **未注册** | `DimBC:117-135`、`DimBC:175-189` |
| 设备报名/状态变更 | 注册流 c/u | upsert，状态取消息里的 `program_attending_status`（1/2/3/4/5） | `Job:92-95`、`DimBC:190-204` |
| 报名记录被删除 | 注册流 d | upsert，`program_attending_status = NULL`，其他字段沿用被删行 → **变回未注册** | `Job:85-91` |
| 设备未激活 | 任一流，`active_status != 1` | 丢弃，不写 | `DimBC:122-126`、`DimBC:143-147` |
| 网关被删除 | 网关流 d | `__op=1` 物理删除该行 | `Job:116-125`、`DimBC:91-98` |
| 测试设备 | gateway_id 含 TEST（不区分大小写） | 丢弃 | `Job:102-103`、`Job:139-140`、`Job:237` |
| 已存在设备的网关信息变化 | 网关流 c/u | **跳过**，不更新 | `DimBC:117-120` |

DDL 中状态枚举：1-审核中、2-已接受、3-已拒绝、4-重新提交、5-注销。

### 5.3 启动全量初始化 `initFullData`

- 位置：`Job:188-248`，在 `handle()` 一开始调用（`Job:71`）。
- SQL 主体：以 `ods_hes_rds_iot_gateway_si g` 为主表，`LEFT JOIN` 国家/州/城市、`program_device_cap`、`program_device_unify` 的 rn=1 子查询、`program_unify`，条件 `g.active_status = 1 AND UPPER(g.id) NOT LIKE '%TEST%'`（`Job:226-237`）。
- `INSERT INTO ... SELECT` **没有写列名列表**，依赖 SELECT 列顺序与表列顺序一致。核对 StarRocks 当前 DDL，39 列顺序一致（gateway_id … state, state_code, zip_code）。
- 由于是主键表，INSERT 等价于按 gateway_id upsert。
- 失败只打 error 日志不抛异常（`Job:245-247`），作业照常启动。
- **为什么需要**：实时流只能看到启动之后的变化；没有变化的存量设备必须一次性补齐。由 StarRocks 自己执行 join + 写入，不经过 Flink，最快。
- 注意：类注释和方法注释写的是「写入所有**未注册**设备」（`Job:70`、`Job:185`），但 SQL 实际写的是**全部已激活设备**（含已注册），以代码为准。
- 执行时机（推断）：`handle()` 在 `env.execute()` 之前运行（`Base:47-48`），yarn-application 模式下即在 JobManager 上运行 main 时执行；**每次启动（包括从 checkpoint 恢复）都会执行一次**。

### 5.4 三处「启动时从 StarRocks 预加载」

| 预加载内容 | 位置 | 用途 |
|---|---|---|
| 结果表全量 upsert | `Job:188-248` | 补存量数据 |
| 每个 gateway 的 rn=1 排序键 → `initSortKeyMap` | `Dedup:84`、`Dedup:178-200` | 去重状态为空时的初始水位线，防止旧消息覆盖初始化数据 |
| 结果表已有 gateway_id → `existingGatewayIds` | `DimBC:49-64` | 网关流只写新设备，已有设备不覆盖 |
| 7 张维表 → `localCaches` | `BaseDimBC:56-66` | 冷启动维表，避免广播流首条数据前查不到 |

---

## 6. Sink

- **代码位置**：`Job:173-179`，工厂方法 `SRUtils:106-130`
- **连接器**：StarRocks 官方 `flink-connector-starrocks`，`StarRocksSink.sink(StarRocksSinkOptions)` 返回 `SinkFunction<String>`（`SRUtils:129`）
- **写入方式**：**Stream Load**（HTTP 批量导入），`load-url` = FE 节点 8030 端口（`conf:7`），`jdbc-url` 用于元数据（`conf:8`）
- **格式**：`sink.properties.format=json`、`strip_outer_array=true`（`SRUtils:115-116`）：一批记录组成 JSON 数组提交
- **攒批刷写**：`sink.buffer-flush.interval-ms=15000`、`max-rows=64000`、`max-bytes=94371840`（90MB）（`SRUtils:117-119`），任一条件满足就 flush。另外 checkpoint 时也会 flush（推断：连接器行为）。
- **upsert / delete**：表是 **PRIMARY KEY 模型**（主键 `gateway_id`）。数据里带 `__op` 字段：`0` = UPSERT、`1` = DELETE（`SRUtils:91-98`；赋值在 `DimBC:95`、`DimBC:280`）。
- **partial update**：本作业调用时**没有传 columns**，所以**不开启 partial_update**（`SRUtils:121-127`），每次是**整行写入**：JSON 中缺失的列会写成 NULL（例如维表 cap 查不到时 `rated_*` 为 NULL）。删除消息只带 `gateway_id` 和 `__op`，对 delete 来说只需主键。
- **语义**：没有设置 `sink.semantic`（这个重载里根本没有该参数），使用连接器默认值（推断：at-least-once）。结合主键 upsert 天然幂等，重复写入结果一致，端到端效果等价于「最终一致」。
- conf 中的 `streamload.batch.size / streamload.flush.interval.ms`（`conf:37-38`）以及 `dim.cache.* / dim.async.thread.pool.size`（`conf:44-46`）**本作业 Sink 与广播方案没有使用**（后者是旧 Async I/O 方案的参数）。

---

## 7. 容错与运行配置

### 7.1 Checkpoint / 状态后端（`Base:16-44`）

| 配置 | 值 | 来源 |
|---|---|---|
| 状态后端 | RocksDB（`state.backend=rocksdb`） | `Base:24` |
| 增量 checkpoint | 开启 | `Base:25` |
| checkpoint 存储 | filesystem，目录 `s3://fwh-bigdata-prod/flink-checkpoints/rt_dwd_vpp_unregistered_device_detail_si` | `Base:27-28`，`conf:41` |
| 间隔 | `flink.checkpoint.interval` 分钟，prod conf 未配置 → 默认 **3 分钟** | `Base:30`，`EnvConfig:230` |
| 模式 | `flink.checkpoint.mode`，未配置 → 默认 **EXACTLY_ONCE** | `Base:31-32`，`EnvConfig:231` |
| 超时 | 未配置 → 默认 180000 ms（3 分钟） | `Base:33-34`，`EnvConfig:329-332` |
| 最小间隔 | 30 秒 | `Base:35` |
| 最大并发 checkpoint | 1 | `Base:36` |
| 可容忍失败次数 | 未配置 → 默认 0（一次 checkpoint 失败就触发作业 failover） | `Base:37-38`，`EnvConfig:334-337` |
| 外部化保留 | `RETAIN_ON_CANCELLATION`：cancel 后保留 checkpoint | `Base:40` |
| 保留个数 | 3 | `sh:48` |

### 7.2 重启策略

- `RestartStrategies.fixedDelayRestart(6, Time.seconds(30))`：最多重启 6 次，间隔 30 秒（`Base:44`）。

### 7.3 启动方式（`sh`）

- 启动参数 `fresh / restore / auto`（默认 auto）：调用公共脚本 `find_latest_checkpoint.sh` 找最新 checkpoint，找到就拼 `-s <path>` 恢复（推断：`RESTORE_ARGS` 的具体内容由公共脚本返回），否则全新启动（`sh:5-36`）。
- `flink run-application -t yarn-application`（`sh:42`），入口类 `-c ...DwdVppUnregisteredDeviceDetailJob`（`sh:53`），参数 `--param_file rt_ods_dwd_vpp_unregistered_device_detail_si_prod.conf`（`sh:55`）。

### 7.4 资源与并行度

| 项 | 值 | 来源 |
|---|---|---|
| JobManager 内存 | 1024m | `sh:43` |
| TaskManager 内存 | 4096m | `sh:44` |
| 每 TM slot 数 | 2 | `sh:45` |
| 默认并行度 | 2 | `sh:46` |
| DimBroadcastSource 并行度 | 1（代码显式） | `Job:162` |
| 其他算子 | 默认 2，代码中未单独设置 | — |

### 7.5 uid

- 代码中**所有算子都没有设置 `.uid()`**，只设置了 `.name()`（`Job:77、104、110、141、150、161、170、177、179`）。
- 影响：Flink 会根据作业拓扑自动生成算子 ID。只要拓扑不变就能从 checkpoint 恢复；一旦增删算子、改链接关系，自动 ID 可能变化，导致**去重状态和 Kafka offset 状态无法映射回来**（需要 `--allowNonRestoredState` 或者丢状态）。这是一个可以在面试里主动提出的改进点。

---

## 8. Flink 知识点汇总表

| 知识点 | 解释 | 在本作业中的体现 |
|---|---|---|
| KafkaSource（FLIP-27） | 新版 Source 接口，split 枚举器 + reader 分离，offset 存在 checkpoint 状态里 | `Job:74-77`、`Job:107-110` |
| OffsetsInitializer | 决定无状态启动时从哪里读 | `committedOffsets(EARLIEST)`，`KafkaUtils:259` |
| offset 提交与 checkpoint 绑定 | 关自动提交，checkpoint 完成时提交 | `enable.auto.commit=false`，`KafkaUtils:282` |
| WatermarkStrategy.noWatermarks | 不生成水位线，不用事件时间 | `Job:77`、`Job:110` |
| 算子链（Operator Chain） | 同并行度 forward 相邻算子合并为一个 Task | Source→filter→map→filter（推断） |
| union | 合并多条同类型流 | `Job:144` |
| keyBy | 按 key hash 重分区，保证同 key 同实例、同通道有序 | `keyBy(gateway_id)`，`Job:148` |
| KeyedProcessFunction | 可访问 Keyed State、定时器、当前 key | `LatestCreateTimeFilterFunction`，`Dedup:43` |
| ValueState | 每个 key 一个值的 Keyed State | `latest-update-time`、`latest-top1-id`，`Dedup:79-82` |
| 状态演进 / 兼容 | 新增 state 而不改旧 state 类型，旧 checkpoint 可恢复 | `Dedup:61-66` |
| State TTL | 自动过期状态 | **未使用**（设备数有限，状态不会无限增长） |
| Timer | 定时器 | **未使用** |
| RichFunction.open() | 算子实例初始化钩子，每个并行实例调用一次 | 三处预加载：`Dedup:77-86`、`DimBC:49-64`、`BaseDimBC:56-66` |
| SourceFunction（旧 API） | `run()` 循环 + `cancel()` 置标志位 | `DimBroadcastSource`，`DimSrc:45-71` |
| 广播流 / Broadcast State | 数据复制给所有下游实例；只读于主流、可写于广播流 | `broadcast(DIM_STATE_DESC)`，`Job:164-165`；实际只用本地缓存不写状态 |
| BroadcastProcessFunction | 非 keyed 主流 + 广播流 | `DimBroadcastFunction`，`BaseDimBC:31-32` |
| 广播维表 vs Async I/O | 全量缓存本地 hash 查找 vs 每条记录异步查外部库 | 现用广播 `Job:158-170`，旧异步方案注释 `Job:153-156` |
| 序列化优化 | 广播 JSON 字符串，避免 Kryo 序列化 JSONObject | `DimSrc:19-20`、`BaseDimBC:25` |
| Checkpoint | 分布式快照（barrier 对齐），exactly-once 状态一致性 | 3 分钟、EXACTLY_ONCE，`Base:30-32` |
| RocksDB + 增量 checkpoint | 状态放磁盘，checkpoint 只上传变化的 SST | `Base:24-25` |
| 外部化 checkpoint | 作业取消后保留，用于手动恢复 | `Base:40` |
| 重启策略 | 固定延迟重启 | `fixedDelayRestart(6, 30s)`，`Base:44` |
| uid | 算子稳定 ID，状态映射依据 | **未设置**，§7.5 |
| StarRocks Stream Load Sink | HTTP 批量导入，按时间/行数/字节攒批 | `SRUtils:106-130` |
| 主键模型 + `__op` | 0 upsert / 1 delete | `DimBC:95`、`DimBC:280` |
| 幂等写入 | 主键 upsert 重复写结果不变，配合 at-least-once 达到最终一致 | §6 |
| yarn-application 模式 | main 在 JobManager 上执行 | `sh:42` |

---

## 9. 面试可能的追问与回答

### Q1：为什么不直接用主键 upsert 覆盖，还要在 Flink 里做去重？

主键是 `gateway_id`，但源表一台设备可能有多条报名记录（多个项目、多次报名）。CDC 到达顺序不等于业务先后，如果直接 upsert，后到的旧记录会把新记录覆盖。所以在 `keyBy(gateway_id)` 之后用 `KeyedProcessFunction` 维护一个按 `(enroll_commit_time, id)` 单调递增的水位线，只放行不比水位线旧的记录（`Dedup:136-145`、`Dedup:155-165`），口径和离线 SQL 的 `ROW_NUMBER() ... = 1` 一致。

### Q2：作业刚启动，去重状态是空的，第一条旧消息不就直接通过了？

是的，所以 `open()` 时会从 ODS 表把每个 gateway 的 rn=1 排序键预加载到 `initSortKeyMap`（`Dedup:84`、`Dedup:178-200`）。状态为 null 时先用预加载值初始化水位线再比较（`Dedup:123-134`），这样旧消息会被挡住，不会覆盖 `initFullData` 写入的正确值。

### Q3：这个去重方案有什么缺陷？怎么改进？

只存了一条水位线，没存全部行。问题有两个（`Dedup:37-41`）：① Top1 行被删除后，次优行无法补位；② `enroll_commit_time` 被改小，该设备会被卡住（新值永远比水位线小）。改进：用 `MapState<id, 排序键/行>` 保存该设备的所有行，每次增删改后重新计算 Top1 并输出，删除时也能找出新 Top1（同仓库 `DwdProgramDeviceTop1Filter` 就是这种做法）。另外，注册流 delete 没打 `_is_delete`，`Dedup:100-104` 的清状态分支对注册流走不到。

### Q4：维表关联为什么用广播而不是 Async I/O 或 Lookup Join？

维表都是小表、变化慢（网关、容量、项目、国家/州/城市）。广播方案把维表全量放进每个实例的内存，单条记录 O(1) 查找，不产生外部查询压力。早期用的是 `AsyncDataStream.unorderedWait` 异步查 StarRocks（`Job:153-156` 注释、`DimAsync`），每条记录都要一次 JDBC，高峰时对 StarRocks 有压力。代价：维表最多滞后 2 分钟（`Job:160`），每个实例都占一份内存。

### Q5：广播流第一条数据还没到时，主流数据先到怎么办？维表会进 checkpoint 吗？

`DimBroadcastFunction.open()` 里同步冷启动加载全部维表，任何一张为空就重试 5 次，仍为空则抛异常拒绝启动（`BaseDimBC:56-89`），所以主流数据处理时缓存一定已就绪。维表放在 `transient` 的本地 HashMap 中，没有写入 Broadcast State，因此**不进 checkpoint**，恢复时重新 `open()` 加载。另外广播刷新时某张表为空就保留旧缓存（`BaseDimBC:99-104`），防止查询抖动把缓存清空。

### Q6：网关流和注册流都会写同一行，怎么避免互相覆盖？

职责拆分：**已存在设备的注册状态只由注册流维护**；网关流只负责「新激活设备首次写入」和「网关删除」。实现上用 `existingGatewayIds` 集合（`open()` 时从结果表加载，写入后加入，删除时移除），网关流遇到已存在的 gateway_id 直接跳过（`DimBC:117-120`）。原因是网关流触发时注册信息只能取维表缓存，可能是 2 分钟前的旧值。代价是已存在设备的地理信息变化不会被网关流同步，要等该设备下一次注册事件。

### Q7：端到端一致性是什么级别？

Source 侧：KafkaSource 的 offset 存在 checkpoint 里，checkpoint 模式 EXACTLY_ONCE（`Base:31-32`），状态一致。Sink 侧：StarRocks Sink 未显式配置 `sink.semantic`，按连接器默认（推断为 at-least-once），故障恢复后可能重复写入。但结果表是主键模型，按 `gateway_id` upsert/delete 是幂等的，而且去重状态与 offset 一起恢复，重放的数据会得到同样的判定结果，所以最终结果一致。

### Q8：说说 checkpoint 和重启相关配置，为什么这样配？

RocksDB 状态后端 + 增量 checkpoint，存储到 S3（`Base:24-28`）；默认 3 分钟一次、EXACTLY_ONCE、超时 3 分钟、两次之间至少间隔 30 秒、同时只允许 1 个（`Base:30-36`）；cancel 时保留 checkpoint（`Base:40`），启动脚本 auto 模式自动找最新 checkpoint 恢复（`sh:9-36`）；固定延迟重启 6 次、间隔 30 秒（`Base:44`）。本作业状态很小（每个设备两个 Long），3 分钟间隔足够；min pause 防止 checkpoint 过于密集占资源。改进点：算子没有设置 `uid`（§7.5），改拓扑时会有状态恢复风险，应补上。

---

## 10. 代码疑点与注意事项（供自查）

1. **`_is_delete` 分支对注册流不可达**：注册流 `op=d` 只把状态置 null，没打 `_is_delete`（`Job:85-91`），所以 `Dedup:100-104` 的「清状态 + 透传」只可能被网关消息触发（而网关消息在 `Dedup:91-97` 已提前返回），实际上永远走不到。注册删除消息会按普通记录参与去重：被删行若是当前 Top1（排序键相等）会放行，写成「状态 NULL」；若不是 Top1 则被丢弃。
2. **Broadcast State 声明了但没用**：`DIM_STATE_DESC` 只用于 `broadcast()`，`BaseDimBC` 没有调用 `ctx.getBroadcastState(...)`，维表放在本地 HashMap。
3. **注释与代码不一致**：`initFullData` 注释写「所有未注册设备」，SQL 实际写全部已激活设备（`Job:185` vs `Job:236`）。
4. **`initFullData` 每次启动都执行**（包括从 checkpoint 恢复），失败只打日志（`Job:245-247`）（推断其影响：恢复时会以 ODS 当前快照覆盖结果表，一般无害）。
5. **INSERT 无列名**：依赖结果表列顺序，表结构一旦调整列顺序就会错位（`Job:191`）。
6. **设备变为未激活不会被删除**：已存在设备的网关更新被跳过（`DimBC:117-120`），active_status 从 1 变 0 不会删行；只有网关物理删除才删（推断：这是口径缺口）。
7. **维表滞后导致丢数**：新设备激活后立刻发生报名，若 `iot_gateway` 缓存尚未刷新（最多 2 分钟），注册流这条会因「维表关联无结果」被丢弃（`DimBC:138-142`）；网关流会写入该设备，但注册信息取的是 pdu 缓存，可能还没有这条报名（推断）。
8. **`existingGatewayIds` 查询硬编码表名**：`DimBC:55` 写死 `dwd_vpp_device_register_status_detail_si`，没有用可配置的 `sinkTable`。
9. **文档/实体类过期**：
   - `docs/docs/schema/vpp/tables/dwd_vpp_device_register_status_detail_si_cn.md` 列出了 `active_status`、`is_open`、`city` 等字段，但 StarRocks 当前 DDL 中没有这些列；刷新频率写「每日增量」，实际是实时。
   - `DwdVppUnregisteredDeviceDetailSiTbl` 表名为 `dwd_vpp_unregistered_device_detail_si`、含 `is_registered` 列、功率类型 DECIMAL，与实际 DDL（无 is_registered、功率为 INT、39 列）不一致。
   - 仓库 `sql/` 目录下没有这张表的建表语句；本文 DDL 信息来自 StarRocks `SHOW CREATE TABLE`。
10. **`UnregisteredDeviceDimFunction` 已是死代码**，仅在注释中引用（`Job:154-155`），里面还引用了 DDL 中不存在的 `is_registered`。
11. **类名 `LatestCreateTimeFilterFunction` 名不副实**：比较的是 `enroll_commit_time` 不是 `create_time`。
12. **所有算子无 uid**；Sink 未配置 `sink.semantic`。
