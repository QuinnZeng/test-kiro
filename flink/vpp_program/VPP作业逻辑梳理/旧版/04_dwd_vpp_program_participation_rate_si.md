# 04 dwd_vpp_program_participation_rate_si 作业逻辑梳理

> 作业入口：`com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate.DwdVppProgramParticipationRateJob`
> YARN 应用名：`rt_ods_dwd_vpp_program_participation_rate_si`
> 技术栈版本（`pom.xml:26,29,35`）：Flink 1.20.0、Flink CDC 3.6.0、flink-connector-starrocks 1.2.11
>
> 路径约定：下文 `dwd/...` 指 `bigdata-realtime-warehouse-dwd/src/main/java/com/fwh/bigdata/realtime/warehouse/dwd/app/vpp_program_participation_rate/...`；`common/...` 指 `bigdata-realtime-warehouse-common/src/main/java/com/fwh/bigdata/realtime/warehouse/common/...`。
> 标注「推断」的内容是根据代码推出来的，不是代码里直接写明的。

---

## 1. 一句话说明

**一句话**：以「网关（gateway_id）」为驱动单位，只要这个网关自己的信息、它的项目报名记录、或者它关联的项目定义发生变化，就到 StarRocks 的 ODS 表里把这台设备重新关联一遍（相当于对单个网关跑一遍离线 SQL），算出「这台设备按邮编/按州**有资格**参加哪些 VPP 项目、**实际有没有报名**」，结果 upsert 到 StarRocks 主键表 `dwd_vpp_program_participation_rate_si`。

**输入**
| 类型 | 来源 | 代码 |
|---|---|---|
| Kafka | `ods_hes_rds_program_device_unify_si`（设备-项目报名关系） | `dwd/DwdVppProgramParticipationRateJob.java:58-61` |
| Kafka | `ods_hes_rds_iot_gateway_si`（网关/设备主表） | `dwd/DwdVppProgramParticipationRateJob.java:64-67` |
| MySQL CDC | 业务库 `program_unify`、`iot_gateway`、`program_device_unify` 三张表 | `dwd/DwdVppProgramParticipationRateJob.java:70-79` |
| 自定义 Source | `ParticipationRateInitSource`：启动时全量扫描激活网关 | `dwd/DwdVppProgramParticipationRateJob.java:89-92` |
| 维表查询（算子内 JDBC） | StarRocks 中的 ODS 表：`ods_hes_rds_iot_gateway_si`、`ods_hes_rds_program_device_unify_si`、`ods_hes_rds_program_postcode_si`、`ods_hes_rds_program_unify_si`、`ods_hes_rds_world_provinces_si` | `dwd/func/ParticipationRateJoinFunction.java:307-567` |

**输出**：StarRocks 表 `dwd_vpp_program_participation_rate_si`，主键模型，主键 `(gateway_id, program_unify_id, condition_type, program_attending_status)`（`sql/dwd/dwd_vpp_program_participation_rate_si.sql:32`）。

**业务含义 / 参与率口径**

- 这张表本身**不存比率**，它是「参与率的明细底表」：每行代表「一台设备 × 一个它有资格参加（或已经报名）的项目 × 匹配方式」。
  - `condition_type=1`：按邮编（postcode）匹配出的项目；`condition_type=2`：按州（state）匹配出的项目（`dwd/func/ParticipationRateJoinFunction.java:164,249`）。
  - `is_or_not=1`：该设备在该项目上有报名记录（`program_device_unify` 有记录）；`0`：有资格但没报名（`ParticipationRateJoinFunction.java:187,274`）。
  - `program_attending_status`：报名状态（DDL 注释：1-审核中、2-已接受、3-已拒绝、4-重新提交、5-注销，`sql/dwd/...sql:11`）；没报名时代码写 `-1`（`ParticipationRateJoinFunction.java:191,278`）。
- **参与率在查询端计算**。仓库里 ChatBI 的 few-shot 示例给出的口径是（`docs/docs/fewshot/vpp/fewshot_vpp_40_cn.md:9`）：
  - 分子：`COUNT(DISTINCT gateway_id)`，条件 `is_or_not = 1 AND program_attending_status = 2`（已报名且已接受）
  - 分母：`COUNT(DISTINCT gateway_id)`（表里所有设备，即激活、非 TEST、且至少匹配到一个项目或有报名记录的设备）
  - 参与率 = 分子 × 100 / 分母，保留两位小数
- 作业本身只负责把「分母的候选集」和「分子的标记」准备正确。

---

## 2. 整体数据流图

```text
 ┌──────────────────────────┐ ┌──────────────────────────┐ ┌──────────────────────────────┐ ┌────────────────────────────┐
 │ Kafka                    │ │ Kafka                    │ │ MySQL CDC (latest)           │ │ ParticipationRateInitSource│
 │ ods_hes_rds_program_     │ │ ods_hes_rds_iot_         │ │ program_unify / iot_gateway /│ │ (RichSourceFunction, p=1)  │
 │ device_unify_si          │ │ gateway_si               │ │ program_device_unify         │ │ 启动时 SELECT id FROM      │
 │ committedOffsets(EARLIEST)│ │ committedOffsets(EARLIEST)│ │ Debezium JSON                │ │ ods_hes_rds_iot_gateway_si │
 └────────────┬─────────────┘ └────────────┬─────────────┘ └──────────────┬───────────────┘ └─────────────┬──────────────┘
              │ {"op","data":{gateway_id..}}│ {"op","data":{id..}}          │                              │
              │                             │                 ┌─────────────▼───────────────┐              │
              │                             │                 │ Dim-CDC-Trigger (flatMap)   │              │
              │                             │                 │ ParticipationRateDimCdc...  │              │
              │                             │                 │ - 丢弃 op=r                 │              │
              │                             │                 │ - 无关字段 update 丢弃      │              │
              │                             │                 │ - program_unify 变更 → JDBC │              │
              │                             │                 │   查出所有关联 gateway_id    │              │
              │                             │                 └─────────────┬───────────────┘              │
              │                             │                               │ {"op":"u","data":{gateway_id}}│ {"op":"u","data":{id}}
              ▼                             ▼                               ▼                              ▼
 ┌─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 │                                   union（4 路合成一条 DataStream<String>，无 keyBy）                                  │
 └──────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────┘
                                                            ▼
 ┌─────────────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
 │ DWD-Join-ParticipationRate  (ProcessFunction，无状态，算子内 JDBC + 6 个 LRU 缓存, TTL 5min)                          │
 │  op=d → 直接丢弃                                                                                                      │
 │  取 gateway_id（data.gateway_id 优先，否则 data.id）                                                                   │
 │  lookupGateway ──(查不到/非激活/TEST)──> 结束                                                                         │
 │  lookupDeviceUnify(该网关所有报名)   lookupWorldProvince(省份英文名/州编码)                                            │
 │     ├─ 分支1 postcode：std_postcode → program_postcode(b) → program_unify(c, 同国家) ×  报名(un1)→program_unify(c1)  │
 │     └─ 分支2 state   ：province_code → program_unify(c, condition_type=2, 同国家) → 报名(un2)→program_unify(c1)     │
 │  输出 {"op":..,"data":{一行宽表}}                                                                                      │
 └──────────────────────────────────────────────────────────┬──────────────────────────────────────────────────────────┘
                                                            ▼
                         ┌────────────────────────────────────────────────────────┐
                         │ ToStreamLoad-<table> (map)：data + "__op"(d→1，其余→0)  │
                         └──────────────────────────┬─────────────────────────────┘
                                                    ▼
                         ┌────────────────────────────────────────────────────────┐
                         │ StarRocks Sink (Stream Load, JSON, 主键模型 upsert)     │
                         │ dwd_vpp_program_participation_rate_si                   │
                         └────────────────────────────────────────────────────────┘

        维表查询目标（JDBC → StarRocks fwh_bigdata）：
        ods_hes_rds_iot_gateway_si / ods_hes_rds_program_device_unify_si / ods_hes_rds_program_postcode_si
        ods_hes_rds_program_unify_si / ods_hes_rds_world_provinces_si
```

---

## 3. 输入源逐个说明

### 3.1 Kafka：`ods_hes_rds_program_device_unify_si`

- 代码：`dwd/DwdVppProgramParticipationRateJob.java:58-61`，消费组 `dwd-participation-rate-device-consumer`。
- 构建方法：`FlinkKafkaConnectorUtils.getIamKafkaSource(envConfig, topic, groupId)`（`common/utils/FlinkKafkaConnectorUtils.java:258-260`）：
  - 起始位点 `OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST)`：有消费组已提交 offset 就从那里接着读，没有则从最早开始。
  - `enable.auto.commit=false`（`FlinkKafkaConnectorUtils.java:282`），offset 由 checkpoint 管理；从 checkpoint 恢复时用的是状态里的 offset，不看 Kafka 里的 committed offset。
  - SASL_SSL + AWS MSK IAM 认证（`FlinkKafkaConnectorUtils.java:268-272`）。
  - 反序列化：直接 `new String(bytes)`（`FlinkKafkaConnectorUtils.java:290-310`）。
  - `WatermarkStrategy.noWatermarks()`：作业不涉及事件时间窗口，不需要水位线。
- 消息格式：由 ODS 作业生成 `{"op":"c/u/d/r","data":{...},"before":{...}}`（`bigdata-realtime-warehouse-ods/.../mysql_cdc/OdsMysqlCdcJob.java:156-171`）。本作业只用 `op` 和 `data.gateway_id`。
- 作用：报名关系（新增报名、状态变化）变化时，触发该网关重算。

### 3.2 Kafka：`ods_hes_rds_iot_gateway_si`

- 代码：`dwd/DwdVppProgramParticipationRateJob.java:64-67`，消费组 `dwd-participation-rate-gateway-consumer`，其余配置同上。
- 消息里的 `data.id` 就是 gateway_id（`dwd/func/ParticipationRateJoinFunction.java:84-87`）。
- 作用：网关地址、激活状态、硬件版本等变化时触发重算。

### 3.3 MySQL CDC：`program_unify` / `iot_gateway` / `program_device_unify`

- 代码：`dwd/DwdVppProgramParticipationRateJob.java:70-79`；库名来自 conf `mysql.business.database=home_energy_storage_server`（`rt_ods_dwd_vpp_program_participation_rate_si_prod.conf:37`）。
- 构建方法：`FlinkMysqlCdcConnectorUtils.getMySqlSource(envConfig, db, String[] tableList)`（`common/utils/FlinkMysqlCdcConnectorUtils.java:38-40`）→ `getMySqlSourceInternal(..., StartupOptions.latest(), false, ...)`（`FlinkMysqlCdcConnectorUtils.java:287-333`）：
  - **启动模式 `latest`**：不做全量快照，只从当前 binlog 位置开始读增量。
  - `JsonDebeziumDeserializationSchema`：输出 Debezium JSON（含 `before/after/source/op`）。
  - `serverTimeZone("UTC")`、`decimal.handling.mode=string`、`inconsistent.schema.handling.mode=warn` 等。
  - 未显式设置 `serverId`（推断：由 CDC 连接器自动分配）。
- 为什么用 latest：这一路只是「触发器」，历史全量由 InitSource 负责补齐；而且 Trigger 函数本身也会丢掉快照数据 `op=r`（`dwd/func/ParticipationRateDimCdcTriggerFunction.java:67`）。
- 为什么已经有 Kafka 还要 CDC：Kafka 两路只能覆盖「网关表」和「报名表」的变化；**项目定义表 `program_unify` 的变化**（如改了项目名、改了适用州、改了邮编项目映射）会影响很多台设备，Kafka 里没有对应的 topic 被本作业消费，所以要用 CDC 监听，再反查出受影响的所有网关（`ParticipationRateDimCdcTriggerFunction.java:96-107`）。
  - 推断：`iot_gateway` 和 `program_device_unify` 的变化会同时从 Kafka 和 CDC 两条路到达，同一变更会被重算两次。由于结果是 upsert、计算是幂等的，重复计算只是多一点开销，不影响结果。

### 3.4 自定义 Source：`ParticipationRateInitSource`

- 代码：`dwd/func/ParticipationRateInitSource.java`，在入口里 `env.addSource(...).setParallelism(1)`（`DwdVppProgramParticipationRateJob.java:89-92`）。
- 继承 `RichSourceFunction<String>`（老的 SourceFunction API，已 deprecated，所以有 `@SuppressWarnings("deprecation")`，`DwdVppProgramParticipationRateJob.java:88`）。
- 逻辑（`ParticipationRateInitSource.java:39-75`）：
  1. 用 JDBC 连 StarRocks，执行 `SELECT id FROM ods_hes_rds_iot_gateway_si WHERE active_status = 1 AND UPPER(id) NOT LIKE '%TEST%'`；
  2. 每个网关构造一条伪造的消息 `{"op":"u","data":{"id":<gatewayId>}}`，格式与 gateway topic 一致，`ctx.collect` 发下游；
  3. 扫完 `run()` 返回，Source 结束（有界）。
- 为什么需要：Kafka 只能带来「发生过变化」的设备；CDC 是 latest 模式也没有历史。如果一台设备很久没变化，它在新表里永远不会出现。InitSource 保证作业首次启动后，所有激活设备都被算一遍。
- 为什么并行度 1：并行度 >1 时每个子任务都会把全表扫一遍，导致重复（注释 `ParticipationRateInitSource.java:22`）。
- 推断：Flink 1.20 默认开启「任务结束后继续做 checkpoint」（FLIP-147）。InitSource 结束后作业可以正常 checkpoint；如果从包含「已完成」标记的 checkpoint 恢复，这个 Source 不会再跑一次；如果用 `fresh` 全新启动，就会再全量扫一次。

---

## 4. 算子逐个讲解（按数据流顺序）

> 先说结论：本作业**没有 keyBy、没有 Keyed State、没有 BroadcastState、没有定时器**。它是「多路触发 + 无状态的 per-record 维表关联」模式，所有「状态」都在外部 StarRocks 里，算子里只有一个非持久化的本地 LRU 缓存。面试时要讲清楚这一点，不要硬套 KeyedProcessFunction。

### 4.1 Source 算子（Kafka × 2、MySQL CDC、InitSource）

- 代码位置：`DwdVppProgramParticipationRateJob.java:58-92`
- API：`env.fromSource(Source, WatermarkStrategy, name)`（FLIP-27 新 Source API），`env.addSource(SourceFunction)`（老 API）。
- 知识点：
  - **FLIP-27 Source**（KafkaSource、MySqlSource）：拆成 `SplitEnumerator`（JobManager 上，负责分配分片，比如 Kafka 的 partition、CDC 的 snapshot chunk/binlog split）和 `SourceReader`（TaskManager 上读数据）。位点作为分片状态存在 checkpoint 里，因此能精确恢复。
  - **SourceFunction**（老 API）：只有一个 `run(ctx)` 循环和 `cancel()`。要支持恢复得自己实现 `CheckpointedFunction`。本作业的 InitSource 没实现，也不需要——它是一次性的。
  - `noWatermarks()`：不产生水位线，所有处理都是处理时间语义。
- 本作业：见第 3 节。
- 为什么：Kafka 和 CDC 用新 API 自带位点容错；InitSource 只是一次性的 JDBC 扫描，用 SourceFunction 写起来最简单。

### 4.2 Dim-CDC-Trigger（`flatMap` + `RichFlatMapFunction`）

- 代码位置：`DwdVppProgramParticipationRateJob.java:82-84`；实现 `dwd/func/ParticipationRateDimCdcTriggerFunction.java:25-171`
- API：`DataStream.flatMap(RichFlatMapFunction)`
- 知识点：
  - `flatMap` 是一进 0~N 出：可以过滤（输出 0 条），也可以一条拆成多条。
  - `Rich*Function` 多了生命周期方法 `open()/close()` 和 `getRuntimeContext()`；`open()` 在每个并行子任务启动时执行一次，适合建连接。
  - 无状态算子，并行度跟随默认值（启动脚本 `-Dparallelism.default=2`）。
- 本作业具体做的事：
  1. `open()` 里建一个 StarRocks JDBC 连接（`:54-58`）。
  2. 丢弃 `op=r`（快照读）（`:67`）。
  3. 按 `source.table` 分三种表处理（`:76-108`）。对 `op=u`，用 `hasRelevantFieldChanged` 比较 before/after 的「相关字段」（`:124-133`），**都没变就直接丢掉**，避免无意义的重算：
     - `iot_gateway` 相关字段：country, country_id, province, province_id, post_code, active_status, active_time, local_active_time, sys_hd_version（`:36-39`）→ 输出 before/after 里的 `id`。
     - `program_device_unify` 相关字段：gateway_id, program_unify_id, to_c_program_name, program_attending_status, enroll_approved_time（`:41-44`）→ 输出 before/after 的 `gateway_id`（before/after 都收，是为了 gateway_id 本身被改时，新旧两台设备都重算）。
     - `program_unify` 相关字段：partner_id, partner_name, program_id, program_name, partner_program_id, to_c_program_name, state, utility, condition_type, postcode_program_id, postcode_partner_id, country_id（`:30-34`）→ 用 `SELECT gateway_id FROM ods_hes_rds_program_device_unify_si WHERE program_unify_id = ?` 反查所有关联网关（`:138-154`），**一条项目变更扇出成 N 条网关触发消息**。
  4. 每个网关输出 `{"op":"u","data":{"gateway_id":...}}`（`:111-118`）。注意 op 统一写成 `u`，所以就算源表是 delete，也会变成「重算」，而不是「删除」。
  5. JDBC 出错时 `reconnect()`（`:156-165`），只打日志，不抛异常。
- 为什么这样设计：
  - 把「维表变更」统一转换成「按网关重算」的事件，和 Kafka 消息走同一个处理函数，下游只需要一套逻辑。
  - 字段级过滤减少无效重算（比如只更新了 `update_time` 的情况）。
- 推断的局限：`program_unify` 反查只按 `program_device_unify.program_unify_id`，也就是只能找到「已报名」该项目的设备；对于「只是有资格（按邮编/州匹配到）但没报名」的设备，项目定义变化（例如 state 列表新增了一个州）**不会触发**它们重算，要等这台设备自身有变化或作业 fresh 重启时才会更新。

### 4.3 union

- 代码位置：`DwdVppProgramParticipationRateJob.java:95-98`
- API：`DataStream.union(DataStream...)`
- 知识点：
  - `union` 把多条**同类型**的流合并成一条，不做任何对齐/关联，只是逻辑上把多个上游接到同一个下游。
  - 和 `connect` 的区别：`connect` 允许两条流类型不同，下游用 `CoProcessFunction`/`CoFlatMapFunction` 分别处理两个输入，并可共享状态；`union` 要求类型相同、可以多于两条、下游不区分来源。
  - 上下游并行度不同时（InitSource 是 1，下游是 2）默认用 rebalance 轮询分发（推断：Flink 默认分区规则）。
- 本作业：四路都是 `String` 且都统一成 `{"op","data"}` JSON，所以可以直接 union。
- 为什么：四路数据在下游的处理逻辑完全一样（都是「拿到 gateway_id → 重算」），不需要区分来源，`union` 最简单。

### 4.4 DWD-Join-ParticipationRate（`process` + `ProcessFunction`）

- 代码位置：`DwdVppProgramParticipationRateJob.java:102-104`；实现 `dwd/func/ParticipationRateJoinFunction.java:28-584`
- API：`DataStream.process(ProcessFunction)`（非 keyed）
- 知识点：
  - `ProcessFunction` 是最底层的处理函数，`processElement(value, ctx, out)` 每条数据调一次，可以输出任意条。
  - **非 keyed 的 ProcessFunction 不能用 Keyed State（ValueState/MapState），也不能注册定时器**（定时器只在 KeyedProcessFunction 上可用）。能用的只有 Operator State（需要实现 CheckpointedFunction）。本作业没用任何 Flink 状态。
  - 在算子里用同步 JDBC 查外部库，这是「旁路维表关联（lookup join）」的最朴素写法。另一种是 `AsyncDataStream` + `AsyncFunction`（异步 I/O），本作业没用。
- 本作业具体做的事（`processElement`，`:63-109`）：
  1. 解析 JSON，空数据直接返回（`:64-71`）。
  2. **`op=d` 直接忽略**（`:73-81`）。注释原因：结果表一行对应源表多行组合，源表的一条删除无法直接映射成结果表的删除，选择交给业务逻辑/定时任务清理。
  3. 取 gateway_id：先 `data.gateway_id`（报名表消息、CDC 触发消息），没有再取 `data.id`（网关表消息、InitSource 消息）（`:84-88`）。
  4. `lookupGateway`（`:307-347`）：查 `ods_hes_rds_iot_gateway_si WHERE id=? AND active_status=1 AND UPPER(id) NOT LIKE '%TEST%'`，同时在 SQL 里算出标准化邮编 `std_postcode`。查不到（不存在/未激活/TEST 设备）就结束，不输出任何东西。
  5. `lookupDeviceUnify`（`:349-376`）：查该网关在 `ods_hes_rds_program_device_unify_si` 的所有报名记录。
  6. `lookupWorldProvince`（`:507-531`）：按 `(country_id, province_id)` 查 `province_en`、`province_code`；`province = COALESCE(province_en, gate.province)`（`:100-102`）。
  7. 分支 1（postcode）和分支 2（state）分别输出若干行（`:105,108`），详细规则见第 5 节。
  8. `emit` 输出 `{"op":<原op>,"data":<row>}`（`:291-296`）。
- 「状态」：
  - **没有 Flink 状态**。只有 6 个 transient 的本地 `LruCache`（`:38-43`, `:53-58`）：容量 10000（world_provinces 为 1000），TTL 5 分钟。
  - `LruCache` 基于 `LinkedHashMap(accessOrder=true)` + `removeEldestEntry` 实现 LRU；TTL 是读的时候惰性判断过期（`common/utils/LruCache.java:33-52`）。非线程安全，单个子任务内单线程使用正好。
  - 缓存不进 checkpoint，重启后重新从库里查。
  - 一个小细节：`lookupProgramUnifyByState` 返回的是缓存里的 List 对象，分支 2 里会往列表里 `add(null)`，所以先 `new ArrayList<>(...)` 复制一份再改（`:215-216`），避免把缓存弄脏。旧版本（vpp_program_device 目录下的 `DwdParticipationRateJoinFunction`）没有这层复制。
- 为什么这样设计：
  - 结果是「一台设备的完整关联结果」，最简单可靠的做法就是「每次有变化就把这台设备重新从源表 join 一遍」，和离线 SQL（`script/historical-data-scripts/dwd_vpp_program_participation_rate_hi.py` 里的 INSERT ... SELECT）逻辑一一对应，方便核对。
  - 维表全在 StarRocks ODS 层（由 ODS 作业同步），直接 JDBC 点查，不用在 Flink 里存几张大维表的状态。
  - 加 5 分钟 LRU 缓存，减少 InitSource 全量扫描和高频消息时对 StarRocks 的查询压力。
- 推断的代价：
  - 同步 JDBC 会阻塞，吞吐受 StarRocks 查询延迟限制；InitSource 全量灌入时会形成背压。
  - 没有 keyBy，同一 gateway 的消息可能被两个子任务处理，各自缓存的新旧程度不同，两个结果到 Sink 的先后顺序不能保证，有极小概率出现旧结果覆盖新结果。

### 4.5 ToStreamLoad（`map`）

- 代码位置：`DwdVppProgramParticipationRateJob.java:120-132`
- API：`DataStream.map(MapFunction)`，一进一出。
- 本作业：把 `{"op","data"}` 拆开，只保留 `data`，再加 `__op` 字段：`op=d → 1`（删除），其它 → `0`（upsert）。
- 说明：因为 Join 函数已经把 `op=d` 过滤掉了，到这里的 `__op` 实际**永远是 0**（推断，由 `ParticipationRateJoinFunction.java:73-81` 推出）。保留这个转换是沿用了公共的「upsert + delete」写法。

### 4.6 StarRocks Sink

- 代码位置：`DwdVppProgramParticipationRateJob.java:133-134` → `FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName)`（`common/utils/FlinkStarRocksConnectorUtils.java:106-130`）。详见第 6 节。

---

## 5. 关键业务逻辑

### 5.1 网关基础信息与过滤条件

`lookupGateway`（`ParticipationRateJoinFunction.java:307-347`）：
- 只要 `active_status = 1` 的网关；gateway_id 含 `TEST`（不区分大小写）的直接过滤（Java 层 `:310` 和 SQL 层 `:322` 双重过滤）。
- 邮编标准化 `std_postcode`（`:316-321`）：
  - 含非数字字符或为空 → NULL（不参与邮编匹配）
  - 长度 > 5 → 取前 5 位（如 ZIP+4）
  - 长度 < 5 → 左补 0 到 5 位
  - 否则原样

### 5.2 分支 1：按邮编匹配（condition_type = 1）

代码 `emitPostcodeBranch`（`ParticipationRateJoinFunction.java:114-203`），对应离线 SQL 分支 1：

1. `b` = `ods_hes_rds_program_postcode_si WHERE postcode = std_postcode AND program_id IS NOT NULL`（`:378-402`）。**b 为空，整个分支 1 不输出**（对应 SQL `WHERE b.id IS NOT NULL`，`:118`）。
2. 对每个 b，`cPost` = `ods_hes_rds_program_unify_si WHERE postcode_program_id = b.program_id AND postcode_partner_id = b.partner_id AND condition_type = 1 AND country_id = gate.country_id`（`:404-437`）。
   - `country_id` 条件是为修复「美国和澳洲邮编相同」的问题加的（git 提交 `dd03dd4`），防止澳洲设备匹配到美国同号邮编的项目。
3. `un1` = 该网关所有报名记录；没有报名则用一个 null 占位（LEFT JOIN 语义，`:132-133`）。
4. 对每个 un1，`c1Post` = `ods_hes_rds_program_unify_si WHERE id = un1.program_unify_id`（不限 condition_type，`:439-471`）。
5. 做 **b × un1 的笛卡尔积**（`:146-202`），跳过「既没报名、也没匹配到项目」的组合（`:156`，对应 SQL `un.gateway_id IS NOT NULL OR c.id IS NOT NULL`）。
6. 字段规则（主要）：
   - `program_unify_id = COALESCE(c1Post.id, cPost.id, "0")`
   - `program_attending_status = un1 ? un1.program_attending_status : "-1"`
   - `is_or_not = un1 存在 ? 1 : 0`
   - `program_id = b.program_id`，`state_code = b.state`
   - 项目类字段（partner_name/program_name/state/utility/partner_id/partner_program_id）均 `COALESCE(c1Post.x, cPost.x)`；`to_c_program_name = COALESCE(un1.x, cPost.x)`
   - 设备类字段取自 gate：country/country_id/province_id/zip_code(=post_code)/active_time/local_active_time/sys_hd_version；`province` 取 5.1 后的 `COALESCE(province_en, gate.province)`

### 5.3 分支 2：按州匹配（condition_type = 2）

代码 `emitStateBranch`（`ParticipationRateJoinFunction.java:208-289`），对应离线 SQL 分支 2：

1. `d`（world_provinces）只有 `gate.country_id = 2` 时才参与分支 2（`:108`），`provinceCode = d.province_code`（`:210`）。
2. `cState` = `ods_hes_rds_program_unify_si WHERE condition_type = 2 AND LOCATE('"<province_code>"', state) > 0 AND country_id = gate.country_id`（`:533-567`）。`state` 字段推断是 JSON 数组字符串（如 `["CA","TX"]`），加双引号是为了精确匹配州码，避免 `"A"` 匹配到 `"CA"`。没有匹配时放一个 null 占位（`:218`）。
3. 对每个 cState，在该网关的报名记录里找 `program_unify_id == cState.id` 的那条作为 `un2`（取第一条，`:225-230`）。
4. `c1State` = `ods_hes_rds_program_unify_si WHERE id = un2.program_unify_id AND condition_type = 2`（`:473-505`）。
5. 跳过「un2 和 cState 都不存在」的组合（`:241`）。由于 un2 只在 cState 非空时才可能找到，实际效果是：**分支 2 只输出匹配到州项目的行**，没报名则 `is_or_not=0, status=-1`。
6. 字段规则与分支 1 类似，差别：`program_id = COALESCE(c1State.program_id, cState.program_id)`，`state_code = province_code`（`:270-273`）。

### 5.4 与分支 1 的差别（面试可讲）

| | 分支 1（postcode） | 分支 2（state） |
|---|---|---|
| 资格来源 | 设备邮编 → program_postcode → program_unify(condition_type=1) | 设备所在州 → program_unify(condition_type=2, state 包含州码) |
| 报名关联 | 网关所有报名 × 所有邮编项目（笛卡尔积） | 只关联「报名项目 = 该州项目」的那条报名 |
| 国家限制 | 项目 country_id = 设备 country_id | 只对 country_id=2 的设备做；项目 country_id = 设备 country_id |
| state_code | b.state | d.province_code |

### 5.5 维度 CDC 变更如何触发重算

见 4.2：三张业务表的变更 → 过滤无关字段 → 得到受影响的 gateway_id 集合 → 伪造 `op=u` 消息进 union → Join 函数按网关重算。`program_unify` 变更通过 `program_device_unify` 反查扇出（`ParticipationRateDimCdcTriggerFunction.java:96-107,138-154`）。

### 5.6 初始化 Source 如何补齐历史

见 3.4：启动时扫出所有激活且非 TEST 的网关，每个发一条 `{"op":"u","data":{"id":...}}`，下游当成网关变更处理，全量重算一遍（`ParticipationRateInitSource.java:43-65`）。扫描出错只记日志不抛异常（`:66-68`），所以扫描失败时作业继续跑，但历史可能补不全。

### 5.7 删除不处理

- 源表 delete 一律忽略（`ParticipationRateJoinFunction.java:73-81`）；CDC 触发消息永远是 `u`；网关失效（active_status≠1）时 `lookupGateway` 返回 null，直接不输出（`:92`）。
- 结论：**作业只会新增/覆盖行，不会删除行**。代码注释说脏数据交由「业务逻辑或定时任务」清理，但本仓库里没有找到对应的清理任务（见文末疑点）。

---

## 6. Sink

代码：`DwdVppProgramParticipationRateJob.java:120-134`、`common/utils/FlinkStarRocksConnectorUtils.java:106-130`

- **写入方式**：StarRocks 官方 Flink Connector（`StarRocksSink.sink(options)`，返回 `SinkFunction`），底层是 **Stream Load**（HTTP 批量导入），`load-url` 是 FE 的 8030 端口（conf `starrocks.fe.nodes`）。
- **格式**：`sink.properties.format=json`，`strip_outer_array=true`（一批数据以 JSON 数组发送）。
- **攒批刷写**：`sink.buffer-flush.interval-ms=15000`、`max-rows=64000`、`max-bytes=94371840`（约 90MB），三者任一满足就 flush（`:117-119`）。
- **表模型**：主键模型（PRIMARY KEY），主键 `(gateway_id, program_unify_id, condition_type, program_attending_status)`，开启持久化主键索引（`sql/dwd/...sql:32,37`）。
- **upsert / delete**：靠 StarRocks 的隐藏列 `__op`：0 = upsert，1 = delete（`DwdVppProgramParticipationRateJob.java:128-129`）。本作业实际只会产生 0。
- **partial update**：调用时**没有传 columns**，所以**没有开启** partial_update，是整行覆盖写（`FlinkStarRocksConnectorUtils.java:121-127`）。
- **语义**：这个重载没有设置 `sink.semantic`，使用连接器默认值（推断：1.2.x 默认 at-least-once，checkpoint 时会把缓冲区 flush 掉）。主键模型 upsert 天然幂等，重复写同一行结果不变，所以 at-least-once + 幂等写 ≈ 结果上的 exactly-once。

---

## 7. 容错与运行配置

| 项 | 值 | 来源 |
|---|---|---|
| 状态后端 | RocksDB（`state.backend=rocksdb`） | `common/base/BaseFlinkApp.java:24` |
| 增量 checkpoint | 开启 | `BaseFlinkApp.java:25` |
| checkpoint 存储 | filesystem，目录 `s3://.../flink-checkpoints/rt_ods_dwd_vpp_program_participation_rate_si` | `BaseFlinkApp.java:27-28`，conf `:40` |
| checkpoint 间隔 | `flink.checkpoint.interval` 分钟，conf 未配，默认 **3 分钟** | `BaseFlinkApp.java:30`，`common/config/EnvConfig.java:230` |
| checkpoint 模式 | conf 未配，默认 **EXACTLY_ONCE** | `BaseFlinkApp.java:31-32`，`EnvConfig.java:231` |
| checkpoint 超时 | 默认 180000ms（3 分钟） | `BaseFlinkApp.java:33-34`，`EnvConfig.java:329-332` |
| 最小间隔 | 30 秒 | `BaseFlinkApp.java:35` |
| 最大并发 checkpoint | 1 | `BaseFlinkApp.java:36` |
| 可容忍 checkpoint 失败次数 | 默认 0（一次失败即触发作业失败重启） | `BaseFlinkApp.java:37-38`，`EnvConfig.java:334-337` |
| 外部化 checkpoint | `RETAIN_ON_CANCELLATION`，cancel 后保留 | `BaseFlinkApp.java:40` |
| 保留 checkpoint 数 | 3 | 启动脚本 `-Dexecution.checkpointing.num-retained=3` |
| 重启策略 | fixedDelayRestart：最多 6 次，间隔 30 秒 | `BaseFlinkApp.java:44` |
| 部署模式 | `flink run-application -t yarn-application` | 启动脚本 `:42` |
| 资源 | JM 1024m，TM 2048m，每 TM 2 slot | 启动脚本 `:43-45` |
| 默认并行度 | 2；InitSource 单独设为 1 | 启动脚本 `:46`；`DwdVppProgramParticipationRateJob.java:91` |
| 恢复方式 | 脚本参数 `fresh/restore/auto`，调用公共脚本找最新 checkpoint，拼到 `-s` 类参数里启动 | 启动脚本 `:9-36`；监控脚本用 `restore` 拉起（`script/flink_monitor.py:37`） |
| uid | **全作业未设置任何 `uid()`** | 在 `vpp_program_participation_rate` 目录下 grep 无结果 |

**本作业真正放进 checkpoint 的状态**：只有 Kafka Source 的 partition offset 和 MySQL CDC Source 的 binlog 位点（以及 Sink 的缓冲 flush 动作）。Join/Trigger 算子没有状态。RocksDB + 增量 checkpoint 对本作业来说是公共基类的统一配置，状态量很小，作用有限。

**uid 的影响（推断）**：不设 uid 时，Flink 按拓扑结构自动生成算子 ID。只要改动了拓扑（比如加一个算子、改链路），自动 ID 就可能变，从旧 checkpoint 恢复时 Source 的位点状态对不上，需要 `--allowNonRestoredState` 或重新消费。

---

## 8. Flink 知识点汇总表

| 知识点 | 解释 | 在本作业中的体现 |
|---|---|---|
| FLIP-27 Source（`fromSource`） | Enumerator + Reader 架构，分片位点作为状态进 checkpoint | KafkaSource × 2、MySqlSource（`DwdVppProgramParticipationRateJob.java:58-79`） |
| SourceFunction（老 API） | `run/cancel` 循环，自己控制何时结束；已 deprecated | `ParticipationRateInitSource` 一次性 JDBC 扫描，有界（`ParticipationRateInitSource.java:27-80`） |
| Kafka 起始位点 | `committedOffsets(EARLIEST)`：有提交位点就续读，否则最早；恢复时以 checkpoint 为准 | `FlinkKafkaConnectorUtils.java:258-260` |
| offset 提交与 checkpoint | 关掉 auto commit，checkpoint 完成后由 connector 提交 offset | `enable.auto.commit=false`（`FlinkKafkaConnectorUtils.java:282`） |
| Flink CDC 启动模式 | initial（快照+增量）/ latest（只增量）等 | latest，只做触发器（`FlinkMysqlCdcConnectorUtils.java:38-40`） |
| Debezium 事件格式 | `op` = c/u/d/r，`before/after/source` | Trigger 函数按 `source.table` 分流、比较 before/after（`ParticipationRateDimCdcTriggerFunction.java:65-108`） |
| Watermark | 事件时间进度标记；不需要事件时间时用 `noWatermarks()` | 四路 Source 均 `noWatermarks()` |
| flatMap / RichFunction | 一进多出；`open/close` 生命周期适合建连接 | Trigger 函数过滤 + 扇出（`ParticipationRateDimCdcTriggerFunction.java:61-119`） |
| union vs connect | union：同类型多流合并；connect：两流可异构、共享状态 | 4 路 String 流 union（`DwdVppProgramParticipationRateJob.java:95-98`） |
| ProcessFunction（非 keyed） | 最底层处理函数；非 keyed 时不能用 Keyed State 和 Timer | Join 函数（`ParticipationRateJoinFunction.java:28`） |
| 维表关联（lookup join） | 处理每条数据时去外部存储点查维度 | JDBC 点查 StarRocks 5 张 ODS 表（`ParticipationRateJoinFunction.java:307-567`） |
| 本地缓存 | 算子内缓存热点维度，降低外部查询压力，代价是数据有延迟 | 6 个 LRU+TTL(5min) 缓存（`ParticipationRateJoinFunction.java:35-58`，`LruCache.java`） |
| 并行度与分区 | 上下游并行度不同时默认 rebalance | InitSource p=1 → Join p=2（推断默认 rebalance） |
| Checkpoint / 一致性模式 | 周期性分布式快照；EXACTLY_ONCE 需 barrier 对齐 | 3 分钟、EXACTLY_ONCE（`BaseFlinkApp.java:30-32`） |
| RocksDB 状态后端 + 增量 checkpoint | 状态存本地 RocksDB，checkpoint 只传变化的 SST 文件 | `BaseFlinkApp.java:24-25` |
| 外部化 checkpoint | 作业取消后保留 checkpoint，可用于恢复 | `RETAIN_ON_CANCELLATION`（`BaseFlinkApp.java:40`） |
| 重启策略 | 失败后自动重启的规则 | fixedDelay 6 次 / 30 秒（`BaseFlinkApp.java:44`） |
| 任务结束后的 checkpoint（FLIP-147） | 有界 Source 结束后作业仍可继续 checkpoint | InitSource 跑完即结束（推断依赖 Flink 1.20 默认行为） |
| 算子 uid | 稳定的算子标识，决定状态与算子的映射 | 本作业未设置 |
| StarRocks Stream Load + `__op` | HTTP 批量导入；主键表用 `__op` 区分 upsert/delete | `DwdVppProgramParticipationRateJob.java:120-134`，`FlinkStarRocksConnectorUtils.java:106-130` |
| 幂等写 | 主键 upsert，重复写结果一致，at-least-once 也能保证结果正确 | 主键模型 + 整行覆盖 |

---

## 9. 面试可能的追问与回答

**Q1：这个作业为什么不用 keyBy + 状态，而是每条消息去 StarRocks 查？**
A：结果是「一台设备与多张维表关联后的宽表」，涉及网关、报名、邮编项目映射、项目定义、省份 5 张表，其中项目定义一变就影响很多设备。如果全放到 Flink 状态里，就要用广播状态或多流 join 去维护几张维表的全量状态，逻辑复杂，而且要和离线 SQL 保持一致很难。ODS 作业已经把这些表实时同步到 StarRocks 了，所以选择「把变化转成按网关的重算事件，在算子里按网关点查重算」，逻辑和离线 SQL `dwd_vpp_program_participation_rate_hi.py` 一一对应（`ParticipationRateJoinFunction.java:63-109`）。代价是吞吐依赖 StarRocks 点查速度，并且同步查询会阻塞；我们用 5 分钟 LRU 缓存缓解（`:35-58`）。

**Q2：为什么有 Kafka 还要 MySQL CDC？又为什么要 InitSource？**
A：三路解决三个不同问题。Kafka 两路覆盖网关表和报名表的日常变化；CDC 主要是为了 `program_unify`（项目定义）变化，这类变化会通过 `program_device_unify` 反查出所有已报名的网关，再逐个触发重算（`ParticipationRateDimCdcTriggerFunction.java:96-107,138-154`）；CDC 用 latest 且丢弃 `op=r`，不负责历史。InitSource 负责首次启动时把所有激活设备都算一遍，否则长期没变化的设备永远不会进表（`ParticipationRateInitSource.java:43-65`）。

**Q3：维表变更怎么避免无效重算？**
A：CDC 的 update 事件里有 before 和 after，Trigger 函数对每张表维护一个「影响结果的字段集合」，只有这些字段有变化才发触发消息（`ParticipationRateDimCdcTriggerFunction.java:30-44,124-133`）。比如只改了更新时间，就直接丢掉。

**Q4：源表删除了一条记录，结果表会怎样？**
A：不会删除。Join 函数里 `op=d` 直接 return（`ParticipationRateJoinFunction.java:73-81`），CDC 触发消息统一是 `u`。原因是结果表主键是 `(gateway_id, program_unify_id, condition_type, program_attending_status)`，一条源记录对应结果表多行，删除无法一对一映射。代价是会留下历史脏行：比如报名状态从 1 变成 2，因为状态在主键里，会新增一行而旧行还在；设备从可参加变成已报名，`status=-1` 的那一行也还在。查询端统计时用 `COUNT(DISTINCT gateway_id)` 加 `status=2` 的条件部分规避（`fewshot_vpp_40_cn.md:9`），彻底解决要靠定时清理或改成「先删该网关所有行再写」的方式。（这是需要主动说明的设计取舍。）

**Q5：作业的一致性语义是什么？**
A：Checkpoint 模式 EXACTLY_ONCE、3 分钟一次（`BaseFlinkApp.java:30-32`，`EnvConfig.java:230-231`）。Source 的 Kafka offset 和 CDC binlog 位点都在 checkpoint 里，失败后从位点回放。Sink 是 StarRocks Stream Load 写主键表，没有显式配置 exactly-once，按连接器默认（推断 at-least-once）。由于主键 upsert 是幂等的，且每次输出的是基于当前维表的完整结果，重放只会重复写同样的行，最终结果是正确的。中间算子没有状态，不存在状态不一致问题。

**Q6：邮编匹配做了哪些处理？之前出过什么问题？**
A：在查询网关时用 SQL 把邮编标准化为 5 位纯数字：含非数字置空、超长截前 5 位、不足左补 0（`ParticipationRateJoinFunction.java:316-321`）。之前的问题是美国和澳洲存在相同数字的邮编，匹配项目时只按邮编匹配，导致澳洲设备匹配到美国项目；修复是在查 `program_unify` 时加 `country_id = gate.country_id`，缓存 key 也带上 country_id（`:404-416`，git 提交 `dd03dd4`）。州分支同样加了国家限制（`:542`）。

**Q7：本地缓存会带来什么问题？**
A：缓存 TTL 5 分钟，不进 checkpoint，每个并行子任务各一份（`ParticipationRateJoinFunction.java:35-58`）。问题是：CDC 触发重算时，如果该网关的维度数据还在缓存里没过期，会用旧数据重算，而这次触发不会再来第二次，结果可能要等下一次变化才被纠正（推断）。另外，ODS 作业写 Kafka 和写 StarRocks 是两个并行的 Sink（`OdsMysqlCdcJob.java:88-114`），StarRocks 侧还有攒批延迟，所以 Kafka 消息到达时 ODS 表里可能还没有最新数据（推断）。改进思路：触发消息带上来源表信息，命中时主动 `remove` 对应缓存键；或者延迟一段时间再处理。

**Q8：InitSource 为什么并行度设 1？作业重启时会不会重复全量扫描？**
A：InitSource 没有做分片，并行度大于 1 时每个子任务都会扫全表，产生重复（`ParticipationRateInitSource.java:22`，`DwdVppProgramParticipationRateJob.java:91`）。重复扫描本身不会导致结果错误，因为写入是幂等 upsert，只是浪费资源。关于重启：用 `fresh` 全新启动一定会再扫一次；从 checkpoint 恢复时，按 Flink 1.20 默认的「任务结束后继续 checkpoint」机制，已经结束的 Source 不会重跑（推断）。

---

## 附：与 vpp_program_device 目录下同名类的关系

- `vpp_program_device/func/DwdParticipationRateJoinFunction.java` 和 `vpp_program_device/func/ParticipationRateInitSource.java` 是本作业这两个类的**早期版本**，主体逻辑基本相同。
- 在 `vpp_program_device` 包内 grep，`DwdVppProgramDeviceJob.java` **没有引用**这两个类，目前看是没被使用的遗留代码（推断）。
- 和本作业版本对比（diff 结果）：
  1. 旧版 `lookupProgramUnifyByPostcode` 没有 `country_id` 条件（即美澳邮编冲突修复之前）；
  2. 旧版 `province` 直接取 `gate.province`，新版取 `COALESCE(world_provinces.province_en, gate.province)`（git 提交 `9d7431e`「修正participation表的province取值」）；
  3. 旧版州匹配 `lookupProgramUnifyByState` 没有 country_id 条件；
  4. 旧版分支 2 直接修改缓存返回的 List（会把 null 占位写进缓存），新版先复制。
