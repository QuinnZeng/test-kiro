# dws_vpp_enroll_analysis_si 作业逻辑梳理（DwsVppEnrollAnalysisJob）

> 面向面试准备。所有结论尽量附「文件:行号」；凡是根据代码推断、代码里没直接写的，标注【推断】。
>
> 文件简称（相对仓库根目录）：
>
> | 简称 | 路径 |
> |---|---|
> | Job | `bigdata-realtime-warehouse-dws/src/main/java/com/fwh/bigdata/realtime/warehouse/dws/app/vpp_enroll_analysis/DwsVppEnrollAnalysisJob.java` |
> | Tracker | `.../vpp_enroll_analysis/func/DwsEnrollGroupKeyTracker.java` |
> | Agg | `.../vpp_enroll_analysis/func/DwsEnrollAggProcessFunction.java` |
> | Bootstrap | `.../vpp_enroll_analysis/func/EnrollAnalysisBootstrapSource.java` |
> | Split | `.../vpp_enroll_analysis/func/DwsEnrollHistoryStatusSplitFunction.java` |
> | DimChange | `.../vpp_enroll_analysis/func/DwsEnrollDimChangeHandler.java`（**作业中未使用**，见 5.6） |
> | Base | `bigdata-realtime-warehouse-common/.../common/base/BaseFlinkApp.java` |
> | EnvConfig | `bigdata-realtime-warehouse-common/.../common/config/EnvConfig.java` |
> | Tbl | `bigdata-realtime-warehouse-common/.../common/starrocks/dws/DwsVppEnrollAnalysisViewHiTbl.java` |
> | SrSink | `bigdata-realtime-warehouse-common/.../common/utils/FlinkStarRocksConnectorUtils.java` |
> | KafkaUtil | `bigdata-realtime-warehouse-common/.../common/utils/FlinkKafkaConnectorUtils.java` |
> | Conf | `bigdata-realtime-warehouse-dws/src/main/resources/rt_dws_vpp_enroll_analysis_si_prod.conf` |
> | Script | `script/job-startup-commands/prod/rt_dwd_dws_vpp_enroll_analysis_si.sh` |
> | DDL | `sql/dws/dws_vpp_enroll_analysis_si.sql` |
> | Design | `docs/vpp_program_device_enroll_analysis_design.md` |
>
> 技术栈版本（`pom.xml:26,31,35`）：Flink 1.20.0、flink-connector-kafka 3.3.0-1.20、flink-connector-starrocks 1.2.11_flink-1.20。

---

## 1. 一句话说明

**消费 DWD 层 Kafka topic `dwd_vpp_program_device_detail_si`（每个网关一行的设备注册明细变更流），外加一个启动时把 DWD 结果表整表灌一遍的有界引导源；先按 `gateway_id` 追踪每台设备当前属于哪个分组（分组变了就从旧组扣掉、往新组加上），再按 15 个维度组成的分组 key 维护 `gateway_id / battery_sn / user_id` 的 distinct 集合，实时算出每组的设备数、电池数、用户数，以 upsert/delete 的方式写入 StarRocks 主键表 `dws_vpp_enroll_analysis_si`。**

- 业务含义：VPP（虚拟电厂）项目中，按「项目 / 合作伙伴 / 地区（国家、州、邮编）/ 电力公司 / 硬件版本 / 参与状态（审核中、已接受、已拒绝、重新提交、注销）/ 状态发生日期」统计有多少设备、电池、用户。核心约束是「一个网关任意时刻只属于一个分组」，因此各状态 `SUM(device_num)` 应等于 DWD 明细表行数（Design:206-207, 370-380）。
- 同一个作业里还有第二条**独立**链路：消费 `dwd_vpp_program_device_history_detail_si` → 写 `dws_vpp_enroll_history_analysis_si`（Job:127-158）。本文以主链路为主，history 链路在 4.8 简述。
- 注意命名：代码里的类名叫 `DwsVppEnrollAnalysisViewHiTbl`、注释写 `dws_vpp_enroll_analysis_view_hi`（Job:28），但注解里真实表名是 `dws_vpp_enroll_analysis_si`（Tbl:16-19，`@StarRocksTable(name = "dws_vpp_enroll_analysis_si", model = PRIMARY_KEY)`），sink 用的是注解值（Job:46）。
- 本作业**没有 MySQL CDC 源**，也没有广播流、没有定时器。

---

## 2. 整体数据流图

```text
                         ┌──────────────────────────────────────────────┐
                         │ 上游：DwdVppProgramDeviceJob                  │
                         │ Kafka sink key = gateway_id（Design:290 D6）  │
                         └───────────────────────┬──────────────────────┘
                                                 │
   ===================== 主链路 =================│=================================================
                                                 ▼
 ┌────────────────────────────────────┐   ┌───────────────────────────────────────────┐
 │ Bootstrap-Source  (并行度 1, 有界)   │   │ Kafka-dwd_vpp_program_device_detail_si    │
 │ uid=enroll-bootstrap-source         │   │ KafkaSource, noWatermarks                 │
 │ 分页 SELECT StarRocks DWD 表         │   │ group=dws_vpp_enroll_analysis_group_0000003│
 │ 输出 {"op":"u","bootstrap":true,..} │   │ 起始: committedOffsets(EARLIEST)           │
 └─────────────────┬──────────────────┘   └──────────────────────┬────────────────────┘
                   └──────────────── union ──────────────────────┘
                                       │
                          keyBy(data.gateway_id)          ← 第一次 shuffle：按设备
                                       ▼
            ┌──────────────────────────────────────────────────────────┐
            │ GroupKey-Tracker   KeyedProcessFunction                  │
            │ ValueState: last-group-key / last-data                   │
            │ - op=d       → 用旧快照还原维度，发 delete，清 state        │
            │ - bootstrap 且已有 state → 丢弃                            │
            │ - groupKey 变 → 先发旧组 delete，再发原消息                 │
            │ - 首次到达    → 发原消息；groupKey 不变 → 不发              │
            └───────────────────────────┬──────────────────────────────┘
                                        │
                          keyBy(buildGroupKey(data))      ← 第二次 shuffle：按 15 维分组
                                        ▼
            ┌──────────────────────────────────────────────────────────┐
            │ DWS-Enroll-Agg   KeyedProcessFunction                    │
            │ MapState<field, HashSet<String>> distinct-state          │
            │ ValueState<Boolean> agg-seeded                           │
            │ open(): 读 StarRocks DWD 表做冷启动播种快照（transient）     │
            │ d → 从集合移除；u/c → 加入集合；每条都重算并输出             │
            │ device_num==0 → 输出 op=d                                 │
            └───────────────────────────┬──────────────────────────────┘
                                        ▼
                 map: data + "__op" (d→1 删除, 其他→0 upsert)
                                        ▼
            ┌──────────────────────────────────────────────────────────┐
            │ StarRocks-dws_vpp_enroll_analysis_si  (SinkFunction)     │
            │ Stream Load / JSON / partial_update=true / columns+__op  │
            │ 15s 或 64000 行 或 90MB 触发 flush                        │
            └──────────────────────────────────────────────────────────┘

   ===================== history 链路（同一作业、相互独立）=========================
   Kafka dwd_vpp_program_device_history_detail_si
      → filter(op != d) → flatMap 按时间字段拆成多状态 → keyBy(groupKey)
      → DWS-Enroll-History-Agg（同一个 Agg 类，不播种）→ map(__op) → StarRocks dws_vpp_enroll_history_analysis_si
```

---

## 3. 输入源

### 3.1 Kafka：`dwd_vpp_program_device_detail_si`（主输入）

| 项 | 内容 | 出处 |
|---|---|---|
| topic | 来自配置 `kafka.topic.dwd_vpp_program_device_detail_si`，默认值同名 | Job:55；EnvConfig:152-153；Conf:21 |
| consumer group | `dws_vpp_enroll_analysis_group_0000003` | Job:79-80 |
| API | 新版 Source API：`KafkaSource` + `env.fromSource(...)` | Job:79-82 |
| 水位线 | `WatermarkStrategy.noWatermarks()`，纯处理时间语义，不涉及事件时间窗口 | Job:82 |
| 起始位点 | `OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST)`：有该 group 已提交位点就从位点续读，没有就从最早开始 | KafkaUtil:258-259 |
| 位点提交 | `enable.auto.commit=false`，由 Flink checkpoint 完成时提交 | KafkaUtil:281 |
| 认证 | SASL_SSL + AWS MSK IAM | KafkaUtil:268-272 |
| 反序列化 | 字节直接转 `String`，后续各算子用 fastjson 解析 | KafkaUtil:290-308 |

消息格式（上游 DWD 输出，由代码读取方式推断）：`{"op":"c|u|d", "data":{...宽表字段...}}`。DWD 的删除消息**只带 `gateway_id`**（Tracker:72-75 注释；Design:300 S2）。

**为什么这样选**
- 从 checkpoint 恢复时，KafkaSource 用状态里的分区位点，不看 `committedOffsets`；fresh 启动时才用 group 的已提交位点，接着上次跑，不用从头重放全部历史。
- 上游 DWD 的 Kafka sink 已按 `gateway_id` 作 key（Design:290 D6），同一设备的消息落在同一分区、分区内有序，所以本作业不再需要「按时间版本过滤乱序」的算子（Job:92-95 注释说明删除了 `DwsUpdateTimeVersionFilter`）。
- 不需要事件时间窗口，统计的是「当前快照」，所以 `noWatermarks`。

### 3.2 自定义有界源：`EnrollAnalysisBootstrapSource`（引导源）

| 项 | 内容 | 出处 |
|---|---|---|
| API | `RichSourceFunction<String>`（老版 SourceFunction API，已 deprecated，用 `@SuppressWarnings("deprecation")`），通过 `env.addSource` 接入 | Bootstrap:31-32；Job:87-88 |
| 并行度 / uid | `setParallelism(1)`，`name("Bootstrap-Source").uid("enroll-bootstrap-source")` | Job:89-90 |
| 读什么 | 通过 StarRocks JDBC 查询表名 = `sourceTopic`（即 `dwd_vpp_program_device_detail_si`，topic 名与 DWD 表名相同） | Job:88；Bootstrap:67-70 |
| 怎么读 | `SELECT 24列 FROM 表 ORDER BY gateway_id LIMIT 1000 OFFSET n` 分页，不足 1000 行即结束 | Bootstrap:38-47, 65-96 |
| 输出 | `{"op":"u","bootstrap":true,"data":{整行}}`，跳过 gateway_id 为空的行 | Bootstrap:78-84 |
| 发送 | 在 `synchronized (ctx.getCheckpointLock())` 内 `ctx.collect` | Bootstrap:86-88 |
| 结束 | `run()` 返回 → subtask 进入 FINISHED，是有界源 | Bootstrap:106-107 |
| 失败处理 | catch 所有异常只打 ERROR，不抛出，不拖垮作业 | Bootstrap:100-105 |

**为什么需要它**：聚合 distinct 集合只存在 Flink state。fresh 重启后，StarRocks 里的旧汇总行 Flink 不会主动去改 —— 某分组如果启动后一直没有 CDC 消息，它在 StarRocks 中的行会永远停留在重启前的值。引导源让每个分组都被触达一次，从而重写一遍（Bootstrap:15-19 注释；Design:265-267）。

### 3.3 Kafka：`dwd_vpp_program_device_history_detail_si`（history 链路）

group `dws_vpp_enroll_history_analysis_group_0000003`，其余配置同 3.1（Job:129-132）。

---

## 4. 算子逐个讲解（按数据流顺序）

### 4.1 union：Kafka 流 + 引导流

- **代码位置**：Job:96-97 `kafkaStream.union(bootstrapStream)`
- **API 知识点**：`DataStream.union` 把多条**同类型**的流合成一条，不做任何对齐或排序；不同输入之间的到达顺序不确定。与 `connect` 的区别：`connect` 允许两条流类型不同，并在 `CoProcessFunction` 中分别处理（processElement1/2），可共享状态；`union` 只是简单合流。
- **本作业做什么**：引导消息格式与 Kafka 消息同构（都是 `{"op":..,"data":..}`），所以直接 union，下游统一处理；唯一区别是多一个 `bootstrap:true` 标记。
- **为什么**：两类消息逻辑一样，用 union 最简单；顺序不确定的问题交给下游 Tracker 用「bootstrap 只补空缺」规则解决（见 4.3）。

### 4.2 keyBy(gateway_id)

- **代码位置**：Job:98-106
- **API 知识点**：`keyBy` 按 KeySelector 的返回值做哈希分区（实际是 key → key group → subtask），保证同一 key 的数据进入同一个并行实例，并且 keyed state 按 key 隔离。keyBy 会产生网络 shuffle。
- **本作业做什么**：解析 JSON，取 `data.gateway_id` 作为 key；取不到返回 `""`。
- **为什么**：Tracker 要记住「每台设备上一次在哪个分组」，必须以设备为粒度存状态。

### 4.3 GroupKey-Tracker：`DwsEnrollGroupKeyTracker`

- **代码位置**：Job:107-108；类 Tracker:33-183
- **API**：`KeyedProcessFunction<String, String, String>`（key 类型 String = gateway_id）
- **API 知识点**：`KeyedProcessFunction` 是 DataStream 最底层的处理函数之一，只能用在 keyBy 之后。`processElement` 每条数据调用一次，可读写当前 key 的 keyed state、通过 `ctx.getCurrentKey()` 拿 key、注册定时器（本作业未用定时器）、通过 Collector 输出 0~N 条。状态在 `open()` 中通过 `getRuntimeContext().getState(descriptor)` 获取句柄，句柄自动绑定「当前 key」。
- **状态**（Tracker:40-55）：

  | 状态 | 类型 | 内容 | TTL |
  |---|---|---|---|
  | `last-group-key` | `ValueState<String>` | 该设备上次所在分组的 groupKey | 无 |
  | `last-data` | `ValueState<String>` | 该设备上次的精简数据快照 JSON（`buildMinimalData`，只保留 14 个维度字段 + 7 个时间字段 + 3 个 distinct 字段，Tracker:151-182） | 无 |

- **处理逻辑**（Tracker:61-146），按顺序判断：

  | 分支 | 条件 | 行为 | 行号 |
  |---|---|---|---|
  | ① 删除 | `op=d` | 若有 `last-data`：用它还原旧维度（覆盖 gateway_id），输出 `{"op":"d","data":旧维度}`；没有快照打 WARN。然后清空两个 state | Tracker:72-96 |
  | ② 引导丢弃 | `bootstrap=true` 且 `last-group-key != null` | 直接 return，不更新 state | Tracker:100-104 |
  | ③ 分组变了 | 旧 key 非空且 ≠ 新 key | 先输出 delete（数据 = 旧快照 + 当前的 gateway_id/battery_sn/user_id），再输出原消息 | Tracker:112-134 |
  | ④ 首次到达 | 旧 key 为空 | 输出原消息 | Tracker:135-137 |
  | ⑤ 分组没变 | 旧 key = 新 key | **不输出**（防重复计数，日志 debug） | Tracker:138-141 |
  | 收尾 | ③④⑤ | 更新 `last-group-key` 和 `last-data` | Tracker:143-145 |

- **为什么这样设计**
  - **解决「旧分组扣减」的问题**：聚合按 groupKey 分区，一台设备的状态从 1（审核中）变成 2（已接受）后，新消息只会路由到新分组，旧分组根本收不到消息，计数不会减。Tracker 用 state 记住旧分组，主动向旧分组补发一条 delete。
  - **不依赖上游 `before` 字段，也不查库**：完全靠 Flink state（Tracker:30-31 注释）。这也是为什么早期写的 `DwsEnrollDimChangeHandler`（基于 `before` 字段拆分）被替换掉（见 5.6）。
  - **删除消息必须还原维度**：DWD 的 delete 只带 `gateway_id`，原样往下传的话，下游 `buildGroupKey` 算出全空 key，被 Agg 的「空 key 守卫」丢弃，设备永远留在旧分组，`device_num` 只增不减（Tracker:73-75；Design:300 S2）。
  - **分组没变就不往下发**：Agg 用 HashSet 去重，重复加入本身不影响计数，但会多产生一次输出与一次 StarRocks 写入；这里直接拦掉（代码注释说「防止重复计数」）。
  - **状态只存最小字段**：`buildMinimalData` 只保留算 groupKey 和 distinct 所需字段，减少 RocksDB 状态体积（Tracker:148-150）。
  - **引导只补空缺**：引导是启动瞬间的快照，若该设备的实时消息已经先到（state 已有值），说明实时信息更新，引导消息直接丢弃，避免把设备「退回」旧分组（Tracker:98-104；Bootstrap:21-25）。

### 4.4 keyBy(groupKey)

- **代码位置**：Job:109；KeySelector 定义 Job:65-75，调用 `DwsEnrollAggProcessFunction.buildGroupKey(data)`
- **本作业做什么**：key 是 15 段用 `||` 拼成的字符串（构造规则见 5.1）。delete 消息由于 Tracker 已补全了旧维度，会被路由到旧分组。
- **为什么**：distinct 计数需要「同一分组的所有设备进同一个实例」。这里是第二次 shuffle。

### 4.5 DWS-Enroll-Agg：`DwsEnrollAggProcessFunction`

- **代码位置**：Job:110-113（构造时传入 `envConfig` 和 `sourceTopic` 作为播种表）；类 Agg:48-431
- **API**：`KeyedProcessFunction<String, String, String>`（key = groupKey）
- **状态**（Agg:59-62, 86-93）：

  | 状态 | 类型 | 内容 | TTL |
  |---|---|---|---|
  | `distinct-state` | `MapState<String, HashSet<String>>` | map key 是字段名 `gateway_id` / `battery_sn` / `user_id`，value 是该分组内这个字段的去重集合 | 无 |
  | `agg-seeded` | `ValueState<Boolean>` | 该分组是否已用冷启动快照播种过 | 无 |
  | `initGroups`（非 Flink 状态） | `transient Map<groupKey, Map<field, HashSet>>` | `open()` 时从 StarRocks 读出的快照，算子本地内存，不进 checkpoint | — |

- **MapState 知识点**：keyed 的 Map 结构状态，每个 key（这里是分组）下面一张小 map。在 RocksDB 后端下，MapState 每个 entry 是独立的 KV，可以只读写其中一个 entry 而不必反序列化整个 map；但这里 value 是一个 `HashSet`，每次读改写都要整体序列化/反序列化这个集合（【推断】大分组下会有一定 CPU 开销，当前全表约 5000 行，Agg:102 注释，影响不大）。
- **处理逻辑**（Agg:173-279）：
  1. 解析消息，`data` 为空跳过（Agg:176-181）。
  2. **空 key 守卫**：groupKey 去掉 `|` 后为空就跳过（Agg:185-190）。
  3. `seedIfNeeded(groupKey)`：分组首次被触达时用冷启动快照补齐集合（Agg:192，见 5.5）。
  4. `battery_sn` 是 JSON 数组（如 `["SN1","SN2"]`），展开成列表；解析失败当作单值（Agg:199, 314-332）。
  5. `op=d`：把 gateway_id、每个 battery_sn、user_id 从对应集合移除；集合空了就把这个 map entry 删掉（Agg:201-207, 283-294）。
  6. 其他 op：若 `enroll_approved_time` 与 `create_time` **都为空**则跳过（变量名写成了 `enrollCommitTime`，实际读的是 `enroll_approved_time`，Agg:209-215）；否则加入三个集合（Agg:217-221, 296-302）。
  7. 重算：`device_num = |gateway_id 集合|`、`apower_num = |battery_sn 集合|`、`user_num = |user_id 集合|`，`zip_code_num` 和 `sys_hd_version_num` 直接等于 `device_num`（Agg:225-230）。
  8. `device_num == 0` → 输出 `op=d`，否则 `op=u`（Agg:233, 249）。
  9. 把 groupKey 按 `||` 拆回 15 段（`split("\\|\\|", -1)`，`-1` 保留尾部空串），空串转 null，拼出输出行；主键 `id = MD5(groupKey)`（32 位 hex），MD5 失败时退化为 `hashCode`（Agg:236-273, 399-407）。
- **输出**：`{"op":"u|d","data":{id, to_c_program_name, partner, program_name, state, state_code, utility, program_attending_status, country, zip_code, country_id, province, province_id, sys_hd_version, program_id, device_num, apower_num, user_num, zip_code_num, sys_hd_version_num, date}}`。注意 DWD 字段名 `partner_name` 输出为表列 `partner`（Agg:253；Tbl:142-143 注释）。
- **为什么这样设计**
  - **用 distinct 集合而不是计数器 +1/-1**：集合天然幂等。同一设备重复加入、或 at-least-once 重放导致消息重复，集合大小不变；计数器则会多加。代价是状态要存明细 ID。
  - **每条消息都输出该组的「全量最新值」**而不是增量：下游是主键表 upsert，覆盖写，重放也幂等。
  - **device_num 为 0 时删行**：避免 StarRocks 里留一堆全 0 的空分组行。
  - **主键用 MD5(groupKey)**：15 个维度做联合主键太长且有大量 null，MD5 压成定长 32 字符，作为 StarRocks 主键和分桶键（DDL:30-32）。

### 4.6 map：转换为 StarRocks 写入格式

- **代码位置**：Job:115-122
- **API 知识点**：`map` 一进一出的无状态转换。它与上游 Agg 并行度相同、无 keyBy，会被 **operator chaining** 串到 Agg 同一个 task 里，不走网络【推断：Flink 默认 chaining 规则】。
- **做什么**：取出 `data`，加字段 `__op`：`op=d` → `1`（删除），否则 `0`（upsert）。

### 4.7 Sink：StarRocks

见第 6 章。代码位置 Job:123-124。

### 4.8 history 链路（同一作业中的第二条 pipeline）

| 步骤 | 代码 | API | 说明 |
|---|---|---|---|
| Kafka source | Job:129-132 | KafkaSource | topic `dwd_vpp_program_device_history_detail_si` |
| Filter-History-Delete | Job:134-139 | `filter` | 丢弃 `op=d` 的消息 |
| History-Status-Split | Job:140-141；Split:35-79 | `FlatMapFunction`（一进多出） | 按 5 个时间字段是否有值，把一条记录拆成多条，每条把 `program_attending_status` 改成对应状态：`enroll_commit_time→1`、`enroll_approved_time→2`、`rejected_time→3`、`re_submit_time→4`、`un_enroll_completed_time→5`（Split:35-41）；全空则原样透传（Split:71-74） |
| keyBy(groupKey) | Job:142 | keyBy | 同一 KeySelector |
| DWS-Enroll-History-Agg | Job:145-146 | 同一个 Agg 类，无参构造 → **不播种**（Agg:72-74, 108-111） | 理由：拆分后源表行与聚合口径不是一一对应，直接播种会算错（Job:143-144） |
| map + sink | Job:148-157 | 同主链路 | 写 `dws_vpp_enroll_history_analysis_si` |

history 链路**没有 Tracker**、过滤掉了删除，因此集合只增不减，语义是「历史上每个状态在哪天发生过」的累计统计【推断：由代码结构推出】。

---

## 5. 关键业务逻辑

### 5.1 分组 key 与聚合口径

`buildGroupKey`（Agg:344-365）：

```text
to_c_program_name || partner_name || program_name || state || state_code || utility
|| program_attending_status || country || zip_code || country_id || province || province_id
|| sys_hd_version || program_id || date
```

- null 统一转空串（Agg:395-397）。
- **date 取哪个时间字段由状态决定**（`getTimeFieldByStatus`，Agg:376-393）：

  | program_attending_status | 时间字段 |
  |---|---|
  | 1 审核中 | `enroll_commit_time` |
  | 2 已接受 / 空 / 其他 | `enroll_approved_time` |
  | 3 已拒绝 | `rejected_time` |
  | 4 重新提交 | `re_submit_time` |
  | 5 注销 | `un_enroll_completed_time` |

- `extractDate`（Agg:415-430）：纯数字按时间戳处理（> 9_999_999_999 视为毫秒，否则秒），按 **UTC** 格式化为 `yyyy-MM-dd`；字符串直接截前 10 位，不做时区转换。
- 注意：`zone` 虽然出现在类注释（Job:33；Agg:36），但实际 key 里没有，`buildMinimalData` 里也被注释掉（Tracker:168）。实际第 14 段是 `program_id`。
- 指标：`device_num`=distinct gateway_id，`apower_num`=distinct battery_sn（展开数组），`user_num`=distinct user_id，`zip_code_num`/`sys_hd_version_num`=device_num（Agg:225-230）。

### 5.2 分组 key 跟踪：旧分组扣减、新分组累加

举例：网关 G 原来 `status=1, date=2026-11-01`，后来审核通过变成 `status=2, enroll_approved_time=2026-11-05`。

```text
Kafka: {op:u, data:{gateway_id:G, status:2, enroll_approved_time:2026-11-05 ...}}
  ↓ Tracker(key=G)
  state.lastGroupKey = "...||1||...||2026-11-01"   新 key = "...||2||...||2026-11-05"   不同
  输出①: {op:d, data:{旧维度(status=1...), gateway_id:G, battery_sn/user_id=当前值}}
  输出②: 原消息
  更新 state 为新 key / 新快照
  ↓ keyBy(groupKey)
  Agg(key=旧组): 从集合移除 G → device_num-1（为 0 则 op=d 删行）
  Agg(key=新组): 加入 G       → device_num+1
```

- 用**完整 groupKey 比较**而不是逐字段比较，这样时间字段变化导致 date 变化也能识别（DimChange:21-22 的同一思路，Tracker 也直接比 key，Tracker:107-112）。
- 因为两次 keyBy 之间，同一台设备的 delete 和 add 去往不同分组、可能落在不同 subtask，二者之间没有原子性；StarRocks 中短时间内可能出现「旧组已减、新组未加」或反之的中间态，最终一致【推断】。

### 5.3 删除处理

- DWD 删除消息只带 `gateway_id` → Tracker 用 `last-data` 还原维度后下发（Tracker:72-96）。
- 无快照（例如 fresh 启动后该设备还没来过任何消息就被删了）→ 只打 WARN，该设备可能残留在旧分组（Tracker:90-92）。这个场景下引导源一般已经给每台设备建了 state，可以覆盖大部分情况【推断】。

### 5.4 引导（Bootstrap）与实时流的竞态处理

- 引导消息带 `bootstrap:true`；Tracker 中「该设备已有 state」就丢弃（Tracker:100-104）。
- 效果：fresh 启动时 state 空，引导消息作为首条消息进入，相当于给每台设备「登记」当前分组；实时消息先到的设备，引导消息不会覆盖。
- 从 checkpoint 恢复时：state 都在，引导消息几乎全部被丢弃（Design:272）。另外，Flink 1.15+ 默认允许 task 结束后继续 checkpoint，若 checkpoint 时引导源已 FINISHED，恢复后该源可能直接保持完成状态、不再执行【推断：基于 Flink FLIP-147 默认行为，代码未显式配置】。

### 5.5 冷启动播种（Agg 侧）

- `open()` 调用 `loadInitGroups()`：`SELECT 22 列 FROM dwd_vpp_program_device_detail_si`（无分页，注释说全表约 5000 行），按 `buildGroupKey` 归组，预建三个 distinct 集合（Agg:106-138）。
- `seedIfNeeded`（Agg:151-170）：
  - `agg-seeded` 为 true 直接返回；否则先置 true；
  - 从 `initGroups` 中 **remove** 出该组快照，合并进 `distinct-state`（已有的 state 保留，`addAll`）。
  - remove 的目的：释放内存，且防止二次播种 —— 否则组内设备全部删除后再有新设备进来，快照里的旧设备会被「复活」（Agg:146-149）。
- 查询失败（StarRocksQueryUtils 带重试，最终失败返回空 list）→ 空快照启动，退化为旧逻辑，不阻塞作业（Agg:134-136）。
- **为什么播种和引导两者都需要**（Agg:42-46；Design:301-302）：
  - 只有播种：被触达的分组能写对，但没被触达的分组在 StarRocks 中保留旧值；
  - 只有引导：fresh 启动时，Tracker 与 Agg 都是空 state，引导消息逐条进来也能重建，但在引导完成前，若某分组先收到一条实时消息，就会把 `device_num` 写成 1 这样的偏小值；有了播种，第一条消息到来时集合已经是全量【推断：两者叠加后的效果】。
- 每个 Agg subtask 都会读全表并持有完整快照，只消费属于自己的那部分 key，其余分组快照一直留在内存（数据量小，可接受）【推断】。

### 5.6 维度变更处理器 `DwsEnrollDimChangeHandler`（未使用）

- 逻辑：`op=u` 时用消息里的 `before` 与 `data` 分别算 groupKey，不同则拆成「旧组 delete + 原消息」（DimChange:24-84）。
- **在作业中没有被引用**（全仓 grep 只有类本身）。它依赖上游消息带 `before` 字段，已被基于 state 的 Tracker 取代（Tracker:30-31 注释「完全不依赖 DWD 层消息中的 before 字段」）。面试时可以作为「方案演进」讲：从依赖 CDC before 镜像 → 改为自己用 keyed state 记住上一版本。

### 5.7 历史状态拆分 `DwsEnrollHistoryStatusSplitFunction`

见 4.8。核心规则：一条历史记录的 5 个时间字段，有几个非空就拆成几条，每条对应一个状态，便于按「状态 + 该状态发生日期」统计。

---

## 6. Sink

调用：`FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, SINK_TABLE, columns)`（Job:123；SrSink:106-130），用老版 `SinkFunction` + `addSink`。

| 项 | 配置 | 出处 |
|---|---|---|
| 实现 | `com.starrocks.connector.flink.StarRocksSink.sink(options)`，底层是 **Stream Load**（HTTP 批量导入） | SrSink:129；SrSink:135 注释 |
| 表模型 | 主键模型 `PRIMARY KEY(id)`，`DISTRIBUTED BY HASH(id)`，`enable_persistent_index=true`，2 副本 | DDL:30-38；Tbl:18 |
| 格式 | `format=json`、`strip_outer_array=true` | SrSink:115-116 |
| 写入列 | `columns` = Tbl 注解生成的 21 列 + 自动追加 `__op` | Job:61；SrSink:121-124 |
| upsert / delete | `__op=0` upsert，`__op=1` 删除（主键模型特有的隐藏列） | Job:120-121；SrSink:135-138 |
| partial update | 指定了列就开启 `partial_update=true` | SrSink:124-125 |
| flush 触发 | 15000 ms 或 64000 行 或 94371840 字节（90MB） | SrSink:117-119 |
| 语义 | **未设置 `sink.semantic`**（3 参数的重载没有这个分支，对比 SrSink:161-164），使用 connector 默认值 at-least-once【推断：基于 connector 文档默认值】 |
| label | 代码没有配置 `sink.label-prefix`，由 connector 自动生成 Stream Load label【推断】；不依赖 label 做事务幂等 |

**幂等性怎么保证**：不是靠 label/两阶段提交，而是靠**业务层幂等**：Agg 每次输出的是该分组的**全量最新指标**，主键表按 `id` 覆盖；at-least-once 下重放导致的重复写，结果一样。删除同理（删两次结果一样）。

**partial update 的说明**：这里的列列表其实包含了表的全部业务列（DDL 共 21 列，与 Tbl 一致），所以效果上等同于整行 upsert；partial_update 是公共工具在「指定了列」时统一打开的。

---

## 7. 容错与运行配置

### 7.1 Checkpoint 与状态后端（Base:16-44）

| 项 | 值 | 出处 |
|---|---|---|
| 状态后端 | RocksDB，开启**增量 checkpoint** | Base:24-25 |
| checkpoint 存储 | filesystem，目录 `s3://.../flink-checkpoints/rt_dws_vpp_enroll_analysis_si` | Base:27-28；Conf:32 |
| 间隔 | `flink.checkpoint.interval` 分钟，Conf 未配置 → 默认 **3 分钟** | Base:30；EnvConfig:230 |
| 模式 | `flink.checkpoint.mode` 未配置 → 默认 **EXACTLY_ONCE** | Base:31-32；EnvConfig:231 |
| 超时 | 默认 180000 ms（3 分钟） | Base:33-34；EnvConfig:329-332 |
| 最小间隔 | 30 秒 | Base:35 |
| 最大并发 checkpoint | 1 | Base:36 |
| 可容忍失败次数 | 默认 0（一次 checkpoint 失败就触发作业失败/重启） | Base:37-38；EnvConfig:334-337 |
| 外部化保留 | `RETAIN_ON_CANCELLATION`，cancel 后保留，可手工从中恢复 | Base:40 |
| 保留个数 | `execution.checkpointing.num-retained=3` | Script:48 |

说明：checkpoint 模式 EXACTLY_ONCE 只保证 **Flink 内部状态**的精确一次（barrier 对齐）；端到端由于 sink 是 at-least-once，整体是「at-least-once 写入 + 幂等覆盖 = 结果正确」。

### 7.2 重启策略

`RestartStrategies.fixedDelayRestart(6, Time.seconds(30))`：失败后最多重启 6 次，每次间隔 30 秒（Base:44）。

### 7.3 启动方式（Script）

- `START_MODE` = `fresh` / `restore` / `auto`（默认 auto），调用公共脚本 `find_latest_checkpoint.sh` 到 S3 找 `chk-N/_metadata` 编号最大的完整 checkpoint，返回 `-s <路径>` 或 `NO_RESTORE`（Script:9-36；`script/common/find_latest_checkpoint.sh:24-40, 197-214`）。
- 拓扑或 state 结构有变化时必须 `fresh`（Design:329）；fresh 时靠播种 + 引导重建（第 5.4、5.5 节）。
- 部署顺序：先 DWD 作业 fresh、等它校正完，再起本作业，否则引导源会把尚未修正的 DWD 表当基准（Design:331-343）。

### 7.4 资源与并行度（Script:42-55）

| 项 | 值 |
|---|---|
| 部署模式 | `flink run-application -t yarn-application` |
| JobManager 内存 | 1024m |
| TaskManager 内存 | 3072m |
| 每 TM slot 数 | 2 |
| 默认并行度 | 2（引导源单独设为 1） |
| 应用名 | `rt_dwd_dws_vpp_enroll_analysis_si` |
| 配置文件 | `--param_file rt_dws_vpp_enroll_analysis_si_prod.conf` |

【推断】最大并行度 2、slot 共享默认开启，因此通常只需 1 个 TM（2 slot）就能跑起主链路和 history 链路。

### 7.5 uid

- 只有引导源设了 `uid("enroll-bootstrap-source")`（Job:90）。
- Kafka source、Tracker、Agg、sink 都**只设了 `name`，没有 `uid`**（Job:108, 113, 124 等）。没有 uid 时 Flink 根据拓扑结构自动生成算子 ID，拓扑一改，旧 checkpoint 中有状态算子的状态就对不上（需要 `--allowNonRestoredState` 或 fresh 启动）。这是一个可改进点（DWD 作业已在 Design:288 D4 中补了 uid）。

---

## 8. 本作业涉及的 Flink 知识点汇总

| 知识点 | 解释 | 在本作业中的体现 |
|---|---|---|
| KafkaSource（FLIP-27 新 Source） | Split 枚举器 + reader 架构，分区位点存到 checkpoint | Job:79-82；起始位点 committedOffsets(EARLIEST)，KafkaUtil:258-259 |
| offset 提交 | 关闭自动提交，checkpoint 完成时提交到 Kafka，仅用于监控/fresh 续读，恢复以 state 为准 | KafkaUtil:281 |
| SourceFunction / RichSourceFunction | 老版 Source 接口，`run()` 里循环 collect，`cancel()` 置标志位；需要在 checkpoint lock 内发数据 | Bootstrap:32, 60-112 |
| 有界源 + 无界源混跑 | `run()` 返回即 FINISHED；Flink 1.15+ 允许部分 task 结束后继续 checkpoint | Bootstrap:106-107；【推断】默认配置 |
| WatermarkStrategy.noWatermarks | 不产生水位线，只用处理时间 | Job:82, 132 |
| union | 合并同类型流，无顺序保证 | Job:97 |
| keyBy | 按 key 哈希到 key group，再到 subtask；keyed state 按 key 隔离 | Job:98-106（gateway_id）、Job:109/142（groupKey） |
| 两级 keyBy | 先按实体（设备）追踪变更，再按聚合维度汇总 | Tracker → Agg |
| KeyedProcessFunction | 底层处理函数，可访问 keyed state/定时器/当前 key | Tracker:33；Agg:48 |
| ValueState | 每个 key 一个值 | `last-group-key`、`last-data`、`agg-seeded` |
| MapState | 每个 key 一张 map，RocksDB 下 entry 级读写 | `distinct-state`：field → HashSet |
| 状态清理 | 无 TTL，靠业务逻辑主动 clear / remove | Tracker:93-94（删除时 clear）；Agg:288-289（集合空时 remove） |
| open() 生命周期 | 算子初始化时调用一次，适合建状态句柄和加载外部数据 | Agg:86-97 加载冷启动快照 |
| transient 字段 | 不参与函数序列化，在 open 中初始化；不进 checkpoint | Agg:69 `initGroups` |
| FlatMapFunction | 一进 0~N 出 | Split；DimChange（未使用） |
| filter / map | 无状态转换 | Job:115-122, 134-139 |
| operator chaining | 同并行度、forward 连接的算子合并在一个 task | Agg → map → sink【推断】 |
| RocksDB 增量 checkpoint | 只上传新增 SST 文件，适合大状态 | Base:24-25 |
| Checkpoint 配置 | 间隔、模式、超时、最小间隔、并发数、容忍失败数、外部化保留 | Base:30-40 |
| 重启策略 | fixed-delay | Base:44 |
| 从 checkpoint 恢复 | `flink run -s <chk路径>` | Script + find_latest_checkpoint.sh |
| uid | 算子稳定 ID，决定状态映射 | 仅 Job:90 设置 |
| StarRocks Sink（Stream Load） | 攒批后 HTTP 导入；主键模型支持 `__op` 删除和部分列更新 | SrSink:106-130 |
| 端到端一致性 | at-least-once + 幂等写 = 有效精确一次 | Agg 输出全量值 + 主键覆盖 |

---

## 9. 面试可能的追问与回答

**Q1：为什么要 keyBy 两次？只按 groupKey keyBy 不行吗？**

只按 groupKey 分区的话，一台设备状态变化后，新消息只会进新分组，旧分组收不到任何消息，旧分组的计数永远不会减（每个状态都会累计偏大，各状态「此消彼长」）。所以先按 `gateway_id` keyBy，在 Tracker 里用 `ValueState` 记住这台设备上次的 groupKey 和维度快照，发现 key 变了就额外向旧分组发一条 delete（Tracker:112-134），然后再按 groupKey keyBy 做聚合（Job:107-113）。

**Q2：为什么用 HashSet 做 distinct，而不是计数器 +1/-1？**

计数器不幂等：消息重复（at-least-once 重放、引导与实时重复）就会多算；集合加同一个元素多次结果不变，删除不存在的元素也无副作用（Agg:283-302）。再配合「每次输出全量指标 + 主键表覆盖写」，整个链路对重放是幂等的。代价是状态里要存所有 ID，这里数据量小（全表约 5000 设备，Agg:102）可以接受；数据量大时可以换 RoaringBitmap 或 HLL（近似）——这是方案扩展，代码中没有。

**Q3：作业 fresh 重启后，为什么 StarRocks 里的数据会错？你们怎么解决的？**

两个问题：
1. distinct 集合只在 state 里，fresh 后为空，某分组来第一条消息就把 `device_num` 写成 1。解决：Agg 的 `open()` 从 DWD 结果表读全表预建快照，分组第一次被触达时 `seedIfNeeded` 补齐（Agg:106-170）。
2. 没被触达的分组，StarRocks 里的旧值不会被改。解决：加一个并行度 1 的有界引导源，启动时把 DWD 表分页整表灌一遍，让每个分组都被触达（Bootstrap:60-107）。
另外引导消息带 `bootstrap:true`，Tracker 中已有 state 的设备直接丢弃，防止旧快照覆盖更新的实时数据（Tracker:100-104）。

**Q4：上游 DWD 的删除消息只有 gateway_id，你怎么知道它该从哪个分组删？**

Tracker 的 `last-data` 存了这台设备上次的维度快照（只存必要字段），收到 delete 时用快照还原出旧维度再下发 delete，下游就能算出正确的 groupKey（Tracker:72-96）。如果不还原，下游算出的 key 全为空，会被 Agg 的空 key 守卫丢掉（Agg:185-190），设备永远留在原分组。

**Q5：怎么保证消息顺序？以前为什么有版本过滤器又删掉了？**

上游 DWD 的 Kafka sink 用 `gateway_id` 作为消息 key，同一设备落同一分区、分区内有序；本作业 keyBy(gateway_id) 后，同一设备的消息在同一个 Tracker 实例中按序处理。以前有一个按 `enroll_commit_time` 单调递增的版本过滤器，会丢弃时间变小的消息；但 DWD 的 Top1 换行和定时校正会**合法地**下发更早的时间，被过滤器吃掉后设备卡在旧状态分组，所以删除了（Job:92-95；Design:299 S1）。

**Q6：端到端是 exactly-once 吗？**

严格说不是。Flink 内部 checkpoint 是 EXACTLY_ONCE（Base:31-32），Kafka 位点随 checkpoint 一起恢复；但 StarRocks sink 没配 `sink.semantic`，按 connector 默认是 at-least-once【推断】，checkpoint 之后、失败之前已经 flush 的数据会在恢复后重放。因为 Agg 输出的是分组的**全量指标**、sink 是主键 upsert/delete，重放写入结果相同，所以达到「结果上的精确一次」。

**Q7：状态会不会无限增长？有没有 TTL？**

没有配置 TTL。Tracker 的状态与设备数同量级，设备被删除时 `clear()`（Tracker:93-94）；Agg 的集合为空时 `distinctState.remove(field)`（Agg:288-289），分组下没有设备时输出 delete 删掉 StarRocks 行。`agg-seeded` 这个 Boolean 不会被清理，但每个分组只占一个很小的值。这里不能随便加 TTL：设备长时间无变化是正常的，TTL 过期会让它从统计中消失，造成数据错误。

**Q8：groupKey 用 `||` 拼接有什么风险？**

Agg 输出时用 `split("\\|\\|", -1)` 把 key 拆回各维度（Agg:236），如果某个维度值本身包含 `||`，拆分会错位，例如 `keys[6]`（状态）取到别的字段的值。设计文档里有专门的检查 SQL（Design:391-396）。更稳妥的做法是用不可能出现的分隔符，或者在 key 旁边直接携带原始维度字段，不从 key 反解析——这是改进思路，代码中未实现。

---

## 附：阅读代码时发现的疑点（供自查，均未修改代码）

1. **user_id / battery_sn 的 distinct 移除没有引用计数**：同一个用户在同一分组里有两台网关，其中一台离开（delete）时 `user_id` 会被直接从集合中移除（Agg:206, 283-294），`user_num` 会偏小；battery_sn 同理（如果多台设备共享）。
2. **groupKey 不变就不下发**（Tracker:138-141）：如果只有 `battery_sn` / `user_id` 变了而维度不变，Agg 收不到消息，`apower_num` / `user_num` 不会更新。
3. **分组变更时 delete 消息用的是当前的 battery_sn/user_id**（Tracker:121-125），若这两个字段与维度同时变化，旧值会残留在旧分组集合中。
4. **Agg 的过滤条件**：非删除消息在 `enroll_approved_time` 与 `create_time` 都为空时被跳过（Agg:209-215，变量名写成 enrollCommitTime），但 Tracker 已经把它记成该设备的当前分组；而冷启动播种 SQL 根本不读 `create_time`、也不做这个过滤（Agg:113-118），两边口径不完全一致。
5. **只有引导源有 uid**，其余有状态算子无 uid（7.5）。
6. **表结构不一致**：Tbl 中 `id` 是 `VARCHAR(64)`，线上 DDL 是 `varchar(32)`（MD5 32 位，长度够用）；DDL 中 `country_id/province_id/sys_hd_version` 为 int、`date` 为 date、`zip_code_num/sys_hd_version_num` 为 decimal，而代码写的是字符串/整数，靠 StarRocks 隐式转换；DDL 中 `id` 的 COMMENT 列出的拼接字段顺序与代码不同且没有 `program_id`（DDL:8 vs Agg:344-365）。
7. **`docs/docs/schema/vpp/tables/dws_vpp_enroll_analysis_si_cn.md` 已过时**：其中的字段（total_devices、approval_rate 等）、主键（program_id + province）、刷新频率（每日增量）与线上 DDL 和代码完全不符，不要在面试中引用。
8. **播种表 / 引导表用的是 topic 名**（Job:88, 112 传 `sourceTopic`），依赖「topic 名 = DWD 表名」这个约定；EnvConfig 中其实有 `getTableDwdVppProgramDeviceDetailSi()`（EnvConfig:355-356）却没有使用。
9. **history 链路用的是主表的列列表**（Job:156 传 `columns`，来自 `DwsVppEnrollAnalysisViewHiTbl`），含 `program_id`；history 的 Tbl 类没有 `program_id` 字段，但 history 线上 DDL 有该列（`sql/dws/dws_vpp_enroll_history_analysis_si.sql:28`），所以目前能写入。
10. 启动脚本把 `"-s <路径>"` 作为**一个**参数传给 `flink run`（Script:33, 52），能否被 CLI 正确解析取决于 commons-cli 对 `-s` 与值连写的处理【推断：线上应已验证可用】。
