# dwd_vpp_program_device_detail_si 作业逻辑梳理（面试准备）

> 路径约定：下文 `JOB` = `bigdata-realtime-warehouse-dwd/src/main/java/com/fwh/bigdata/realtime/warehouse/dwd/app/vpp_program_device/`，`FUNC` = `JOB/func/`，`COMMON` = `bigdata-realtime-warehouse-common/src/main/java/com/fwh/bigdata/realtime/warehouse/common/`。
> 行号以当前 HEAD（036d547）为准。标注「推断」的是没有直接写在代码里、由代码或 Flink 默认行为推出来的结论。

---

## 1. 一句话说明

**`DwdVppProgramDeviceJob` 消费 ODS 层 Kafka topic `ods_hes_rds_program_device_unify_si`（MySQL 业务表的 CDC 变更流），按 `gateway_id` 实时取“注册提交时间最新的那一行”（等价 `ROW_NUMBER() ... rn=1`），左关联项目、网关、设备容量三张维表补成宽表，以 upsert/delete 方式写入 StarRocks 主键表 `dwd_vpp_program_device_detail_si`，同时按 `gateway_id` 分区双写到同名 Kafka topic 供 DWS 消费。**

- 业务含义：一台储能网关（设备）在 VPP（虚拟电厂）项目里的“当前注册状态快照”，一台网关一行（主键 `gateway_id`，`sql/dwd/dwd_vpp_program_device_detail_si.sql:75`），包含参与状态（1 审核中/2 已接受/3 已拒绝/4 重新提交/5 注销）、各阶段时间、项目/电力公司、时区/地区、额定功率容量等。
- 同一个作业里还有第二条链路：写 `dwd_vpp_program_device_history_detail_si`（注册状态历史表），见 4.8~4.10。本文重点是 detail 表。
- 入口：`JOB/DwdVppProgramDeviceJob.java:90-92`，作业名 `DWD-Program-Device-Detail`。

---

## 2. 整体数据流图

```text
 上游(不在本作业内)：MySQL binlog --OdsMysqlCdcJob--> StarRocks ODS 表 + Kafka ODS topic

 ┌──────────────────────────────────┐   ┌────────────────────────────────────┐
 │ Kafka Source                     │   │ ProgramDeviceResyncSource (p=1)    │
 │ topic: ods_hes_rds_program_      │   │ 首轮延迟10min，之后每8h            │
 │        device_unify_si           │   │ 在 StarRocks 比对 ODS(rn=1) vs DWD │
 │ group: dwd_vpp_program_device_   │   │ 输出 {"op":"resync",rows:[..]}     │
 │        detail_group_0000001      │   └─────────────────┬──────────────────┘
 │ uid: detail-kafka-source  (p=2)  │                     │
 └────────────────┬─────────────────┘                     │
                  └──────────────union────────────────────┘
                                  │ keyBy(data.gateway_id)
                                  ▼
            ┌────────────────────────────────────────────┐
            │ Top1-Filter  KeyedProcessFunction  (p=2)   │
            │ MapState<id, enroll_commit_time> TTL 90d   │
            │ ValueState emittedTop1Id / seeded          │
            │ 输出 {"op":"u",data:整行} / {"op":"d",gw}   │
            └────────────────────┬───────────────────────┘
                                 │ forward(推断)
                                 ▼
 ┌──────────────────────────┐  ┌──────────────────────────────────────────┐
 │ ProgramDeviceDimBroadcast│  │ DWD-Join-Detail  BroadcastProcessFunction│
 │ Source (p=1) 每2min全量查 │─▶│ program_unify: LRU(1w,10min)+预热+JDBC   │
 │ iot_gateway / device_cap │bc│ iot_gateway / device_cap: 本地HashMap    │
 │ uid: dim-cache-refresh-  │  │   (广播整包替换)                         │
 │      source              │  │ 计算 enroll_commit_local_time            │
 └──────────────────────────┘  └───────────────┬──────────────────────────┘
                                               │
                      ┌────────────────────────┴───────────────────────┐
                      ▼                                                ▼
     ┌─────────────────────────────────┐          ┌──────────────────────────────────┐
     │ map: op=d→__op=1, 其他→__op=0   │          │ KafkaSink topic                  │
     │ StarRocksSink (Stream Load JSON)│          │ dwd_vpp_program_device_detail_si │
     │ dwd_vpp_program_device_detail_si│          │ key = data.gateway_id            │
     │ PRIMARY KEY(gateway_id)         │          │ uid: detail-kafka-sink           │
     └─────────────────────────────────┘          └──────────────────────────────────┘

 ---------------- 同作业第二条链路：history ----------------
 Kafka(同 topic, group: dwd_vpp_program_device_history_detail_group_0000001)
   → filter(op=c/r，或 op=u 且 program_attending_status 变化)
   → connect(同一个广播流) → DwdProgramDeviceJoinFunction
   → flatMap(DwdHistorySnapshotSplitFunction 按时间字段拆多行)
   → StarRocks dwd_vpp_program_device_history_detail_si  + Kafka 同名 topic
```

---

## 3. 输入源逐个说明

本作业**不直接连 MySQL CDC**，主数据来自上游 ODS 作业写好的 Kafka topic；另外有两个自定义 Source 从 StarRocks 拉数据。

### 3.1 Kafka 主流（detail 链路）

| 项 | 内容 | 代码 |
|---|---|---|
| topic | `ods_hes_rds_program_device_unify_si`（conf 配置项 `kafka.topic.ods_hes_rds_program_device_unify_si`） | `JOB/DwdVppProgramDeviceJob.java:96`；`rt_dwd_vpp_program_device_si_prod.conf:21` |
| 消费者组 | `dwd_vpp_program_device_detail_group_0000001` | `DwdVppProgramDeviceJob.java:76` |
| API | 新版 `KafkaSource` + `env.fromSource(..., WatermarkStrategy.noWatermarks(), ...)` | `DwdVppProgramDeviceJob.java:116-120` |
| 起始位点 | `OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST)`：有已提交 offset 从提交处继续，没有就从最早开始 | `COMMON/utils/FlinkKafkaConnectorUtils.java:258-259` |
| offset 提交 | `enable.auto.commit=false`，由 Flink checkpoint 完成后提交 | `FlinkKafkaConnectorUtils.java:282` |
| 认证 | MSK IAM（SASL_SSL） | `FlinkKafkaConnectorUtils.java:268-271` |
| 消息格式 | `{"op":"c/u/r/d","data":{...},"before":{...}}`（Debezium 风格的扁平化 JSON） | `FUNC/DwdProgramDeviceTop1Filter.java:61-64`、`DwdVppProgramDeviceJob.java:182-193` |

**为什么这样选**
- `committedOffsets(EARLIEST)`：从 checkpoint 恢复时用 state 里的 offset；全新启动（fresh）时如果消费组已有提交就续上，没有就从头消费，不丢数据。
- `noWatermarks()`：整个作业没有任何事件时间窗口/定时器，只做“来一条处理一条”的状态更新，不需要 watermark。
- 关闭 auto commit：offset 只在 checkpoint 成功时提交，保证“状态和位点一致”。
- 上游 ODS 由 `OdsMysqlCdcJob` 从 MySQL binlog 同时写 StarRocks ODS 表和 Kafka（`docs/vpp_program_device_enroll_analysis_design.md:14-45`）。上游 CDC 的启动模式不在本作业内，这里不展开。

### 3.2 `ProgramDeviceDimBroadcastSource`（维表定时全量刷新源）

- 代码：`FUNC/ProgramDeviceDimBroadcastSource.java`，接入点 `DwdVppProgramDeviceJob.java:105-108`。
- API：继承 `RichSourceFunction<String>`（旧版 SourceFunction，已标记 deprecated），`env.addSource(...)`，**并行度 1**。
- 逻辑：`run()` 中 `while(running)` 循环，每轮用 JDBC 查 StarRocks 的 `ods_hes_rds_iot_gateway_si`（key=id）和 `ods_hes_rds_program_device_cap_si`（key=gateway_id）两张表的必要字段，组成 `Map<表名, Map<key, JSONObject>>`，序列化成一个 JSON 字符串 `ctx.collect` 出去（`ProgramDeviceDimBroadcastSource.java:64-97`）。间隔 `DIM_REFRESH_INTERVAL_MS = 120_000`（2 分钟，`DwdVppProgramDeviceJob.java:82`）。睡眠按 1 秒切片，`cancel()` 能及时退出（`:90-95`）。
- 注意字段改名：`post_code` → `zip_code`（`:136`）。
- 为什么：这两张维表注释里写 >10 万行（`DwdVppProgramDeviceJob.java:39-40`），逐条 JDBC 查询压力大；用“一个并行度查一次 + 广播给所有下游并行实例”的方式，DB 查询次数与下游并行度无关。

### 3.3 `ProgramDeviceResyncSource`（定时校正源）

- 代码：`FUNC/ProgramDeviceResyncSource.java`，接入点 `DwdVppProgramDeviceJob.java:128-131`，**并行度 1**，uid `detail-resync-source`。
- 参数：间隔 8 小时、首轮延迟 10 分钟、`fullResyncOnStart=false`（`DwdVppProgramDeviceJob.java:85-88,128-129`）。
- 输出：`{"op":"resync","data":{"gateway_id":".."},"rows":[{"id":..,"enroll_commit_time":..},...]}`，rows 为空表示该网关在 ODS 已无行（`ProgramDeviceResyncSource.java:32-38,119-139`）。
- 和 Kafka 主流 `union` 后一起 `keyBy(gateway_id)`，所以校正消息和 CDC 消息进入**同一个 key 的同一个算子实例**，可以直接改算子状态。详见 5.4。

### 3.4 Kafka 历史链路源

同一个 topic、不同消费者组 `dwd_vpp_program_device_history_detail_group_0000001`（`DwdVppProgramDeviceJob.java:79,169-173`）。用独立消费组相当于两条链路各自独立维护位点，互不影响。

---

## 4. 算子逐个讲解（按数据流顺序）

### 4.1 union：CDC 主流 ∪ 校正流

- 位置：`DwdVppProgramDeviceJob.java:134-135`
- API：`DataStream.union(DataStream...)`
- 知识点：`union` 把**类型相同**的多条流合成一条，不做任何去重和对齐，元素按到达顺序交错；与 `connect` 的区别是 connect 允许两条流类型不同、在 CoProcessFunction 里分别处理，union 只能同类型。
- 本作业：两条流都是 JSON 字符串，用 `op` 字段区分（`resync` vs `c/u/r/d`）。
- 为什么：让校正消息和正常 CDC 走同一个 keyBy、同一个 KeyedProcessFunction，从而能访问和改写该 gateway 的 keyed state。如果校正只改结果表，下一条 CDC 到来时算子用旧状态重算又会写回错误值（`ProgramDeviceResyncSource.java:28-30`）。

### 4.2 keyBy(gateway_id)

- 位置：`DwdVppProgramDeviceJob.java:136-144`
- API：`keyBy(KeySelector)`
- 知识点：keyBy 按 key 的 hash 把数据分到不同 key group，再映射到下游并行实例。**同一个 key 一定落到同一个 subtask**，且 subtask 内可以使用以 key 为作用域的 keyed state（ValueState/MapState 等）。key 的 hash 决定的是 key group（数量 = maxParallelism），所以改并行度后可按 key group 重新分配状态。
- 本作业：从 `data.gateway_id` 取 key，解析失败或为空时返回 `""`。
- 为什么：业务口径是 `PARTITION BY gateway_id`，按网关分区后每个网关的行集合可以独立维护。
- 注意（推断）：所有缺 gateway_id 的消息都会落到 key `""`，被当成同一个“网关”处理，这类消息在 Top1 算子里会互相比较。

### 4.3 Top1-Filter：`DwdProgramDeviceTop1Filter`（核心）

- 位置：`FUNC/DwdProgramDeviceTop1Filter.java`，接入 `DwdVppProgramDeviceJob.java:145-147`，uid `detail-top1-filter`
- API：`KeyedProcessFunction<String, String, String>`（`:70`），keyed state + metrics Counter；**没有注册任何定时器**。
- 知识点：`KeyedProcessFunction` 是 DataStream 最底层的 keyed 处理函数，能访问 keyed state、`ctx.getCurrentKey()`、TimerService（事件/处理时间定时器）。`open()` 中通过 `StateDescriptor` 获取状态句柄，状态由状态后端（这里是 RocksDB）托管并随 checkpoint 持久化。

**状态（`:84-88`、`:103-116`）**

| 状态 | 类型 | 内容 | TTL |
|---|---|---|---|
| `rowsState` (`program-device-rows`) | `MapState<String,String>` | 该网关当前**所有**源行的排序键：`id -> enroll_commit_time` | 90 天 |
| `emittedTop1IdState` | `ValueState<String>` | 上次下发的 Top1 行 id | 90 天 |
| `seededState` | `ValueState<Boolean>` | 是否已用冷启动快照播种 | 90 天 |
| `initRows`（非状态） | `transient Map<gw, Map<id,time>>` | open 时从 StarRocks ODS 读出的全表排序键 | — |

TTL 配置：`StateTtlConfig.newBuilder(90天).setUpdateType(OnCreateAndWrite).setStateVisibility(NeverReturnExpired)`（`COMMON/utils/FlinkUtils.java:15-21`，`Top1Filter.java:79`）。即创建和写入时刷新过期时间，过期数据一律不返回。

**处理流程（`processElement` `:154-188`）**
1. `op=resync` → `applyResync`：`rowsState.clear()`，用消息里的 rows 重建，置 `seeded=true`，`emitTop1(force=true)`（`:195-212`）。
2. 没有 `data.id` → 原样透传并告警，避免静默丢数（`:171-177`）。
3. `seedIfNeeded`：该 key 第一次被处理时，从 `initRows` 中 `remove` 出该网关的快照灌进 `rowsState`（已有的不覆盖）（`:217-232`）。
4. `op=d` → `rowsState.remove(id)`；其他 → `rowsState.put(id, enroll_commit_time)`（`:181-185`）。
5. `emitTop1` 遍历 MapState 重算 Top1（`:240-303`）。

**`emitTop1` 的出口（`:240-303`）**

| 条件 | 行为 |
|---|---|
| 集合为空 | 若之前下发过或 force，输出 `{"op":"d","data":{"gateway_id":..}}`，清 `emittedTop1Id`，**不清 seeded**（`:255-270`） |
| 当前消息就是 Top1 | 直接用消息里的整行输出 `op=u`（`:272-277`） |
| Top1 换人或 force | 按 id 回查 StarRocks ODS `SELECT * ... WHERE id=?` 取整行再输出；回查为空则跳过（`:278-292`、`:308-317`） |
| Top1 没变且当前消息不是 Top1 | 不输出（`:293-295`） |

输出统一为 `op=u`（`:298-302`），下游 Sink 映射为 upsert。

**为什么这样设计**
- 替代旧版“ValueState 只存最大 enroll_commit_time”的做法：max 是不可撤销聚合，碰到 CDC 的 delete/update 会出现最大行删除后次优行顶不上、时间被改小后永久卡死、并列时结果随到达顺序漂移（`:39-46`）。保存全集后每次重算，结果只和“当前集合”有关，**与消息顺序、重放次数无关（幂等）**（`:47-49`）。
- 只存排序键不存整行，状态小；换人时回查整行是低频路径（`:55-58`）。
- Top1 放在 Join 之前：换人时只需对一行做维表关联（`DwdVppProgramDeviceJob.java:52`）。
- 冷启动播种解决“全新启动后某网关第一条消息被当成全部行”（`:127-132`）；播种后从快照移除、集合清空时不清 seeded，避免把已删的旧行复活（`:221-222`、`:267-268`）。

### 4.4 connect 广播流

- 位置：`DwdVppProgramDeviceJob.java:111-112`（`broadcast(DIM_LOCAL_CACHE_STATE_DESC)`），`:150-154`（`connect(broadcastStream).process(...)`）
- API：`DataStream.broadcast(MapStateDescriptor)` 得到 `BroadcastStream`；`DataStream.connect(BroadcastStream)` 得到 `BroadcastConnectedStream`；process 传入 `BroadcastProcessFunction`。
- 知识点：广播流的每条元素会被**复制到下游所有并行实例**。官方推荐把广播数据写进 Broadcast State（一种算子级 MapState），它会随 checkpoint 持久化，并保证各实例看到相同内容；非广播侧只能只读访问（`ReadOnlyContext`）。如果主流是 keyed 的，用 `KeyedBroadcastProcessFunction`；不是 keyed 的，用 `BroadcastProcessFunction`。
- 本作业：Top1 输出是 `process()` 之后的普通 DataStream（不是 KeyedStream），所以用的是 **`BroadcastProcessFunction`**（非 keyed，`FUNC/DwdProgramDeviceJoinFunction.java:38`）。
- 重要细节：虽然声明了 `MapStateDescriptor<Void,String> DIM_LOCAL_CACHE_STATE_DESC`（`:62-63`），但 `processBroadcastElement` 中**没有调用 `ctx.getBroadcastState()`**，维表数据存在 `transient` 的 HashMap 字段里（`:51-54`、`:338-369`）。也就是说描述符只是 broadcast() 的必填参数，**维表缓存不进 checkpoint**；重启时靠 `open()` 冷启动重新加载（`:83-85`）。
- Top1 → Join 的分区（推断）：两者并行度都是默认 2，没有显式分区器，Flink 默认用 forward，同一 subtask 的数据按顺序进入同一个 Join 实例，因此同一 gateway 的顺序在 Join 前后保持。Join 是双输入算子，不会和 Top1 链在一起。

### 4.5 DWD-Join-Detail：`DwdProgramDeviceJoinFunction`

- 位置：`FUNC/DwdProgramDeviceJoinFunction.java`，uid `detail-join`
- API：`BroadcastProcessFunction<String,String,String>`，`open()` 中建 JDBC 连接、冷启动加载缓存。
- 关联关系（`:23-28`）：
  - `LEFT JOIN ods_hes_rds_program_unify_si b ON a.program_unify_id = b.id`
  - `LEFT JOIN ods_hes_rds_iot_gateway_si t ON a.gateway_id = t.id`
  - `LEFT JOIN ods_hes_rds_program_device_cap_si cap ON a.gateway_id = cap.gateway_id`

**三种维表策略**

| 维表 | 规模（注释） | 策略 | 代码 |
|---|---|---|---|
| program_unify | <1 万 | `LruCache(10000, TTL 10min)` + open 时全量预热；未命中/过期时同步 JDBC 点查并回填 | `:47-49`、`:191-215`、`:378-407`；`COMMON/utils/LruCache.java:44-52` |
| iot_gateway | >10 万 | `Map` 本地缓存，open 时带重试加载（5 次，间隔 5s），之后由广播整包替换 | `:99-141`、`:350-354` |
| program_device_cap | >10 万 | 同上 | `:146-183`、`:357-361` |

**processElement（`:218-335`）**
- `op=d` 直接透传（`:229-235`）。
- 其他：查三张维表，组装约 60 个字段的宽表；查不到维表时对应字段为 null（LEFT JOIN 语义）。
- 计算字段 `enroll_commit_local_time`：把 UTC 的 `enroll_commit_time` 按网关 `zone_info` 转本地时间，zone 为空时默认 `America/New_York`（`:299`、`:433-466`）。
- `on_line_time` 统一转 `yyyy-MM-dd HH:mm:ss`（`:321`、`:473-499`）。
- 输出 `{"op":原op,"data":宽表}`（`:331-334`）。

**processBroadcastElement（`:338-369`）**：把广播 JSON 解析成 `Map<String, Map<String, JSONObject>>`，非空才整体替换引用（避免一次失败查询把缓存清空）。

**为什么这样设计**
- 用 Flink 原生 Lookup Join 需要 Table API；DataStream 下用“广播 + 本地缓存”实现了“周期性全量快照维表”，处理路径上是纯内存查找，没有网络 IO。
- 小表用 LRU + TTL：数据少、变动少，10 分钟过期后自动回源，兼顾新鲜度。
- 冷启动加载 + 广播刷新两层：广播源每 2 分钟才发一次，open 时先加载，避免作业刚启动的 2 分钟里维表全空。
- 代价：这是**同步 JDBC**（没有使用 Async I/O），program_unify 未命中时会阻塞当前线程；但因为预热过、量小，命中率高，实际影响小（推断）。

### 4.6 ToStreamLoad map + StarRocks Sink

- 位置：`DwdVppProgramDeviceJob.java:157`、`:237-254`
- API：`map(MapFunction)` + `addSink(SinkFunction)`（StarRocks 官方 connector 的 `StarRocksSink.sink(...)`）
- 本作业：把 `{"op","data"}` 摊平为 data，并加 `__op`：`op=d → 1（删除）`，其他 → 0（upsert）。详见第 6 节。

### 4.7 Kafka Sink（detail）

- 位置：`DwdVppProgramDeviceJob.java:162-165`；`COMMON/utils/FlinkKafkaConnectorUtils.java:207-250`
- API：新版 `KafkaSink` + `KafkaRecordSerializationSchema`，自定义 `JsonFieldKeySerializationSchema` 从 `data.gateway_id` 取 Kafka 消息 key。
- 知识点：Kafka 默认分区器对有 key 的消息按 key hash 选分区，**同 key 同分区、分区内有序**；无 key 时用 sticky 分区，同一实体前后消息可能落到不同分区。
- 为什么：下游 DWS 按 gateway 维护状态，同一网关消息有序到达后，DWS 不再需要“版本过滤器”兜乱序（`DwdVppProgramDeviceJob.java:160-161`，`FlinkKafkaConnectorUtils.java:198-204`）。
- 投递语义：builder 没有调用 `setDeliveryGuarantee`，按 Flink KafkaSink 默认值是 `NONE`（推断，来自 connector 默认行为）。生产者配置 `acks=all, retries=3`（`COMMON/utils/KafkaConfigUtils.java:16-17`）。

> detail 链路到此结束：Source → union → keyBy → Top1 → connect(broadcast) → Join → {StarRocks, Kafka}。下面 4.8~4.10 是同作业的 history 链路。

### 4.8 Filter-History（history 链路）

- 位置：`DwdVppProgramDeviceJob.java:176-201`，uid `history-filter`
- API：`filter(FilterFunction)`，无状态。
- 规则：`op=c/r` 保留；`op=u` 且 `before.program_attending_status` 与 `data.program_attending_status` 不同时保留（一方为 null 也算变化）；其余（包括 `d`）丢弃。
- 为什么：历史表只关心“状态流转”，状态没变的 update 不写。利用 CDC 消息自带的 `before` 镜像就能判断，不需要状态。

### 4.9 DWD-Join-Detail-History

- 位置：`DwdVppProgramDeviceJob.java:204-208`，复用同一个 `broadcastStream` 和同一个 `DwdProgramDeviceJoinFunction` 类（新实例，uid `history-join`）。
- 注意：history 链路**没有 Top1**，每条状态变化都保留。

### 4.10 History-Snapshot-Split：`DwdHistorySnapshotSplitFunction`

- 位置：`FUNC/DwdHistorySnapshotSplitFunction.java`，接入 `DwdVppProgramDeviceJob.java:211-214`
- API：`FlatMapFunction`（一进多出），无状态。
- 规则见 5.3。

---

## 5. 关键业务逻辑

### 5.1 Top1（等价 ROW_NUMBER 去重）

```sql
ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY enroll_commit_time DESC, id DESC) = 1
```

- 排序 `isBetter`（`DwdProgramDeviceTop1Filter.java:324-335`）：
  1. `enroll_commit_time` 非空优先（NULL/空串排最后）；
  2. 时间大的优先（按字符串比较，格式为 `yyyy-MM-dd HH:mm:ss` 时字典序 = 时间序，推断）；
  3. 并列时 `id` 大的优先，`compareId` 先按 long 比较，避免 `"9" > "10"`（`:338-344`）。
- `id DESC` 只是决胜键，保证结果确定可重放（`docs/vpp_program_device_enroll_analysis_design.md:64`）。

### 5.2 去重 / 少发
- Top1 未变且变更的不是 Top1 行 → 不下发（`Top1Filter.java:293-295`），下游写入量只和“结果行变化”相关。
- 网关所有行都删除 → 下发一次删除；没下发过就不发（`:256`）。

### 5.3 历史快照拆分（history 表）

映射（`DwdHistorySnapshotSplitFunction.java:31-37`）：

| 时间字段有值 | 拆出的 program_attending_status |
|---|---|
| enroll_commit_time | 1 |
| enroll_approved_time | 2 |
| rejected_time | 3 |
| re_submit_time | 4 |
| un_enroll_completed_time | 5 |

- 每条拆出记录的 `update_time` = 对应时间字段，op 统一置 `r`（`:93-121`）。
- `status = -1/-2` 不拆，`update_time` 取 `enroll_commit_time`（`:57-61`、`:72-88`）。
- `op=d` 丢弃（`:50-54`）。
- 一个时间字段都没有 → 原样输出一条并告警（`:114-120`）。
- 幂等：history 表主键 `(id, program_attending_status, update_time)`（`sql/dwd/dwd_vpp_program_device_history_detail_si.sql:75`），同一条状态重复拆出会被 upsert 覆盖。
- 注意：类注释说“只对 op=r 拆分、c/u 透传”，但实现对 r/c/u 都拆分（`:63-64`）——设计文档已列为已知遗留（`docs/vpp_program_device_enroll_analysis_design.md:426-429`）。

### 5.4 补偿与重同步（`ProgramDeviceResyncSource`）

- 首轮延迟 10 分钟（给冷启动追数），之后每 8 小时（`DwdVppProgramDeviceJob.java:85-88`，`ProgramDeviceResyncSource.java:74-92`）。
- 比对 SQL（在 StarRocks 上执行，`:174-208`）：ODS 按 rn=1 取每网关正确行，`LEFT JOIN` DWD 结果表，满足任一即判不一致：
  - DWD 没有该网关（`d.gateway_id IS NULL`）；
  - `id` 不同（选错行）；
  - `program_attending_status` 不同；
  - `enroll_commit_time` 不同。
  - 两边都 `COALESCE(CAST(.. AS STRING),'')`：类型不同（int vs varchar）要转型；`NULL <> NULL` 为 NULL 会漏判。
- 单轮上限 5000 个网关（`:49`、`:108-111`）；按 500 个一批 `IN (...)` 拉取这些网关在 ODS 的全部排序键（`:51`、`:213-245`）。
- 下发时 `synchronized (ctx.getCheckpointLock())`（`:135-137`）：旧版 SourceFunction 的要求，保证 emit 与 checkpoint 快照互斥。
- 下游 Top1 收到后**清空并重建 MapState、强制下发**（`Top1Filter.java:195-212`），状态和结果表一起修正。
- 覆盖不到的场景：ODS 中某网关行全删了但 DWD 有残行（需要 FULL OUTER JOIN），代码注释明确按低概率取舍（`:169-172`）。
- 维表字段的新鲜度**不在比对范围**（`:166-167`）。
- `fullResyncOnStart=true` 时首轮不比对、直接下发全部网关（`:100-107`、`:150-161`），当前关闭，原因是 DWS 有自己的引导源（`DwdVppProgramDeviceJob.java:126-127`）。

### 5.5 冷启动播种
- `loadInitRows()` 读 ODS 全表 `gateway_id, id, enroll_commit_time`（约 5000 行）（`Top1Filter.java:133-151`）。每个并行实例都会全量读，但只会消费属于自己 key 的部分（推断）。
- 注意：`StarRocksQueryUtils.executeQuery` 失败时**不抛异常而是返回空 List**（`COMMON/utils/StarRocksQueryUtils.java:47-76`），所以 `loadInitRows` 里的 catch 分支实际很难触发，查询失败时是“静默空快照”。

### 5.6 维度变更重算
- **代码里不存在“维表变更 → 重算已写入的事实行”的逻辑。** 维表刷新只影响之后到达的消息；已写进 detail 表的行要等该网关下一条 CDC（或 resync 触发且 id/status/time 不一致时）才会带上新维度值。
- 推断：如果面试被问到，这是可以主动说的“已知取舍”。

---

## 6. Sink：写入方式

### 6.1 StarRocks

- 工具方法：`FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName)`（`COMMON/utils/FlinkStarRocksConnectorUtils.java:106-130`），作业调用时没有传 columns（`DwdVppProgramDeviceJob.java:251`）。
- 写入方式：StarRocks 官方 Flink connector（`flink-connector-starrocks 1.2.11_flink-1.20`，`pom.xml:35`），底层是 **Stream Load**（HTTP 批量导入），`format=json`、`strip_outer_array=true`。
- 刷写阈值：15 秒 / 64000 行 / 90MB，任一满足即 flush（`:117-119`）。checkpoint 时也会 flush（推断，connector 行为）。
- 主键模型：detail 表 `PRIMARY KEY(gateway_id)`，`DISTRIBUTED BY HASH(gateway_id)`，开启持久化主键索引（`sql/dwd/dwd_vpp_program_device_detail_si.sql:75-80`）。
- upsert/delete：通过 StarRocks 主键表的隐藏列 `__op` 实现，0=UPSERT，1=DELETE（`DwdVppProgramDeviceJob.java:245-246`）。删除消息只带 `gateway_id`，按主键删除整行。
- **不是 partial update**：只有传了 columns 时才开启 `partial_update`（`FlinkStarRocksConnectorUtils.java:121-126`），本作业没传，是整行覆盖写。
- 语义与 label：没有配置 `sink.semantic`，也没有配置 `sink.label-prefix`，使用 connector 默认（推断：默认 at-least-once，label 由 connector 自动生成）。幂等性来自**主键表 upsert**：故障重放同一条数据只是重复覆盖同一 `gateway_id`，结果不变。
- 用的是旧版 `SinkFunction` 接口（`addSink`），不是 FLIP-143 的 Sink V2（推断，由方法返回类型 `SinkFunction<String>` 得出）。

### 6.2 Kafka
- topic `dwd_vpp_program_device_detail_si`，key=`gateway_id`，见 4.7。
- 下游消费方：`DwsVppEnrollAnalysisJob`（`docs/vpp_program_device_enroll_analysis_design.md:7-9`）。

### 6.3 仓库里存在但本作业未使用的类
`FUNC/` 下的 `DwdStarRocksSinkFunction`（JDBC 批量写 + CheckpointedFunction）、`DwdParticipationRateJoinFunction`、`DwdProgramApowerJoinFunction`、`DwdProgramApowerHistoryJoinFunction`、`ParticipationRateInitSource` **在 `DwdVppProgramDeviceJob` 中没有被引用**（全仓 grep 也没有其他引用，参与率作业用的是 `vpp_program_participation_rate/func/` 下自己的同名类）。所以“参与率关联”“apower 展开”不属于本作业逻辑，面试时不要把它们说成本作业的一部分。

---

## 7. 容错与运行配置

### 7.1 Checkpoint 与状态后端（`COMMON/base/BaseFlinkApp.java:16-48`）

| 配置 | 值 | 来源 |
|---|---|---|
| 状态后端 | RocksDB（`state.backend=rocksdb`） | `BaseFlinkApp.java:24` |
| 增量 checkpoint | 开启 | `:25` |
| checkpoint 存储 | filesystem，目录 `s3://fwh-bigdata-prod/flink-checkpoints/rt_dwd_vpp_program_device_si` | `:27-28`；conf `:40` |
| 间隔 | `flink.checkpoint.interval` 分钟，prod conf 未配置 → 默认 **3 分钟** | `:30`；`COMMON/config/EnvConfig.java:230` |
| 模式 | `flink.checkpoint.mode` 未配置 → 默认 **EXACTLY_ONCE** | `BaseFlinkApp.java:31-32`；`EnvConfig.java:231` |
| 超时 | 默认 180000 ms | `BaseFlinkApp.java:33-34`；`EnvConfig.java:329-332` |
| 最小间隔 | 30 秒 | `BaseFlinkApp.java:35` |
| 最大并发 checkpoint | 1 | `:36` |
| 可容忍失败次数 | 默认 0（任一次 checkpoint 失败即触发作业失败重启） | `:37-38`；`EnvConfig.java:334-337` |
| 外部化保留 | `RETAIN_ON_CANCELLATION`（cancel 后保留） | `BaseFlinkApp.java:40` |
| 保留个数 | 3（`execution.checkpointing.num-retained=3`） | 启动脚本 `:48` |

说明：EXACTLY_ONCE 是 Flink **内部状态**的精确一次（barrier 对齐）；端到端还取决于 Sink。本作业 StarRocks 靠主键幂等达到“结果正确”，Kafka Sink 未设投递保证（见 4.7）。

### 7.2 重启策略
- `fixedDelayRestart(6, 30s)`：失败后最多重启 6 次，每次间隔 30 秒（`BaseFlinkApp.java:44`）。

### 7.3 启动方式（`script/job-startup-commands/prod/rt_ods_dwd_vpp_program_device_detail_si.sh`）
- `START_MODE` 参数：`fresh` 强制全新、`restore` 恢复、`auto`（默认）有 checkpoint 就恢复（`:8-9`）；通过公共脚本 `find_latest_checkpoint.sh` 在 checkpoint 根目录找最新 checkpoint，拼到 `flink run` 参数里（`:11-36`）。
- `flink run-application -t yarn-application`（`:42`）。

### 7.4 资源与并行度（启动脚本 `:43-47`）

| 项 | 值 |
|---|---|
| JobManager 内存 | 1024m |
| TaskManager 内存 | 3072m |
| 每 TM slot 数 | 2 |
| 默认并行度 | 2（Kafka source、Top1、Join、Sink 等） |
| 自定义 Source 并行度 | 1（`DimCacheRefresh-Source`、`Resync-Source`，`DwdVppProgramDeviceJob.java:107,130`；SourceFunction 非并行实现只能为 1） |

### 7.5 uid 一览（保证从 checkpoint 恢复时状态能对上）

`dim-cache-refresh-source`、`detail-kafka-source`、`detail-resync-source`、`detail-top1-filter`、`detail-join`、`to-stream-load-<表名>`、`starrocks-sink-<表名>`、`detail-kafka-sink`、`history-kafka-source`、`history-filter`、`history-join`、`history-split`、`history-kafka-sink`（`DwdVppProgramDeviceJob.java` 各处 `.uid(...)`）。

知识点：Flink 恢复状态是按 **operator uid** 匹配的；不手动设 uid 时由拓扑自动生成哈希，改动拓扑后可能对不上导致状态丢失。最关键的是 `detail-top1-filter`（keyed state）和 `detail-kafka-source`（offset）。

---

## 8. 本作业涉及的 Flink 知识点汇总

| 知识点 | 解释 | 在本作业中的体现 |
|---|---|---|
| KafkaSource / fromSource | FLIP-27 新版 Source，split 枚举与读取分离，offset 存在 checkpoint 中 | `DwdVppProgramDeviceJob.java:116-120`，`committedOffsets(EARLIEST)` |
| SourceFunction（旧版） | 单线程 `run()` 循环产出数据，需在 checkpoint lock 内 emit | 维表广播源、校正源；`ProgramDeviceResyncSource.java:135` |
| WatermarkStrategy.noWatermarks | 不生成 watermark，不使用事件时间 | `:119`、`:172` |
| union | 合并同类型多条流 | CDC 流 ∪ 校正流 `:135` |
| keyBy / key group | 同 key 进同一 subtask，keyed state 以 key 为作用域 | `keyBy(gateway_id)` `:136-144` |
| KeyedProcessFunction | 底层 keyed 处理函数，可用状态/定时器 | `DwdProgramDeviceTop1Filter`（未用定时器） |
| MapState / ValueState | keyed state 的两种类型，MapState 适合“一个 key 下多个子项” | `rowsState`、`emittedTop1IdState`、`seededState` |
| State TTL | 状态过期清理；OnCreateAndWrite + NeverReturnExpired | 90 天，`FlinkUtils.java:15-21` |
| Broadcast Stream | 一条流复制到所有下游实例 | 维表快照每 2 分钟广播 `:111-112` |
| BroadcastProcessFunction | 非 keyed 主流 + 广播流的双输入处理 | `DwdProgramDeviceJoinFunction`；未使用 Broadcast State |
| RichFunction open/close | 生命周期方法，初始化连接/缓存 | Join 冷启动加载、Top1 冷启动播种 |
| filter / flatMap / map | 无状态转换 | history 过滤、快照拆分、`__op` 转换 |
| Checkpoint（barrier、EXACTLY_ONCE） | 分布式快照，保证状态与 offset 一致 | 3 分钟、EXACTLY_ONCE、超时 3 分钟、并发 1 |
| RocksDB 状态后端 + 增量 checkpoint | 状态存本地磁盘，只上传变化的 SST 文件 | `BaseFlinkApp.java:24-25` |
| 外部化 checkpoint | 作业 cancel 后保留 checkpoint 供恢复 | `RETAIN_ON_CANCELLATION` + 启动脚本自动找最新 checkpoint |
| 重启策略 | 失败后自动重启 | fixedDelay 6 次 / 30s |
| operator uid | 状态恢复按 uid 匹配 | 所有算子显式设 uid |
| 并行度 | 每个算子的并行实例数 | 默认 2，自定义源 1 |
| Kafka 分区 key | 同 key 同分区、分区内有序 | `getIamKafkaSinkKeyedBy(..., "gateway_id")` |
| StarRocks Stream Load + 主键模型 `__op` | HTTP 批量导入；主键表通过 `__op` 实现 upsert/delete | `toStreamLoadSink`，`FlinkStarRocksConnectorUtils.java:106-130` |
| 幂等写入 | 重放不改变结果 | Top1 基于全集重算 + 主键 upsert |
| Metrics Counter | 自定义业务指标 | `top1Changed`、`resyncApplied`、`gatewayDeleted`（`Top1Filter.java:120-122`） |

---

## 9. 面试可能的追问与回答

**Q1：为什么不直接用 Flink SQL 的 `ROW_NUMBER` Top-N，而要自己写 KeyedProcessFunction？**
A：Flink SQL Top-N 也能做，但会产生 retract 流（-U/+U），下游 StarRocks/Kafka 要处理撤回；而且我们还要插入“定时校正消息直接改状态”和“冷启动从 ODS 播种”这两件事，SQL 很难表达。自己写的版本用 `MapState<id, enroll_commit_time>` 存全集、每条消息后重算（`DwdProgramDeviceTop1Filter.java:154-188, 240-303`），只在 Top1 真变化时下发一条 `op=u` 或 `op=d`，配合 StarRocks 主键表直接 upsert/delete，链路简单。

**Q2：只存 max 的 ValueState 有什么问题？你们怎么解决？**
A：max 不可撤销。最大行被删除时不知道次大是谁；业务把时间改小会永远卡住；并列时最后到达者赢，结果和顺序有关。我们改为存该网关所有行的排序键，删除就 `remove`、更新就 `put`，然后重新求 Top1，所以无论乱序还是重放结果都一样（`:39-49`）。为了控制状态大小只存排序键，换人时按 id 回查 ODS 取整行（`:308-317`），这是低频路径。

**Q3：作业全新启动（没有 checkpoint）时，Top1 状态是空的，怎么保证正确？**
A：`open()` 里 `loadInitRows()` 从 StarRocks ODS 读出全表排序键（`:133-151`），每个 key 第一次处理时播种进 `rowsState`（`:217-232`）；播种后从内存快照里删除，且网关清空时不清 `seededState`，防止已删除的旧行被复活（`:221-222, 267-268`）。从 checkpoint 恢复时 `seededState` 已经是 true，不会重复播种。

**Q4：如果上游丢消息了，作业怎么发现和修复？**
A：`ProgramDeviceResyncSource` 每 8 小时在 StarRocks 上用 rn=1 SQL 比对 ODS 和 DWD 结果表的 id/状态/提交时间（`ProgramDeviceResyncSource.java:174-208`），对不一致的网关发 `op=resync` 消息，消息和 CDC 一起 union 后 keyBy，进同一个 Top1 实例，清空重建状态并强制下发（`DwdProgramDeviceTop1Filter.java:195-212`）。关键是修“状态”而不只是修结果表，否则下一条 CDC 会用错误状态把结果改回去。指标 `resyncApplied` 长期不为零说明上游持续丢数。

**Q5：维表关联为什么用广播而不是 Async I/O 或 Lookup Join？广播状态你们怎么用的？**
A：iot_gateway 和 device_cap 都是十万级，全量放内存可以接受，每条消息查内存最快；用一个并行度为 1 的源每 2 分钟全量查一次再广播（`ProgramDeviceDimBroadcastSource.java:64-97`），DB 压力和下游并行度无关。小表 program_unify 用 LRU+TTL 10 分钟 + 预热（`DwdProgramDeviceJoinFunction.java:47-49, 191-215`）。坦白说我们没有把数据写进 Broadcast State，而是写在 transient 的 HashMap 里（`:338-369`），所以维表不进 checkpoint，重启时靠 `open()` 冷启动带重试加载（`:99-183`）。好处是 checkpoint 小；代价是重启时依赖 StarRocks 可用。主流不是 KeyedStream，所以用的是 `BroadcastProcessFunction` 而非 `KeyedBroadcastProcessFunction`。

**Q6：端到端一致性怎么保证？checkpoint 配的是什么？**
A：RocksDB 增量 checkpoint，3 分钟一次，EXACTLY_ONCE，超时 3 分钟，并发 1、最小间隔 30 秒，cancel 时保留，重启策略固定延迟 6 次每次 30 秒（`BaseFlinkApp.java:24-44`）。Kafka offset 关闭自动提交、由 checkpoint 管理。StarRocks 用 Stream Load 写主键表，`__op` 区分 upsert/delete（`DwdVppProgramDeviceJob.java:237-254`），没有配置 exactly-once 两阶段提交，而是靠 **at-least-once + 主键 upsert 幂等**：故障后重放只会把同一 `gateway_id` 再覆盖一次。Top1 本身也是幂等的。Kafka Sink 没有设置投递保证（默认 NONE，推断），下游 DWS 侧有自己的引导源兜底，这是可以改进的点（改为 AT_LEAST_ONCE 即可在 checkpoint 时 flush）。

**Q7：写 Kafka 为什么要按 gateway_id 设 key？Top1 和 Join 之间顺序会不会乱？**
A：不设 key 时 Kafka 用 sticky 分区，同一网关的前后两条可能落到不同分区，下游并发消费时顺序不可控。设 key 后同网关同分区、分区内有序，DWS 就不用版本过滤器（`FlinkKafkaConnectorUtils.java:198-220`）——而版本过滤会误杀合法的时间回退修正（`DwdVppProgramDeviceJob.java:160-161`）。作业内部：keyBy 保证同网关进同一个 Top1 subtask；Top1 到 Join 并行度相同、默认 forward 分区（推断），所以同网关顺序在作业内保持。

**Q8：这个作业有哪些已知不足？**
A：可以主动说几点（都能在代码里对上）：
1. 维表变更不会回刷已写入的行，resync 也只比 id/状态/时间三列（`ProgramDeviceResyncSource.java:166-167`）。
2. resync 用 LEFT JOIN，覆盖不到“ODS 删光、DWD 残留”（`:169-172`）。
3. MapState 的 TTL 是按条目计算的（推断，Flink MapState TTL 粒度为 entry）：一个网关里某一行 90 天没被写过，即使网关仍活跃，这行也会过期，可能导致 Top1 选错，要靠 resync 修。
4. Join 和 Top1 回查都是同步 JDBC，未用 Async I/O。
5. Top1 回查读的是 StarRocks ODS 表，而 ODS 写 StarRocks 有 flush 延迟，可能读到比 Kafka 消息旧的数据（推断）。
6. Kafka Sink 未设投递保证。

---

## 附：代码与文档不一致之处（复习时以代码为准）

| 文档说法 | 代码实际 |
|---|---|
| 设计文档：校正每 5 分钟、启动后等 2 分钟（`docs/vpp_program_device_enroll_analysis_design.md:26,72,120`） | 8 小时、首轮 10 分钟（`DwdVppProgramDeviceJob.java:85-88`） |
| 表结构文档：主键 `gateway_id + program_id`、刷新频率“每日增量”（`docs/docs/schema/vpp/tables/dwd_vpp_program_device_detail_si_cn.md:19-20`） | DDL 主键只有 `gateway_id`（`sql/dwd/dwd_vpp_program_device_detail_si.sql:75`），实时写入 |
| `DwdHistorySnapshotSplitFunction` 注释：只拆 op=r，c/u 透传 | 实现对 r/c/u 都拆（`:63-64`） |
| 广播描述符名 `program-device-dim-local-cache-state` 暗示用了 Broadcast State | 未使用 `getBroadcastState()`，缓存是 transient 字段 |
