# dwd_vpp_program_device_detail_si：网关注册明细作业讲解（面试版）

> 这份文档按「Flink 知识点」组织，讲清楚作业怎么做、为什么这样做。
> 标「推断」的内容，没有直接写在代码里，是根据代码或 Flink 默认行为推出来的。
> 环境：Flink 1.20，Kafka connector 3.3，StarRocks connector 1.2.11。

---

## 一、这个作业解决什么业务问题

**输入**：业务库里有一张「项目设备注册表」。一台储能网关可以多次报名虚拟电厂（VPP）项目，所以同一个网关在这张表里会有多行（第一次报名、被拒后重新报名、换项目……）。这张表的每一次增、删、改，都由上游 CDC 作业变成一条消息写进 Kafka（消息格式是 `{"op":"c/u/r/d","data":{...},"before":{...}}`）。

**输出**：StarRocks 主键表 `dwd_vpp_program_device_detail_si`。**一个网关只有一行**，就是它「注册提交时间最新的那条记录」，再补上项目名称、电力公司、网关时区/地区、额定功率容量等维度，一共 66 个字段。同样的数据还会写一份到同名 Kafka topic，给下游 DWS 汇总作业用。

**看板拿它干什么**：回答「现在每台设备在 VPP 里是什么状态」——审核中、已接受、已拒绝、重新提交、已注销。下游再按项目、地区、型号、状态汇总出报名分析看板。

用 SQL 表达，这个作业的口径就是：

```sql
SELECT ... FROM program_device a
LEFT JOIN program_unify b  ON a.program_unify_id = b.id
LEFT JOIN iot_gateway   t  ON a.gateway_id = t.id
LEFT JOIN device_cap  cap  ON a.gateway_id = cap.gateway_id
WHERE ROW_NUMBER() OVER (PARTITION BY a.gateway_id
                         ORDER BY enroll_commit_time DESC, id DESC) = 1
```

难点在于：这是一个**实时**的、会被删除和修改的 Top1。数据会乱序、会重放、作业会重启，结果都要对。

> 补充：同一个作业里还有第二条链路，写注册状态历史表（每次状态变化都留一行）。它共用同一个维表广播流，本文只在相关处顺带提一下，重点讲明细表。

---

## 二、整体流程

```text
                上游：MySQL binlog → CDC 作业 → Kafka ODS topic + StarRocks ODS 表
                                         │
   ┌─────────────────────────────┐       │        ┌──────────────────────────────┐
   │ ① Kafka Source（并行度 2）   │◀──────┘        │ ② 定时校正源（并行度 1）       │
   │  读注册表 CDC 消息           │                │  首轮 10 分钟后，之后每 8 小时 │
   │  offset 随 checkpoint 保存   │                │  在 StarRocks 比对 ODS 与 DWD  │
   └──────────────┬──────────────┘                │  发 op=resync 校正消息         │
                  │                                └───────────────┬──────────────┘
                  └──────────────── ③ union ─────────────────────┘
                                      │
                                      │ ④ keyBy(gateway_id)
                                      ▼
                  ┌──────────────────────────────────────────────┐
                  │ ⑤ Top1 过滤算子（KeyedProcessFunction）       │
                  │   MapState<记录id, 注册提交时间>  TTL 90 天   │
                  │   每来一条就重算 Top1，Top1 变了才往下发      │
                  │   输出 op=u（整行）或 op=d（网关整行删除）    │
                  └──────────────────────┬───────────────────────┘
                                         │
 ┌──────────────────────────────┐        │
 │ ⑥ 维表刷新源（并行度 1）      │        ▼
 │  每 2 分钟全量查网关表、容量表│  ┌──────────────────────────────────────────┐
 │  打包成一条消息               │─▶│ ⑦ 维表关联算子（BroadcastProcessFunction）│
 └──────────────────────────────┘广播│  项目表：LRU 缓存（1 万条，10 分钟过期）   │
                                    │  网关表、容量表：本地 HashMap，广播整包替换│
                                    │  补齐 66 个字段，算本地时间               │
                                    └───────────────────┬──────────────────────┘
                                                        │
                                ┌───────────────────────┴───────────────────────┐
                                ▼                                               ▼
               ┌────────────────────────────────┐            ┌─────────────────────────────┐
               │ ⑧ 转换：op=d → __op=1，否则 0   │            │ ⑨ Kafka Sink                 │
               │   StarRocks Sink（Stream Load） │            │   key = gateway_id           │
               │   主键表 PRIMARY KEY(gateway_id)│            │   供下游 DWS 汇总作业消费    │
               └────────────────────────────────┘            └─────────────────────────────┘
```

1. Kafka Source 读取注册表的 CDC 消息，每条消息是某一行记录的一次增、删、改。
2. 定时校正源每 8 小时在 StarRocks 里比一次「ODS 算出的正确答案」和「DWD 结果表」，把对不上的网关发成校正消息。
3. union 把 CDC 流和校正流合成一条流，二者都是 JSON 字符串，用 `op` 字段区分。
4. keyBy 按 `gateway_id` 分区，同一个网关的所有消息进同一个并行实例。
5. Top1 过滤算子在状态里记下这个网关的全部记录（只记 id 和提交时间），每来一条就重算谁是最新的那条，结果变了才往下游发。
6. 维表刷新源每 2 分钟把网关表、容量表全量查出来，打成一条消息广播给维表关联算子的每个并行实例。
7. 维表关联算子用内存缓存补齐项目、网关、容量字段，并把 UTC 提交时间换算成网关当地时间。
8. 写 StarRocks 前把 `op` 翻译成主键表的隐藏列 `__op`（0 是 upsert，1 是删除），用 Stream Load 批量写入。
9. 同一份数据按 `gateway_id` 做 key 写到 Kafka，保证同一个网关的消息落在同一个分区、顺序不乱。

---

## 三、一步一步怎么做的

### 贯穿例子

网关 `G1` 在业务库里先后产生了这些变化（时间是注册提交时间 `enroll_commit_time`）：

| 顺序 | CDC 消息 | 含义 |
|---|---|---|
| 1 | `c` id=101，时间 01-10 | 第一次报名 |
| 2 | `c` id=102，时间 03-05 | 被拒后重新报名 |
| 3 | `u` id=101，只改了备注，时间不变 | 改了一条旧记录 |
| 4 | `d` id=102 | 运营把 03-05 那条删了 |
| 5 | `d` id=101 | 最后一条也删了 |

下面每一步都看 `G1` 发生了什么。

### 第 1 步：从 Kafka 读 CDC 消息

- **要解决的问题**：拿到注册表的每一次变更，而且作业重启后不能丢、不能从头乱读。
- **怎么做**：用新版 `KafkaSource`，起始位点是「有已提交的 offset 就接着读，没有就从最早读」。关闭 Kafka 客户端的自动提交，offset 交给 Flink 的 checkpoint 管。不生成 watermark。
- **为什么**：offset 和算子状态在同一个 checkpoint 里，恢复时两者对得上。作业里没有窗口、没有定时器，只是「来一条处理一条」，所以不需要事件时间和 watermark。
- **例子**：`G1` 的 5 条消息按顺序被读进来（同一行记录的变更在上游按主键分区，顺序有保证——推断，取决于上游写 Kafka 的方式）。

### 第 2 步：定时校正源（兜底）

- **要解决的问题**：实时链路总有意外——上游丢消息、状态过期、早期 bug。错了怎么自己发现、自己修好？
- **怎么做**：一个并行度为 1 的自定义 Source。启动 10 分钟后跑第一轮，之后每 8 小时一轮。每轮在 StarRocks 上执行一条 SQL：用 ODS 表按 `ROW_NUMBER` 算出每个网关的正确行，`LEFT JOIN` DWD 结果表，以下任一情况算不一致：DWD 里没有这个网关、选中的 id 不同、参与状态不同、提交时间不同。一轮最多处理 5000 个网关，再按 500 个一批去 ODS 拉这些网关的全部 `id + 提交时间`，发出 `{"op":"resync","data":{"gateway_id":..},"rows":[...]}`。
- **为什么**：校正消息要**修状态**，而不只是修结果表。如果只改结果表，下一条 CDC 来时，Top1 算子拿着错误的状态重算，又会把错的写回去。所以它必须和 CDC 走同一个 keyBy，进同一个算子实例。
- **例子**：假设第 4 条 `d id=102` 在上游丢了。DWD 里 `G1` 还是 102，ODS 里正确答案是 101。8 小时内的某轮校正会发现 id 不同，发出 `resync G1 rows=[{101, 01-10}]`。

### 第 3、4 步：union + keyBy(gateway_id)

- **要解决的问题**：让 CDC 消息和校正消息都能读写同一个网关的状态。
- **怎么做**：两条流都是 JSON 字符串，直接 `union` 成一条，再按 `data.gateway_id` 做 `keyBy`。取不到 gateway_id 时 key 为空串。
- **为什么**：keyBy 保证同一个网关的所有消息落到同一个并行实例，而且只能看到自己这个 key 的状态。业务口径本来就是 `PARTITION BY gateway_id`，正好对应。
- **例子**：`G1` 的 5 条 CDC 和那条 resync 都进入 Top1 算子的同一个实例，共用 `G1` 的状态。

### 第 5 步：Top1 过滤（核心）

- **要解决的问题**：实时维护「每个网关提交时间最新的那条」，要能处理删除和修改，结果不能受乱序和重放影响。
- **怎么做**：
  - 状态里存这个网关的**全部记录**，但只存排序需要的东西：`MapState<记录id, 提交时间>`。另外两个 `ValueState`：上次发出去的 Top1 id、是否已经冷启动播种过。状态 TTL 90 天。
  - 来一条消息：`c/u/r` 就 `put(id, 时间)`，`d` 就 `remove(id)`，然后遍历 MapState 重新选 Top1。
  - 排序规则：时间非空优先 → 时间大的优先 → 时间相同时 id 大的优先（id 按数字比，避免字符串比较里 "9" > "10"）。id 只是决胜键，保证结果唯一、可重放。
  - 是否往下发：
    - Top1 就是当前这条消息 → 直接用消息里的整行发 `op=u`；
    - Top1 换成了别的记录 → 按 id 去 StarRocks ODS 回查整行，再发 `op=u`；
    - Top1 没变，当前消息也不是 Top1 → 什么都不发；
    - 集合空了，且之前发过 → 发一条 `op=d`（只带 gateway_id）。
  - 冷启动播种：作业全新启动（没有 checkpoint）时，算子在 `open()` 里从 StarRocks ODS 读出全表的 `gateway_id、id、提交时间`。某个网关第一次被处理时，先把它的历史记录灌进 MapState，再处理当前消息。
  - 校正消息：清空 MapState，用消息里的 rows 重建，然后强制发一次 Top1。
- **为什么**：
  - 老做法是「ValueState 只存最大时间」。最大值是**不可撤销**的聚合：最大那条被删了，不知道第二大是谁；时间被改小了，结果永远卡住；时间并列时谁后到谁赢，结果和到达顺序有关。
  - 存全集、每次重算，结果只取决于「当前集合里有什么」，和消息顺序、重放几次都无关，天然**幂等**。
  - 只存排序键不存整行，状态很小；换人时才回查整行，这是低频路径。
  - Top1 放在维表关联之前：大部分消息在这里就被过滤掉，后面只需要为「结果真的变了」的那一行做关联。
- **例子**（`G1` 的状态和输出）：

| 消息 | MapState 之后 | Top1 | 输出 |
|---|---|---|---|
| `c 101 01-10` | {101:01-10} | 101（就是当前消息） | `u` 101 整行 |
| `c 102 03-05` | {101:01-10, 102:03-05} | 102（当前消息） | `u` 102 整行 |
| `u 101` 改备注 | 不变 | 还是 102，当前不是 Top1 | 不发 |
| `d 102` | {101:01-10} | 换成 101 | 回查 ODS 取 101 整行，发 `u` |
| `d 101` | {} | 无 | 发 `d G1` |

  如果第 4 条丢了，校正消息 `resync rows=[101]` 到来，MapState 被重建成 {101}，强制发 `u 101`，结果和不丢时一样。

### 第 6、7 步：维表广播 + 维表关联

- **要解决的问题**：给结果行补上项目、网关、容量三张维表的字段，同时不能每条都去查数据库。
- **怎么做**：
  - 网关表、容量表（都是十万级）：一个并行度为 1 的 Source 每 2 分钟用 JDBC 全量查一次，打包成一条 JSON 消息广播出去。关联算子收到后，把本地 HashMap **整个替换**（新数据非空才替换，防止一次查询失败把缓存清空）。
  - 项目表（不到 1 万行）：LRU 缓存，容量 1 万，10 分钟过期；`open()` 时全量预热，没命中或过期就同步 JDBC 点查一次并回填。
  - 冷启动：关联算子 `open()` 时先把网关表、容量表加载一遍（失败重试 5 次，间隔 5 秒），不用等第一次广播。
  - 关联是 LEFT JOIN 语义：查不到维表，字段就是 null。
  - 计算字段：把 UTC 的提交时间按网关时区换算成当地时间，时区为空默认 `America/New_York`；上线时间统一格式化。
  - `op=d` 不关联，直接透传。
- **为什么**：处理每条数据时只查内存，没有网络开销；数据库查询次数只和刷新频率有关，和下游并行度无关。两张大表的数据库压力是固定的「每 2 分钟一次全表」。
- **例子**：`G1` 的 `u 102` 进来，查到项目名、电力公司、时区 `America/Los_Angeles`、额定功率，算出当地提交时间，拼成 66 个字段的宽表。`d G1` 直接透传。

### 第 8 步：写 StarRocks

- **要解决的问题**：结果表要支持「覆盖」和「删除」，而且作业故障重放时不能写出重复或错误数据。
- **怎么做**：先用一个 map 把 `{"op","data"}` 拍平成 data，并加隐藏列 `__op`：`op=d` 写 1（删除），其他写 0（upsert）。用 StarRocks 官方 connector，底层是 Stream Load（HTTP 批量导入 JSON）。15 秒、6.4 万行、90MB 任一达到就刷一次。整行覆盖写，不是部分列更新。
- **为什么**：表是主键模型，主键 `gateway_id`。同一个网关重复写只会覆盖，重放不会产生重复行——这就是幂等。所以 Sink 不需要两阶段提交，at-least-once 加主键覆盖就能得到正确结果。
- **例子**：`u 102` → upsert G1；`d G1` → 按主键删除 G1。

### 第 9 步：写 Kafka

- **要解决的问题**：下游 DWS 作业也要拿到这份数据，并且同一个网关的消息不能乱序。
- **怎么做**：同一个数据流再接一个 `KafkaSink`，消息 key 取 `data.gateway_id`。
- **为什么**：Kafka 对有 key 的消息按 key 哈希选分区，同一个网关一定在同一个分区，分区内有序。以前不设 key 时同一网关的消息会散到不同分区，下游只能加「版本过滤」兜乱序，而版本过滤会把合法的「时间改小」误杀。

---

## 四、涉及的 Flink 知识点详解

### 4.1 Kafka Source 与 offset 管理

**是什么**
从 Kafka 读数据的 Source。Flink 1.12 以后推荐新版 `KafkaSource`（基于 FLIP-27 统一 Source 接口），用 `env.fromSource(source, watermarkStrategy, name)` 接入。

**原理**
- FLIP-27 把 Source 拆成两部分：JobManager 上的 **SplitEnumerator** 负责发现分区（split）、分配给读取者；TaskManager 上的 **SourceReader** 负责真正读数据。一个 Kafka 分区就是一个 split。
- 每次 checkpoint，SourceReader 把自己负责的每个分区「读到哪个 offset」存进状态。恢复时从状态里的 offset 接着读，**和 Kafka 里提交的 offset 无关**。
- checkpoint 完成后，Flink 才把 offset 提交回 Kafka 消费组。这个提交只是给外部看的（比如监控 lag、或者丢掉状态全新启动时续读），不参与容错。
- 起始位点 `OffsetsInitializer` 只在**没有状态**（全新启动）时生效。常见选项：`earliest`、`latest`、`timestamp`、`committedOffsets(重置策略)`。

**常见用法和坑**
- 不要开 `enable.auto.commit`。否则 Kafka 客户端会按时间自己提交，和 checkpoint 不一致，外部看到的 lag 也不准。
- `committedOffsets` 不带重置策略时，消费组没有提交记录会直接报错；所以通常写成 `committedOffsets(OffsetResetStrategy.EARLIEST)`。
- 改了消费组名，等于丢掉外部提交的 offset；但如果是从 checkpoint 恢复，仍然按状态里的 offset 读。
- Source 并行度大于分区数时，多出来的实例会空闲。如果空闲实例不发 watermark，会卡住下游的事件时间（本作业不用 watermark，没这个问题）。

**在本作业里**
- 起始位点 `committedOffsets(EARLIEST)`：恢复时用状态；全新启动时消费组有提交就续上，没有就从头读，不丢数据。
- 关闭自动提交，offset 只在 checkpoint 成功后提交。
- 认证方式是 MSK IAM（SASL_SSL）。
- 明细链路和历史链路读同一个 topic，但用**两个不同的消费组**，各自维护进度，互不影响。

### 4.2 时间语义与 noWatermarks

**是什么**
Flink 有处理时间（机器时钟）和事件时间（数据自带的时间）。用事件时间时要生成 watermark，告诉下游「这个时间点之前的数据都到齐了」，窗口和事件时间定时器靠它触发。

**原理**
watermark 是插在数据流里的特殊记录，随数据向下游流动；多输入算子取所有输入里最小的 watermark 作为自己的事件时间。

**常见用法和坑**
- 只要用到事件时间窗口、事件时间定时器、Interval Join，就必须有 watermark。
- 不需要时显式写 `WatermarkStrategy.noWatermarks()`，避免无用开销和空闲分区卡 watermark 的问题。

**在本作业里**
Kafka Source 用的是 `noWatermarks()`。整个作业没有窗口、没有定时器，Top1 是纯「来一条更新一次状态」，排序用的是业务字段 `enroll_commit_time`，不是 Flink 的事件时间。

### 4.3 自定义 Source：周期性重同步与维表刷新

**是什么**
自己写一个数据源。本作业的两个自定义 Source 都继承旧版 `RichSourceFunction`，用 `env.addSource()` 接入，在 `run()` 里写一个 `while (running)` 循环，查一次数据库、发一条消息、睡一会儿。

**原理**
- 旧版 `SourceFunction` 是「一个线程跑 `run()`，自己往外 `collect`」。Flink 不知道 Source 内部进度，所以要求：发数据和做 checkpoint 快照不能同时发生，发数据时要拿 **checkpoint lock**（`synchronized (ctx.getCheckpointLock())`）。
- 实现 `SourceFunction`（不是 `ParallelSourceFunction`）的 Source 只能是并行度 1。
- `cancel()` 被调用时要让 `run()` 尽快退出。如果 `run()` 在长时间 `sleep`，取消会很慢。
- 旧版 `SourceFunction` 在 Flink 1.x 已标记为 deprecated，官方推荐改用 FLIP-27 接口。

**常见用法和坑**
- 睡眠要切成小片（比如每秒检查一次 `running`），否则作业取消、重启时卡住。
- 定时查库的 Source，要考虑数据库挂了怎么办：抛异常会让整个作业重启；吞掉异常要有告警。
- 并行度只能是 1，所以它不能做重活。本作业里它只是每 2 分钟 / 8 小时查一次库，压力很小。

**在本作业里**
- **维表刷新源**：每 2 分钟全量查网关表、容量表，组成 `Map<表名, Map<key, 行>>`，序列化成一条字符串发出去，再广播。睡眠按 1 秒切片，`cancel()` 能及时退出。
- **定时校正源**：首轮延迟 10 分钟（给冷启动留出追数时间，避免拿还没追平的结果去比），之后每 8 小时一轮；发数据时持有 checkpoint lock。
- 还有一个开关「启动时全量下发所有网关」，当前关闭，原因是下游 DWS 有自己的引导源。
- 为什么用自定义 Source 而不是在算子里开线程：Source 产出的数据是正常的流数据，可以走 union、keyBy，进入 keyed 算子去改状态。在算子里开后台线程，既拿不到某个 key 的状态，也不安全。

### 4.4 union（以及和 connect 的区别）

**是什么**
把多条**同类型**的流合成一条。

**原理**
union 不是一个真正的算子，只是把多个上游的输出接到同一个下游。数据按到达顺序交错，没有去重，没有对齐。下游算子会有多个输入通道，checkpoint 时要在所有通道上做 barrier 对齐。

**常见用法和坑**
- 要求类型相同。类型不同、或者两边需要不同的处理逻辑，用 `connect` + `CoProcessFunction`。
- union 后的流不保证两条来源之间的先后顺序。如果需要顺序，要靠业务字段或状态来保证。

**在本作业里**
CDC 流和校正流都是 JSON 字符串，用 `op` 字段区分，所以用 union 最简单。选它的根本原因是：**让校正消息和 CDC 走同一个 keyBy**，进同一个 Top1 实例，直接改那个网关的状态。
校正消息和 CDC 之间的先后顺序无所谓：校正是「用 ODS 的当前全集覆盖状态」，就算后面又来一条 CDC，也是在新全集上继续增删，结果仍然正确（推断，基于全集重算的性质）。

### 4.5 keyBy 与 key group

**是什么**
按 key 把数据重新分区。同一个 key 的数据一定发给下游同一个并行实例。之后可以用 keyed state，每个 key 有自己独立的一份状态。

**原理**
- Flink 不是直接「hash % 并行度」，中间多了一层 **key group**：
  1. `keyGroup = murmurHash(key.hashCode()) % maxParallelism`
  2. `subtask = keyGroup * parallelism / maxParallelism`
- `maxParallelism` 就是 key group 的总数，是状态重分配的最小单位。改并行度时，Flink 按 key group 整块地把状态分给新的实例，不用逐个 key 重算。
- 没有显式设置时，`maxParallelism` 按并行度自动算，最小 128。
- keyBy 会产生一次网络 shuffle，上下游不能链在一起。

**常见用法和坑**
- **数据倾斜**：某个 key 特别多，对应的实例就会成为瓶颈。
- **maxParallelism 一旦定下来就不能改**，否则旧状态无法恢复。生产作业建议一开始就显式设好。
- key 必须稳定：`hashCode()` 在不同 JVM 里要一致（String、Long 没问题；枚举、数组有坑）。
- 空 key：所有取不到 key 的数据会挤在同一个 key 上。

**在本作业里**
- 按 `data.gateway_id` 分区，对应业务口径 `PARTITION BY gateway_id`。
- 作业没有显式设置 maxParallelism，用的是默认值（推断：并行度 2 时为 128）。
- 取不到 gateway_id 时 key 是空串，这些消息会被当成「同一个网关」互相比较（推断，算是一个小隐患）。

### 4.6 KeyedProcessFunction

**是什么**
DataStream API 里最底层、最灵活的 keyed 处理函数。能拿到当前 key、读写 keyed state、注册定时器、往侧输出发数据。可以理解成「每个 key 一个小程序，带自己的小数据库和闹钟」。

**原理**
- `open()`：每个并行实例启动时调用一次，用 `getRuntimeContext().getState(descriptor)` 拿状态句柄。句柄只有一个，Flink 在调用 `processElement` 前把「当前 key」设好，句柄自动指向这个 key 的那份数据。
- `processElement()`：每条数据调用一次。
- `onTimer()`：定时器触发时调用。定时器也按 key 存，也进 checkpoint。

**常见用法和坑**
- 状态句柄要在 `open()` 里拿，不能在构造函数里拿。
- 在 `open()` 里做的事情（比如查库）每个并行实例都会做一遍。
- `open()` 里没有「当前 key」，不能访问 keyed state 的值。

**在本作业里**
- Top1 过滤算子就是一个 `KeyedProcessFunction<String, String, String>`。
- **没有用定时器**。Top1 只在有新数据时才可能变化，不需要「到点触发」。状态清理交给 TTL，不需要定时器删状态。
- `open()` 里做了冷启动播种的数据准备：从 StarRocks ODS 读全表排序键放进内存 Map。因为 `open()` 里拿不到 key，只能先放内存，等某个 key 第一次被处理时再灌进状态。每个并行实例都会读一遍全表（约 5000 行），但只会用到属于自己的那部分（推断）。
- 还注册了三个自定义 Counter 指标：Top1 变化次数、校正生效次数、网关删除次数。

**为什么不用 Flink SQL 的 Top-N**
Flink SQL `ROW_NUMBER() ... = 1` 也能做，但：
1. 它输出的是撤回流（-U / +U），下游要能处理撤回；
2. 本作业还要「校正消息直接改状态」「冷启动从 ODS 播种」「Top1 不变就不发」，SQL 很难表达；
3. SQL 的 Top-N 默认会存整行，状态更大。
自己写，可以只在结果真的变了时发一条 upsert 或 delete，配合 StarRocks 主键表，链路最简单。

### 4.7 Keyed State：ValueState 与 MapState

**是什么**
Flink 托管的、按 key 隔离的状态。常用几种：
- `ValueState<T>`：每个 key 一个值；
- `ListState<T>`：每个 key 一个列表；
- `MapState<K, V>`：每个 key 一个 Map。

**原理**
- 状态由**状态后端**存储，本作业用 RocksDB。
- 在 RocksDB 里，`ValueState` 是一条 KV：key 是「key group + 业务 key + namespace」，value 是序列化后的值。
- `MapState` 的**每个条目是 RocksDB 里一条单独的 KV**（key 再拼上 Map 的 key）。所以 `put/remove` 一个条目只读写这一条，不用把整个 Map 反序列化；遍历一个 key 的 Map 是一次前缀扫描。
- 相比之下，`ValueState<HashMap>` 每次改一个条目都要整个 Map 序列化、反序列化一遍。

**常见用法和坑**
- 「一个 key 下有很多子项，经常单独增删」用 `MapState`，不要用 `ValueState<Map>`。
- RocksDB 下每次读写状态都有序列化开销，遍历大 Map 会慢。
- 状态里不要放太大的对象，能只存需要的字段就只存。

**在本作业里**
- `MapState<记录id, 提交时间>`：一个网关下的多条注册记录，经常单独增删，正好对应 MapState 的强项。删除就是 `remove(id)`，不用动其他条目。
- 只存排序键（id 和时间），**不存整行**。整行有六十多个字段，存下来状态会大很多；只在 Top1 换人时回查 ODS 取整行。
- 两个 `ValueState`：上次发出的 Top1 id（用来判断「Top1 变没变」「之前发没发过」）、是否已播种（防止重复播种）。
- 一个细节：网关的记录全删光时，发 `op=d`、清掉「上次 Top1 id」，但**不清「已播种」标记**。否则下一条消息来时又会从内存快照播种，把已经删掉的旧记录「复活」。播种后也会把该网关从内存快照里移除，同理。

### 4.8 State TTL

**是什么**
给状态设一个有效期，过期自动清理，防止状态无限增长。

**原理**
- TTL 基于**处理时间**。每个状态值旁边多存一个「最后更新时间戳」。
- `UpdateType` 决定什么时候刷新时间戳：`OnCreateAndWrite`（创建和写入时）、`OnReadAndWrite`（读也刷新）。
- `StateVisibility` 决定过期但还没被物理删除的数据能不能读到：`NeverReturnExpired`（读不到）、`ReturnExpiredIfNotCleanedUp`。
- 清理方式：读到时发现过期就删（惰性）；RocksDB 在 compaction 时用过滤器删过期数据；全量快照时过滤。Flink 1.20 下 RocksDB 默认开启 compaction 过滤清理（推断，框架默认行为）。
- **MapState 的 TTL 粒度是每个条目**，不是整个 Map。

**常见用法和坑**
- 给已有状态新加 TTL，或者去掉 TTL，状态序列化格式会变，**从旧 checkpoint 恢复会失败**。TTL 要一开始就想好。
- 惰性清理意味着「过期了但没人读」的数据会一直占空间，所以要配合后台清理。
- MapState 按条目过期：一个 key 整体很活跃，但其中某个条目很久没写，这个条目也会单独过期。
- TTL 用的是处理时间，作业停了一段时间再恢复，恢复后的时钟照常走，停机期间也算在内。

**在本作业里**
- 三个状态都设了 90 天 TTL，`OnCreateAndWrite` + `NeverReturnExpired`，没有显式配置清理策略。
- 为什么是 90 天：大部分网关的注册记录在报名阶段集中变化，之后很少动。90 天不动的网关，状态清掉可以控制总量；万一它后面又有变化，校正源会兜底（推断，代码没写理由）。
- 风险：MapState 按条目过期。一个网关有两条记录，旧的那条 90 天没被写过就会过期，此时如果新的那条被删，Top1 会找不到旧记录，导致结果错误，要等校正源来修。见第五节。

### 4.9 广播流与 BroadcastProcessFunction

**是什么**
把一条流（通常是配置、规则、小维表）**复制给下游算子的每一个并行实例**，再和主流连接起来处理。类比：主流是各个窗口办业务的柜员，广播流是总部发的通知，每个柜员都会收到一份。

**原理**
- `stream.broadcast(MapStateDescriptor...)` 得到 `BroadcastStream`。分区方式是 broadcast：每条数据发给下游所有实例。
- `mainStream.connect(broadcastStream).process(...)`：
  - 主流不是 KeyedStream → 用 `BroadcastProcessFunction`；
  - 主流是 KeyedStream → 用 `KeyedBroadcastProcessFunction`（主流侧还能用 keyed state 和定时器）。
- 函数有两个方法：
  - `processBroadcastElement`：处理广播数据，可以**读写** Broadcast State；
  - `processElement`：处理主流数据，只能**只读**访问 Broadcast State（`ReadOnlyContext`）。只读是为了保证所有实例看到的广播状态一致。
- **Broadcast State** 是一种算子级的 MapState，**会进 checkpoint**。checkpoint 时每个实例都写一份；恢复时（包括改并行度），每个新实例读一份，所以都能拿回完整的数据。
- 广播流和主流之间**没有顺序保证**：主流的某条数据可能在广播数据到达之前就被处理了。

**常见用法和坑**
- 广播的数据会在每个实例里存一份，内存占用 = 数据量 × 并行度，所以只适合不太大的数据。
- 不能假设广播数据先到。冷启动时主流可能比广播先来，要有兜底（比如 `open()` 时先加载一遍，或者先把主流数据缓存起来）。
- 广播处理逻辑在每个实例上必须是确定性的，否则各实例的广播状态会不一样。
- Broadcast State 没有 TTL。

**在本作业里**
- 主流是 Top1 算子的输出。它是 `process()` 之后的普通 DataStream，**不是 KeyedStream**，所以用的是 `BroadcastProcessFunction`。
- 广播流是维表刷新源每 2 分钟发一次的「网关表 + 容量表全量包」。
- 同一个广播流还被历史链路的关联算子用了一次，一个数据源供两条链路，数据库只查一次。
- `processElement` 只读缓存做关联；`processBroadcastElement` 把新数据整包替换进本地缓存。

**为什么维表缓存放在本地 HashMap，而不是 Broadcast State**

代码里声明了广播用的 `MapStateDescriptor`（`broadcast()` 必须传），但处理广播数据时**没有调用 `getBroadcastState()`**，而是把数据存在算子的 `transient` HashMap 字段里。所以维表缓存**不进 checkpoint**，重启后靠 `open()` 重新从 StarRocks 加载。

| 对比 | Broadcast State | 本地 HashMap（本作业） |
|---|---|---|
| 进不进 checkpoint | 进，每个实例都写一份 | 不进 |
| checkpoint 大小 | 十万级 × 2 张表 × 并行度，每次都写（Broadcast State 不走增量） | 不影响 |
| 重启恢复 | 从 checkpoint 拿回，不依赖外部库 | `open()` 重新查 StarRocks，依赖库可用 |
| 重启后数据新不新 | 拿回的是 checkpoint 那一刻的旧数据，要等下次广播才更新 | 重启时直接拿到最新数据 |
| 访问方式 | 主流侧只能只读，通过 Flink API | 普通 Java Map，最快 |
| 一致性保证 | Flink 保证各实例一致 | 靠「每个实例收到同样的广播包」自然一致 |

选 HashMap 的理由：
- 维表本身是**可以随时重新拉取的派生数据**，不是只存在于流里的「真相」，没必要做容错。
- 维表每 2 分钟整包替换，进 checkpoint 只会让每次 checkpoint 都重复写一大块数据（Broadcast State 是算子状态，不参与 RocksDB 增量）。
- 重启时直接查一遍，拿到的反而比 checkpoint 里的更新。

代价：
- 重启时依赖 StarRocks 可用。所以 `open()` 加载时做了 5 次重试、每次间隔 5 秒。
- 要自己保证「先有数据再处理」：靠 `open()` 预加载，避免作业刚起来那 2 分钟维表全空。

### 4.10 维表关联方案对比：为什么不用 Async I/O 和 Lookup Join

**几种常见方案**

| 方案 | 怎么做 | 适合 |
|---|---|---|
| 同步查库 | 每条数据在算子里 JDBC 查一次 | 量很小，或有高命中率缓存 |
| Async I/O | `AsyncDataStream.unorderedWait/orderedWait`，异步发请求，一个实例同时挂很多请求 | 维表大、不能全量放内存、外部库支持异步 |
| Lookup Join | Table/SQL 里 `FOR SYSTEM_TIME AS OF`，connector 自带缓存 | 用 SQL 写的作业 |
| 广播全量 | 定时全量拉取并广播，内存查找 | 维表能放进内存、能接受分钟级延迟 |
| 维表也做成流 | 维表 CDC 进来，和主流做双流 Join | 要求维表变化后实时回刷事实 |

**Async I/O 原理（面试常问）**
算子收到数据后发出异步请求，不阻塞线程，结果回来后再往下游发。`orderedWait` 按输入顺序输出（先回来的结果要等前面的），`unorderedWait` 谁先回来谁先发。容量参数限制同时挂起的请求数，满了会反压。正在进行中的请求会存进 checkpoint，恢复时重发。

**在本作业里**
- 两张大表（十万级）用「广播全量 + 本地内存」。全量放内存可以接受，每条数据纯内存查找，最快，数据库压力固定。
- 小表（项目表，不到 1 万）用 LRU + 10 分钟过期 + 预热，没命中时**同步** JDBC 点查。因为预热过、数据量小，命中率高，同步查的影响很小（推断）。
- Top1 换人时回查 ODS 整行，也是同步 JDBC。只发生在 Top1 变化时，低频。
- 为什么没用 Async I/O：查询量很低，异步带来的复杂度（超时处理、顺序、连接池）不划算。而且同一网关的消息要保持顺序，Async I/O 要用 `orderedWait`，吞吐优势又会打折扣（推断）。
- 为什么没用 Lookup Join：作业是 DataStream API 写的，Top1 逻辑自己实现，Lookup Join 要转 Table API。

### 4.11 分区策略与算子链

**是什么**
- 分区策略决定上游一条数据发给下游哪个实例：`forward`（一对一）、`rebalance`（轮询）、`hash`（keyBy）、`broadcast`（发给所有）等。
- 算子链（chaining）把满足条件的相邻算子放进同一个线程，省掉序列化和网络传输。

**原理**
- 没有显式指定分区时：上下游并行度相同用 `forward`，不同用 `rebalance`。
- 能链在一起的条件：分区是 forward、并行度相同、在同一个 slot 共享组、没有禁用链。

**在本作业里**
- Top1 → 关联算子：并行度都是 2，没有显式分区，默认 `forward`（推断）。所以 Top1 某个实例的输出全部按顺序进入关联算子的对应实例，**同一个网关的顺序在作业内部是保持的**。
- 关联算子是双输入（主流 + 广播流），Top1 不能和它链在一起；关联算子和后面的 map、Sink 并行度相同，可能链在一起（推断）。
- 广播流那条边是 `broadcast` 分区。

### 4.12 一个流接多个 Sink（与侧输出的区别）

**是什么**
同一个 DataStream 可以被多个下游使用。每个下游都会收到**完整的一份**数据。

**原理**
Flink 内部把上游的输出复制给每个下游。如果链在一起，就是同一个线程里依次调用；不链在一起就各发一份。

**和侧输出（Side Output）的区别**
侧输出是在 ProcessFunction 里用 `ctx.output(OutputTag, value)` 把**一部分**数据分流出去（比如脏数据、迟到数据），主输出和侧输出是不同的数据。多 Sink 是同一份数据给多个地方。

**在本作业里**
- 关联算子的输出同时接了 StarRocks Sink 和 Kafka Sink，两边是同样的数据。没有用侧输出。
- 没有数据需要分流：数据缺 id 时，Top1 算子选择**原样透传并打告警**，避免静默丢数，而不是发到侧输出。
- 风险：两个 Sink 共享上游，一个变慢（比如 StarRocks 写入慢）会通过反压拖慢另一个。

### 4.13 Kafka Sink：按 key 分区与投递保证

**是什么**
新版 `KafkaSink`（Sink V2 接口），用 `KafkaRecordSerializationSchema` 决定写哪个 topic、key 是什么、value 是什么。

**原理**
- **分区**：消息有 key 时，Kafka 默认分区器按 key 的哈希选分区，**同 key 同分区，分区内有序**。没有 key 时用 sticky 分区器（攒一批发到一个分区，然后换），同一实体的消息会落到不同分区。
- **投递保证** `DeliveryGuarantee`：
  - `NONE`：Flink 什么都不保证，checkpoint 时不 flush，故障可能丢也可能重；
  - `AT_LEAST_ONCE`：checkpoint 时等待所有在途消息被 Kafka 确认，不丢但可能重；
  - `EXACTLY_ONCE`：用 Kafka 事务，checkpoint 完成才提交事务。要配 `transactionalIdPrefix`，事务超时要大于 checkpoint 间隔，下游消费者要设 `isolation.level=read_committed`，否则读到未提交数据。代价是端到端延迟至少一个 checkpoint 间隔。

**常见用法和坑**
- 需要下游按实体有序时，一定要设 key。
- 不设 `setDeliveryGuarantee`，默认是 `NONE`。
- EXACTLY_ONCE 下 checkpoint 间隔就是下游可见延迟。

**在本作业里**
- key 取 `data.gateway_id`，下游 DWS 作业按网关维护状态时消息有序，不再需要版本过滤。
- 没有调用 `setDeliveryGuarantee`，按默认是 `NONE`（推断，来自 connector 默认行为）。生产者配置了 `acks=all`、`retries=3`，能减少单次发送失败，但故障重启时可能丢掉缓冲区里还没发出的消息。下游 DWS 有自己的引导源兜底。这是一个可以改进的点。

### 4.14 StarRocks Sink 与主键模型的幂等写入

**是什么**
StarRocks 官方 Flink connector。底层用 **Stream Load**：攒一批数据，通过 HTTP 一次性导入。

**原理**
- 攒批：按时间、行数、字节数三个阈值，任一达到就 flush；checkpoint 时也会 flush（推断，connector 行为）。
- **主键模型**：表定义了 `PRIMARY KEY`，相同主键的新数据覆盖旧数据。导入时可以带隐藏列 `__op`：0 表示 UPSERT，1 表示 DELETE。
- 语义：
  - 默认 at-least-once：故障后从上一个 checkpoint 重放，可能重复导入；
  - exactly-once：用 Stream Load 事务接口，配合 checkpoint 做两阶段提交，需要配置 `sink.semantic` 和 label 前缀。
- **幂等**：同一条数据写多次，结果和写一次一样。主键模型 + 整行覆盖天然幂等。

**常见用法和坑**
- 明细模型（Duplicate Key）没有主键，at-least-once 会产生重复行。
- 部分列更新（`partial_update`）要显式开启，并指定列。
- 攒批阈值太小会导致导入太频繁，版本数过多，StarRocks 报「too many versions」；太大则延迟高。
- 删除消息只需要带主键列。

**在本作业里**
- 表是主键模型，`PRIMARY KEY(gateway_id)`，按 `gateway_id` 哈希分桶，开启持久化主键索引。
- 写入前把 `op=d` 翻译成 `__op=1`，其他是 `__op=0`。
- 攒批阈值：15 秒 / 6.4 万行 / 90MB。
- 整行覆盖，不是部分列更新。
- 没有配置 exactly-once（推断：默认 at-least-once）。为什么够用：**两层幂等**——
  1. Top1 算子基于全集重算，重放消息得出的结果和第一次一样；
  2. 主键 upsert，重复写同一个网关只是覆盖。
  所以故障重放只会「再覆盖一次相同的值」，最终结果正确。这比两阶段提交简单，延迟也低（不用等 checkpoint 完成才可见）。
- 用的是旧版 `SinkFunction` 接口（`addSink`），不是 Sink V2（推断）。

### 4.15 Checkpoint：barrier 与 EXACTLY_ONCE

**是什么**
Flink 定期给整个作业拍一张「分布式快照」：所有算子的状态 + Source 读到的位置。故障后从最近一次快照恢复，好像故障没发生过。

**原理（Chandy-Lamport 变种）**
1. JobManager 的 CheckpointCoordinator 通知所有 Source 开始 checkpoint N。
2. Source 记下自己的 offset，往下游发一个 **barrier N**。barrier 是夹在数据里的特殊标记，把流分成「属于 N 之前」和「属于 N 之后」两段。
3. 算子从某个输入通道收到 barrier N 后：
   - **EXACTLY_ONCE（对齐）**：先暂停这个通道，等**所有**输入通道的 barrier N 都到齐，再对状态做快照，然后把 barrier 发给下游，恢复处理。这样快照里的状态恰好包含 N 之前的所有数据。
   - **AT_LEAST_ONCE（不对齐）**：不暂停，继续处理先到通道的数据。快照里可能包含一部分 N 之后的数据，恢复时这部分会被重放，导致重复。
4. Sink 收到 barrier 并快照后，向 JobManager 确认；所有算子都确认，checkpoint N 完成。
5. 完成后通知各算子（`notifyCheckpointComplete`），Kafka Source 这时才提交 offset，两阶段提交的 Sink 这时才提交事务。

- 快照分同步和异步两段：同步阶段很短（RocksDB 做一个本地快照），上传到远端存储是异步的，不阻塞数据处理。
- 反压严重时 barrier 走不动，对齐时间变长，checkpoint 可能超时。这时可以考虑 **非对齐 checkpoint**（barrier 越过在途数据，把在途数据也存进快照）。

**常见用法和坑**
- EXACTLY_ONCE 只保证 **Flink 内部状态**精确一次。端到端精确一次还要 Source 可重放、Sink 支持事务或幂等。
- 可容忍失败次数设为 0 时，任何一次 checkpoint 失败都会让作业重启。
- 间隔太短，checkpoint 一个接一个，影响吞吐；设置「最小间隔」可以保证两次 checkpoint 之间留出处理时间。

**在本作业里**

| 配置 | 值 |
|---|---|
| 模式 | EXACTLY_ONCE（默认值，未单独配置） |
| 间隔 | 3 分钟（默认值） |
| 超时 | 3 分钟 |
| 最小间隔 | 30 秒 |
| 最大并发 | 1 |
| 可容忍失败次数 | 0（失败一次就重启作业） |
| 存储 | S3 上的文件系统目录 |

- 有 barrier 对齐的地方：Top1 算子（两个上游：Kafka Source 和校正源，union 后多个输入通道）、关联算子（主流 + 广播流两个输入）。
- 端到端：Kafka offset 由 checkpoint 管理 → Top1 状态精确一次 → StarRocks 靠主键幂等得到正确结果；Kafka Sink 没设投递保证，是端到端里最弱的一环。
- 自定义 Source 发数据时持有 checkpoint lock，保证「发出去的数据」和「快照」不会交错。

### 4.16 RocksDB 状态后端与增量 checkpoint

**是什么**
状态后端决定状态存在哪里、checkpoint 怎么做。
- `HashMapStateBackend`：状态是 JVM 堆里的 Java 对象，快，但受内存限制，checkpoint 是全量。
- `EmbeddedRocksDBStateBackend`：状态存在 TaskManager 本地磁盘的 RocksDB 里，可以远大于内存，支持增量 checkpoint。

**原理**
- RocksDB 是 LSM 树：写入先进内存表（MemTable），满了刷成磁盘上不可变的 **SST 文件**，后台 compaction 合并 SST。
- 每个有状态算子的每个并行实例有自己的 RocksDB 实例；每个状态（ValueState、MapState）是一个 Column Family。
- **增量 checkpoint**：因为 SST 文件不可变，checkpoint 时只需要上传**上次 checkpoint 之后新产生的 SST 文件**，已经上传过的文件只记引用。共享文件按引用计数管理，没有 checkpoint 引用了才删除。
- 代价：恢复时可能要下载多个 checkpoint 的文件；compaction 会产生新文件，导致某次增量 checkpoint 突然变大。

**常见用法和坑**
- RocksDB 每次读写状态都要序列化，比堆内存慢。
- 内存要给够（managed memory），否则 block cache 太小，频繁读盘。
- 增量 checkpoint 的保留和清理由 Flink 管，不要手动删 checkpoint 目录里的 `shared` 文件。
- 算子状态（比如 Broadcast State、Kafka offset）不走 RocksDB 增量，每次都是全量写。

**在本作业里**
- RocksDB + 增量 checkpoint，存到 S3。
- Top1 的 MapState 是主要状态：网关数乘以每个网关的记录数（约几千个网关，每个网关几条记录，推断量级很小）。每 3 分钟只上传变化的部分，checkpoint 很轻。
- 维表缓存不进状态（见 4.9），所以不会因为每 2 分钟换一次维表让 checkpoint 变大。
- 选 RocksDB 而不是堆内存：本作业状态其实很小，用堆也够；选 RocksDB 是整个工程的公共基类统一配置的，好处是状态量将来变大也不用改，并且有增量 checkpoint（推断）。

### 4.17 外部化 checkpoint 与启动方式

**是什么**
默认作业被取消时 checkpoint 会被删掉。外部化（retained）checkpoint 在作业取消后保留，可以像 savepoint 一样用来恢复。

**原理**
- checkpoint 是 Flink 自己管理的、为故障恢复设计的快照，格式可能是增量的、和状态后端相关。
- savepoint 是用户手动触发的、可移植的快照，用于升级、改并行度、迁移集群。
- 外部化 checkpoint 介于两者之间：自动产生，取消后保留，可以用 `-s` 参数恢复。

**在本作业里**
- 取消时保留（`RETAIN_ON_CANCELLATION`），最多保留 3 个。
- 启动脚本有三种模式：`fresh` 强制全新启动、`restore` 必须恢复、`auto`（默认）有 checkpoint 就恢复。脚本会在 checkpoint 根目录里找最新的一个，拼到 `flink run` 参数里。
- `fresh` 启动时：Kafka 按消费组已提交的 offset 续读（没有就从头），Top1 状态为空，靠冷启动播种补齐每个网关的历史记录。

### 4.18 重启策略

**是什么**
任务失败后 Flink 怎么重试。

**原理**
- 常见策略：`fixedDelay`（固定次数、固定间隔）、`failureRate`（一段时间内失败超过 N 次才放弃）、`exponentialDelay`（间隔指数增长）、`none`。
- 重启时从最近一次成功的 checkpoint 恢复状态和 offset。
- 失败恢复范围由 failover 策略决定，默认 `region`：只重启受影响的那部分任务（流作业里如果全是连通的，通常就是整个作业）。

**常见用法和坑**
- `fixedDelay` 次数用完作业就直接失败，需要外部监控拉起。长期运行的作业更适合 `failureRate` 或 `exponentialDelay`，偶发故障不会累计耗尽次数。
- 外部依赖（数据库）挂了时，太快的重启会形成「重启风暴」。

**在本作业里**
- `fixedDelayRestart(6, 30s)`：最多重启 6 次，每次间隔 30 秒。
- 叠加「checkpoint 失败 0 容忍」：一次 checkpoint 失败就触发重启，也会消耗重启次数。
- 改进点：`fixedDelay` 的次数是作业生命周期里累计的（推断，Flink 默认行为），长期运行可能慢慢耗尽，可以换成 `failureRate` 或 `exponentialDelay`。

### 4.19 uid 的作用

**是什么**
给算子起一个固定的 ID。Flink 从 checkpoint / savepoint 恢复时，**按算子 uid 匹配状态**。

**原理**
- 不设 uid 时，Flink 根据拓扑结构自动生成一个哈希作为算子 ID。拓扑一变（加一个算子、改链），哈希就变，旧状态对不上。
- 对不上的状态默认会让恢复失败；加 `--allowNonRestoredState` 可以跳过，但那部分状态就丢了。
- `name` 只是显示用的名字，和恢复无关。

**常见用法和坑**
- 有状态的算子（Source、keyed 算子、两阶段提交的 Sink）一定要设 uid。
- uid 一旦上线就不要改。
- 改了算子里状态的类型或名字，即使 uid 不变也可能恢复失败。

**在本作业里**
- 所有算子都显式设了 uid，最关键的两个：
  - Top1 过滤算子：存着每个网关的 MapState；
  - Kafka Source：存着 offset。
- 这样以后在作业里加算子（比如当初加入校正源和历史链路），已有算子的状态都能接上。

### 4.20 并行度与 slot

**是什么**
- 并行度：一个算子同时有几个实例在跑。
- slot：TaskManager 上的资源单位。默认同一作业的不同算子可以共享一个 slot（slot sharing），所以作业需要的 slot 数 = 最大并行度。

**原理**
- 并行度优先级：算子上 `setParallelism` > 环境默认 > 提交参数 > 配置文件。
- Kafka Source 并行度大于分区数时，有的实例会空闲；小于时，一个实例读多个分区。
- 有状态算子改并行度，靠 key group（keyed state）或算子状态的重分配完成，需要从 checkpoint / savepoint 恢复。

**在本作业里**
- 默认并行度 2：Kafka Source、Top1、关联算子、Sink 都是 2。
- 两个自定义 Source 并行度 1（旧版 `SourceFunction` 只能是 1，而且它们只负责定时查库，没必要更多）。
- 资源：JobManager 1GB，TaskManager 3GB，每个 TaskManager 2 个 slot，`yarn-application` 模式提交。
- 为什么 2 就够：一个网关的注册记录变化频率很低，CDC 消息量不大；Top1 过滤后真正下发的消息更少（推断）。

---

## 五、可以改进的地方

面试时可以当「如果重做你会怎么改」来答。

1. **状态 TTL 可能误删还在用的记录。** MapState 的 TTL 是按条目算的。一个网关有一条老记录 90 天没被改过，就会被单独清掉；之后如果新记录被删，Top1 找不到老记录，结果就错了，要等校正源来修。
   改进：把 TTL 刷新改成「整个网关有写入时，刷新所有条目」（比如每次写入时重写一遍全部条目），或者干脆按网关整体清理，用定时器在网关 90 天无任何变化时一次性清掉。

2. **校正覆盖不到「ODS 删光了、DWD 还残留」。** 比对 SQL 是以 ODS 为左表的 LEFT JOIN，ODS 里一个网关都没有了，就不会被比出来。代码注释里认为这种情况概率低。
   改进：改成 FULL OUTER JOIN，或者再加一条「DWD 有、ODS 没有」的反查。

3. **维表变了，已写入的结果不会更新。** 维表刷新只影响之后到达的数据。比如网关的时区改了，结果表里这个网关要等它下一次有注册变化才会更新。校正源也只比 id、状态、提交时间三列，不比维度字段。
   改进：维表刷新时找出变化的 key，对这些网关发一条「重算」消息；或者把维表也做成 CDC 流，和主流做双流关联。

4. **同步 JDBC。** 项目表没命中缓存时、Top1 换人回查整行时，都是同步查库，会阻塞处理线程。
   改进：量大时改成 Async I/O（用 `orderedWait` 保证同网关顺序），或者给回查加缓存。

5. **回查 ODS 可能读到旧数据（推断）。** 上游写 StarRocks ODS 有攒批延迟（秒级）。如果 Kafka 消息先到、ODS 还没刷进去，Top1 换人时回查到的可能是旧版本甚至查不到；查不到时会跳过这次下发。
   改进：状态里多存几个关键字段，减少回查；或者回查不到时延迟重试（这里才真正需要定时器）。

6. **Kafka Sink 没设投递保证。** 默认 `NONE`，故障时可能丢消息。
   改进：至少改成 `AT_LEAST_ONCE`，checkpoint 时会等在途消息确认；下游本来就按网关覆盖，重复无害。

7. **冷启动查询失败是「静默空快照」。** 查询工具在失败时不抛异常，而是返回空列表。冷启动播种如果查失败了，作业照样跑，但每个网关第一条消息会被当成它的全部记录。
   改进：查询失败要抛异常让作业重启，或者至少告警并阻止启动。

8. **缺 gateway_id 的消息挤在同一个 key 上（推断）。** 它们会被当成同一个「网关」互相比较。
   改进：在 keyBy 前过滤掉，发到侧输出单独告警。

9. **重启策略和 checkpoint 容忍度偏紧。** checkpoint 失败 0 容忍 + 固定 6 次重启，偶发的 S3 抖动就可能累计耗尽重启次数。
   改进：容忍 2~3 次 checkpoint 失败；重启策略换成 `failureRate` 或 `exponentialDelay`。

10. **自定义 Source 用的是已废弃的旧接口。** `SourceFunction` 在 Flink 2.0 已被移除。
    改进：迁移到 FLIP-27 接口；周期性 Source 可以用 `DataGeneratorSource` 之类的思路实现。

11. **maxParallelism 没有显式设置。** 以后要扩容并行度时，受默认值限制，而且一旦定下来就不能改。
    改进：一开始就显式设置一个足够大的值。

---

## 六、面试问答

**Q1：这个作业是做什么的？简单讲讲链路。**
A：它把「项目设备注册表」的 CDC 变更流，实时变成「每个网关一行、取最新一次注册」的明细宽表，写进 StarRocks 主键表，同时写一份到 Kafka 给下游汇总。链路是：Kafka Source 读 CDC，和一个定时校正流 union，按网关 keyBy，进一个 KeyedProcessFunction 算 Top1；结果变了才往下发，然后和一个每 2 分钟刷新的维表广播流做关联，补齐项目、网关、容量字段，最后同时写 StarRocks 和 Kafka。

**Q2：Top1 为什么自己写，不用 Flink SQL 的 ROW_NUMBER？**
A：SQL 也能做，但它输出的是撤回流，下游要处理 -U/+U；而且我们有两个特殊需求 SQL 不好表达：一是定时校正消息要直接改状态，二是全新启动时要从 ODS 播种历史数据。自己写还能做到「Top1 没变就不发」，只存排序键、状态更小。输出只有 upsert 和 delete 两种，正好对上 StarRocks 主键表。

**Q3：为什么状态里存的是全部记录，而不是只存最大时间？**
A：最大值是不可撤销的。最大那条被删了，我不知道第二大是谁；时间被改小了，结果会卡住；时间一样时谁后到谁赢，结果和顺序有关。所以我用 MapState 存这个网关所有记录的 id 和时间，删除就 remove，更新就 put，每次重新求最大。结果只取决于当前集合，乱序、重放都不影响，是幂等的。为了控制状态大小，只存排序键，Top1 换人时再按 id 回查整行。

**Q4：为什么用 MapState，不用 ValueState 存一个 Map？**
A：我们用的是 RocksDB 状态后端。MapState 的每个条目在 RocksDB 里是一条独立的 KV，增删一条记录只读写这一条；ValueState 存 Map 的话，每次改一条都要整个 Map 反序列化再序列化。我们的场景就是「一个网关下的记录经常单独增删」，正好是 MapState 的强项。

**Q5：作业全新启动没有状态，怎么保证 Top1 对？**
A：Top1 算子在 open 里先从 StarRocks ODS 把全表的网关、id、提交时间读进内存。open 里拿不到 key，所以每个网关第一次被处理时，再把它的历史记录灌进 MapState，用一个 ValueState 标记已播种。两个细节：播种后把它从内存里删掉；网关记录全删光时不清这个标记。否则会把已经删掉的旧记录「复活」。从 checkpoint 恢复时标记已经是 true，不会重复播种。

**Q6：如果上游丢了消息，结果错了，怎么发现和修复？**
A：有一个自定义 Source 每 8 小时在 StarRocks 上跑一次比对 SQL：用 ODS 按 ROW_NUMBER 算正确答案，和 DWD 结果表比 id、状态、提交时间。对不上的网关，把它在 ODS 的全部记录发成一条 resync 消息。这条消息和 CDC union 后一起 keyBy，进同一个 Top1 实例，清空重建状态并强制下发。关键是要修状态，不只是修结果表；不然下一条 CDC 来时，算子用错的状态重算，又会把错的写回去。

**Q7：维表关联怎么做的？为什么用广播，不用 Async I/O？广播状态你们怎么用？**
A：网关表和容量表都是十万级，能放进内存。所以用一个并行度 1 的 Source 每 2 分钟全量查一次，广播给关联算子的每个实例，处理时纯内存查找，数据库压力和并行度无关。项目表不到一万行，用 LRU 加 10 分钟过期加预热。查询量很低，Async I/O 带来的复杂度不划算。
广播数据我们没放进 Broadcast State，而是放在本地 HashMap 里。因为维表随时可以重新拉，没必要做容错；放进 Broadcast State 的话每个实例每次 checkpoint 都要全量写一份，而且不走增量。代价是重启时依赖 StarRocks 可用，所以 open 里先加载一遍，失败重试 5 次。主流不是 KeyedStream，所以用的是 BroadcastProcessFunction。

**Q8：端到端一致性怎么保证？为什么 StarRocks Sink 没开 exactly-once？**
A：Source 端，Kafka offset 关了自动提交，存在 checkpoint 里；checkpoint 是 EXACTLY_ONCE，3 分钟一次，RocksDB 增量。所以 Flink 内部状态是精确一次的。Sink 端用的是 at-least-once 加幂等：Top1 基于全集重算，重放得出同样的结果；StarRocks 是主键表，`__op` 区分 upsert 和删除，重复写只是覆盖同一个网关。这样不需要两阶段提交，写入也不用等 checkpoint 完成才可见，延迟更低。Kafka Sink 目前没设投递保证，是一个要改的点，改成 at-least-once 就行，下游本来按网关覆盖。

**Q9：讲讲 checkpoint 的 barrier 对齐，在你们作业里哪里会发生？**
A：Source 记下 offset 后往下游发 barrier。多输入的算子收到某个通道的 barrier 后，先暂停这个通道，等所有通道的 barrier 都到了再做快照，然后把 barrier 往下传。这样快照恰好包含 barrier 之前的所有数据，这就是 exactly-once 的含义。我们作业里，Top1 算子的上游是 Kafka Source 和校正源 union 来的，有多个输入通道；关联算子有主流和广播流两个输入，这两处都会对齐。另外自定义 Source 是旧接口，发数据时要拿 checkpoint lock，保证发数据和快照不交错。

**Q10：keyBy 底层怎么分区？改并行度时状态怎么办？为什么要设 uid？**
A：keyBy 先把 key 的哈希对 maxParallelism 取模，得到 key group，再把 key group 按比例映射到并行实例。key group 是状态重分配的最小单位，改并行度时按 key group 整块搬，所以 maxParallelism 定下来就不能改。uid 是算子的固定身份，恢复时 Flink 按 uid 匹配状态。不设的话按拓扑自动生成，加一个算子就可能对不上。我们所有算子都设了 uid，最关键的是 Top1 算子（存 MapState）和 Kafka Source（存 offset）。当初加校正源和历史链路时，老状态都能接上。

**Q11（追问）：这个作业有哪些不足？**
A：主要三点。第一，MapState 的 TTL 按条目算，老记录 90 天没写会被单独清掉，可能导致 Top1 选错，只能靠校正修。第二，维表变了不会回刷已写入的结果，校正也不比维度字段。第三，Kafka Sink 没设投递保证，校正 SQL 用的是 LEFT JOIN，覆盖不到「ODS 删光、DWD 残留」。如果重做，我会改成按网关整体过期、加维表变更触发重算、Kafka Sink 改成 at-least-once、校正改成 FULL OUTER JOIN。
