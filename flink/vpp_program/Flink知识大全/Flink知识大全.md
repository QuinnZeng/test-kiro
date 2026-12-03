# Flink 知识大全（面试版）

> 适用版本：以 Flink 1.20 为准，涉及 2.0 的变化会单独注明。整理日期：2026-12-03。

## 阅读说明

| 章 | 主题 | 面试重要度 |
| --- | --- | --- |
| 第1章 | 基础概念、架构与运行时：架构、部署模式、执行图、并行度与 slot、算子链、分区、网络栈与反压、HA | ★★★ |
| 第2章 | DataStream API 与算子：Source/Sink、转换算子、ProcessFunction 家族、多流、广播、Async I/O、维表关联、序列化 | ★★★★ |
| 第3章 | 时间、Watermark、窗口与定时器 | ★★★★ |
| 第4章 | 状态、Checkpoint 与一致性（最重点） | ★★★★★ |
| 第5章 | Flink SQL、CDC 与连接器 | ★★★★ |
| 第6章 | 内存模型、调优、运维，以及 67 道高频面试题 | ★★★★★ |

每个知识点统一按六段写：**是什么 → 原理 → 怎么用 → 常见坑 → 结合项目 → 面试怎么问**。

- **结合项目**用引用块（`>`）标出，内容来自你的实时数仓项目。结合不上的写「本项目未涉及」。
- 标「（待确认）」的是参数默认值或版本细节，面试前可以去官方文档核对一下，或者回答时说「按我的印象是……」。
- 标「推断」的是根据 Flink 默认行为推出来的项目结论，代码里没有显式写。
- 图都是纯文本框图，Kiro、VS Code、IDEA 直接能看，不需要插件。

**复习建议**：时间紧的话，先看第 6 章最后的面试题汇总和每章末尾的速查表，再回头精读第 4 章和第 2 章。

## 目录

- [第1章 基础概念、架构与运行时](#第1章-基础概念架构与运行时)
  - [1.1 流处理基本概念](#11-流处理基本概念)
  - [1.2 整体架构](#12-整体架构)
  - [1.3 作业提交流程与部署模式](#13-作业提交流程与部署模式)
  - [1.4 执行图：StreamGraph → JobGraph → ExecutionGraph → 物理执行图](#14-执行图streamgraph--jobgraph--executiongraph--物理执行图)
  - [1.5 并行度与 Slot](#15-并行度与-slot)
  - [1.6 算子链（Operator Chain）](#16-算子链operator-chain)
  - [1.7 分区策略](#17-分区策略)
  - [1.8 数据交换与网络栈](#18-数据交换与网络栈)
  - [1.9 反压（Backpressure）](#19-反压backpressure)
  - [1.10 Task 生命周期与 RichFunction 生命周期](#110-task-生命周期与-richfunction-生命周期)
  - [1.11 高可用（HA）](#111-高可用ha)
  - [1.12 本章高频面试题速查](#112-本章高频面试题速查)
- [第2章 DataStream API 与算子](#第2章-datastream-api-与算子)
  - [2.1 程序结构与执行环境](#21-程序结构与执行环境)
  - [2.2 Source](#22-source)
  - [2.3 基本转换算子](#23-基本转换算子)
  - [2.4 Rich 函数与生命周期](#24-rich-函数与生命周期)
  - [2.5 ProcessFunction 家族](#25-processfunction-家族)
  - [2.6 多流操作](#26-多流操作)
  - [2.7 侧输出 OutputTag](#27-侧输出-outputtag)
  - [2.8 广播流模式（Broadcast State Pattern）](#28-广播流模式broadcast-state-pattern)
  - [2.9 Async I/O](#29-async-io)
  - [2.10 维表关联方案对比](#210-维表关联方案对比)
  - [2.11 Sink](#211-sink)
  - [2.12 序列化与类型系统](#212-序列化与类型系统)
  - [2.13 迭代流（简要）](#213-迭代流简要)
  - [2.14 本章面试速查](#214-本章面试速查)
- [第3章 时间、Watermark、窗口与定时器](#第3章-时间watermark窗口与定时器)
  - [3.1 时间语义](#31-时间语义)
  - [3.2 Watermark](#32-watermark)
  - [3.3 迟到数据处理](#33-迟到数据处理)
  - [3.4 窗口](#34-窗口)
  - [3.5 定时器 Timer](#35-定时器-timer)
  - [3.6 用 KeyedProcessFunction + 定时器手写一个窗口](#36-用-keyedprocessfunction--定时器手写一个窗口)
  - [3.7 Flink SQL 中的窗口（简述）](#37-flink-sql-中的窗口简述)
  - [3.8 本章高频面试题速查](#38-本章高频面试题速查)
- [第4章 状态、Checkpoint 与一致性](#第4章-状态checkpoint-与一致性)
  - [4.1 状态基础：什么是状态，为什么流计算需要状态](#41-状态基础什么是状态为什么流计算需要状态)
  - [4.2 状态分类](#42-状态分类)
  - [4.3 Key Group：原理、maxParallelism 与扩缩容](#43-key-group原理maxparallelism-与扩缩容)
  - [4.4 State TTL（状态过期）](#44-state-ttl状态过期)
  - [4.5 状态后端（State Backend）](#45-状态后端state-backend)
  - [4.6 Checkpoint 原理](#46-checkpoint-原理)
  - [4.7 增量 Checkpoint 与 Changelog](#47-增量-checkpoint-与-changelog)
  - [4.8 Checkpoint 配置、目录结构与失败排查](#48-checkpoint-配置目录结构与失败排查)
  - [4.9 Savepoint](#49-savepoint)
  - [4.10 状态演进（State Schema Evolution）](#410-状态演进state-schema-evolution)
  - [4.11 故障恢复](#411-故障恢复)
  - [4.12 端到端一致性](#412-端到端一致性)
  - [4.13 本章面试速答清单](#413-本章面试速答清单)
- [第5章 Flink SQL、CDC 与连接器](#第5章-flink-sqlcdc-与连接器)
  - [5.1 Table API 与 SQL 架构](#51-table-api-与-sql-架构)
  - [5.2 动态表与 Changelog](#52-动态表与-changelog)
  - [5.3 DDL 与时间属性](#53-ddl-与时间属性)
  - [5.4 常见查询](#54-常见查询)
  - [5.5 Join 全家](#55-join-全家)
  - [5.6 聚合优化](#56-聚合优化)
  - [5.7 UDF](#57-udf)
  - [5.8 SQL 作业的状态兼容与 Compiled Plan](#58-sql-作业的状态兼容与-compiled-plan)
  - [5.9 Flink CDC](#59-flink-cdc)
  - [5.10 连接器与格式](#510-连接器与格式)
  - [5.11 面试专题：为什么不用 Flink SQL](#511-面试专题为什么不用-flink-sql)
  - [本章面试速查](#本章面试速查)
- [第6章 内存模型、调优、运维与高频面试题](#第6章-内存模型调优运维与高频面试题)
  - [6.1 TaskManager 内存模型](#61-taskmanager-内存模型)
  - [6.2 JobManager 内存模型](#62-jobmanager-内存模型)
  - [6.3 RocksDB 与 Managed Memory；容器被杀分析](#63-rocksdb-与-managed-memory容器被杀分析)
  - [6.4 资源配置：并行度、Slot、TM 规格、YARN 换算](#64-资源配置并行度slottm-规格yarn-换算)
  - [6.5 反压排查](#65-反压排查)
  - [6.6 数据倾斜](#66-数据倾斜)
  - [6.7 Checkpoint 调优](#67-checkpoint-调优)
  - [6.8 大状态调优（RocksDB）](#68-大状态调优rocksdb)
  - [6.9 GC 调优](#69-gc-调优)
  - [6.10 外部系统交互调优](#610-外部系统交互调优)
  - [6.11 Kafka 相关调优](#611-kafka-相关调优)
  - [6.12 监控指标体系](#612-监控指标体系)
  - [6.13 日志与问题排查](#613-日志与问题排查)
  - [6.14 作业运维：发布、升级、扩缩容、自动恢复](#614-作业运维发布升级扩缩容自动恢复)
  - [6.15 Flink on YARN 与 Kubernetes Operator 运维对比](#615-flink-on-yarn-与-kubernetes-operator-运维对比)
  - [6.16 版本演进要点](#616-版本演进要点)
  - [6.17 高频面试题汇总](#617-高频面试题汇总)

---

# 第1章 基础概念、架构与运行时

> 本章回答三个问题：Flink 是什么样的流处理引擎；一个作业从 `main()` 到在集群上跑起来，中间经过了哪些组件和哪几张图；数据在算子之间怎么流动，流不动时（反压）会发生什么。
>
> 版本基准：Flink 1.20。涉及 2.0 的变化会单独注明。DataStream 算子、时间与窗口、状态与容错、SQL/CDC、调优运维分别在其他章节，本章只在必要处点到为止。

```text
本章知识地图

  概念层   有界/无界流 ── 批流一体 ── 与 Spark/Storm 对比
     │
  架构层   Client ── JobManager(Dispatcher / ResourceManager / JobMaster) ── TaskManager(Slot)
     │
  提交层   提交流程 ── 部署模式(Session / Per-Job / Application) ── YARN vs K8s
     │
  编译层   StreamGraph → JobGraph → ExecutionGraph → 物理执行图
     │
  并行层   并行度 ── maxParallelism ── Slot 共享 ── 算子链 ── 分区策略
     │
  运行层   网络栈(ResultPartition / InputGate / Credit) ── 反压 ── Task 生命周期
     │
  可靠层   JobManager HA ── YARN application attempts
```

---

## 1.1 流处理基本概念

### 1.1.1 有界流与无界流

**是什么**

- 无界流（Unbounded Stream）：有开始、没有结束。数据持续产生，比如 Kafka 里的 binlog、设备上报。处理时不能"等数据全到了再算"。
- 有界流（Bounded Stream）：有开始、有结束。比如一张历史表、一个文件。可以读完再算，也可以边读边算。
- 类比：无界流像自来水管，一直有水；有界流像一桶水，倒完就没了。批处理只是"处理一桶水"的特例。

**原理**

Flink 的核心观点是"批是流的特例"：

```text
  时间轴 ─────────────────────────────────────────────────────▶

  无界流:  ●──●──●──●──●──●──●──●──●──●──●──●──●──●──  ...（永不结束）
           ↑ start

  有界流:  ●──●──●──●──●──●──●──●──■
           ↑ start                 ↑ end（Source 发出 EndOfData / 任务 FINISHED）
```

- 对无界流：结果是"持续更新"的。需要状态保存中间结果，需要时间语义和 watermark 判断"什么时候可以出结果"（详见时间窗口章）。
- 对有界流：Source 读完后发出结束信号，下游算子收到后执行 `endInput()`/`finish()`，把剩余结果刷出去，然后任务进入 FINISHED。
- 同一个 DataStream 作业里，可以同时存在有界 Source 和无界 Source。

**怎么用 / 关键参数**

- 新版 Source API（FLIP-27）里，Source 通过 `getBoundedness()` 声明自己是 `BOUNDED` 还是 `CONTINUOUS_UNBOUNDED`。
- 例如 KafkaSource 设置 `setBounded(OffsetsInitializer.latest())` 就变成有界流，读到指定位点后结束。

**常见坑**

- 把无界流当有界流算：比如在无界流上做"全局排序""全局去重"，状态会无限增长。
- 流模式下有界 Source 结束后，早期版本无法继续做 checkpoint。1.14 引入 FLIP-147，1.15 起默认开启"任务结束后仍可 checkpoint"，1.20 不再是问题，但要知道这个历史背景。

**结合项目**

> 项目里两种流同时存在：上游 MySQL CDC 读 binlog 写入 Kafka，下游作业消费 Kafka，这是典型的无界流；同时有一个"引导 Source"，作业启动时从 StarRocks 分页补历史数据，读完就结束，是有界流。两者在同一个流作业里汇合，体现了"有界流是无界流的特例、可以统一处理"。

**面试怎么问**

1. 有界流和无界流有什么区别？Flink 怎么统一处理？
   - 要点：有无结束；Flink 认为批是流的特例；同一套运行时，有界流结束时发结束信号、任务 FINISHED；无界流依赖状态 + 时间语义持续出结果。
2. 一个流作业里有界 Source 先结束了，会不会影响 checkpoint？
   - 要点：1.15 起默认支持任务结束后继续 checkpoint（FLIP-147），已结束的任务不再参与 barrier，作业照常做 checkpoint。

---

### 1.1.2 批流一体

**是什么**

- 批流一体有两层含义：
  - API 层：同一套 DataStream API / SQL，既能写流作业，也能跑批作业。
  - 运行时层：同一个引擎，按数据是否有界，选择不同的调度、shuffle 和容错方式。
- 类比：同一辆车，既能在高速上一直开（流），也能按站点停靠（批），换的是驾驶模式，不是换车。

**原理**

```text
                    同一份 DataStream / SQL 代码
                               │
              execution.runtime-mode = ?
            ┌──────────────────┼──────────────────┐
         STREAMING           BATCH            AUTOMATIC
            │                  │                  │
   流水线调度(全部同时拉起)    分阶段调度         全部 Source 有界 → BATCH
   Pipelined shuffle         Blocking shuffle      否则 → STREAMING
   checkpoint 容错            失败重算上游阶段
   结果持续增量输出            每个 key 只输出最终结果
```

- STREAMING 模式：所有任务同时部署，数据流水线传输；靠 checkpoint 容错；状态后端可选 HashMap / RocksDB。
- BATCH 模式：按阶段调度，上游写完中间结果下游再读；不做 checkpoint，失败后从中间结果重算；keyBy 后按 key 排序处理，状态只需保存当前 key；不支持处理时间定时器的语义保证。
- 历史：DataSet API 是旧的批 API，已经被标记废弃，**Flink 2.0 中 DataSet API 已移除**，批处理统一走 DataStream BATCH 模式或 Table/SQL。

**怎么用 / 关键参数**

```bash
# 提交时指定
flink run -Dexecution.runtime-mode=BATCH ...
```

```java
// 代码里指定（官方更推荐通过提交参数指定，代码更灵活）
env.setRuntimeMode(RuntimeExecutionMode.BATCH);
```

**常见坑**

- 在 BATCH 模式下用了无界 Source，作业直接报错。
- BATCH 模式下不要依赖 checkpoint 或处理时间定时器，语义不同。
- "批流一体"不等于"一份代码不改就能两边跑出完全一样的结果"：流模式会输出中间结果（多次更新），批模式只输出最终结果。

**结合项目**

> 项目作业都以 STREAMING 模式运行。启动时的有界引导 Source（从 StarRocks 分页补历史）和无界 Kafka 流放在同一个流作业里处理，可以理解为"在流作业里顺带完成一次批量补数"。这不是 BATCH 运行模式，而是 STREAMING 模式下的有界 Source。

**面试怎么问**

1. 什么是批流一体？Flink 是怎么实现的？
   - 要点：API 统一 + 运行时统一；runtime-mode 三种；流模式用 pipelined shuffle + checkpoint，批模式用 blocking shuffle + 失败重算；DataSet 已废弃（2.0 移除）。
2. 同一个作业在 STREAMING 和 BATCH 模式下输出有什么不同？
   - 要点：流模式输出增量/多次更新，批模式只输出最终结果；批模式无 checkpoint。

---

### 1.1.3 Flink 与 Spark Streaming / Storm 对比

**是什么**

- Storm：最早的主流实时引擎，逐条处理，延迟低，但没有内置状态，一致性弱。
- Spark Streaming（DStream）：把流切成小批次（微批），每个批次当成一个小 Spark 作业跑。
- Spark Structured Streaming：基于 DataFrame/SQL 的新一代 Spark 流处理，默认仍是微批，有实验性的连续处理模式。
- Flink：真正的逐条流处理（native streaming），有状态、有事件时间、有 exactly-once。
- 类比：微批像"公交车"，攒够一车人（一个批次）再发车；真流像"出租车"，来一个人就走。

**原理**

```text
 微批（Spark Streaming）
   数据 ──▶ [ 批次1 0~1s ] ──▶ [ 批次2 1~2s ] ──▶ [ 批次3 2~3s ] ──▶ ...
             每个批次 = 一次调度 + 一次计算 + 一次输出
             延迟下限 ≈ 批间隔 + 调度开销（通常秒级）

 真流（Flink）
   数据 ──▶ ● ──▶ ● ──▶ ● ──▶ ● ──▶ ...
             算子常驻，数据到了就处理，按网络缓冲批量传输（默认 100ms 超时刷新）
             延迟可到毫秒级
```

| 维度 | Storm | Spark Streaming (DStream) | Structured Streaming | Flink |
|---|---|---|---|---|
| 处理模型 | 逐条 | 微批 | 微批（默认）/ 连续处理（实验） | 逐条（真流） |
| 延迟 | 毫秒级 | 秒级 | 百毫秒~秒级 | 毫秒级 |
| 吞吐 | 较低 | 高 | 高 | 高 |
| 状态 | 无内置状态（需外部存储） | updateStateByKey / mapWithState，较弱 | 有状态算子，状态存储可插拔 | 内置 Keyed/Operator State，支持 RocksDB 大状态 |
| 时间语义 | 处理时间为主 | 处理时间为主 | 事件时间 + watermark | 事件时间 / 处理时间 + watermark，灵活 |
| 一致性 | at-least-once（ack 机制）；Trident 可 exactly-once（微批） | exactly-once（需配合幂等/事务输出） | exactly-once（需配合 sink） | exactly-once（checkpoint + 两阶段提交 sink） |
| 容错 | 记录级 ack，失败重放 | RDD 血缘 + checkpoint | WAL + checkpoint | 分布式快照（Chandy-Lamport 变种） |
| 反压 | 1.0 后支持，较粗 | 基于速率估算（PID） | 由微批节奏控制 | 基于 credit 的天然反压 |
| 窗口 | 较弱 | 基于批间隔的整数倍 | 丰富 | 丰富（滚动/滑动/会话/自定义） |

- Storm 的 ack 机制：每条消息生成的消息树用异或值跟踪，全部确认才算成功；失败就从源头重发，所以是 at-least-once。
- Flink 的一致性来自 checkpoint：barrier 随数据流动，把整个作业在某个"逻辑时刻"的状态拍成一致快照（详见状态容错章）。

**怎么用 / 关键参数**

- 选型口诀：
  - 延迟要求秒级以上、已有 Spark 生态、以批为主 → Spark。
  - 延迟要求毫秒到秒级、状态复杂、需要事件时间、需要 exactly-once → Flink。

**常见坑**

- 说"Flink 一条一条发数据"不准确：Flink 是逐条**处理**，但网络传输是按 buffer 批量发送的，buffer 满了或超时（默认 100ms）才发。
- 说"Spark Streaming 做不到 exactly-once"不准确：它也能做到，只是依赖输出端幂等或事务。
- 端到端 exactly-once 不只看引擎，Source 要可重放，Sink 要幂等或事务。

**结合项目**

> 项目用到的能力恰好是 Flink 相对微批的强项：Keyed State（Top1 去重用 MapState，TTL 90 天）、处理时间定时器（ADS 层 5 秒防抖、状态清理）、checkpoint 一致性（VPP 作业 EXACTLY_ONCE，日志等作业 AT_LEAST_ONCE）。下游写 StarRocks 主键模型时用 Stream Load 的 label 保证幂等，这体现了"端到端一致性需要 Sink 配合"。

**面试怎么问**

1. Flink 和 Spark Streaming 的区别？
   - 要点：真流 vs 微批；延迟毫秒 vs 秒；状态和事件时间支持；容错机制（分布式快照 vs RDD 血缘）；反压机制。
2. 为什么说 Flink 是真正的流处理？它真的一条一条发吗？
   - 要点：算子常驻、逐条处理；网络层按 buffer 批量发送，`bufferTimeout` 控制延迟与吞吐的平衡。
3. Storm 怎么保证不丢数据？和 Flink 比有什么不足？
   - 要点：ack + 异或跟踪消息树，失败重放，at-least-once；无内置状态，exactly-once 需 Trident 微批。

---

## 1.2 整体架构

### 1.2.1 架构总览

**是什么**

Flink 集群是典型的主从架构：

- Client：把用户代码翻译成作业图并提交，不参与实际计算。
- JobManager（JM）：主节点，负责"管"——接收作业、调度、协调 checkpoint、处理故障。
- TaskManager（TM）：从节点，负责"干"——真正执行计算、交换数据。
- 类比：Client 是甲方，交需求文档；JobManager 是项目经理，排期派活；TaskManager 是施工队，Slot 是施工队里的工位。

**原理**

```text
                          ┌─────────────────────────────────────────────┐
  ┌──────────┐  提交作业   │                JobManager 进程              │
  │  Client  │──────────▶ │  ┌────────────┐   ┌──────────────────────┐  │
  │ (flink   │  REST      │  │ Dispatcher │──▶│ JobMaster (每作业1个) │  │
  │  run)    │◀────────── │  │ + REST/WebUI│   │  - ExecutionGraph    │  │
  └──────────┘  状态/结果  │  └────────────┘   │  - Scheduler         │  │
                          │                   │  - SlotPool          │  │
                          │  ┌────────────────┐│  - CheckpointCoord.  │  │
                          │  │ResourceManager │└──────────┬───────────┘  │
                          │  │ (每集群1个)     │◀──申请slot─┘              │
                          │  │ - SlotManager  │                          │
                          │  └──────┬─────────┘                          │
                          └─────────┼────────────────────────────────────┘
               申请/释放容器          │ 注册、心跳、slot 汇报
        ┌───────────────────┐       │
        │ YARN RM / K8s API │◀──────┤
        └───────────────────┘       │
                ┌───────────────────┴──────────────────────┐
                ▼                                          ▼
     ┌──────────────────────────┐            ┌──────────────────────────┐
     │      TaskManager 1        │            │      TaskManager 2        │
     │ ┌────────┐  ┌────────┐   │   Netty    │ ┌────────┐  ┌────────┐   │
     │ │ Slot 1 │  │ Slot 2 │   │◀──数据交换─▶│ │ Slot 1 │  │ Slot 2 │   │
     │ │ Task.. │  │ Task.. │   │            │ │ Task.. │  │ Task.. │   │
     │ └────────┘  └────────┘   │            │ └────────┘  └────────┘   │
     │ 网络栈 / 内存管理 / IO    │            │ 网络栈 / 内存管理 / IO    │
     └──────────────────────────┘            └──────────────────────────┘
```

- 控制流：Client → JM → TM（部署任务、触发 checkpoint）。
- 数据流：TM ↔ TM 直接通过 Netty 交换，不经过 JM。
- 组件间通信：早期基于 Akka，1.18 起替换为 Apache Pekko（Akka 的分支），对外表现一致。

**常见坑**

- 误以为数据要经过 JobManager：JM 只管控制面，数据面完全在 TM 之间。
- 误以为 Slot 隔离了 CPU：Slot 只划分托管内存，CPU 不隔离，同一 TM 的多个 Slot 共享 JVM。

**结合项目**

> 项目部署在 YARN 上，JM 和 TM 都运行在 YARN Container 里。资源示例：JM 1G、TM 3G、每个 TM 2 个 slot。JM 只做调度和协调，所以 1G 够用；计算和 RocksDB 状态都在 TM 上，所以 TM 给得更多。

**面试怎么问**

1. 介绍一下 Flink 的架构。
   - 要点：Client / JM / TM 三角色；JM 内部三组件（Dispatcher、ResourceManager、JobMaster）；TM 里的 Slot；控制流与数据流分离。

---

### 1.2.2 Client

**是什么**

- Client 是提交作业的一方，比如 `flink run` 命令行、REST API、SQL Client。
- 它负责：解析参数、（在部分模式下）执行用户 `main()` 生成 JobGraph、上传依赖、提交给集群。
- 提交完成后可以断开（detached 模式），也可以保持连接等结果（attached 模式）。

**原理**

- Session / Per-Job 模式：`main()` 在 Client 端执行，Client 生成 JobGraph 后提交。
- Application 模式：`main()` 在 JobManager 端执行，Client 只负责上传 jar 和配置、拉起集群。

**常见坑**

- Session 模式下 Client 机器要下载所有依赖、执行 `main()`、生成 JobGraph。多个作业同时提交时，Client 机器 CPU 和带宽可能成为瓶颈。这是 Application 模式出现的直接原因。

**结合项目**

> 项目使用 `flink run-application -t yarn-application` 提交，`main()` 在 YARN 上的 JobManager 中执行，提交机只负责上传和拉起，不承担 JobGraph 生成的开销。

**面试怎么问**

1. Client 在 Flink 里扮演什么角色？作业提交后 Client 挂了会怎样？
   - 要点：提交和翻译作业；detached 提交后 Client 退出不影响作业；Application 模式下 `main()` 根本不在 Client 跑。

---

### 1.2.3 JobManager：Dispatcher、ResourceManager、JobMaster

**是什么**

JobManager 是一个进程，里面有三个核心组件：

| 组件 | 数量 | 职责 |
|---|---|---|
| Dispatcher | 每集群 1 个 | 提供 REST 接口接收作业；为每个作业启动一个 JobMaster；托管 Web UI；HA 时持久化 JobGraph、负责作业恢复 |
| ResourceManager | 每集群 1 个 | 管理 Slot 资源；TM 向它注册和汇报 slot；按需向 YARN/K8s 申请或释放 TM 容器 |
| JobMaster | 每个作业 1 个 | 管理单个作业：把 JobGraph 转成 ExecutionGraph；调度任务；申请 slot；协调 checkpoint；处理任务失败和重启 |

- 注意：这里的 ResourceManager 是 Flink 自己的，不是 YARN 的 ResourceManager。前者向后者要容器。

**原理**

```text
 Dispatcher
   ├─ 收到 JobGraph
   ├─ (HA) 写入 JobGraphStore
   └─ 创建 JobMaster ──────────────────────────────┐
                                                   ▼
 JobMaster                                  ResourceManager
   ├─ JobGraph → ExecutionGraph                ├─ SlotManager：记录所有 TM 的 slot 状态
   ├─ Scheduler 决定部署顺序                    ├─ 有空闲 slot → 分配给 JobMaster
   ├─ SlotPool 向 RM 申请 slot ───────────────▶ ├─ 不够 → 向 YARN/K8s 申请新 TM
   ├─ 拿到 slot 后把 Task 部署到 TM              └─ TM 心跳超时 → 通知 JobMaster
   ├─ CheckpointCoordinator 定时触发 checkpoint
   └─ 任务失败 → 按 failover 策略 + 重启策略恢复
```

- 心跳：JM 与 TM、JM 与 RM 之间有心跳。默认 `heartbeat.interval` 10s，`heartbeat.timeout` 50s。超时即认为对方丢失。
- Standalone 集群的 RM 是"被动"的，只能用已经启动的 TM；YARN/K8s 的 RM 是"主动"的，可以按需申请新 TM。

**怎么用 / 关键参数**

- `jobmanager.memory.process.size`：JM 进程总内存。
- `jobmanager.scheduler`：调度器类型，`default` 或 `adaptive`（自适应调度器，可按可用资源调整并行度）。
- `jobmanager.execution.failover-strategy`：默认 `region`，只重启受影响的 pipelined region。

**常见坑**

- JM 内存过小：作业并行度高、算子多、checkpoint 元数据大时，JM 也会 OOM 或频繁 Full GC，表现为心跳超时、作业反复重启。
- 心跳超时 ≠ 真宕机：TM 长时间 Full GC 也会导致心跳超时，被判定丢失。
- 流作业中，keyBy、rebalance 这类 all-to-all 连接会把所有任务连成一个 region，所以 region failover 在多数流作业里等于全图重启。

**结合项目**

> 项目每个作业一个 YARN Application，所以每个 JobManager 里只有一个 JobMaster，Dispatcher 也只服务这一个作业。JM 内存 1G 对单作业足够。重启策略 `fixedDelayRestart(6, 30s)` 由 JobMaster 执行：任务失败后间隔 30 秒重启，最多 6 次。

**面试怎么问**

1. JobManager 由哪几部分组成？分别做什么？
   - 要点：Dispatcher（接作业、起 JobMaster、Web UI）；ResourceManager（管 slot、向 YARN/K8s 要容器）；JobMaster（每作业一个，ExecutionGraph、调度、checkpoint、容错）。
2. Flink 的 ResourceManager 和 YARN 的 ResourceManager 是什么关系？
   - 要点：两个不同的东西，Flink RM 是 YARN 上的一个应用组件，向 YARN RM 申请 Container 来启动 TM。

---

### 1.2.4 TaskManager 与 Task Slot

**是什么**

- TaskManager：一个 JVM 进程，负责执行 Task、缓存和交换数据。
- Task Slot：TM 里的资源单位。一个 TM 有几个 slot，就最多能同时跑几组"并行任务"。
- 类比：TM 是一间办公室，slot 是工位。一个工位上可以坐一条"流水线"上的多道工序（slot 共享，见 1.5.3）。

**原理**

```text
 TaskManager (JVM 进程, taskmanager.memory.process.size = 3G 示例)
 ┌──────────────────────────────────────────────────────────────┐
 │  Framework Heap / Task Heap  （所有 slot 共享，不隔离）         │
 │  ┌────────────────────────┐  ┌────────────────────────┐      │
 │  │        Slot 0          │  │        Slot 1          │      │
 │  │  Managed Memory 1/2    │  │  Managed Memory 1/2    │      │
 │  │  (RocksDB/排序/批算子)   │  │                        │      │
 │  │  Task 线程: Source→Map  │  │  Task 线程: Source→Map  │      │
 │  │  Task 线程: KeyedProc   │  │  Task 线程: KeyedProc   │      │
 │  │  Task 线程: Sink        │  │  Task 线程: Sink        │      │
 │  └────────────────────────┘  └────────────────────────┘      │
 │  Network Memory（网络缓冲，整个 TM 共享）                        │
 │  TaskExecutor: 与 JM/RM 通信、心跳、Task 部署                   │
 └──────────────────────────────────────────────────────────────┘
```

- 每个 Task 是 TM 里的一个**线程**，不是进程。
- 隔离的只有托管内存（Managed Memory），按 slot 均分。CPU、堆内存不隔离。
- 同一 TM 内的多个 slot 共享：TCP 连接（多路复用）、心跳、JVM 元数据和 static 变量。
- 1.14 起支持细粒度资源管理（fine-grained resource management），可以按 slot sharing group 声明资源，slot 大小可以不同（较少用）。

**怎么用 / 关键参数**

- `taskmanager.numberOfTaskSlots`：每个 TM 的 slot 数，默认 1。
- `taskmanager.memory.process.size`：TM 进程总内存。
- 内存模型细节（堆、托管、网络、JVM overhead）见调优章。

**常见坑**

- slot 设得过多：多个 Task 线程争抢同一 JVM 的 CPU 和堆，GC 压力大，一个任务 OOM 会把整个 TM 拖垮，影响同 TM 的其他 slot。
- slot 设为 1：隔离最好，但 TM 数量多，每个 TM 都有固定开销（框架内存、JVM overhead），资源浪费。
- **static 变量跨 slot 共享**：用户代码里的 static 缓存、static 连接池，会被同一 TM 上的所有 subtask 共用，可能出现并发问题或意料外的共享。
- 一个 TM 里放不同作业的 Task（Session 模式），一个作业的内存泄漏或类加载问题会影响其他作业。

**结合项目**

> 项目 TM 3G、每个 TM 2 个 slot，这是一个折中：既能共享 JVM 开销，又不至于让太多任务挤在一个 JVM 里。需要注意，VPP 作业把维表缓存在算子本地的 HashMap 中，这是每个 subtask 一份；一个 TM 有 2 个 slot，就可能有 2 份维表缓存同时在同一个 JVM 堆里，评估 TM 堆内存时要算进去。RocksDB 使用托管内存，按 slot 均分。

**面试怎么问**

1. TaskManager 和 Slot 是什么关系？Slot 隔离了什么？
   - 要点：slot 是 TM 的资源切片；只隔离托管内存，不隔离 CPU 和堆；Task 是线程。
2. 一个 TM 设几个 slot 合适？
   - 要点：权衡隔离性和资源利用率；常见 1~4 个；结合 CPU 核数和内存；考虑大状态作业每 slot 的托管内存够不够 RocksDB 用。

---

## 1.3 作业提交流程与部署模式

### 1.3.1 从 main() 到 Task 跑起来

**是什么**

一个作业从写好代码到真正处理数据，要经过：生成 StreamGraph → 生成 JobGraph → 提交到集群 → 生成 ExecutionGraph → 申请资源 → 部署 Task → Task 运行。

**原理**

以 YARN Application 模式为例（项目使用的模式）：

```text
 ① Client: flink run-application -t yarn-application ...
    │  上传用户 jar、Flink 依赖、配置到 HDFS（或使用 yarn.provided.lib.dirs 预置）
    │  向 YARN ResourceManager 提交 Application，请求启动 AM Container
    ▼
 ② YARN 启动 AM Container = Flink JobManager 进程
    │  入口：YarnApplicationClusterEntryPoint
    │  启动 ResourceManager、Dispatcher、REST/WebUI、BlobServer、HA 服务
    ▼
 ③ JM 内执行用户 main()
    │  env.addSource / fromSource / map / keyBy ... 只是在记录 Transformation 列表
    │  env.execute() → 生成 StreamGraph → 优化为 JobGraph（算子链合并）
    │  JobGraph 提交给 Dispatcher
    ▼
 ④ Dispatcher 创建 JobMaster
    │  JobMaster: JobGraph → ExecutionGraph（按并行度展开）
    │  Scheduler 计算需要的 slot，SlotPool 向 Flink RM 申请
    ▼
 ⑤ Flink RM 发现没有空闲 slot → 向 YARN RM 申请 TM Container
    │  YARN 在 NodeManager 上启动 TM 进程（YarnTaskExecutorRunner）
    ▼
 ⑥ TM 启动后向 Flink RM 注册，汇报 slot
    │  RM 把 slot 分配给 JobMaster，TM 向 JobMaster offer slot
    ▼
 ⑦ JobMaster 把 TaskDeploymentDescriptor 发给 TM
    │  TM 为每个 subtask 创建 Task 线程：下载 jar（BlobServer）、初始化网络 IO、
    │  恢复状态（initializeState）、open()
    ▼
 ⑧ Task 进入 RUNNING，开始处理数据；JobMaster 开始定时触发 checkpoint
```

- 关键理解：`main()` 里调用 `map`、`keyBy` 等算子时并不执行计算，只是在构建一个 Transformation 列表；`env.execute()` 才触发图的生成和提交。

**怎么用 / 关键参数**

```bash
# YARN Application 模式提交示例（参数值为示例）
flink run-application -t yarn-application \
  -Djobmanager.memory.process.size=1g \
  -Dtaskmanager.memory.process.size=3g \
  -Dtaskmanager.numberOfTaskSlots=2 \
  -Dyarn.application.name=my-job \
  -Dyarn.provided.lib.dirs=hdfs:///flink/libs \
  ./my-job.jar --arg1 xxx
```

- `yarn.provided.lib.dirs`：Flink 依赖预先放 HDFS，提交时不必每次上传，加快提交。

**常见坑**

- 忘记调用 `env.execute()`：作业不会提交。
- `main()` 里写了耗时逻辑（比如连接数据库读大量配置），在 Application 模式下会拖慢 JM 启动，甚至导致超时。
- slot 申请超时：YARN 队列资源不足时，作业卡在 CREATED/SCHEDULED，最终报 `NoResourceAvailableException`。

**结合项目**

> 项目用 `flink run-application -t yarn-application` 提交，每个作业一个 YARN Application。按上面的流程，`main()` 在 YARN 上的 JM 里执行，提交机只负责上传和拉起。巡检脚本拉起作业时，本质上就是重新走一遍这个流程，只是额外带上 `-s` 指向最新完整 checkpoint 的路径，让 Task 在 initializeState 阶段从该 checkpoint 恢复。

**面试怎么问**

1. 描述一下 Flink on YARN 的作业提交流程。
   - 要点：Client 上传依赖、申请 AM；AM 即 JM，起 RM/Dispatcher；生成 JobGraph（Application 模式在 JM 里）；JobMaster 生成 ExecutionGraph、申请 slot；Flink RM 向 YARN 申请 TM；TM 注册、offer slot；部署 Task。
2. `map()`、`keyBy()` 调用时会立即执行吗？
   - 要点：不会，懒执行；只构建 Transformation；`execute()` 才提交。

---

### 1.3.2 三种部署模式：Session / Per-Job / Application

**是什么**

部署模式回答两个问题：**集群的生命周期**跟谁绑定？**`main()` 在哪里执行**？

| 模式 | 集群生命周期 | main() 执行位置 | 资源隔离 | 状态 |
|---|---|---|---|---|
| Session | 预先启动，长期运行，多个作业共享 | Client | 差，作业间共享 JM 和 TM | 正常使用 |
| Per-Job | 每个作业一个集群，作业结束集群销毁 | Client | 好 | 1.15 起废弃，**2.0 移除**；仅 YARN 支持 |
| Application | 每个应用一个集群，应用结束集群销毁 | JobManager | 好 | 推荐的生产模式 |

- 类比：Session 是合租房，大家共用厨房；Per-Job 和 Application 是整租，区别在于 Per-Job 是"在外面装修好再搬进去"（Client 生成 JobGraph），Application 是"直接在房子里装修"（JM 里执行 main）。

**原理**

```text
 Session 模式
   [Client: main() → JobGraph] ──提交──▶ ┌───────── 长期运行的集群 ─────────┐
   [Client: main() → JobGraph] ──提交──▶ │ JM: JobMaster A, JobMaster B     │
                                         │ TM: 作业A和作业B 的 Task 混跑     │
                                         └──────────────────────────────────┘

 Per-Job 模式（已废弃）
   [Client: main() → JobGraph] ──携带 JobGraph 拉起──▶ [专属集群: JM + TMs] → 作业结束即销毁

 Application 模式
   [Client: 只上传 jar] ──拉起──▶ [专属集群: JM 里跑 main() → JobGraph → 调度] → 结束即销毁
```

- Application 模式的优点：
  - Client 不再下载依赖、不再执行 `main()`，减少提交端的 CPU 和网络压力。
  - 每个应用独立集群，故障隔离好。
  - 一个 `main()` 里可以调用多次 `execute()`/`executeAsync()`，提交多个 job（但开启 HA 时只支持单 job）。
- Session 模式的优点：作业启动快（不用每次拉集群），适合大量短作业、调试、SQL 交互查询。

**怎么用 / 关键参数**

```bash
# Session（YARN）：先起集群，再提交
yarn-session.sh -d -jm 1024m -tm 3072m -s 2
flink run -t yarn-session -Dyarn.application.id=application_xxx ./job.jar

# Application（YARN）
flink run-application -t yarn-application ./job.jar

# Application（Native K8s）
flink run-application -t kubernetes-application \
  -Dkubernetes.cluster-id=my-job \
  -Dkubernetes.container.image.ref=my-flink-image:1.20 \
  local:///opt/flink/usrlib/my-job.jar
```

**常见坑**

- Session 模式一个作业把 TM 搞 OOM，同 TM 上其他作业的 Task 一起失败。
- Application 模式下 `main()` 跑在 JM 里，`main()` 里的本地文件路径（比如读一个本地配置文件）指向的是 JM 所在机器，不是提交机。
- Application 模式开启 HA 时，`main()` 里只能有一个 `execute()`。
- Per-Job 在 2.0 已经移除，新项目不要再用，面试时要能说出"已废弃、由 Application 模式替代"。

**结合项目**

> 项目用 YARN Application 模式，每个作业一个 YARN Application。好处是作业之间完全隔离：某个作业 TM OOM 或频繁重启，不会影响其他作业；巡检脚本也可以按 Application 粒度判断"作业是否存活"（`yarn application -list`）。代价是每个作业都有一个 JM 的固定开销（1G）。

**面试怎么问**

1. Flink 有哪几种部署模式？区别是什么？生产用哪种？
   - 要点：Session / Per-Job / Application；看集群生命周期和 main() 执行位置；Per-Job 废弃（2.0 移除）；生产推荐 Application，短作业/调试用 Session。
2. Application 模式相比 Per-Job 解决了什么问题？
   - 要点：main() 移到 JM，Client 不再负责下载依赖和生成 JobGraph，减轻提交端压力；支持 K8s。

---

### 1.3.3 YARN 与 Kubernetes 部署对比

**是什么**

- Flink on YARN：JM 作为 YARN 的 ApplicationMaster 运行，TM 跑在 YARN Container 里。
- Native Kubernetes：Flink 直接调用 K8s API Server，动态创建 JM Deployment 和 TM Pod。
- 另外还有：Standalone on K8s（静态 TM，自己写 YAML 部署）、Flink Kubernetes Operator（用 CRD `FlinkDeployment` 声明式管理作业，社区主推的 K8s 方式）。

**原理**

```text
 YARN                                        Native Kubernetes
 ┌──────────────┐                            ┌──────────────────┐
 │ YARN RM      │◀── 申请 AM / Container ──┐  │ K8s API Server   │◀── 创建 Deployment/Pod ──┐
 └──────────────┘                          │  └──────────────────┘                          │
  NodeManager: AM Container = JM ──────────┘   JM Pod (Deployment, replicas=1) ──────────────┘
  NodeManager: Container = TM                  TM Pod（由 JM 的 RM 动态创建）
  依赖分发: HDFS 上传 / provided.lib.dirs      依赖分发: 打进镜像 / 远程拉取
  HA: ZooKeeper                               HA: K8s ConfigMap（也可 ZooKeeper）
  JM 重启: application attempts               JM 重启: Deployment 自动重建 Pod
  日志: YARN 日志聚合                          日志: kubectl logs / 日志采集
```

| 维度 | YARN | Native K8s |
|---|---|---|
| 资源隔离 | Container（cgroup 可选） | Pod（cgroup，隔离更彻底） |
| 依赖分发 | 上传到 HDFS，或预置 `yarn.provided.lib.dirs` | 打进镜像，`local://` 路径 |
| HA | ZooKeeper | K8s HA（ConfigMap）或 ZooKeeper |
| JM 失败恢复 | YARN 重新拉起 AM（受 attempts 次数限制） | Deployment 重建 JM Pod |
| 运维生态 | 和 Hadoop 生态集成好，队列管理成熟 | 云原生，弹性好，Operator 管理升级、savepoint |
| Per-Job | 支持（已废弃） | 不支持 |

**常见坑**

- K8s Application 模式下 jar 需在镜像内，改代码要重新打镜像（新版本支持从远程地址拉取 jar，具体能力以版本文档为准，待确认）。
- YARN 上 TM 内存超出 Container 限制会被 NodeManager kill（物理内存检查），常见于 RocksDB 堆外内存超用。
- K8s 上 Pod 被驱逐、节点回收，会表现为 TM 丢失。

**结合项目**

> 项目部署在 YARN 上，使用 Application 模式。日志通过 YARN 查看，存活检查依赖 `yarn application -list`，这都是 YARN 体系下的运维方式。项目未涉及 K8s 部署。

**面试怎么问**

1. Flink on YARN 和 on K8s 有什么区别？
   - 要点：资源调度方式、依赖分发、HA 实现（ZK vs ConfigMap）、JM 恢复方式、生态；K8s 不支持 Per-Job。
2. 了解 Flink Kubernetes Operator 吗？
   - 要点：用 CRD 声明作业；自动处理部署、升级（带 savepoint）、回滚、自动扩缩容。

---

## 1.4 执行图：StreamGraph → JobGraph → ExecutionGraph → 物理执行图

### 1.4.1 四层图概览

**是什么**

用户写的代码，要经过四层"翻译"才能在集群上跑：

| 图 | 在哪生成 | 是什么 | 主要变化 |
|---|---|---|---|
| StreamGraph | Client（Application 模式在 JM） | 代码的直接拓扑，一个算子一个节点 | 从 Transformation 列表构建 |
| JobGraph | Client（Application 模式在 JM） | 优化后的拓扑，提交给集群的数据结构 | **算子链合并**，多个算子合成一个 JobVertex |
| ExecutionGraph | JobMaster | JobGraph 的并行化版本 | **按并行度展开**，每个并行实例一个节点 |
| 物理执行图 | TaskManager | 实际运行的 Task 和数据通道 | 不是一个具体数据结构，是 Task + ResultPartition + InputGate |

- 类比：StreamGraph 是草图，JobGraph 是施工图（把能合并的工序合并），ExecutionGraph 是排班表（每道工序几个人干），物理执行图是现场真的有人在干活。

**原理**

以 `Source(p=2) → map(p=2) → keyBy → process(p=2) → sink(p=1)` 为例：

```text
 ① StreamGraph（每个算子一个 StreamNode）
    Source ──forward──▶ Map ──hash──▶ Process ──rebalance──▶ Sink

 ② JobGraph（满足条件的算子链在一起，成为一个 JobVertex）
    [Source → Map] ──hash──▶ [Process] ──rebalance──▶ [Sink]
       JobVertex A            JobVertex B             JobVertex C
    节点之间：IntermediateDataSet + JobEdge

 ③ ExecutionGraph（按并行度展开）
    ExecutionJobVertex A          ExecutionJobVertex B        ExecutionJobVertex C
    ┌ ExecutionVertex A0 ┐ ───┬──▶ ExecutionVertex B0 ───┐
    │                    │    ╳                          ├──▶ ExecutionVertex C0
    └ ExecutionVertex A1 ┘ ───┴──▶ ExecutionVertex B1 ───┘
    节点之间：IntermediateResult / IntermediateResultPartition
    每个 ExecutionVertex 的每次运行 = 一个 Execution（attempt）

 ④ 物理执行图（TaskManager 上）
    Task A0 [ResultPartition(2个Subpartition)] ──▶ Task B0 [InputGate(2个InputChannel)]
    Task A1 [ResultPartition(2个Subpartition)] ──▶ Task B1 [InputGate(2个InputChannel)]
```

- StreamGraph 中的 keyBy、rebalance 这类分区操作不是节点，而是边上的属性（虚拟分区节点）。
- JobGraph 是 Client 与集群之间的契约：提交的就是它（序列化后）。
- ExecutionGraph 是 JobMaster 调度和容错的核心：每个 Execution 有自己的状态（CREATED、DEPLOYING、RUNNING……），失败重启就是创建新的 Execution attempt。

**怎么用 / 关键参数**

- 查看执行计划：`env.getExecutionPlan()` 输出 JSON，可以粘到官方的 plan visualizer 查看；Web UI 的作业 DAG 展示的是 JobGraph 层级（算子链合并后的节点）。
- 1.20 中，算子 ID（OperatorID）由 `uid()` 决定；没设置 uid 时，按拓扑结构自动生成哈希。JobVertexID 由链头算子决定。状态恢复按算子 ID 匹配（详见状态容错章）。

**常见坑**

- 没设 `uid()`：改了拓扑（加一个算子、改算子链）后，自动生成的算子 ID 变化，从 checkpoint/savepoint 恢复时状态对不上，要么失败，要么需要 `--allowNonRestoredState` 丢状态。
- 误以为 Web UI 上一个方框就是一个算子：其实是一个算子链（JobVertex），里面可能包含多个算子。

**结合项目**

> 项目核心作业的算子都设置了 uid，保证拓扑调整后能按算子 ID 从 checkpoint 恢复；部分作业没设，属于待改进点——这些作业一旦改了拓扑，巡检脚本用最新 checkpoint 拉起时可能出现状态无法映射的问题。诊断脚本通过 REST API 采集指标时，也是按 JobGraph 的 vertex 粒度（`/jobs/:jobid/vertices/:vertexid/...`）获取数据的。

**面试怎么问**

1. Flink 的执行图有哪几层？每层做了什么？
   - 要点：StreamGraph（代码拓扑）→ JobGraph（算子链合并，Client 端生成，提交单元）→ ExecutionGraph（JM 端，按并行度展开，调度容错核心）→ 物理执行图（Task、ResultPartition、InputGate）。
2. JobGraph 在哪里生成？Application 模式有什么不同？
   - 要点：Session/Per-Job 在 Client，Application 在 JM。
3. 为什么建议给每个算子设 uid？
   - 要点：算子 ID 决定状态映射；自动生成的 ID 依赖拓扑，改代码就变，导致无法恢复状态。

---

## 1.5 并行度与 Slot

### 1.5.1 并行度的四个层级

**是什么**

- 并行度（parallelism）：一个算子同时有几个实例（subtask）在跑。
- 设置层级（优先级从高到低）：
  1. 算子级：`op.setParallelism(n)`
  2. 执行环境级：`env.setParallelism(n)`
  3. 客户端级：提交命令 `flink run -p n`
  4. 系统配置级：配置文件 `parallelism.default`（默认 1）
- 类比：公司规定（系统配置）< 部门规定（提交参数）< 项目组规定（env）< 个人安排（算子），越具体越优先。

**原理**

```text
 优先级:  算子.setParallelism  >  env.setParallelism  >  flink run -p  >  parallelism.default
 生效:    每个算子取"离它最近"的那个设置

 示例: parallelism.default=1, flink run -p 4, env 未设置
   source.setParallelism(2)   → 2
   map(...)                    → 4（来自 -p）
   sink.setParallelism(1)     → 1
```

- 特殊算子：
  - 非并行 Source（旧 `SourceFunction` 非 Parallel 版本）只能是 1。
  - `windowAll`、`global` 分区后的算子等，实际并行度只能是 1。
- 自适应调度器（`jobmanager.scheduler: adaptive`）下，实际并行度可能低于设置值（资源不够时降级运行）。Reactive Mode 下并行度随 TM 数量自动变化。

**怎么用 / 关键参数**

```java
env.setParallelism(4);                               // 环境级
stream.map(new MyMap()).setParallelism(8)            // 算子级
      .uid("my-map").name("my-map");
```

- 经验：Kafka Source 的并行度一般等于或整除 topic 分区数；多于分区数的 subtask 会空闲。

**常见坑**

- 代码里写死 `env.setParallelism`，导致提交时 `-p` 不生效（代码优先级更高）。
- Source 并行度大于 Kafka 分区数，多出的 subtask 空闲；如果作业用事件时间且没处理空闲源，watermark 会卡住（详见时间章）。
- 算子并行度不一致会打断算子链，引入网络传输。

**结合项目**

> 项目资料没有给出各作业的具体并行度。和并行度相关的事实是：每个 TM 2 个 slot，因此作业需要的 TM 数大致是"所需 slot 数 / 2 向上取整"（详见 1.5.3）。参与率作业把多路输入 union 后进入一个不带 keyBy 的 ProcessFunction，这个算子的并行度决定了同步 JDBC 查询的并发数，并行度设置要考虑数据库能承受的连接数。

**面试怎么问**

1. Flink 并行度怎么设置？优先级是什么？
   - 要点：算子 > env > `-p` > `parallelism.default`。
2. Kafka Source 并行度怎么设？
   - 要点：与分区数对齐；多了空闲，少了一个 subtask 读多个分区。

---

### 1.5.2 maxParallelism 与 KeyGroup

**是什么**

- maxParallelism（最大并行度）：一个有状态算子未来最多能扩到的并行度。它同时决定了 **KeyGroup 的数量**。
- KeyGroup：Keyed State 的最小迁移单位。key 先映射到 KeyGroup，KeyGroup 再分配给 subtask。
- 类比：把所有 key 先分进固定数量的"抽屉"（KeyGroup），扩缩容时搬抽屉，而不是把每个 key 重新算一遍。

**原理**

```text
 key ──hashCode()──▶ murmurHash ──% maxParallelism──▶ keyGroupId
 keyGroupId ──▶ subtaskIndex = keyGroupId * parallelism / maxParallelism

 示例: maxParallelism = 128, parallelism = 4
   KeyGroup  0 ~ 31   → subtask 0
   KeyGroup 32 ~ 63   → subtask 1
   KeyGroup 64 ~ 95   → subtask 2
   KeyGroup 96 ~ 127  → subtask 3

 扩容到 parallelism = 8：
   每个 subtask 负责 16 个 KeyGroup，按 KeyGroup 区间整体搬迁状态，
   状态文件按 KeyGroup 组织，恢复时每个 subtask 只读自己的区间。
```

- 默认值：未设置时，按 `算子并行度 × 1.5` 向上取 2 的幂，再限制在 `[128, 32768]` 区间。例如并行度 ≤ 85 时默认 128。
- 上限 32768（2^15）。
- **maxParallelism 一旦作业带状态启动，就不能改**，否则 KeyGroup 划分变化，checkpoint/savepoint 无法恢复。
- 并行度不能超过 maxParallelism。

**怎么用 / 关键参数**

```java
env.setMaxParallelism(256);           // 全局
op.setMaxParallelism(256);            // 单个算子
```

- 配置项：`pipeline.max-parallelism`。

**常见坑**

- 没显式设置 maxParallelism，后来把并行度调大。恢复时 Flink 会沿用状态里记录的旧 maxParallelism（比如 128），如果新并行度超过它就会报错，作业起不来；如果反过来显式改成别的值，则 KeyGroup 划分不兼容，同样无法恢复。稳妥做法是首次上线就显式设置一个留足余量的值。
- maxParallelism 设得过大：KeyGroup 太多，状态元数据和 checkpoint 开销增加，RocksDB 下影响较小但仍有开销。
- 并行度不是 maxParallelism 的约数时，各 subtask 分到的 KeyGroup 数不完全相等，会有轻微不均。

**结合项目**

> Top1 去重作业 `keyBy(gateway_id)` + MapState，State TTL 90 天，状态要长期保留，后续扩容几乎是必然的。这类作业应在首次上线时就显式设置 maxParallelism，并给算子设 uid，否则以后调整并行度、用 checkpoint 恢复时可能对不上。资料中没有说明项目是否显式设置了 maxParallelism（待确认）。

**面试怎么问**

1. maxParallelism 有什么用？能改吗？
   - 要点：决定 KeyGroup 数，是状态扩缩容的单位；带状态启动后不能改；默认值规则；上限 32768。
2. keyBy 后一个 key 是怎么决定发到哪个 subtask 的？
   - 要点：hashCode → murmurHash → % maxParallelism 得 KeyGroup → `keyGroup * parallelism / maxParallelism` 得 subtask。

---

### 1.5.3 Slot 共享与一个作业需要多少 slot

**是什么**

- Slot 共享（Slot Sharing）：同一个作业中、属于同一个 slot sharing group 的不同算子的 subtask，可以放在同一个 slot 里。
- 默认所有算子都在名为 `default` 的组里，所以一个 slot 可以容纳整条流水线（每个 JobVertex 各一个 subtask）。
- 类比：一个工位上可以同时放"切菜、炒菜、装盘"三道工序的人，而不是每道工序单独占一个工位。

**原理**

```text
 作业: Source(p=2) → Map(p=2) → KeyedProcess(p=4) → Sink(p=2)，都在 default 组

            Slot 1           Slot 2           Slot 3           Slot 4
          ┌─────────┐      ┌─────────┐      ┌─────────┐      ┌─────────┐
          │Source 0 │      │Source 1 │      │         │      │         │
          │Map 0    │      │Map 1    │      │         │      │         │
          │KProc 0  │      │KProc 1  │      │KProc 2  │      │KProc 3  │
          │Sink 0   │      │Sink 1   │      │         │      │         │
          └─────────┘      └─────────┘      └─────────┘      └─────────┘
          所需 slot = 组内最大并行度 = 4
```

- 好处：
  - slot 数 = 最大并行度，不用把所有算子的并行度加起来，好算。
  - 资源利用更均衡：轻量算子（Source/Map）和重量算子（窗口/聚合）放在一起，避免有的 slot 闲、有的 slot 忙。
  - 上下游在同一 slot（同一 TM）时可以走本地数据交换，减少网络开销。
- 约束：同一个 JobVertex 的两个 subtask 不能放在同一个 slot 里。

**计算公式**

```text
 所需 slot 数 = Σ（每个 slot sharing group 内的最大并行度）
 所需 TM 数   = ⌈所需 slot 数 / taskmanager.numberOfTaskSlots⌉

 示例 1: 所有算子在 default 组，最大并行度 4，每 TM 2 slot
         → slot = 4, TM = 2
 示例 2: Source/Map 在 default 组（最大并行度 2），
         KeyedProcess/Sink 在 "heavy" 组（最大并行度 4）
         → slot = 2 + 4 = 6, TM = 3
```

**怎么用 / 关键参数**

```java
stream.keyBy(...)
      .process(new HeavyFunction())
      .slotSharingGroup("heavy")      // 该算子及其下游（未单独设置时继承）进入 heavy 组
      .uid("heavy-proc");
```

- 下游算子默认继承上游的 slot sharing group（如果所有输入都来自同一组）。
- 想让 slot 在 TM 之间均匀分布，可以用相关配置（1.20 中有 `taskmanager.load-balance.mode` 等配置，旧配置 `cluster.evenly-spread-out-slots`，具体以版本文档为准，待确认）。

**常见坑**

- 设了 slotSharingGroup 后忘了它会被下游继承，导致所需 slot 比预期多很多，YARN 资源不够作业起不来。
- 不同组的算子不能链在一起（算子链条件之一是同组）。
- 一个 slot 里放了太多重算子，CPU 争抢严重。此时可以用 slot sharing group 把重算子隔离出去。

**结合项目**

> 项目每个 TM 2 个 slot。如果作业使用默认的 slot 共享组，最大并行度为 N，就需要 N 个 slot、⌈N/2⌉ 个 TM，每个 TM 3G，YARN 上该作业总内存约为 1G（JM）+ ⌈N/2⌉ × 3G。资料中未提及项目使用自定义 slotSharingGroup。

**面试怎么问**

1. 一个作业需要多少个 slot？
   - 要点：默认同一共享组，等于最大并行度；多个组则把各组最大并行度相加。
2. 什么是 slot 共享？有什么好处？
   - 要点：同作业不同算子的 subtask 可共用一个 slot；简化资源计算、负载均衡、本地数据交换；同一 JobVertex 的 subtask 不能在同一 slot。
3. slot 和并行度是什么关系？
   - 要点：slot 是 TM 的静态资源能力；并行度是作业运行时的动态并发数；并行度受可用 slot 数约束。

---

## 1.6 算子链（Operator Chain）

### 1.6.1 链接条件与好处

**是什么**

- 算子链：把多个满足条件的相邻算子合并成一个 Task，在同一个线程里串行执行。
- 合并后，上游算子处理完一条数据，直接以方法调用的方式交给下游算子，不经过序列化、网络缓冲和线程切换。
- 类比：流水线上相邻的两道工序由同一个人连着做，不用把半成品打包、放上传送带、再拆包。

**原理**

```text
 未链接：                                 链接后：
  Task1[Source] ─序列化→buffer→网络/本地→   Task1[ Source → Map → Filter ]
  Task2[Map]    ─序列化→buffer→……→                 （同一线程，直接方法调用）
  Task3[Filter]

 链内传递：Source.collect(record) → ChainingOutput → Map.processElement(record)
```

上下游能链在一起，需要**同时**满足（以 1.20 的判断逻辑为准）：

1. 下游算子只有一个输入（入边数为 1）。
2. 上下游并行度相同。
3. 上下游在同一个 slot sharing group。
4. 分区方式是 forward（`ForwardPartitioner`）。
5. 数据交换模式不是批模式下的 blocking。
6. 下游算子的链接策略允许被链到前面（`ALWAYS`），上游算子允许后面链接（`ALWAYS` 或 `HEAD`，Source 还有 `HEAD_WITH_SOURCES`）。
7. 作业没有全局禁用算子链。

```text
 ChainingStrategy
   ALWAYS   可以和前后都链（大多数算子默认值）
   HEAD     不能链到上游，但可以作为链头让下游链上来（老的 Source 默认）
   NEVER    不和任何算子链
   HEAD_WITH_SOURCES  可作为链头，并可与多个 Source 链在一起（多输入场景）
```

**好处**

- 减少线程切换和线程数。
- 减少序列化/反序列化。
- 减少数据在缓冲区之间的交换，降低延迟、提高吞吐。
- 减少 Task 数，降低调度开销。

**怎么用 / 关键参数**

```java
env.disableOperatorChaining();                  // 全局禁用（一般只在排查问题时用）

stream.map(new A()).uid("a")
      .map(new B()).uid("b").startNewChain()    // B 开始一条新链：A 和 B 断开，B 可与后续链接
      .map(new C()).uid("c").disableChaining()  // C 不与前后任何算子链接
      .map(new D()).uid("d");
```

```text
 结果：[A] → [B] → [C] → [D]
   startNewChain()   只断开"和上游"的链接
   disableChaining() 断开"和上下游"的链接
```

**常见坑**

- 链太长：一个 Task 里串了很多重算子，单线程成为瓶颈，Web UI 上只能看到整个链的 busy，看不出是哪个算子慢。排查时可临时 `disableChaining()` 把可疑算子拆出来观察。
- 链内对象传递：默认不开启对象复用时，链内传递会对记录做一次拷贝以保证安全；`env.getConfig().enableObjectReuse()` 可以省掉拷贝，但要求用户代码不修改、不缓存输入对象，否则会出现诡异的数据错乱。
- 改变算子链会改变 JobVertex 的划分。只要每个算子都设置了 uid，状态按算子 ID 映射，拆链/合链一般不影响恢复；没设 uid 则可能出问题。
- 并行度不一致或 slotSharingGroup 不同，链会被悄悄打断，引入额外网络传输。

**结合项目**

> 汇总作业做了两次 keyBy（先按设备、再按分组 key），每次 keyBy 都是 hash 分区，必然打断算子链，作业因此至少被切成三段 Task。参与率作业把多路输入 union 后进入 ProcessFunction，union 后的算子有多个上游输入，同样不能链接，它会和上游形成独立的 Task。项目中没有提到使用 `disableChaining` / `startNewChain`。

**面试怎么问**

1. 什么是算子链？什么情况下算子能链在一起？
   - 要点：多个算子合成一个 Task 同线程执行；条件：并行度相同、forward 分区、同一 slot 共享组、下游单输入、链接策略允许、未全局禁用。
2. 算子链有什么好处？什么时候要禁用？
   - 要点：减少序列化、线程切换、网络传输；排查性能瓶颈时、单个链 CPU 过重时、需要把重算子隔离到不同 slot 时拆链。
3. `startNewChain` 和 `disableChaining` 有什么区别？
   - 要点：前者只和上游断开；后者和上下游都断开。

---

## 1.7 分区策略

### 1.7.1 八种分区策略

**是什么**

- 分区策略（Partitioner）决定上游 subtask 的一条数据发给下游哪个（哪些）subtask。
- 它只在上下游 Task 之间（即算子链断开处）起作用，链内不涉及分区。
- 类比：快递分拣中心的分拣规则——按地址分（keyBy）、按顺序轮流分（rebalance）、每个站点都发一份（broadcast）。

**原理**

```text
 上游 2 个 subtask (U0, U1)，下游 4 个 subtask (D0..D3)

 forward     U0 → D0, U1 → D1                   一对一，要求并行度相同，可链接
 rebalance   U0 → D0,D1,D2,D3,D0...（轮询）     全局轮询，起点随机，all-to-all
 rescale     U0 → D0,D1；U1 → D2,D3（局部轮询）  只连部分下游，pointwise
 shuffle     U0 → 随机 Di                        随机均匀，all-to-all
 broadcast   U0 → D0,D1,D2,D3（每条都发）        每个下游都收到全量
 keyBy       Ui → hash(key) 对应的 Dj            同 key 必到同一 subtask
 global      U0,U1 → D0                          全部发到下游第 0 个 subtask
 custom      Ui → 用户 Partitioner 返回的 Dj      自定义规则
```

| 策略 | API | 实现类 | 连接模式 | 典型场景 |
|---|---|---|---|---|
| forward | `forward()`，同并行度默认 | ForwardPartitioner | POINTWISE | 链内/一对一传递 |
| rebalance | `rebalance()`，不同并行度默认 | RebalancePartitioner | ALL_TO_ALL | 打散数据倾斜、改并行度 |
| rescale | `rescale()` | RescalePartitioner | POINTWISE | 并行度成倍变化，希望少建连接、多走本地 |
| shuffle | `shuffle()` | ShufflePartitioner | ALL_TO_ALL | 随机打散（很少用） |
| broadcast | `broadcast()` | BroadcastPartitioner | ALL_TO_ALL | 小数据量的规则/配置/维表下发 |
| keyBy | `keyBy(...)` | KeyGroupStreamPartitioner | ALL_TO_ALL | 按 key 聚合、去重、有状态计算 |
| global | `global()` | GlobalPartitioner | ALL_TO_ALL | 全局汇总到单点（慎用） |
| custom | `partitionCustom(partitioner, keySelector)` | CustomPartitionerWrapper | ALL_TO_ALL | 自定义路由，如热点 key 特殊处理 |

- 默认规则：没有显式指定分区时，上下游并行度相同用 forward，不同用 rebalance。
- 显式用 forward 但上下游并行度不同，会直接报错。
- rescale vs rebalance：rebalance 是每个上游对所有下游轮询，连接数 = 上游 × 下游；rescale 是每个上游只对一组下游轮询，连接少，且 Flink 调度时倾向把同一组放到同一 TM，可走本地交换。
- `keyBy` 严格来说不是"分区"后的普通流，而是返回 `KeyedStream`，下游可以使用 Keyed State 和定时器。分配规则见 1.5.2（KeyGroup）。

**怎么用 / 关键参数**

```java
// 自定义分区：热点设备单独路由（示例）
stream.partitionCustom(
    (Partitioner<String>) (key, numPartitions) ->
        Math.abs(key.hashCode() % numPartitions),
    record -> record.getGatewayId());
```

- `partitionCustom` 之后得到的是普通 DataStream，不是 KeyedStream，下游不能用 Keyed State。

**常见坑**

- keyBy 的 key 用了没有稳定 `hashCode()` 的类型（如数组、没重写 hashCode 的 POJO、枚举在不同 JVM 中 hashCode 可能不同），同一个 key 可能被分到不同 subtask，状态错乱。
- keyBy 热点导致数据倾斜：一个 subtask 忙死，其他闲着，表现为反压（处理方法见调优章）。
- global 会把所有数据压到一个 subtask，成为单点瓶颈。
- broadcast 的数据会在每个下游 subtask 各存一份，数据量大时内存占用 = 数据量 × 下游并行度。
- rebalance 能解决数据倾斜，但无法用于有状态的按 key 计算。

**结合项目**

> - keyBy：Top1 去重按 `gateway_id` keyBy，保证同一网关的数据进同一个 subtask，配合 MapState 去重；汇总作业先按设备 keyBy、再按分组 key keyBy，两次 hash 分区。
> - broadcast：VPP 的维表关联用"周期刷新维表的自定义 Source + 广播流"，维表更新通过 broadcast 下发给主流算子的每个 subtask，每个 subtask 在本地 HashMap 里各存一份。
> - 默认 forward / rebalance：参与率作业多路 union 后进入不带 keyBy 的 ProcessFunction，分区方式由上下游并行度是否一致决定（一致走 forward，不一致走 rebalance）。
> - 注意区分：Kafka sink 按 `gateway_id` 作为 key 分区，这是 **Kafka Producer 的分区**（决定写入 topic 的哪个 partition），不是 Flink 的 Partitioner，它保证同一网关的数据在 Kafka 里有序，方便下游消费时按网关保持顺序。

**面试怎么问**

1. Flink 有哪些分区策略？
   - 要点：forward、rebalance、rescale、shuffle、broadcast、keyBy、global、custom；默认同并行度 forward、不同 rebalance。
2. rebalance 和 rescale 有什么区别？
   - 要点：全局轮询 vs 局部轮询；all-to-all vs pointwise；rescale 连接少、更多本地传输。
3. keyBy 后数据是怎么分配的？为什么 key 的 hashCode 必须稳定？
   - 要点：KeyGroup 机制；hashCode 不稳定会导致同一 key 分到不同 subtask，状态错乱。

---

## 1.8 数据交换与网络栈

### 1.8.1 ResultPartition 与 InputGate

**是什么**

- 上游 Task 的输出叫 **ResultPartition**，按下游 subtask 个数切成多个 **ResultSubpartition**，每个对应一个下游接收者。
- 下游 Task 的输入叫 **InputGate**，里面有多个 **InputChannel**，每个对应一个上游 subtask。
- 类比：上游是多个分拣口（Subpartition），下游是多个收货口（InputChannel），一对分拣口和收货口之间是一条"虚拟通道"。

**原理**

```text
   上游 Task A0                                         下游 Task B0
  ┌───────────────────────────┐                        ┌──────────────────────────┐
  │ 算子 → RecordWriter        │                        │ InputGate                 │
  │   │ 序列化到 Buffer         │                        │  ├ InputChannel(from A0)  │
  │   ▼ 按分区器选择 channel    │                        │  └ InputChannel(from A1)  │
  │ ResultPartition            │   本地: LocalInputChannel  │          │                │
  │  ├ Subpartition→B0 [buf][buf] ──────────────────────▶ │          ▼ 反序列化        │
  │  └ Subpartition→B1 [buf]   │   远程: Netty TCP         │   算子.processElement()    │
  └───────────────────────────┘    → RemoteInputChannel   └──────────────────────────┘

 同一 TM 内：LocalInputChannel 直接从上游 Subpartition 读取 Buffer，不走网络
 跨 TM：     Netty 发送，同一对 TM 之间的多个逻辑通道复用同一个 TCP 连接
```

- 数据在链外传输一定要序列化成二进制写进 Buffer，即使上下游在同一个 TM（本地交换也要序列化，只是省掉了网络）。
- 流模式下默认是 **Pipelined** 类型的 ResultPartition：边产生边消费；批模式是 **Blocking**：上游写完下游再读。

**常见坑**

- 误以为同一 TM 内的数据交换没有开销：仍有序列化/反序列化，只有算子链才能完全避免。
- 上下游并行度都很大且 all-to-all 时，逻辑通道数 = 上游并行度 × 下游并行度，网络 buffer 需求随之增长，可能报网络 buffer 不足。

**结合项目**

> 本项目未涉及网络栈参数的专门调整。和项目相关的一点：汇总作业两次 keyBy 都是 all-to-all 连接，每次 keyBy 都会在上下游之间建立"上游并行度 × 下游并行度"个逻辑通道。

**面试怎么问**

1. Flink 上下游 Task 之间数据是怎么传的？
   - 要点：RecordWriter 序列化进 Buffer → ResultSubpartition → 本地走 LocalInputChannel、远程走 Netty → InputChannel → 反序列化 → 算子处理。

---

### 1.8.2 NetworkBuffer、缓冲池与 bufferTimeout

**是什么**

- NetworkBuffer：网络传输的基本单位，底层是一块 MemorySegment（默认 32KB）。
- NetworkBufferPool：每个 TM 一个，管理整个 TM 的网络内存。
- LocalBufferPool：每个 ResultPartition / InputGate 一个，从 NetworkBufferPool 借 Buffer。
- bufferTimeout：Buffer 没写满时，最多等多久就强制发送，平衡延迟和吞吐。

**原理**

```text
 TaskManager 网络内存（taskmanager.memory.network.*）
 ┌──────────────────────────── NetworkBufferPool ──────────────────────────────┐
 │  [seg][seg][seg][seg][seg][seg][seg][seg][seg][seg] ...  每个 segment 32KB   │
 └─────────┬──────────────────────┬──────────────────────┬────────────────────┘
           ▼                      ▼                      ▼
   LocalBufferPool          LocalBufferPool         LocalBufferPool
   (Task A 输出分区)         (Task B InputGate)       (Task C 输出分区)

 何时把 Buffer 发出去？
   ① Buffer 写满
   ② bufferTimeout 到期（默认 100ms，由后台 OutputFlusher 定时 flush）
   ③ 遇到 checkpoint barrier 等事件，需要立即 flush
```

- `bufferTimeout` 取值：
  - 默认 100ms。
  - `0`：每条记录都 flush，延迟最低，吞吐差。
  - `-1`：只在 Buffer 满时发送，吞吐最高，低流量时延迟可能很大。
- Buffer Debloating（1.14+）：根据下游实际消费能力动态调小 Buffer 的有效大小，减少"在途数据"量，让 barrier 更快到达。开关 `taskmanager.network.memory.buffer-debloat.enabled`，默认关闭。

**怎么用 / 关键参数**

```java
env.setBufferTimeout(100);   // 毫秒
```

| 参数 | 含义 | 默认值 |
|---|---|---|
| `taskmanager.memory.segment-size` | 每个 Buffer 大小 | 32kb |
| `taskmanager.memory.network.fraction` | 网络内存占 Flink 总内存比例 | 0.1 |
| `taskmanager.memory.network.min` | 网络内存下限 | 64mb |
| `taskmanager.memory.network.max` | 网络内存上限 | 版本间有调整（待确认） |
| `taskmanager.network.memory.buffers-per-channel` | 每个输入通道独占 Buffer 数 | 2 |
| `taskmanager.network.memory.floating-buffers-per-gate` | 每个 InputGate 浮动 Buffer 数 | 8 |
| `taskmanager.network.memory.buffer-debloat.enabled` | 是否开启 Buffer Debloating | false |

**常见坑**

- 报错 `Insufficient number of network buffers`：并行度大、all-to-all 连接多，网络内存不够，需要调大网络内存相关参数。
- 盲目调大网络内存：在途数据变多，反压时 barrier 排队更久，aligned checkpoint 更慢。
- 低流量作业延迟偏高约 100ms，是 bufferTimeout 造成的，正常现象。

**结合项目**

> 本项目未涉及。

**面试怎么问**

1. Flink 的数据是攒批发送还是逐条发送？延迟怎么控制？
   - 要点：按 Buffer（默认 32KB）批量发送；满了或 bufferTimeout（默认 100ms）到期发送；setBufferTimeout 调节延迟与吞吐。
2. 遇到 "Insufficient number of network buffers" 怎么办？
   - 要点：网络内存不足；调大 network fraction/min/max；减少 all-to-all 并行度。

---

### 1.8.3 Credit-based 流控

**是什么**

- Credit（信用）：下游告诉上游"我还有几个空闲 Buffer 能接收你的数据"。上游只有拿到 credit 才发送。
- 从 Flink 1.5 开始引入，取代了早期基于 TCP 的反压。
- 类比：仓库（下游）先告诉工厂（上游）"我还有 3 个空位"，工厂最多送 3 车货；仓库腾出位置再给新的额度。不会出现货车堵在门口、把整条路都堵死的情况。

**原理**

先看旧方式为什么不行：

```text
 1.5 之前：基于 TCP 的反压
   TM1 ═══════════ 一条 TCP 连接（多路复用）═══════════▶ TM2
       通道1: A0 → B0（B0 处理慢，Buffer 用光）
       通道2: A1 → B1（B1 很快）
   B0 没有 Buffer → Netty 停止从 socket 读 → TCP 接收窗口满
   → 整条 TCP 连接被阻塞 → 通道2 也发不出去（"一个慢，全部堵"）
   → checkpoint barrier 也被堵在 TCP 里
```

Credit-based 的做法：

```text
   上游 ResultSubpartition                    下游 RemoteInputChannel
   ┌──────────────────┐                      ┌───────────────────────────┐
   │ 待发 Buffer 队列   │                      │ 独占 Buffer: 2 个（每通道）  │
   │ [b1][b2][b3][b4]  │                      │ 浮动 Buffer: 从 InputGate   │
   │ backlog = 4       │                      │   共享池按需申请（每 Gate 8 个）│
   └────────┬─────────┘                      └─────────────┬─────────────┘
            │ ② 有 credit 才发：b1 + backlog=3               │
            │────────────────────────────────────────────▶ │
            │                                              │ ③ 根据 backlog 申请浮动 Buffer
            │ ① / ④ AddCredit(n)：告诉上游可用 Buffer 数     │
            │◀──────────────────────────────────────────── │
   credit = 0 → 这条逻辑通道停止发送；同一 TCP 连接上的其他通道照常
```

- 步骤：
  1. 下游通道初始化时把独占 Buffer 数作为初始 credit 告诉上游。
  2. 上游每发送一个 Buffer 消耗一个 credit，同时附带 backlog（自己还积压了多少 Buffer）。
  3. 下游根据 backlog 向 InputGate 的浮动 Buffer 池申请更多 Buffer，申请到后再通告新的 credit。
  4. 下游处理完数据、释放 Buffer 后，继续通告 credit。
- 效果：反压被精确限制在单条逻辑通道上，TCP 连接永远不会被堵死；barrier 等事件也能正常传输（事件不消耗 credit 的细节以源码为准，待确认）。
- 1.16 引入 overdraft buffer（`taskmanager.network.memory.max-overdraft-buffers-per-gate`），允许 Task 在输出 Buffer 耗尽时"透支"少量 Buffer 处理完当前记录，帮助 unaligned checkpoint 更快响应（默认值待确认）。

**怎么用 / 关键参数**

- 默认开启，一般无需配置。主要可调的是 `buffers-per-channel` 和 `floating-buffers-per-gate`（见 1.8.2）。

**常见坑**

- 把 credit-based 流控理解为"消除了反压"：它只是让反压更精确、更快传递，下游慢依然会让上游停下来。
- 独占 Buffer 调太大：每个通道都要独占，通道数多时总内存需求暴涨。

**结合项目**

> 本项目未涉及（未对流控参数做调整）。

**面试怎么问**

1. 讲讲 Flink 的 credit-based 流控。
   - 要点：下游通告 credit（可用 Buffer 数），上游有 credit 才发，并附带 backlog；下游按 backlog 申请浮动 Buffer；反压限制在单个逻辑通道，不阻塞 TCP 连接。
2. 为什么 1.5 之前的基于 TCP 的反压有问题？
   - 要点：多路复用的 TCP 连接，一个通道慢会堵死所有通道；barrier 也被堵。

---

## 1.9 反压（Backpressure）

### 1.9.1 原理：如何产生与传播

**是什么**

- 反压：下游处理速度跟不上上游发送速度时，下游"顶住"上游，让上游降速，压力一路传回 Source，最终 Source 降低读取速度。
- 它是一种保护机制，不是错误：避免数据在内存里无限堆积导致 OOM。
- 类比：高速出口堵车，车一路排队排回到入口，入口开始限流。

**原理**

```text
 Source ──▶ Map ──▶ KeyedProcess(慢!) ──▶ Sink

 ① KeyedProcess 处理慢，InputGate 的 Buffer 都被占满，不再通告 credit
 ② Map 的输出 Subpartition 拿不到 credit，Buffer 积压在输出队列
 ③ Map 的 LocalBufferPool 被用光，RecordWriter 申请不到新 Buffer
    → Map 的 Task 线程阻塞在"等待输出 Buffer"上 → Map 被标记为 backpressured
 ④ Map 不再消费自己的输入，Map 的 InputGate 也满了
 ⑤ 同样的过程传到 Source → Source 停止拉取 → Kafka 消费延迟（lag）上升

 本地交换（同 TM）: 没有 credit 交互，直接表现为共享的 Buffer 不可用，效果相同
 远程交换（跨 TM）: 通过 credit = 0 传递
```

- 反压的源头（瓶颈）常见原因：
  - 下游 Sink 写外部系统慢（数据库、OLAP 写入抖动）。
  - 算子里做同步外部调用（同步 JDBC、HTTP）。
  - 数据倾斜：某个 subtask 分到的 key 特别多。
  - GC 频繁或 Full GC、CPU 不足。
  - 状态大，RocksDB 读写慢。
  - 并行度不足。

**常见坑**

- 把反压当成问题本身去"消除"：要找的是瓶颈算子，反压只是症状。
- 看到 Source 被反压就去调 Source：Source 反压说明下游有瓶颈，问题不在 Source。

**结合项目**

> 结合项目可以分析几处潜在的反压点（属于分析，不代表线上一定出现过）：参与率作业在 ProcessFunction 里做同步 JDBC 查询，虽然配了本地 LRU 缓存，但缓存未命中时会阻塞 Task 线程；201 作业使用 Async I/O（unorderedWait，capacity 8），当在途请求达到 8 个时算子会阻塞，等待有结果返回，这也会形成反压；下游 StarRocks Stream Load 写入如果变慢，Sink 会成为瓶颈。

**面试怎么问**

1. 什么是反压？Flink 的反压是怎么传播的？
   - 要点：下游慢 → 下游 Buffer 满 → credit 为 0 → 上游输出 Buffer 积压 → 上游阻塞在申请 Buffer → 继续向上传递到 Source。
2. 产生反压的常见原因？
   - 要点：Sink 慢、同步外部调用、数据倾斜、GC、状态访问慢、并行度不足。

---

### 1.9.2 定位：Web UI 与指标

**是什么**

- 1.13 起，Flink 的反压检测基于 Task 级指标，不再依赖线程栈采样，开销更低、更准确。
- 三个核心指标，每秒累计值，三者之和约为 1000ms：
  - `backPressuredTimeMsPerSecond`：每秒有多少毫秒在等待输出 Buffer（被下游顶住）。
  - `busyTimeMsPerSecond`：每秒有多少毫秒在真正处理数据。
  - `idleTimeMsPerSecond`：每秒有多少毫秒在等输入（没数据可处理）。

**原理**

```text
 Web UI → Job → 点击某个 vertex → BackPressure 页签
   反压比例 = backPressuredTimeMsPerSecond / 1000
     OK   : 0%  ~ 10%
     LOW  : 10% ~ 50%
     HIGH : 50% ~ 100%
 作业 DAG 上的节点也会按 busy / backpressured 比例着色，一眼能看出忙和被压的节点

 定位瓶颈的规则：
   Source(HIGH 反压) → Map(HIGH 反压) → KeyedProcess(busy 100%, 反压 0%) → Sink(idle 高)
                                         ▲
                              瓶颈 = 第一个"不被反压、但 busy 很高"的节点
   它的上游都被反压，它的下游都比较空闲
```

- 辅助指标（Task 级，`buffers` 下）：
  - `outPoolUsage`：输出 Buffer 池使用率，高说明发不出去（被下游压）。
  - `inPoolUsage`：输入 Buffer 池使用率，高说明处理不过来。
  - `floatingBuffersUsage` / `exclusiveBuffersUsage`：区分是所有通道都满（整体慢）还是部分通道满（数据倾斜）。
- 1.15 起还细分了 soft / hard backpressure 等指标（如 `softBackPressuredTimeMsPerSecond`、`hardBackPressuredTimeMsPerSecond`），具体含义以官方 metrics 文档为准（待确认）。
- 火焰图：`rest.flamegraph.enabled: true`（默认 false）后，Web UI 可查看 Task 的 CPU 火焰图，找出瓶颈算子里具体慢在哪个方法。
- REST API：`/jobs/:jobid/vertices/:vertexid/backpressure`。

**怎么用 / 关键参数**

- 排查步骤：
  1. Web UI 看 DAG，找出被反压的节点和 busy 高的节点。
  2. 找到瓶颈节点后，看它各个 subtask 的 busy 是否均衡：不均衡 → 数据倾斜；均衡 → 整体能力不足。
  3. 如果瓶颈节点是一个长算子链，临时 `disableChaining` 拆开，定位到具体算子。
  4. 看该 TM 的 GC、CPU、外部系统响应时间；开火焰图看热点方法。
  5. 同时观察 Source 的消费延迟（Kafka lag）。

**常见坑**

- 只看一个时间点：反压可能是周期性的（比如 checkpoint 时、整点高峰），要看趋势。
- 以为 busy 100% 一定是计算慢：同步阻塞调用（等数据库返回）也算在 busy 里，因为 Task 线程被占着。
- 算子链里只能看到整条链的指标，看不出链内哪个算子慢。

**结合项目**

> 项目有诊断脚本，通过 Flink REST API 采集内存、GC、反压、checkpoint 和异常历史，并给出内存扩缩容建议。反压数据就是从 vertex 级的 REST 接口获取的，等价于 Web UI 的 BackPressure 页签，但可以批量巡检所有作业，不用逐个点开。

**面试怎么问**

1. 线上作业出现反压，怎么定位？
   - 要点：Web UI 看 backpressure 和 busy；找第一个不被反压但 busy 高的节点；看 subtask 是否倾斜；拆链；看 GC / 外部系统 / 火焰图；看 Kafka lag。
2. `backPressuredTimeMsPerSecond` 和 `busyTimeMsPerSecond` 分别代表什么？
   - 要点：等待输出 Buffer 的时间 vs 真正处理数据的时间；加上 idle 约等于 1000ms。
3. 1.13 前后反压监控有什么变化？
   - 要点：之前靠线程栈采样（看线程是否卡在申请 Buffer），开销大；之后基于 Task 指标统计。

---

### 1.9.3 反压与 checkpoint 的关系

**是什么**

- 反压会拖慢 checkpoint；checkpoint 超时又可能让作业失败重启。两者互相影响，是线上最常见的连锁故障之一。

**原理**

```text
 barrier 和数据在同一个 Buffer 队列里排队，不能"插队"（aligned checkpoint）

  Source ─[barrier n]─▶ ... [d][d][d][d][d][d] ... ─▶ 瓶颈算子
                         ▲ 反压时这些在途数据消化得很慢
  barrier 必须等前面的数据都处理完才能到达 → 端到端 checkpoint 时间变长

 多输入算子的 barrier 对齐（EXACTLY_ONCE）：
   通道1 已收到 barrier → 暂停读取通道1，等待通道2
   通道2 被反压，barrier 迟迟不到 → 对齐时间变长 → 通道1 被阻塞又加剧反压

 最终：checkpoint 超过超时时间 → 失败 → 失败次数超过可容忍值 → 作业 failover
```

- 缓解手段（细节见状态容错章、调优章）：
  - 根本办法：解决瓶颈，消除反压。
  - Unaligned Checkpoint（1.11+）：barrier 可以越过在途数据，把在途数据一起存进 checkpoint；仅支持 EXACTLY_ONCE 模式。
  - Buffer Debloating：减少在途数据量，让 barrier 更快到达。
  - 适当增大 checkpoint 超时时间、可容忍失败次数。
- AT_LEAST_ONCE 模式下不做 barrier 对齐（先到的 barrier 不阻塞通道），对齐阻塞没有了，但 barrier 仍要排在在途数据后面，反压时 checkpoint 依然会变慢。
- 反方向：checkpoint 也可能引起短暂反压，比如同步快照阶段占用 Task 线程、全量 checkpoint 时磁盘和网络 IO 打满。

**常见坑**

- 反压时只调大 checkpoint 超时，不解决瓶颈：checkpoint 越来越慢，失败恢复时要重放的数据也越来越多。
- 可容忍失败次数设为 0 时，一次 checkpoint 超时就触发作业重启，重启后要追数据，反压更严重，可能陷入"重启 → 追数 → 反压 → 超时 → 重启"的循环。

**结合项目**

> 项目 checkpoint 间隔 3 分钟、超时 180s、minPause 30s、可容忍失败次数 0。这意味着：一旦反压导致 checkpoint 超过 180s，作业就会触发 failover，按 `fixedDelayRestart(6, 30s)` 重启；6 次用完后作业失败，再由每 10 分钟一次的巡检脚本从 S3 上最新完整 checkpoint 拉起。所以对本项目而言，反压不只是"延迟变大"，而是会直接演变成作业重启。VPP 作业是 EXACTLY_ONCE，多输入算子（如广播流 connect 主流）存在 barrier 对齐；201、日志等作业是 AT_LEAST_ONCE，没有对齐阻塞，但反压时 checkpoint 同样会变慢。诊断脚本同时采集反压和 checkpoint 指标，可以把两者关联起来看。

**面试怎么问**

1. 反压对 checkpoint 有什么影响？
   - 要点：barrier 排在在途数据后面，到达变慢；多输入对齐时间变长；超时失败；可能触发 failover。
2. 怎么缓解反压导致的 checkpoint 超时？
   - 要点：先解决瓶颈；Unaligned Checkpoint；Buffer Debloating；调整超时和可容忍失败次数。
3. AT_LEAST_ONCE 和 EXACTLY_ONCE 在反压时的 checkpoint 表现有什么不同？
   - 要点：前者不对齐、不阻塞通道，后者对齐时会阻塞已收到 barrier 的通道；两者都受在途数据影响。

---

## 1.10 Task 生命周期与 RichFunction 生命周期

### 1.10.1 作业与 Task 的状态机

**是什么**

- 作业（Job）有自己的状态，作业里每个 subtask 的每次执行（Execution）也有自己的状态。
- Web UI 上看到的 RUNNING / FAILED / RESTARTING 等，就是这些状态。

**原理**

```text
 Execution（单个 subtask 的一次执行）状态机
   CREATED → SCHEDULED → DEPLOYING → INITIALIZING → RUNNING → FINISHED
                                         │              │
                                         │              ├──▶ CANCELING → CANCELED
                                         └──────────────┴──▶ FAILED

   CREATED      ExecutionGraph 中刚创建
   SCHEDULED    已申请 slot，等待分配
   DEPLOYING    已分配 slot，正在发往 TM
   INITIALIZING TM 上已启动，正在恢复状态、执行 initializeState / open
   RUNNING      正在处理数据
   FINISHED     输入结束且正常完成（有界流）

 Job 状态机（简化）
   INITIALIZING → CREATED → RUNNING ──────────────────────────▶ FINISHED
                               │  ▲
                   任务失败     ▼  │ 重启成功
                            RESTARTING
                               │ 重启次数用尽
                               ▼
                    FAILING → FAILED
   RUNNING → CANCELLING → CANCELED
   SUSPENDED：HA 下 JM 失去 leader，作业挂起，等待新 leader 接管
```

- 每次 failover，旧 Execution 被取消，新建 Execution（attempt 编号 +1）。Web UI 上能看到 attempt 号。

**常见坑**

- 作业一直卡在 CREATED / SCHEDULED：slot 不够，通常是集群资源不足。
- 卡在 INITIALIZING 很久：状态恢复慢（大状态、远程存储下载慢）或 `open()` 里做了耗时操作。
- 有界 Source 读完显示 FINISHED，不代表作业结束，其他任务可能仍在 RUNNING。

**结合项目**

> 启动时的有界引导 Source（从 StarRocks 分页补历史数据）读完后，对应 subtask 会进入 FINISHED，而消费 Kafka 的其他 subtask 继续 RUNNING。1.15 起默认支持部分任务结束后继续做 checkpoint，所以引导 Source 结束不影响后续 checkpoint。

**面试怎么问**

1. Task 有哪些状态？
   - 要点：CREATED、SCHEDULED、DEPLOYING、INITIALIZING、RUNNING、FINISHED、CANCELING、CANCELED、FAILED。
2. 作业一直处于 CREATED 或 SCHEDULED 是什么原因？
   - 要点：资源不足，slot 申请不到；检查队列资源、slot 数、slotSharingGroup 设置。

---

### 1.10.2 StreamTask 执行流程与 Mailbox 线程模型

**是什么**

- 流作业的 Task 由 `StreamTask` 驱动，它负责创建算子链、恢复状态、运行主循环、结束时清理。
- 1.10 起引入 Mailbox 线程模型：一个 Task 只有一个主线程，处理数据、触发定时器、执行 checkpoint 等动作都在这个线程里排队执行。

**原理**

```text
 TM 上的 Task 线程
 ┌───────────────────────────────────────────────────────────────────┐
 │ 1. 准备：类加载、创建 ResultPartition / InputGate                    │
 │ 2. 状态 → INITIALIZING                                              │
 │ 3. restore：构建 OperatorChain                                      │
 │      对链上每个算子：setup → initializeState(恢复状态) → open()       │
 │ 4. 状态 → RUNNING                                                   │
 │ 5. invoke：runMailboxLoop()                                         │
 │      ┌─────────────── Mailbox 主循环 ───────────────┐               │
 │      │ 有 mail？→ 执行 mail（定时器、checkpoint、     │               │
 │      │           异步结果回调等）                    │               │
 │      │ 否则    → 默认动作：处理一条输入                │               │
 │      │           processElement / processWatermark   │               │
 │      └──────────────────────────────────────────────┘               │
 │ 6. 输入结束：endInput → finish()（刷出剩余数据）                       │
 │ 7. close()：释放资源                                                │
 │ 8. 清理：释放 Buffer、网络资源                                        │
 └───────────────────────────────────────────────────────────────────┘

 其他线程只往 Mailbox 里"投信"，不直接调用算子：
   处理时间定时器线程 ──投递──▶ Mailbox ──▶ 主线程执行 onTimer()
   checkpoint 触发     ──投递──▶ Mailbox ──▶ 主线程执行 snapshotState()
   Async I/O 结果回调  ──投递──▶ Mailbox ──▶ 主线程输出结果
```

- 好处：同一个算子的 `processElement`、`onTimer`、`snapshotState` 不会并发执行，用户代码不需要加锁。在此之前靠一个全局 checkpoint lock 实现互斥，容易出错、性能也差。
- 1.14（FLIP-147）把算子的"结束"拆成 `finish()` 和 `close()`：`finish()` 只在正常结束时调用，负责刷出数据；`close()` 无论正常还是失败都会调用，负责释放资源。

**常见坑**

- `processElement` 里同步阻塞（比如同步 JDBC 很慢），会阻塞整个 Mailbox：定时器、checkpoint 都要排队，表现为定时器延迟触发、checkpoint 变慢。
- 用户在算子里自己开线程直接调用 `out.collect()`：线程不安全，可能导致数据错乱或异常。应使用 Async I/O 这类框架提供的机制。

**结合项目**

> 项目中所有定时器都是处理时间定时器（ADS 层 5 秒防抖、201 数据分发、状态清理），它们的 `onTimer()` 和 `processElement()` 在同一个 Mailbox 线程里串行执行，所以操作 MapState 等状态时不需要加锁。201 作业的 Async I/O（unorderedWait / orderedWaitWithRetry）的结果回调，也是投递到 Mailbox 由主线程输出。参与率作业算子里同步 JDBC 查询，缓存未命中时会占住 Mailbox 主线程。

**面试怎么问**

1. Flink 的 Mailbox 模型是什么？解决了什么问题？
   - 要点：单线程处理数据、定时器、checkpoint；其他线程只投递 mail；替代 checkpoint lock，用户代码无需加锁。
2. `processElement` 和 `onTimer` 会并发执行吗？
   - 要点：不会，同在 Mailbox 主线程串行执行。

---

### 1.10.3 RichFunction 的 open / close 生命周期

**是什么**

- RichFunction 是普通函数（MapFunction、FlatMapFunction 等）的增强版，比如 `RichMapFunction`、`ProcessFunction`（ProcessFunction 本身就继承了 AbstractRichFunction）。
- 多出的能力：
  - `open()`：初始化，每个并行实例调用一次，处理数据前执行。
  - `close()`：收尾，释放资源。
  - `getRuntimeContext()`：拿到运行时上下文，比如 subtask 编号、并行度、状态、累加器、广播变量、指标。

**原理**

```text
 Client / JM（main() 所在处）
   new MyRichFunction(args)   ← 构造函数在这里执行，然后对象被序列化
            │ 序列化，随 JobGraph 分发
            ▼
 TaskManager（每个 subtask 一份独立实例）
   反序列化得到函数对象
   setRuntimeContext(ctx)
   initializeState(ctx)       ← 仅当实现了 CheckpointedFunction，在 open() 之前
   open(OpenContext)          ← 建连接、加载配置、注册状态描述符
   processElement / map ...   ← 每条数据一次
   onTimer ...                ← 定时器触发
   snapshotState ...          ← checkpoint 时（CheckpointedFunction）
   close()                    ← 正常结束、失败、取消都会调用
```

- 1.19 起，`open(Configuration)` 被标记废弃，改为 `open(OpenContext)`；**Flink 2.0 中 `open(Configuration)` 已移除**。1.20 两种都能用，新代码建议用 `open(OpenContext)`。
- 每次 failover 后，Task 重新部署，函数对象重新反序列化，`open()` 会再执行一次。
- 并行度为 N，`open()` 就执行 N 次（每个 subtask 一次）。

**怎么用 / 关键参数**

```java
public class DimJoinFunction extends RichMapFunction<Event, Enriched> {
    private transient Connection conn;          // 不可序列化的对象用 transient
    private transient Map<String, Dim> cache;

    @Override
    public void open(OpenContext openContext) throws Exception {
        conn = DriverManager.getConnection(url, user, pwd);
        cache = new HashMap<>();
        // 1.19+ 推荐通过 getRuntimeContext().getTaskInfo() 获取 subtask 信息
        int idx = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
    }

    @Override
    public Enriched map(Event e) { /* 查缓存，未命中再查库 */ return null; }

    @Override
    public void close() throws Exception {
        if (conn != null) {            // 失败时也会调用，必须判空
            conn.close();
        }
    }
}
```

- Keyed State 的描述符一般在 `open()` 里通过 `getRuntimeContext().getState(...)` 获取（需在 keyBy 之后的算子中使用）。

**常见坑**

- 在构造函数里创建连接：构造函数在 Client/JM 端执行，连接对象不可序列化，提交时报 `NotSerializableException`。正确做法是字段加 `transient`，在 `open()` 里初始化。
- `close()` 不判空：`open()` 抛异常时 `close()` 仍会被调用，字段可能是 null，引发二次异常，掩盖真正的错误原因。
- `close()` 里阻塞太久：Task 取消时有超时保护（`task.cancellation.timeout`，默认 180s），超时后 TM 会被判定为致命错误而退出，影响同 TM 的其他任务。
- `open()` 里做太重的事（全量加载大表）：拉长 INITIALIZING 时间；并行度 N 时会对外部系统产生 N 倍压力；`open()` 失败会触发重启，可能陷入"重启 → 失败"的循环，快速耗尽重启次数。
- static 变量：同一 TM 的多个 subtask 共享 static 字段，非线程安全的 static 缓存会出问题。
- 以为 `open()` 中加载的内存数据会被 checkpoint：只有注册到 Flink 的状态才会进 checkpoint，普通成员变量重启后就没了。

**结合项目**

> - VPP 维表：维表缓存在算子本地 HashMap 中，不进 checkpoint；作业重启时在 `open()` 里重新加载，之后靠周期刷新的自定义 Source + 广播流更新。这是有意的设计：维表可以从源头重建，不放进状态能减小 checkpoint 体积。代价是每次 failover 都要在 `open()` 里重新加载一次，并且每个 subtask 各加载一份。
> - 参与率作业：算子里同步 JDBC 查询并配本地 LRU 缓存，连接和缓存这类资源适合在 `open()` 中初始化、在 `close()` 中释放；LRU 缓存同样不进 checkpoint，重启后从空缓存开始。
> - Async I/O：201 作业的异步客户端也遵循"`open()` 创建、`close()` 关闭"的模式。

**面试怎么问**

1. RichFunction 和普通 Function 有什么区别？`open()` 什么时候调用、调用几次？
   - 要点：多了生命周期方法和运行时上下文；`open()` 在每个 subtask 处理数据前调用一次，每次 failover 重新调用；并行度 N 调 N 次。
2. 为什么数据库连接要在 `open()` 里建，而不是在构造函数里？
   - 要点：构造函数在 Client/JM 执行，对象要序列化分发；连接不可序列化；每个 subtask 应有自己的连接。
3. `initializeState()` 和 `open()` 谁先执行？
   - 要点：`initializeState()` 先执行（恢复状态），然后 `open()`。

---

## 1.11 高可用（HA）

### 1.11.1 JobManager HA：ZooKeeper 与 Kubernetes

**是什么**

- JobManager 是单点：它挂了，所有调度、checkpoint 协调都停了。
- JobManager HA 解决两个问题：
  - **选主**：谁是当前的 leader JM（Standalone 可有多个备用 JM；YARN/K8s 通常只有一个 JM，挂了由平台重新拉起）。
  - **恢复**：新 JM 启动后，能找到作业的 JobGraph 和最新完成的 checkpoint，从 checkpoint 恢复作业，而不是从头开始。
- 类比：项目经理换人了，新经理能从共享文件柜里拿到项目计划书（JobGraph）和最新进度报告（checkpoint），接着干。

**原理**

```text
                     ┌───────────────────────────────┐
                     │ ZooKeeper / K8s ConfigMap       │  只存"指针"和元数据（小）
                     │  - leader 选举 / leader 地址     │
                     │  - JobGraph 的存储路径            │
                     │  - 已完成 checkpoint 的路径列表    │
                     │  - checkpoint ID 计数器           │
                     └──────────────┬────────────────┘
                                    │
   JM(leader) ──写入元数据──────────┤
        │                           │
        ▼                           │
   high-availability.storageDir（HDFS / S3）  存"实体"（大）：JobGraph、checkpoint 元数据等
                                    │
   JM 挂了 → 平台重启 JM / 备用 JM 竞选成功
        → 读 ZK/ConfigMap 拿到指针 → 从 storageDir 读 JobGraph
        → 找到最新完成的 checkpoint → 恢复作业
```

- ZooKeeper HA：通过 ZK 做 leader 选举和元数据存储。适用于 Standalone、YARN。
- Kubernetes HA：通过 K8s ConfigMap 做 leader 选举和元数据存储，不需要额外部署 ZK，只适用于 K8s。
- 1.15 起还有 JobResultStore：记录已经结束的作业结果，防止 JM 故障恢复后把已完成的作业重新跑一遍。
- TM 在 HA 下通过 leader 检索服务找到新的 JM 地址，重新注册。

**怎么用 / 关键参数**

```yaml
# ZooKeeper HA（YARN / Standalone）
high-availability.type: zookeeper
high-availability.storageDir: hdfs:///flink/ha/
high-availability.zookeeper.quorum: zk1:2181,zk2:2181,zk3:2181
high-availability.zookeeper.path.root: /flink
# high-availability.cluster-id: YARN 上默认使用 application id，一般不用手动设

# Kubernetes HA
high-availability.type: kubernetes
high-availability.storageDir: s3://bucket/flink/ha/
kubernetes.cluster-id: my-job
```

- 1.20 中使用 `high-availability.type`，旧配置名 `high-availability` 仍兼容。

**常见坑**

- 只配了 HA，没配 checkpoint：JM 恢复后找不到 checkpoint，作业从头开始，状态丢失。
- 多个集群使用相同的 `cluster-id`（Standalone / K8s 手动指定时）：元数据互相覆盖，恢复到别人的作业。
- ZK 不稳定（会话超时）：JM 失去 leadership，作业进入 SUSPENDED 并重启，看起来像"作业莫名其妙重启"。
- storageDir 被清理：ZK 里的指针指向不存在的文件，恢复失败。
- 作业取消后 HA 数据通常会被清理；而作业异常退出后残留的 HA 数据，可能导致同名集群下次启动时恢复到旧作业（以实际版本行为为准，待确认）。

**结合项目**

> 项目资料中没有说明是否启用 ZooKeeper HA（待确认）。项目的恢复兜底是外部巡检脚本：每 10 分钟执行一次 `yarn application -list`，发现作业挂了就从 S3 上最新的完整 checkpoint（判断标准是 `chk-N/_metadata` 存在）自动拉起。这与 JM HA 作用相近，都是"从最新 checkpoint 恢复"，但区别是：HA 是 Flink 内部秒级自动接管；巡检脚本是外部兜底，最长约 10 分钟才能发现，并且覆盖了 HA 管不到的情况（比如重启策略用尽导致作业彻底失败）。

**面试怎么问**

1. Flink 的 JobManager HA 是怎么实现的？
   - 要点：ZK / K8s ConfigMap 做选主和存元数据指针；storageDir 存实体；新 JM 读取 JobGraph 和最新 checkpoint 恢复作业。
2. ZK HA 和 K8s HA 的区别？
   - 要点：前者需要 ZK，适用 Standalone/YARN；后者基于 ConfigMap，免 ZK，只用于 K8s。
3. ZK 里存了什么？为什么不把 checkpoint 直接存 ZK？
   - 要点：只存指针和少量元数据；checkpoint 体积大，ZK 不适合存大数据，放 storageDir 和 checkpoint 存储里。

---

### 1.11.2 YARN 上的 application attempts

**是什么**

- 在 YARN 上，Flink JM 就是 YARN 的 ApplicationMaster（AM）。AM 挂了，YARN 可以重新拉起一个新的 AM，这叫一次新的 application attempt。
- Flink 用 `yarn.application-attempts` 控制最多尝试几次。

**原理**

```text
 YARN Application
   ├─ attempt 1: AM(JM) 运行中 ── 进程崩溃 / 所在节点宕机
   ├─ attempt 2: YARN 重启 AM(JM)
   │      ├─ 有 HA：从 ZK 找到 JobGraph + 最新 checkpoint → 从 checkpoint 恢复
   │      └─ 无 HA：Application 模式下重新执行 main()，作业从头开始
   │               （或从提交时指定的 -s 旧路径开始），丢失这段时间的进度
   └─ attempt 次数用尽 → Application FAILED

 实际最大次数 = min(yarn.application-attempts, YARN 的 yarn.resourcemanager.am.max-attempts)
 只统计 yarn.application-attempt-failures-validity-interval 窗口内的失败（默认 10000ms）
```

- `yarn.application-attempts` 默认值：未开启 HA 时为 1，开启 HA 时为 2（以 1.20 官方文档为准）。
- YARN 侧的 `yarn.resourcemanager.am.max-attempts` 是集群级上限，默认 2。Flink 配多了也会被它截断。
- 注意区分：**TM 挂了不算 attempt**。TM 失败由 JobMaster 按重启策略处理，JM 会向 YARN 申请新的 TM 容器；只有 JM（AM）挂了才消耗 attempt。

**怎么用 / 关键参数**

```yaml
yarn.application-attempts: 10
yarn.application-attempt-failures-validity-interval: 10000   # 毫秒
# yarn-site.xml（集群侧）：yarn.resourcemanager.am.max-attempts 需要 >= 上面的值
```

**常见坑**

- 只调 Flink 侧 attempts，不调 YARN 侧 `am.max-attempts`，实际次数仍然被限制在 YARN 的上限。
- 没开 HA 却配了多次 attempts：AM 重启后作业从头跑或从旧 savepoint 跑，可能造成数据重复或进度回退，比直接失败更隐蔽。
- 混淆重启策略和 attempts：重启策略管 Task 失败（JM 还活着）；attempts 管 JM 本身挂掉。

**结合项目**

> 项目资料没有给出 attempts 的配置（待确认）。项目的容错分了几层：Task 级失败由重启策略 `fixedDelayRestart(6, 30s)` 处理；checkpoint 配置为 RETAIN_ON_CANCELLATION，作业取消或失败后 checkpoint 都会保留在 S3 上；当作业彻底失败、YARN Application 结束后，由巡检脚本找到最新的完整 checkpoint 重新提交。这样即使 JM 侧没有 HA 恢复能力，也能把进度损失控制在"最近一次成功 checkpoint"（间隔 3 分钟）加上"巡检发现延迟"（最长约 10 分钟）之内。

**面试怎么问**

1. Flink on YARN，JobManager 挂了会怎样？
   - 要点：YARN 重启 AM（消耗一次 attempt）；有 HA 从最新 checkpoint 恢复；无 HA 从头开始；次数受 Flink 和 YARN 两个配置共同限制。
2. TaskManager 挂了会消耗 application attempt 吗？
   - 要点：不会；由 JobMaster 按重启策略和 failover 策略处理，并申请新 TM。

---

### 1.11.3 各层容错机制对比

**是什么**

- 面试中常问"作业挂了怎么恢复"，答好的关键是分清楚**是谁挂了、由谁负责恢复**。

**原理**

```text
 故障层级             负责组件                  恢复方式                     从哪恢复
 ────────────────────────────────────────────────────────────────────────────────────
 单个 Task 异常       JobMaster                 failover 策略(region)        最新 checkpoint
 (算子抛异常)                                   + 重启策略(次数/间隔)
 TM 进程/容器丢失     JobMaster + Flink RM       同上，并向 YARN/K8s          最新 checkpoint
                                               申请新 TM
 JM 进程丢失          YARN(attempts) / K8s       重启 JM                      有 HA：最新 checkpoint
                      + HA 服务                                               无 HA：从头 / 指定路径
 整个作业 FAILED      外部（运维脚本、平台、      重新提交 -s <checkpoint>      手动 / 自动指定的
 (重启次数用尽等)      Operator）                                              checkpoint/savepoint
```

**常见坑**

- 以为开了 checkpoint 就万事大吉：checkpoint 只是"存档"，读档要靠重启策略、HA 或外部重新提交。
- 重启策略次数设得太多、间隔太短：真正的问题（比如外部系统宕机、脏数据）没解决时，作业在短时间内反复重启，日志刷屏，也给外部系统造成压力。

**结合项目**

> 对应到项目：第一层是 `fixedDelayRestart(6, 30s)` 的 Task 级重启；最后一层是 Python 巡检脚本从 S3 最新完整 checkpoint 自动拉起。checkpoint 的 RETAIN_ON_CANCELLATION 保证了作业结束后 checkpoint 不被删除，是巡检脚本能够工作的前提；核心作业设置 uid，保证拉起时状态能正确映射回各算子。

**面试怎么问**

1. 你们的 Flink 作业挂了是怎么恢复的？
   - 要点：分层回答——重启策略处理 Task 失败；JM 由 YARN 重启（+HA）；作业彻底失败由运维脚本从最新 checkpoint 拉起；checkpoint 保留策略和 uid 是前提。

---

## 1.12 本章高频面试题速查

| 问题 | 一句话要点 |
|---|---|
| Flink 和 Spark Streaming 的区别 | 真流 vs 微批；毫秒 vs 秒；内置状态 + 事件时间；分布式快照 vs RDD 血缘 |
| Flink 架构 | Client / JM（Dispatcher、ResourceManager、JobMaster）/ TM（Slot） |
| Slot 隔离了什么 | 只隔离托管内存，不隔离 CPU 和堆；Task 是线程 |
| 部署模式 | Session（共享）/ Per-Job（废弃，2.0 移除）/ Application（main 在 JM，推荐） |
| 提交流程 | Client 上传 → 起 JM → 生成 JobGraph → JobMaster 生成 ExecutionGraph → 申请 slot → 起 TM → 部署 Task |
| 四层图 | StreamGraph → JobGraph（链接）→ ExecutionGraph（并行展开）→ 物理执行图 |
| 并行度优先级 | 算子 > env > `-p` > `parallelism.default` |
| maxParallelism | 决定 KeyGroup 数；带状态后不可改；默认 128 起，上限 32768 |
| 需要多少 slot | 各 slot sharing group 最大并行度之和 |
| 算子链条件 | 同并行度、forward、同 slot 组、下游单输入、策略允许、未禁用 |
| 分区策略 | forward / rebalance / rescale / shuffle / broadcast / keyBy / global / custom |
| credit-based 流控 | 下游通告可用 Buffer 数，上游有 credit 才发；反压不堵 TCP |
| 反压定位 | 找第一个不被反压但 busy 高的节点；看倾斜；拆链；火焰图 |
| 反压与 checkpoint | barrier 排队变慢、对齐变长 → 超时 → failover；Unaligned / Debloating 缓解 |
| Mailbox 模型 | 单线程处理数据、定时器、checkpoint，用户代码无需加锁 |
| open() 调用几次 | 每个 subtask 一次，每次 failover 重新调用；initializeState 在其之前 |
| JM HA | ZK / ConfigMap 存指针和选主，storageDir 存实体，新 JM 从最新 checkpoint 恢复 |
| YARN attempts | AM 重启次数，受 `yarn.application-attempts` 和 YARN `am.max-attempts` 共同限制；TM 失败不计入 |


---

# 第2章 DataStream API 与算子

> 本章讲「怎么用 DataStream API 写作业」：数据从哪来（Source）、怎么变（Transformation / ProcessFunction / 多流）、到哪去（Sink），以及贯穿全程的类型与序列化。
> 运行时架构、时间与窗口细节、状态与容错、SQL/CDC、调优运维分别在其他章节，本章只在必要处点到为止。
> 以 Flink 1.20 为准；涉及 2.0 的变化会单独注明。

本章知识地图：

```text
                 ┌──────────────── StreamExecutionEnvironment ────────────────┐
                 │                                                            │
  Source ───────►│  Transformation（map/flatMap/filter/keyBy/reduce/...）      │──────► Sink
  FLIP-27 Source │  ProcessFunction 家族（Context / TimerService / 侧输出）    │        Sink V2
  KafkaSource    │  多流：union / connect / join / intervalJoin / coGroup      │        KafkaSink
  HybridSource   │  广播流 / Async I/O / 维表关联                              │        JDBC / 自定义
                 │                                                            │
                 └──────── 贯穿：TypeInformation / 序列化 / Rich 生命周期 ──────┘
```

---

## 2.1 程序结构与执行环境

### 2.1.1 执行环境 StreamExecutionEnvironment

**1. 是什么**

执行环境是 Flink 程序的「总入口」。好比一个工地的项目经理：你告诉他要建什么（算子），他记在图纸上（StreamGraph），最后由他把图纸交给施工队（集群）去执行。

**2. 原理**

- `getExecutionEnvironment()` 会根据运行上下文自动选择：IDE 里返回本地环境（MiniCluster），通过 `flink run` 或 Application 模式提交时返回集群环境。
- 程序中每一次 API 调用（`map`、`keyBy`……）都只是往环境里登记一个 `Transformation`。
- 调用 `execute()` 时，环境把所有 Transformation 翻译成 StreamGraph，再交给客户端或 JobManager 进一步生成 JobGraph 并提交。

```text
  用户代码                    环境内部                    提交
  env.fromSource(...)  ──►  List<Transformation>
     .map(...)         ──►        │
     .keyBy(...)       ──►        │  execute()
     .sinkTo(...)      ──►        ▼
                            StreamGraph ──► JobGraph ──► 集群（JM 调度到 TM）
```

**3. 怎么用 / 关键参数**

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setParallelism(4);                                 // 全局默认并行度
env.setRuntimeMode(RuntimeExecutionMode.STREAMING);    // STREAMING / BATCH / AUTOMATIC
env.enableCheckpointing(60_000);                       // 细节见状态与容错章
```

- `RuntimeExecutionMode`：`STREAMING`（默认）、`BATCH`（所有 Source 必须有界）、`AUTOMATIC`（全部有界时走批）。
- 本地调试带 Web UI：`StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf)`（需 `flink-runtime-web` 依赖）。

**4. 常见坑**

- 在代码里写死 `createLocalEnvironment()`，打包上集群后依然跑本地模式。统一用 `getExecutionEnvironment()`。
- 代码里 `setParallelism` 的优先级高于提交参数 `-p`，写死后线上调不动。优先级：算子级 > 环境级 > 提交参数 > 配置文件默认值。

> **5. 结合项目**：项目基于 Flink 1.20 DataStream API，部署在 YARN Application 模式。Application 模式下 `main()` 在 JobManager 上执行，`getExecutionEnvironment()` 拿到的就是集群环境，所以代码里不需要区分本地和集群。

**6. 面试怎么问**

- Q：`getExecutionEnvironment()` 和 `createLocalEnvironment()` 有什么区别？
  - 答：前者按上下文自适应，后者强制本地 MiniCluster。生产代码统一用前者。
- Q：并行度有哪几处可以设置？优先级？
  - 答：算子 `setParallelism` > 环境 `env.setParallelism` > 客户端 `-p` > `parallelism.default` 配置。

### 2.1.2 Source → Transformation → Sink 与懒执行

**1. 是什么**

每个 Flink 程序都是三段式：读数据（Source）→ 处理（Transformation）→ 写出（Sink）。
代码写完时，什么都没发生。只有调用 `execute()`，作业才真正提交。这叫「懒执行」，类似 Java Stream 的终止操作才触发计算。

**2. 原理**

```text
  代码执行到 map()      ──► 只创建 OneInputTransformation，加入 transformations 列表
  代码执行到 sinkTo()   ──► 创建 SinkTransformation
  代码执行到 execute()  ──► 生成 StreamGraph → 提交 → 阻塞等待（流作业通常不会返回）
```

- `execute()`：同步提交，流作业会一直阻塞，直到作业结束。
- `executeAsync()`：异步提交，返回 `JobClient`，可用于查询状态、取消作业。
- 一个 `execute()` 对应一个 Job。同一个 `main()` 里调用多次 `execute()` 会提交多个作业（Application 模式下多 execute 有限制，待确认具体行为，和 HA 配置相关）。

**3. 怎么用**

```java
DataStream<String> src = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka");
src.map(String::trim)
   .filter(s -> !s.isEmpty())
   .sinkTo(kafkaSink);
env.execute("demo-job");    // 不调用它，什么都不会发生
```

**4. 常见坑**

- 忘写 `execute()`：程序直接退出，没有任何报错。
- 只调用了 `print()` 却没有 `execute()`：同样不会输出。
- 在 `execute()` 之后写业务逻辑：流作业不会返回，这些代码永远不会执行。
- 只定义了 Source、后面没有任何算子或 Sink：`execute()` 会报 "No operators defined in streaming topology"。
- 只有算子没有 Sink 的分支照样会运行、照样消耗资源，但结果无处可去；调试时可临时接 `print()`。

> **5. 结合项目**：项目的作业都是 `Source → 若干转换 → Sink` 的标准三段式。不同点在于 Source 端常常是多路（多个 Kafka topic、有界引导 Source、周期重同步 Source）union 在一起，Sink 端常常一个流同时写 StarRocks 和 Kafka。

**6. 面试怎么问**

- Q：Flink 程序为什么说是懒执行？
  - 答：API 调用只是构建 Transformation 列表，`execute()` 才生成 StreamGraph 并提交。好处是能做全局优化（如算子链）。
- Q：`execute()` 和 `executeAsync()` 的区别？
  - 答：前者阻塞直到作业结束；后者立即返回 `JobClient`，适合需要在程序里管控作业的场景。

---

## 2.2 Source

### 2.2.1 新版 Source 接口（FLIP-27）

**1. 是什么**

FLIP-27 是 Flink 1.12 引入的统一 Source 框架，流批一体。它把「发现数据分片」和「读取数据」拆成两个角色：

- **SplitEnumerator（分片枚举器）**：运行在 JobManager 上，像「派活的工头」。负责发现分片、把分片分给读取者。
- **SourceReader（读取器）**：运行在 TaskManager 上，像「干活的工人」。负责读取分配给自己的分片。
- **Split（分片）**：一块待读的数据，比如 Kafka 的一个 partition、文件的一个块。

**2. 原理**

```text
              JobManager
  ┌──────────────────────────────────┐
  │  SplitEnumerator                 │   发现分片（如 Kafka partition 发现）
  │   - start()                      │   handleSplitRequest / addReader
  │   - snapshotState(ckId)          │   addSplitsBack（故障时分片回收）
  └───────┬──────────────┬───────────┘
          │ assignSplits │ （RPC 事件）
          ▼              ▼
  ┌──────────────┐ ┌──────────────┐     TaskManager
  │ SourceReader │ │ SourceReader │
  │  split-0,2   │ │  split-1,3   │   pollNext(ReaderOutput) → InputStatus
  │ SplitFetcher │ │ SplitFetcher │   snapshotState(ckId) → List<Split>
  └──────────────┘ └──────────────┘
```

关键机制：

- **拉模式**：Task 主线程调用 `SourceReader.pollNext()`，返回 `MORE_AVAILABLE` / `NOTHING_AVAILABLE` / `END_OF_INPUT`。没数据时通过 `isAvailable()` 返回的 Future 唤醒，不再需要旧版那把 checkpoint 锁。
- **线程模型**：常用实现 `SourceReaderBase` 内部有 `SplitFetcherManager`，用独立 fetcher 线程做 I/O（`SplitReader.fetch()`），数据放入队列，主线程取出发送。
- **checkpoint**：Reader 快照自己持有的 Split（含读取进度），Enumerator 快照未分配的分片。恢复时各自还原。
- **故障转移**：某个 Reader 失败，它的分片通过 `addSplitsBack` 还给 Enumerator，重新分配。
- **有界性**：`Source.getBoundedness()` 声明 `BOUNDED` 或 `CONTINUOUS_UNBOUNDED`。
- **Watermark**：在 `env.fromSource(source, watermarkStrategy, name)` 时直接指定，可以做到 per-split 的 watermark（细节见时间与窗口章）。

**3. 怎么用 / 关键接口**

```java
// Source 接口的核心方法（简化）
public interface Source<T, SplitT extends SourceSplit, EnumChkT> {
    Boundedness getBoundedness();
    SplitEnumerator<SplitT, EnumChkT> createEnumerator(SplitEnumeratorContext<SplitT> ctx);
    SplitEnumerator<SplitT, EnumChkT> restoreEnumerator(SplitEnumeratorContext<SplitT> ctx, EnumChkT checkpoint);
    SimpleVersionedSerializer<SplitT> getSplitSerializer();
    SimpleVersionedSerializer<EnumChkT> getEnumeratorCheckpointSerializer();
    SourceReader<T, SplitT> createReader(SourceReaderContext readerContext);
}

// 使用：统一用 fromSource
DataStream<String> ds = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka-src");
```

**4. 常见坑**

- 自己实现 FLIP-27 工作量大：要写 Split、两个序列化器、Enumerator、Reader。简单场景优先复用 `SourceReaderBase`，或使用现成 Source（如 `DataGeneratorSource`、`NumberSequenceSource`）。
- Split 和 Enumerator 状态都要可序列化，并且序列化器要带版本号，否则升级后无法从 savepoint 恢复。
- 分片数少于并行度时，多余的 Reader 拿不到分片会空闲；如果使用事件时间，要配置 idleness，否则 watermark 不推进（见第 3 章）。

> **5. 结合项目**：项目所有 Kafka 输入都用 `KafkaSource`（FLIP-27 实现），通过 `fromSource(..., WatermarkStrategy.noWatermarks(), ...)` 接入，因为下游定时器全是处理时间，不需要 watermark。

**6. 面试怎么问**

- Q：FLIP-27 新 Source 和旧 SourceFunction 有什么区别？
  - 答：① 分片发现（Enumerator，JM 侧）和读取（Reader，TM 侧）解耦；② 拉模式，不用 checkpoint 锁；③ 流批统一，通过 Boundedness 声明；④ watermark 可以 per-split 生成；⑤ 分片可动态分配、故障时回收。
- Q：SplitEnumerator 跑在哪？挂了怎么办？
  - 答：跑在 JobManager 的 SourceCoordinator 里。它的状态（未分配分片）随 checkpoint 保存，恢复时通过 `restoreEnumerator` 还原。

### 2.2.2 旧版 SourceFunction 与 RichParallelSourceFunction

**1. 是什么**

旧版 Source 接口，推模式：你在 `run()` 里写一个死循环，自己往外发数据。

- `SourceFunction`：并行度只能是 1。
- `ParallelSourceFunction`：可以多并行度。
- `RichSourceFunction` / `RichParallelSourceFunction`：带 `open/close/getRuntimeContext` 的 Rich 版本。

**状态**：1.x 后期已标记 `@Deprecated`；Flink 2.0 中 `SourceFunction` / `SinkFunction` 已从公共 API 移除（迁入 legacy 包，仅供内部使用，细节待确认）。新代码应使用 FLIP-27。

**2. 原理**

```text
  Source Task 线程
  ┌─────────────────────────────────────────────┐
  │ run(ctx) {                                  │
  │   while (running) {                         │
  │     synchronized (ctx.getCheckpointLock()) {│  ← 发数据和做 checkpoint 互斥
  │        ctx.collect(record);                 │
  │        offset++;                            │
  │     }                                       │
  │   }                                         │
  │ }                                           │
  │ cancel() { running = false; }               │  ← 由其他线程调用
  └─────────────────────────────────────────────┘
```

- 发数据和更新进度必须在 checkpoint 锁里，否则快照的 offset 和已发出的数据不一致。
- `cancel()` 由另一个线程调用，所以 `running` 标志要 `volatile`。

**3. 怎么用**

```java
public class MySource extends RichParallelSourceFunction<String> {
    private volatile boolean running = true;
    private transient Connection conn;

    @Override
    public void open(OpenContext ctx) throws Exception {          // 1.19+ 推荐签名
        conn = DriverManager.getConnection(URL, USER, PWD);
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        int idx = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        while (running) {
            String rec = fetchOnce(conn, idx);
            synchronized (ctx.getCheckpointLock()) {
                ctx.collect(rec);
            }
            Thread.sleep(1000);
        }
    }

    @Override public void cancel() { running = false; }
    @Override public void close() throws Exception { if (conn != null) conn.close(); }
}
// 旧接口用 addSource 接入
env.addSource(new MySource()).name("my-source");
```

**4. 常见坑**

- `running` 不加 `volatile`，cancel 后 run 循环不退出，作业取消卡住。
- `run()` 里 `Thread.sleep` 很长时间，cancel 后要等它醒来；可在 `cancel()` 里 interrupt 或用可中断等待。
- 并行 Source 每个实例都会执行 `run()`，如果不按 `subtaskIndex` 切分数据，会读出 N 份重复数据。
- 想要 exactly-once 需要自己实现 `CheckpointedFunction` 保存进度。

> **5. 结合项目**：项目有多个自定义 Source（有界引导、周期重同步、周期刷新维表）。若这类 Source 基于 `RichSourceFunction` 系列实现，在 1.20 上可用，但升级 2.0 前需要迁移到 FLIP-27（例如用 `DataGeneratorSource` 驱动定时触发，或自己实现 Split/Reader）。

**6. 面试怎么问**

- Q：旧版 SourceFunction 为什么被废弃？
  - 答：推模式 + checkpoint 锁，线程模型复杂；分片发现和读取耦合；流批两套接口；无法 per-split watermark。FLIP-27 全部解决。
- Q：`SourceFunction` 和 `ParallelSourceFunction` 区别？
  - 答：前者并行度只能为 1，后者每个并行实例都跑一份 `run()`，需要自己按 subtask 切分数据。

### 2.2.3 自定义 Source 的选型

**1. 是什么**

当官方 connector 不满足时（比如从 StarRocks 分页读历史、定时回查数据库），需要自定义 Source。

**2. 原理 / 选型**

```text
  需求                              推荐做法
  ─────────────────────────────────────────────────────────────
  简单定时触发 / 低频轮询         旧版 RichSourceFunction（1.x 可用，2.0 需迁移）
                                   或 DataGeneratorSource + 下游 map 里查询
  一次性读完历史（有界）           FLIP-27 + Boundedness.BOUNDED
                                   或旧版 run() 读完就 return
  多分片并行读取、要 exactly-once  FLIP-27 完整实现（Split + Enumerator + Reader）
```

**3. 怎么用**

有界读历史的骨架（旧接口写法，便于理解）：

```java
public class BootstrapSource extends RichSourceFunction<Row> {
    private volatile boolean running = true;
    @Override
    public void run(SourceContext<Row> ctx) throws Exception {
        long lastId = 0;
        while (running) {
            List<Row> page = queryPage(lastId, 5000);   // 按主键游标分页，避免 limit offset 深分页
            if (page.isEmpty()) break;                  // 读完退出 → Source 结束（有界）
            synchronized (ctx.getCheckpointLock()) {
                page.forEach(ctx::collect);
            }
            lastId = page.get(page.size() - 1).getId();
        }
    }
    @Override public void cancel() { running = false; }
}
```

**4. 常见坑**

- 分页用 `LIMIT offset, n`，数据量大时越翻越慢；用主键游标（`WHERE id > ? ORDER BY id LIMIT n`）。
- 有界 Source 读完后 Task 进入 FINISHED。1.15 起默认支持「部分任务结束后继续 checkpoint」（FLIP-147），老版本会导致后续 checkpoint 失败。
- 周期性 Source 里只是 `sleep` 等待，不发数据期间不影响 checkpoint，但要保证 `cancel()` 能及时退出。
- 自定义 Source 不做进度快照时，故障恢复会从头再来；对「历史引导」这类场景，下游要能接受重复（幂等写入）。

> **5. 结合项目**：
> - **有界引导 Source**：作业启动时从 StarRocks 分页读历史数据，和 Kafka 实时流 union，让状态一启动就有完整基线。
> - **周期性重同步 Source**：每 8 小时（首次延迟 10 分钟）从 StarRocks 回查，向下游发校正数据，兜底实时链路的遗漏。
> - **周期刷新维表 Source**：VPP 作业中定时拉取维表，作为广播流下发（见 2.8）。
> - 下游写 StarRocks 主键模型，天然 upsert，因此 Source 重放导致的重复数据是可接受的。

**6. 面试怎么问**

- Q：你们为什么要写一个有界 Source 和 Kafka 流 union？
  - 答：解决冷启动：Kafka 保留期有限或状态为空时，先灌一份历史基线，再叠加实时增量；下游主键模型保证幂等。
- Q：有界 Source 结束后，作业的 checkpoint 还正常吗？
  - 答：1.15 起默认开启 checkpoints-after-tasks-finish，已结束的任务不影响后续 checkpoint；更老版本会有问题。

### 2.2.4 有界 Source 与无界 Source

**1. 是什么**

- **有界（Bounded）**：数据有终点，读完就结束。比如一个文件、一张表的快照。
- **无界（Unbounded）**：数据源源不断，比如 Kafka topic。

**2. 原理**

```text
  有界 Source 读完 ──► 发出 END_OF_INPUT ──► 发送 MAX_WATERMARK ──► Task FINISHED
                                         （下游事件时间窗口全部触发）
  无界 Source ──► 永不结束（除非取消）
```

- BATCH 模式要求所有 Source 有界，调度和 shuffle 按批处理优化（分阶段执行、排序聚合）。
- STREAMING 模式下也可以有有界 Source，读完该分支结束，其余分支继续运行。

**3. 怎么用**

```java
// KafkaSource 也能变成有界：读到启动时的最新位点就停止
KafkaSource<String> bounded = KafkaSource.<String>builder()
    .setBootstrapServers(BROKERS).setTopics("t1")
    .setStartingOffsets(OffsetsInitializer.earliest())
    .setBounded(OffsetsInitializer.latest())
    .setValueOnlyDeserializer(new SimpleStringSchema())
    .build();
```

**4. 常见坑**

- 有界 Source 结束时会发 `MAX_WATERMARK`。如果和无界流 union 且使用事件时间，下游 watermark 取各输入最小值，不会被一下子推到最大；但它单独连接窗口时，会触发所有未关闭的窗口。
- BATCH 模式下处理时间没有可靠意义，依赖处理时间定时器的逻辑（如防抖）迁移到批模式时要重新验证（具体触发行为待确认）。

> **5. 结合项目**：项目的「有界引导 Source + 无界 Kafka」union 是典型的有界与无界混用；由于所有 Source 都是 noWatermarks，不涉及 MAX_WATERMARK 带来的窗口触发问题。

**6. 面试怎么问**

- Q：STREAMING 模式下有界 Source 读完会怎样？
  - 答：该 Source 任务 FINISHED，发出 MAX_WATERMARK；其余分支继续运行；1.15+ 不影响 checkpoint。
- Q：BATCH 和 STREAMING 执行模式的区别？
  - 答：BATCH 要求全有界，分阶段调度、阻塞 shuffle、失败按区域重跑，不需要 checkpoint；STREAMING 全部流水线运行，靠 checkpoint 容错。

### 2.2.5 KafkaSource 与起始位点

**1. 是什么**

`KafkaSource` 是 Kafka 的 FLIP-27 实现（在独立的 `flink-connector-kafka` 仓库发布，版本号带 Flink 版本后缀）。起始位点决定「第一次启动从哪开始读」。

**2. 原理**

```text
  启动时决定 offset 的优先级：

  ① 从 checkpoint / savepoint 恢复？ ──是──► 用状态里的 offset（起始位点配置被忽略）
              │否
              ▼
  ② 按 OffsetsInitializer：
     committedOffsets(reset) ── 用消费组已提交的 offset；没有则按 reset 策略
     earliest()              ── 每个分区最早
     latest()                ── 每个分区最新
     timestamp(ts)           ── 第一条 >= ts 的消息
     offsets(Map)            ── 指定每个分区的 offset
```

- Flink 的消费进度**以 checkpoint 状态为准**。checkpoint 完成后才把 offset 提交回 Kafka（`commit.offsets.on.checkpoint`，默认 true），这个提交只用于监控消费延迟，不参与容错。
- 分区发现：`partition.discovery.interval.ms` 大于 0 时周期性发现新分区（新版 connector 默认开启，默认值待确认）。

**3. 怎么用**

```java
KafkaSource<String> source = KafkaSource.<String>builder()
    .setBootstrapServers("broker1:9092,broker2:9092")
    .setTopics("ods_device_cdc")                 // 也支持 setTopicPattern(Pattern)
    .setGroupId("flink-device-job")
    // 有已提交 offset 就用，没有则从最早开始
    .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
    .setValueOnlyDeserializer(new SimpleStringSchema())
    .setProperty("partition.discovery.interval.ms", "60000")
    .build();

DataStream<String> ds = env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-cdc");
```

| 写法 | 含义 | 备注 |
|---|---|---|
| `earliest()` | 最早 | builder 不设置时的默认值 |
| `latest()` | 最新 | 启动前的数据会丢 |
| `committedOffsets()` | 消费组已提交位点 | 不带参数时 reset 策略为 NONE，没有已提交位点会直接报错 |
| `committedOffsets(EARLIEST/LATEST)` | 已提交位点，缺失时回退 | 最常用的生产配置 |
| `timestamp(ts)` | 按时间戳回溯 | 用于数据重放、补数 |

**4. 常见坑**

- 以为改了 `setStartingOffsets` 就能重新消费：从 checkpoint/savepoint 恢复时该配置被忽略。要重放必须无状态启动，或换 uid / 换 groupId 并配合合适的初始化器。
- 没开 checkpoint 时 offset 不会自动提交到 Kafka（除非设置 `enable.auto.commit`），监控上看到的 lag 不准。
- `committedOffsets()` 无参版遇到新消费组直接失败。
- 反序列化异常会导致作业失败重启并反复失败；需要在 `DeserializationSchema` 里捕获脏数据（如返回 null 跳过，或输出到侧输出）。

> **5. 结合项目**：项目上游是 MySQL CDC 把 binlog 写入 Kafka，Flink 作业用 KafkaSource 消费，再在 map 里解析 `op / before / data` 字段（注意不是标准 Debezium 的 `after`）。各作业具体使用哪种起始位点，取决于作业配置。

**6. 面试怎么问**

- Q：KafkaSource 的起始位点有哪些？从 checkpoint 恢复时用哪个？
  - 答：committed / earliest / latest / timestamp / 指定 offsets；恢复时以状态中的 offset 为准，起始位点配置失效。
- Q：Flink 消费 Kafka 的 offset 是怎么保证 exactly-once 的？
  - 答：offset 存在 Source 的 checkpoint 状态里，和算子状态一起快照；提交回 Kafka 只是为了监控。端到端 exactly-once 还需要 Sink 端配合。
- Q：怎么从某个时间点重新消费？
  - 答：无状态启动 + `OffsetsInitializer.timestamp(ts)`；如保留状态则需要换 Source 的 uid 并允许 non-restored state。

### 2.2.6 HybridSource

**1. 是什么**

HybridSource 把多个 Source 按顺序首尾相接：先读完第一个（必须有界），再自动切换到下一个。典型场景：先读 HDFS/S3 上的历史文件，再无缝切到 Kafka 读实时数据。像「接力赛」。

**2. 原理**

```text
  HybridSource
  ┌────────────────┐  读完(END)  ┌────────────────┐  读完(END)  ┌───────────────┐
  │ FileSource     │ ──────────► │ 有界 Source 2   │ ──────────► │ KafkaSource   │
  │ (BOUNDED)      │  切换        │ (BOUNDED)      │  切换        │ (可无界)       │
  └────────────────┘             └────────────────┘             └───────────────┘
        │ 切换时可把上一个 Source 的结束位置（如文件最大时间戳）传给下一个
        ▼
  SourceFactory: switchContext.getPreviousEnumerator() → 计算 Kafka 起始时间戳
```

- 除最后一个外，其余 Source 必须有界。
- 切换在 Enumerator 层面协调，所有 Reader 完成当前 Source 后统一切到下一个。

**3. 怎么用**

```java
FileSource<String> fileSource = FileSource
    .forRecordStreamFormat(new TextLineInputFormat(), new Path("hdfs:///history/"))
    .build();

HybridSource<String> hybrid = HybridSource.builder(fileSource)
    .addSource(switchCtx -> {
        long ts = SWITCH_TIMESTAMP;            // 实际可由上一个 enumerator 推导
        return KafkaSource.<String>builder()
            .setBootstrapServers(BROKERS).setTopics("t")
            .setStartingOffsets(OffsetsInitializer.timestamp(ts))
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
    }, Boundedness.CONTINUOUS_UNBOUNDED)
    .build();

env.fromSource(hybrid, WatermarkStrategy.noWatermarks(), "hybrid");
```

**4. 常见坑**

- 所有子 Source 输出类型必须一致。
- 切换点不好确定：历史与实时有重叠会重复，有缝隙会丢数，需要下游幂等或精确的切换时间戳。
- 只支持 FLIP-27 Source，旧版 SourceFunction 无法放进 HybridSource。

> **5. 结合项目**：本项目未涉及。项目的「有界引导 + 实时」是用 union 实现的：两路**同时**运行，而非 HybridSource 的**先后**接力；靠 StarRocks 主键模型和状态中「保留最新」的逻辑消化重叠。

**6. 面试怎么问**

- Q：HybridSource 和「有界 Source union Kafka」有什么区别？
  - 答：HybridSource 是顺序切换，历史读完才读实时，顺序更可控；union 是并行读，启动快，但两路数据会交错，需要下游幂等或按版本取最新。

---

## 2.3 基本转换算子

### 2.3.1 map / flatMap / filter

**1. 是什么**

- `map`：一进一出，像流水线上的「加工工位」。
- `flatMap`：一进零到多出，像「拆包工位」，一箱拆成多件，也可以一件都不出。
- `filter`：一进零或一出，像「质检工位」，不合格就扔掉。

**2. 原理**

```text
  map:      a ─► f(a)
  flatMap:  a ─► Collector.collect(x1), collect(x2) ...   （0~N 条）
  filter:   a ─► predicate(a) ? a : 丢弃
```

- 三者都是无状态、逐条处理的算子；上下游并行度一致且分区为 forward 时，通常会被链（chain）在同一个 Task 内，没有序列化开销（算子链见第 1 章）。

**3. 怎么用**

```java
DataStream<DeviceEvent> events = raw
    .filter(s -> s != null && !s.isEmpty())
    .map(json -> JSON.parseObject(json, CdcMsg.class))
    .filter(m -> "c".equals(m.getOp()) || "u".equals(m.getOp()) || "d".equals(m.getOp()))
    .flatMap((CdcMsg m, Collector<DeviceEvent> out) -> {
        for (DeviceEvent e : m.toEvents()) out.collect(e);
    })
    .returns(DeviceEvent.class);   // lambda + Collector 泛型擦除，必须显式指定类型
```

**4. 常见坑**

- flatMap 用 lambda 时，`Collector<T>` 的泛型被擦除，必须 `.returns(...)`，否则报 "could not be determined automatically"（见 2.12）。
- map 里 return null：下游序列化会出 NPE。需要丢弃就用 filter 或 flatMap。
- 在 map 里做同步外部调用：吞吐被网络 RT 卡死，应考虑 Async I/O 或缓存。
- 解析 JSON 抛异常未捕获：一条脏数据让作业无限重启。

> **5. 结合项目**：
> - 注册状态作业：两个 Kafka topic 分别经过 `filter → map → filter` 做标准化（过滤非法消息 → 转成统一结构 → 过滤转换后无效的数据），再 union 合流。
> - 参与率作业：用 `flatMap` 把维表的 CDC 变更转换成「重算触发消息」，一条维表变更可能对应 0 到多条需要重算的触发消息。
> - CDC 消息解析时读取 `op / before / data`，不是 Debezium 的 `after`。

**6. 面试怎么问**

- Q：map 和 flatMap 区别？什么时候用 flatMap？
  - 答：map 严格一对一；flatMap 一对多/零，常用于拆分、过滤+转换合一、把一条变更展开成多条消息。
- Q：Java lambda 写 flatMap 为什么报类型错误？
  - 答：泛型擦除导致 Collector 输出类型推断不出，用 `.returns()` 或匿名内部类。

### 2.3.2 keyBy

**1. 是什么**

`keyBy` 按 key 把数据重新分区，同一个 key 的数据一定进入同一个并行实例。它把 `DataStream` 变成 `KeyedStream`，之后才能用 keyed state、定时器、窗口聚合。好比「按快递单的城市分拣到不同分拣线」。

**2. 原理**

```text
  key ──hashCode()──► murmurHash ──% maxParallelism──► keyGroup
  keyGroup ──► operatorIndex = keyGroup * parallelism / maxParallelism

  例：maxParallelism=128，parallelism=4
      keyGroup 0~31 → subtask0，32~63 → subtask1，64~95 → subtask2，96~127 → subtask3
```

- keyBy 不是算子，而是一种分区方式（`KeyGroupStreamPartitioner`），会引起网络 shuffle，打断算子链。
- Key Group 是状态重新分配的最小单位，所以 maxParallelism 一旦确定不能随意修改（见第 4 章）。

**3. 怎么用**

```java
KeyedStream<Event, String> keyed = events.keyBy(Event::getGatewayId);

// 复合 key：用 Tuple 或拼接字符串
events.keyBy(e -> Tuple2.of(e.getStationId(), e.getDeviceType()),
             Types.TUPLE(Types.STRING, Types.STRING));
```

- `keyBy(int)` / `keyBy(String)` 字段位置/名称写法已废弃，统一用 `KeySelector`。

**4. 常见坑**

- **key 的 hashCode 必须稳定**：数组不能当 key；POJO 不重写 hashCode 不能当 key；枚举的 `hashCode()` 依赖对象地址，跨 JVM 不一致，建议用 `name()`。
- **KeySelector 必须是确定性的**：不能用随机数、当前时间，否则同一条数据在不同时刻算出不同 key，状态错乱。
- **数据倾斜**：热点 key 打满一个 subtask。常用方法：两阶段聚合（key 加随机后缀先局部聚合，再去后缀全局聚合）。
- **null key**：key 为 null 会 NPE，keyBy 前要 filter。

> **5. 结合项目**：
> - Top1 去重：多路 Kafka union 后 `keyBy(gateway_id)`，保证同一网关的数据在同一实例，用 keyed state 只保留最新一条。
> - 汇总作业做了**两次 keyBy**：第一次按设备，维护每个设备当前属于哪个分组；当设备的分组发生变化时，先给旧分组发一条 delete，再给新分组发一条 insert（类似 retract 撤回机制）；第二次按分组 key 聚合，聚合算子里用 MapState 作为去重集合，收到 insert 加入、收到 delete 移除。

```text
  设备事件 ──keyBy(设备)──► 判断分组是否变化
                             │  旧分组 G1 → 新分组 G2
                             ├─► (G1, delete, device)
                             └─► (G2, insert, device)
                                        │
                              ──keyBy(分组key)──► MapState<device,...> 去重集合 ──► 汇总结果
```

**6. 面试怎么问**

- Q：keyBy 底层怎么分区的？
  - 答：key.hashCode 经 murmurHash 映射到 keyGroup（对 maxParallelism 取模），再按区间映射到 subtask。
- Q：什么类型不能做 key？
  - 答：数组、未重写 hashCode 的 POJO；枚举也不推荐。
- Q：你们两次 keyBy 时，分组变化怎么保证汇总正确？
  - 答：第一层按设备 keyBy 记住设备的当前分组，变化时先撤回旧分组（delete）再加入新分组（insert），第二层按分组 keyBy，用 MapState 做集合增删，避免重复计数。

### 2.3.3 reduce 与 aggregations（sum / min / minBy）

**1. 是什么**

KeyedStream 上的滚动聚合：每来一条数据，就和该 key 之前的结果合并一次，并立即输出最新结果。

- `reduce`：自定义两两合并逻辑，输入输出类型相同。
- `sum / min / max / minBy / maxBy`：内置聚合。

**2. 原理**

```text
  key=A 输入：  (A,3,x)   (A,1,y)   (A,5,z)

  min(1)   输出：(A,3,x)  (A,1,x)  (A,1,x)   ← 只更新字段 1，其他字段保留第一条的值
  minBy(1) 输出：(A,3,x)  (A,1,y)  (A,1,y)   ← 输出拥有最小值的那条完整记录
  sum(1)   输出：(A,3,x)  (A,4,x)  (A,9,x)   ← 只累加字段 1，其他字段保留第一条的值
```

- 内部用一个 ValueState 保存每个 key 的当前聚合结果，属于有状态算子。
- 每条输入都会输出一条（流上的「累计值」），而不是最终值。

**3. 怎么用**

```java
// reduce：每个网关累计功率
keyed.reduce((a, b) -> new Power(a.getGatewayId(), a.getValue() + b.getValue()));

// minBy 第二个参数 first：值相等时 true 取先到的，false 取后到的（单参数版本默认 true）
keyed.minBy("value", false);
```

**4. 常见坑**

- `min` 和 `minBy` 混淆：`min` 返回的记录中其他字段是「第一条」的，不对应最小值那条。
- 字段名/位置写法要求是 POJO 或 Tuple，否则报错。
- 状态无限增长：key 无界时（比如按订单 ID），reduce 的状态永不清理，要配合 State TTL（见第 4 章）。
- 滚动聚合每条都输出，下游写库压力大；需要「每个 key 最新一条」时可在下游幂等写，或用定时器做防抖再输出。

> **5. 结合项目**：本项目未直接使用 sum/minBy 等内置聚合。「只保留每个网关最新一条」「分组去重计数」这类逻辑都用 KeyedProcessFunction + 状态手写，以便处理 delete、TTL、回查补齐等内置聚合做不到的事情。

**6. 面试怎么问**

- Q：`min` 和 `minBy` 有什么区别？
  - 答：`min` 只保证指定字段是最小值，其他字段取第一条；`minBy` 返回最小值所在的整条记录。
- Q：reduce 和 aggregate（AggregateFunction）区别？
  - 答：reduce 输入输出同类型；AggregateFunction 有累加器，输入、累加器、输出可以不同类型，常用于窗口（见第 3 章）。

### 2.3.4 物理分区算子（补充）

**1. 是什么**

除了 keyBy，DataStream 还提供多种「数据怎么分给下游实例」的策略。

**2. 原理**

```text
  forward    1:1 直连，上下游并行度相同（可链）
  rebalance  轮询发给下游所有实例（上下游并行度不同时的默认）
  rescale    只在局部组内轮询（上游 2 个、下游 4 个：每个上游只发给 2 个下游）
  shuffle    随机
  broadcast  每条数据复制给所有下游实例
  global     全部发给下游第 0 个实例
  partitionCustom  自定义 Partitioner
```

**3. 怎么用**

```java
ds.rebalance().map(...);                         // 打散倾斜
ds.partitionCustom((key, n) -> Math.abs(key.hashCode()) % n, Event::getGatewayId);
```

**4. 常见坑**

- 上下游并行度不同时，Flink 默认用 rebalance（而非 forward），会产生网络传输。
- `global()` 会把所有数据压到一个实例，极易成为瓶颈。
- `broadcast()`（无参）只是复制数据，和 2.8 的「广播状态」`broadcast(MapStateDescriptor)` 是两回事。

> **5. 结合项目**：本项目未涉及（项目中主要通过 keyBy 分区；写 Kafka 时按 gateway_id 作为消息 key 分区，那是 Kafka 侧的分区，见 2.11）。

**6. 面试怎么问**

- Q：rebalance 和 rescale 有什么区别？
  - 答：rebalance 全局轮询，所有上游连所有下游；rescale 局部轮询，连接更少、网络开销更小。

---

## 2.4 Rich 函数与生命周期

**1. 是什么**

每个函数接口都有一个 Rich 版本（`RichMapFunction`、`RichFlatMapFunction`、`RichFilterFunction`……）。它多了三样东西：

- `open()`：初始化，类似「开工前准备工具」。
- `close()`：清理，类似「收工后归还工具」。
- `getRuntimeContext()`：拿到运行时信息——子任务编号、并行度、状态、指标、累加器。

ProcessFunction 家族本身就继承自 `AbstractRichFunction`，天然具备这些能力。

**2. 原理**

```text
  Client / JM 侧                          TaskManager 侧（每个并行实例一份）
  ──────────────                          ──────────────────────────────────
  new MyRichMap(...)   构造函数执行一次
        │ Java 序列化
        ▼
  分发到各 Task ─────────────────────────►  反序列化得到函数实例
                                            setRuntimeContext(ctx)
                                            open(openContext)     ← 每个实例调用一次
                                            map(x) × N            ← 每条数据调用
                                            close()               ← 结束/取消/失败时调用
```

- 构造函数在客户端（Application 模式下在 JM）执行，成员变量要随函数一起序列化发到 TM。
- 不能序列化的对象（数据库连接、HTTP 客户端、线程池）要声明为 `transient`，在 `open()` 里创建。
- 故障恢复时 Task 重新部署，函数实例重新反序列化，`open()` 会再执行一次。
- 1.19 起 `open(Configuration)` 标记废弃，推荐 `open(OpenContext)`；2.0 中旧签名移除（待确认是否完全移除）。

**3. 怎么用**

```java
public class EnrichMap extends RichMapFunction<Event, Event> {
    private transient Connection conn;
    private transient Map<String, Dim> dimCache;     // 本地缓存，不进 checkpoint

    @Override
    public void open(OpenContext ctx) throws Exception {
        conn = DriverManager.getConnection(URL, USER, PWD);
        dimCache = loadAll(conn);                     // 启动/重启时全量加载
        int idx = getRuntimeContext().getTaskInfo().getIndexOfThisSubtask();
        int p   = getRuntimeContext().getTaskInfo().getNumberOfParallelSubtasks();
        getRuntimeContext().getMetricGroup().gauge("dimSize", () -> dimCache.size());
    }

    @Override
    public Event map(Event e) {
        Dim d = dimCache.get(e.getDeviceId());
        return d == null ? e : e.withDim(d);
    }

    @Override
    public void close() throws Exception {
        if (conn != null) conn.close();
    }
}
```

`RuntimeContext` 常用能力：

| 能力 | 方法 |
|---|---|
| 子任务信息 | `getTaskInfo().getIndexOfThisSubtask()` 等（1.19 起旧的 `getIndexOfThisSubtask()` 废弃） |
| Keyed State | `getState` / `getMapState` / `getListState` / `getReducingState` / `getAggregatingState`（只能在 KeyedStream 上用） |
| 指标 | `getMetricGroup()` |
| 累加器 | `addAccumulator` / `getAccumulator` |
| 广播变量 | `getBroadcastVariable`（DataSet 时代，流里用广播状态） |

**4. 常见坑**

- 在构造函数里创建连接：连接不可序列化，提交时报 `NotSerializableException`。
- 在 `open()` 里创建了线程池/连接，`close()` 没关：频繁重启时连接泄漏。
- 非 keyed 流上调用 `getState()`：报 "Keyed state can only be used on a 'keyed stream'"。
- 在 `open()` 里做太重的全量加载，Task 初始化时间长；多个并行实例同时加载会给数据库带来尖峰。
- 把可变的静态变量当共享缓存：同一个 TM 内多个 slot 共享同一个 JVM，静态变量会被多个实例并发访问，需要线程安全；不同 TM 之间又不共享，语义容易混乱。

> **5. 结合项目**：
> - VPP 作业的维表缓存在算子本地 HashMap 中，**不进 checkpoint**。故障重启时 Task 重建，在 `open()` 里重新从数据库加载一份，之后再由广播流增量刷新。这样 checkpoint 小、恢复简单，代价是重启时要多一次全量查询。
> - 参与率作业在算子里同步 JDBC 查询，连接和本地 LRU 缓存（TTL 5 分钟）都在 `open()` 中初始化。

**6. 面试怎么问**

- Q：Rich 函数比普通函数多了什么？`open` 调用几次？
  - 答：多了生命周期方法和 RuntimeContext；`open` 每个并行实例调用一次，故障恢复后会再次调用。
- Q：为什么数据库连接要在 `open()` 里创建而不是构造函数里？
  - 答：构造函数在客户端执行，函数对象要序列化发到 TM，连接不可序列化；且每个并行实例需要自己的连接。
- Q：本地缓存放 HashMap 还是放状态？
  - 答：放 HashMap：不进 checkpoint、轻量、重启需重新加载；放状态：随 checkpoint 恢复、可 TTL，但增大快照。维表这种可随时重建的数据，放本地缓存更合适。

---

## 2.5 ProcessFunction 家族

### 2.5.1 家族总览与对比

**1. 是什么**

ProcessFunction 是 DataStream API 中最底层、最灵活的算子。它能拿到：每条数据、时间戳、定时器、状态、侧输出。好比「万能工位」：map/filter 能做的它都能做，map/filter 做不了的（定时、状态、分流）它也能做。

**2. 原理：家族成员对比**

| 函数 | 作用于 | 处理方法 | 定时器 | Keyed State | 典型场景 |
|---|---|---|---|---|---|
| `ProcessFunction<I,O>` | DataStream | `processElement` | 不能注册（非 keyed 报错） | 不能 | 非 keyed 的复杂处理、侧输出分流 |
| `KeyedProcessFunction<K,I,O>` | KeyedStream | `processElement` + `onTimer` | 可以 | 可以 | 去重、超时检测、防抖、状态机 |
| `CoProcessFunction<I1,I2,O>` | ConnectedStreams | `processElement1/2` | 仅 keyed connect 后可用（待确认，建议用 Keyed 版本） | 同左 | 两路流合并处理 |
| `KeyedCoProcessFunction<K,I1,I2,O>` | 两个 KeyedStream connect | `processElement1/2` + `onTimer` | 可以 | 可以 | 双流 join、对账 |
| `BroadcastProcessFunction<I1,I2,O>` | 非 keyed 流 connect 广播流 | `processElement` + `processBroadcastElement` | 不能 | 不能 | 规则下发、维表广播（无 key） |
| `KeyedBroadcastProcessFunction<K,I1,I2,O>` | KeyedStream connect 广播流 | 同上 + `onTimer` | 可以 | 可以 | 按 key 有状态 + 广播规则 |
| `ProcessWindowFunction<I,O,K,W>` | WindowedStream | `process(key, ctx, Iterable, out)` | 窗口上下文 | 有 windowState / globalState | 窗口全量计算（细节见第 3 章） |
| `ProcessJoinFunction<I1,I2,O>` | intervalJoin | `processElement(left, right, ctx, out)` | — | — | 区间 join 输出 |
| `ProcessAllWindowFunction` | AllWindowedStream | 同 PWF 无 key | — | — | 全局窗口 |

```text
                        AbstractRichFunction（open / close / getRuntimeContext）
                                       │
     ┌──────────────┬──────────────────┼────────────────────┬─────────────────────┐
 ProcessFunction  KeyedProcessFunction  Co / KeyedCo         Broadcast /           ProcessWindowFunction
                                       ProcessFunction       KeyedBroadcast         ProcessJoinFunction
                                                             ProcessFunction
   单流非keyed     单流keyed            双流                   主流+广播流            窗口/区间join
```

**3. 怎么用：选择口诀**

- 要定时器或 keyed state → 必须先 keyBy，用 Keyed 系列。
- 两条流要共享状态 → connect + Co 系列。
- 一条流要拿到「所有实例都有的配置/维表」→ 广播系列。
- 只是分流 → ProcessFunction + 侧输出。

**4. 常见坑**

- 在非 keyed 的 `ProcessFunction` 里注册定时器：运行时报 "Setting timers is only supported on a keyed streams"。
- 以为 `ProcessWindowFunction` 是增量计算：它要缓存窗口全部数据，数据量大时建议配合 `AggregateFunction` 增量聚合（第 3 章）。

> **5. 结合项目**：项目里 KeyedProcessFunction 用得最多（Top1 去重、ADS 层防抖、201 分发、状态清理）；参与率作业用不带 keyBy 的 ProcessFunction；VPP 和注册状态作业用广播系列关联维表。

**6. 面试怎么问**

- Q：ProcessFunction 家族有哪些？怎么选？
  - 答：按「单流/双流/广播、是否 keyed、是否窗口」划分；需要状态和定时器必须 keyed。
- Q：ProcessFunction 能注册定时器吗？
  - 答：只有作用在 KeyedStream 上时可以；定时器按 key + 时间戳去重存储。

### 2.5.2 ProcessFunction 与 KeyedProcessFunction

**1. 是什么**

- `ProcessFunction`：逐条处理，能读时间戳、能侧输出，不能用 keyed state 和定时器。
- `KeyedProcessFunction`：在此基础上，可按 key 使用状态和定时器，`ctx.getCurrentKey()` 拿到当前 key。

**2. 原理**

```text
  KeyedProcessOperator（每个并行实例一个）
  ┌───────────────────────────────────────────────────────────┐
  │ 输入 record(key=K1) ──► setCurrentKey(K1)                   │
  │                          │                                  │
  │                          ▼                                  │
  │              processElement(value, ctx, out)                │
  │                ├─ state.value()/update()  → 只看到 K1 的状态  │
  │                ├─ timerService.registerXxxTimer(t)           │
  │                └─ out.collect / ctx.output(tag, v)          │
  │                                                             │
  │ 定时器到点 ──► setCurrentKey(timer.key) ──► onTimer(t, ctx, out)│
  └───────────────────────────────────────────────────────────┘
  processElement 和 onTimer 由同一个线程调用，不会并发，无需加锁。
```

**3. 怎么用：Top1 保留最新**

```java
public class LatestPerKey extends KeyedProcessFunction<String, Msg, Msg> {
    private transient MapState<String, Msg> latest;

    @Override
    public void open(OpenContext ctx) {
        MapStateDescriptor<String, Msg> desc =
            new MapStateDescriptor<>("latest", Types.STRING, TypeInformation.of(Msg.class));
        desc.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofDays(90)).build()); // TTL 细节见第 4 章
        latest = getRuntimeContext().getMapState(desc);
    }

    @Override
    public void processElement(Msg m, Context ctx, Collector<Msg> out) throws Exception {
        Msg old = latest.get(m.getBizId());
        if (old == null || m.getVersion() >= old.getVersion()) {
            latest.put(m.getBizId(), m);
            out.collect(m);
        }
        // 处理时间防抖：注册一个 5 秒后的定时器（同一时间戳重复注册只算一个）
        long t = ctx.timerService().currentProcessingTime() + 5000;
        ctx.timerService().registerProcessingTimeTimer(t);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Msg> out) {
        // ctx.getCurrentKey() 即当前 key；在这里输出防抖后的结果或做清理
    }
}
```

**4. 常见坑**

- 在 `processElement` 中做阻塞调用（同步 JDBC、HTTP）：阻塞的是整个 Task 线程，同时也阻塞了 checkpoint barrier 的处理。
- 在 `onTimer` 里访问的状态是「定时器所属 key」的状态，不是最后一条数据的 key。
- 用 `ValueState<Map<...>>` 存大集合：每次读写都整体序列化（RocksDB 下），应改用 `MapState`。
- 防抖时每条数据注册一个新定时器：定时器数量爆炸。常见做法是在状态里记下「已注册的定时器时间」，没触发前不重复注册，或先 `deleteProcessingTimeTimer` 再注册。

> **5. 结合项目**：
> - **Top1 去重**：多路 Kafka 输入 union → `keyBy(gateway_id)` → KeyedProcessFunction + MapState（TTL 90 天），只保留每个网关最新一条；收到删除消息时，回查 StarRocks 补齐数据。
> - **注册状态作业**：keyBy 后用 ValueState 只保留最新一条，再关联广播维表。
> - **参与率作业**：四路输入 union 后进入**不带 keyBy 的 ProcessFunction**，因此只能用实例内存（本地 LRU 缓存），不能用 keyed state 和定时器；算子中同步 JDBC 查询，是吞吐的潜在瓶颈。
> - 定时器全部是**处理时间**：ADS 层 5 秒防抖、201 数据分发、状态清理。

**6. 面试怎么问**

- Q：KeyedProcessFunction 里 processElement 和 onTimer 会并发吗？要加锁吗？
  - 答：不会，二者由同一个 Task 线程串行调用（mailbox 模型），不需要加锁。
- Q：用 KeyedProcessFunction 实现「每个 key 只保留最新一条」怎么做？状态怎么控制大小？
  - 答：ValueState/MapState 存最新记录，按版本号或时间比较后覆盖；用 State TTL 或处理时间定时器清理长期不活跃的 key。
- Q：去重时收到 delete 怎么办？
  - 答：结合业务：可直接下发删除；若删除后需要「次新」数据，状态里没有就要回查外部存储补齐（我们回查 StarRocks）。

### 2.5.3 CoProcessFunction 与 KeyedCoProcessFunction

**1. 是什么**

两条**类型可以不同**的流 connect 后，用一个函数分别处理两边的数据，并且两边**共享同一份状态**。像一个工位有两个入料口。

**2. 原理**

```text
  streamA ──keyBy(k)──┐
                      ├─ connect ─► KeyedCoProcessOperator
  streamB ──keyBy(k)──┘              processElement1(a) ─┐
                                     processElement2(b) ─┼─► 共享 state（按 key）
                                     onTimer(t)         ─┘
```

- 两边要先按**相同语义的 key** keyBy，才能保证同一个 key 的两侧数据进入同一实例。
- 两个输入之间**没有顺序保证**，谁先到谁先处理。

**3. 怎么用：双流对账**

```java
orders.keyBy(Order::getId)
    .connect(pays.keyBy(Pay::getOrderId))
    .process(new KeyedCoProcessFunction<String, Order, Pay, String>() {
        private transient ValueState<Order> orderState;
        private transient ValueState<Pay> payState;

        @Override public void open(OpenContext c) {
            orderState = getRuntimeContext().getState(new ValueStateDescriptor<>("o", Order.class));
            payState   = getRuntimeContext().getState(new ValueStateDescriptor<>("p", Pay.class));
        }
        @Override public void processElement1(Order o, Context ctx, Collector<String> out) throws Exception {
            if (payState.value() != null) { out.collect("matched " + o.getId()); payState.clear(); }
            else { orderState.update(o);
                   ctx.timerService().registerProcessingTimeTimer(
                       ctx.timerService().currentProcessingTime() + 60_000); }
        }
        @Override public void processElement2(Pay p, Context ctx, Collector<String> out) throws Exception {
            if (orderState.value() != null) { out.collect("matched " + p.getOrderId()); orderState.clear(); }
            else payState.update(p);
        }
        @Override public void onTimer(long ts, OnTimerContext ctx, Collector<String> out) throws Exception {
            if (orderState.value() != null) out.collect("timeout " + ctx.getCurrentKey());
            orderState.clear(); payState.clear();
        }
    });
```

**4. 常见坑**

- 两侧 keyBy 的 key 类型或计算方式不一致（如一侧 String、一侧 Long）：同一业务 key 落到不同实例，永远关联不上。
- 一侧数据长期不来，另一侧状态无限堆积：必须配定时器或 TTL 清理。
- 两侧速度差很大时，快的一侧状态积压。

> **5. 结合项目**：本项目未直接使用 CoProcessFunction。项目的多路输入一般先标准化成统一类型再 union；和维表的关联用 connect 广播流（见 2.8）。

**6. 面试怎么问**

- Q：KeyedCoProcessFunction 能保证两条流的先后顺序吗？
  - 答：不能，两侧数据到达顺序不确定，需要两边都缓存状态、互相等待，并配超时清理。

### 2.5.4 Context 与 TimerService 概览

**1. 是什么**

`Context` 是每次调用时传入的「随身工具包」；`TimerService` 是其中的「闹钟」。定时器的触发语义、事件时间定时器与 watermark 的关系见第 3 章，这里只做概览。

**2. 原理：Context 能做什么**

| 方法 | 说明 |
|---|---|
| `ctx.timestamp()` | 当前数据的事件时间戳（没有时为 null） |
| `ctx.timerService()` | 获取 TimerService |
| `ctx.output(tag, value)` | 侧输出 |
| `ctx.getCurrentKey()` | 当前 key（Keyed 系列） |
| `OnTimerContext.timeDomain()` | 触发的是 EVENT_TIME 还是 PROCESSING_TIME |

TimerService：

```text
  currentProcessingTime()               当前处理时间
  currentWatermark()                    当前 watermark
  registerProcessingTimeTimer(t)        注册处理时间定时器
  registerEventTimeTimer(t)             注册事件时间定时器
  deleteProcessingTimeTimer(t)          删除
  deleteEventTimeTimer(t)               删除

  定时器存储：按 (key, timestamp) 去重；同一 key 同一时间只会触发一次；
             定时器会随 checkpoint 持久化。
```

**3. 怎么用**

```java
long now = ctx.timerService().currentProcessingTime();
long fireAt = now - now % 5000 + 5000;   // 对齐到 5 秒边界，减少定时器数量（合并定时器）
ctx.timerService().registerProcessingTimeTimer(fireAt);
```

**4. 常见坑**

- 所有 Source 都 noWatermarks 时，事件时间定时器永远不会触发（watermark 不推进）。
- 定时器时间戳精度到毫秒，按秒对齐可以把大量定时器合并。

> **5. 结合项目**：因为所有 Source 都是 noWatermarks，项目里只能、也只用了处理时间定时器（5 秒防抖、201 分发、状态清理）。

**6. 面试怎么问**

- Q：Source 不生成 watermark，事件时间定时器会触发吗？
  - 答：不会。watermark 一直是 Long.MIN_VALUE，事件时间定时器和窗口都不会触发；这时只能用处理时间。
- Q：同一个 key 注册多次同一时间的定时器会触发几次？
  - 答：一次，定时器按 key + 时间戳去重。

---

## 2.6 多流操作

### 2.6.1 union

**1. 是什么**

把多条**类型相同**的流合并成一条。像几条支流汇入一条大河，水还是水。

**2. 原理**

```text
  streamA (T) ──┐
  streamB (T) ──┼── union ──► DataStream<T>
  streamC (T) ──┘
```

- 没有新算子，下游算子直接拥有多个输入通道（逻辑上把多个上游连到同一个下游）。
- 不去重，不保证不同流之间的顺序。
- 使用事件时间时，下游 watermark 取所有输入的最小值。

**3. 怎么用**

```java
DataStream<Msg> all = kafkaA.union(kafkaB, bootstrapSource, resyncSource);
```

**4. 常见坑**

- 类型必须完全一致：不同来源要先 map 成统一的包装类型（如带 `source` 字段的统一消息体）。
- 同一个流 union 自己：每条数据会出现两次。
- 多路 union 后某一路的数据可能比另一路新（比如实时流先到、引导数据后到），下游要用版本号/时间戳判断新旧，不能「后到覆盖先到」。

> **5. 结合项目**：
> - Top1 去重：多路 Kafka 输入 union 后 keyBy。
> - 有界引导 Source（StarRocks 历史）与 Kafka 实时流 union。
> - 参与率作业：两路 Kafka、一路 MySQL CDC 触发、一路有界初始化 Source，**四路 union** 后进入 ProcessFunction，四路数据先统一成相同类型。
> - 注册状态作业：两个 topic 标准化后 union。

**6. 面试怎么问**

- Q：union 有什么要求？会去重吗？
  - 答：类型必须相同，可一次合并多条；不去重、不保序。

### 2.6.2 connect（CoMap / CoFlatMap / CoProcess）

**1. 是什么**

把**两条**流「连接」起来，两条流类型可以不同，各自保留自己的类型，交给一个 Co 函数分别处理，并且可以共享状态。像「一个人同时接两个电话」。

**2. 原理**

```text
  DataStream<A> ──┐
                  ├── connect ──► ConnectedStreams<A,B>
  DataStream<B> ──┘                   │
                     ┌────────────────┼────────────────────┐
                 CoMapFunction    CoFlatMapFunction    CoProcessFunction
                 map1(A)→O        flatMap1(A,out)       processElement1/2
                 map2(B)→O        flatMap2(B,out)       + Context / 状态 / 定时器(keyed)
```

**3. 怎么用**

```java
ConnectedStreams<Event, Rule> cs = events.connect(rules);
DataStream<String> out = cs.map(new CoMapFunction<Event, Rule, String>() {
    @Override public String map1(Event e) { return "event:" + e.getId(); }
    @Override public String map2(Rule r)  { return "rule:" + r.getName(); }
});
```

**4. 常见坑**

- connect 只能两条流，多条要嵌套或先 union。
- 普通（非广播）connect 时，rules 流只会进入下游的某一个实例；若需要每个实例都拿到规则，要用广播（2.8）。
- 两侧要共享 keyed 状态，必须两侧都 keyBy 且 key 语义一致。

> **5. 结合项目**：项目中 connect 主要用于「主流 connect 广播维表流」（VPP、注册状态作业），见 2.8。

**6. 面试怎么问**

- Q：connect 之后能用几种函数？
  - 答：CoMap、CoFlatMap、CoProcess（以及 keyed 版本、广播版本）。

### 2.6.3 union 与 connect 的区别

| 对比项 | union | connect |
|---|---|---|
| 流的数量 | 多条 | 只能两条 |
| 类型要求 | 必须相同 | 可以不同 |
| 处理函数 | 下游普通函数，不区分来源 | Co 函数，分别处理两侧（map1/map2） |
| 共享状态 | 合并后本就是一条流 | 两侧共享同一个算子的状态 |
| 典型场景 | 同构数据合流 | 异构流协同：规则 + 事件、维表 + 事实、双流对账 |

> **5. 结合项目**：项目里同构的多路业务数据（多 topic、引导、重同步）用 union；异构的「事实流 + 维表流」用 connect 广播流。

**面试怎么问**

- Q：union 和 connect 区别？
  - 答：数量（多 vs 2）、类型（同 vs 可不同）、处理方式（统一 vs 分别）、能否共享状态。

### 2.6.4 窗口 join

**1. 是什么**

两条流在**同一个窗口**内按 key 做 inner join，只输出两边都有的配对。窗口细节见第 3 章。

**2. 原理**

```text
  窗口 [0,5)
  A: a1(k1) a2(k2)          ─┐
  B: b1(k1) b2(k1) b3(k3)   ─┴─► 同 key 笛卡尔积： (a1,b1) (a1,b2)
                                 k2、k3 只有一边 → 不输出（只支持 inner join）
```

- 底层：两条流打上标签后 union，按 key + 窗口缓存，窗口触发时做笛卡尔积，调用 `JoinFunction`。

**3. 怎么用**

```java
a.join(b)
 .where(A::getKey).equalTo(B::getKey)
 .window(TumblingEventTimeWindows.of(Duration.ofSeconds(5)))   // 1.19+ 用 Duration，老版本 Time（待确认）
 .apply((x, y) -> x.getKey() + "," + y.getValue());
```

**4. 常见坑**

- 只支持 inner join；需要 left join 用 coGroup。
- 跨窗口边界的两条数据关联不上（a 在 4.9 秒，b 在 5.1 秒）。
- 窗口内数据全部缓存，窗口大或热点 key 时状态大。

> **5. 结合项目**：本项目未涉及（项目 Source 都是 noWatermarks，未使用事件时间窗口 join）。

**6. 面试怎么问**

- Q：window join 能做 left join 吗？
  - 答：不能，只支持 inner join；left/outer 用 coGroup 或 KeyedCoProcessFunction 自己实现。

### 2.6.5 intervalJoin（区间 join）

**1. 是什么**

不依赖固定窗口，而是对左流每条数据，关联右流中时间落在 `[左时间 + lower, 左时间 + upper]` 区间内的数据。像「下单后 15 分钟内的支付才算这笔订单的支付」。

**2. 原理**

```text
  左流 a(t=10)  ──► 关联右流时间 ∈ [10 + lower, 10 + upper]
                    lower=-2, upper=+3  → [8, 13]

  时间轴: 6   7   8   9   10  11  12  13  14
  右流:       b1      b2      b3          b4
  匹配:               b2      b3                （b1、b4 不在区间）

  实现：两侧都缓存到 MapState（按时间戳），新数据到来时扫描对侧缓存；
       watermark 越过边界后清理过期缓存。
```

- 只支持 **KeyedStream**、**事件时间**、**inner join**。
- 默认闭区间，可用 `lowerBoundExclusive()` / `upperBoundExclusive()` 改开区间。

**3. 怎么用**

```java
orders.keyBy(Order::getId)
    .intervalJoin(pays.keyBy(Pay::getOrderId))
    .between(Duration.ofMinutes(0), Duration.ofMinutes(15))   // 1.19+ 签名，老版本用 Time（待确认）
    .process(new ProcessJoinFunction<Order, Pay, String>() {
        @Override
        public void processElement(Order o, Pay p, Context ctx, Collector<String> out) {
            out.collect(o.getId() + " paid");
        }
    });
```

**4. 常见坑**

- 必须有 watermark，否则状态永不清理、结果也可能不符合预期。处理时间下会报不支持（待确认具体报错）。
- 区间越大，缓存越多。
- 迟到数据（时间戳小于 watermark）被直接丢弃；1.x 部分版本可通过 `sideOutputLeftLateData` / `sideOutputRightLateData` 输出（待确认引入版本）。

> **5. 结合项目**：本项目未涉及（所有 Source 都是 noWatermarks，基于事件时间的 intervalJoin 不适用）。

**6. 面试怎么问**

- Q：intervalJoin 和 window join 区别？
  - 答：window join 按固定窗口划分，跨窗口关联不上；intervalJoin 以每条左流数据为中心的相对区间，更贴合「X 之后 N 分钟内」的业务；两者都只支持 inner join，intervalJoin 只支持事件时间。

### 2.6.6 coGroup

**1. 是什么**

和 window join 类似，但不做笛卡尔积，而是把同一窗口、同一 key 的**两侧数据集合**一次性交给你，你自己决定怎么输出。因此可以实现 left / right / full outer join。

**2. 原理**

```text
  窗口内 key=k1:  A 侧 [a1]      B 侧 []         → coGroup(Iterable[a1], Iterable[])
  窗口内 key=k2:  A 侧 []        B 侧 [b1,b2]    → coGroup(Iterable[],   Iterable[b1,b2])
  只要任意一侧有数据，就会被调用 → 能做 outer join
```

**3. 怎么用：left join**

```java
a.coGroup(b)
 .where(A::getKey).equalTo(B::getKey)
 .window(TumblingProcessingTimeWindows.of(Duration.ofSeconds(10)))
 .apply(new CoGroupFunction<A, B, String>() {
     @Override
     public void coGroup(Iterable<A> as, Iterable<B> bs, Collector<String> out) {
         for (A x : as) {
             boolean matched = false;
             for (B y : bs) { matched = true; out.collect(x + "," + y); }
             if (!matched) out.collect(x + ",null");
         }
     }
 });
```

**4. 常见坑**

- 本质仍是窗口操作，窗口触发前不输出，延迟等于窗口长度。
- 两侧数据都要缓存整个窗口。

> **5. 结合项目**：本项目未涉及。

**6. 面试怎么问**

- Q：DataStream 怎么实现 left join？
  - 答：① coGroup + 窗口；② KeyedCoProcessFunction 两侧缓存 + 定时器超时输出未匹配数据；③ 转 Table/SQL 用 LEFT JOIN（第 5 章）。

---

## 2.7 侧输出 OutputTag

**1. 是什么**

侧输出让一个算子除了主输出外，再输出若干条「旁路」流，且旁路流的类型可以和主流不同。好比快递分拣：正常件走主传送带，破损件、地址不详件分别扔进旁边的筐。

**2. 原理**

```text
                         ┌──► 主输出 out.collect(x)            → DataStream<O>
  input ──► ProcessFunction
                         ├──► ctx.output(dirtyTag, raw)        → getSideOutput(dirtyTag)
                         └──► ctx.output(lateTag, evt)         → getSideOutput(lateTag)
```

- OutputTag 由「名称 + 类型」唯一标识。
- 侧输出与主输出在同一个算子中产生，只遍历一次数据，比「多次 filter」效率更高。

**3. 怎么用**

```java
// 注意末尾的 {}：匿名子类，用于保留泛型信息
final OutputTag<String> dirtyTag = new OutputTag<String>("dirty") {};
// 或显式给类型：new OutputTag<>("dirty", Types.STRING)

SingleOutputStreamOperator<Event> main = raw.process(new ProcessFunction<String, Event>() {
    @Override
    public void processElement(String s, Context ctx, Collector<Event> out) {
        try {
            out.collect(parse(s));
        } catch (Exception e) {
            ctx.output(dirtyTag, s);       // 脏数据走侧输出，不让作业失败
        }
    }
});
DataStream<String> dirty = main.getSideOutput(dirtyTag);
dirty.sinkTo(dirtySink);
```

可以发侧输出的地方：`ProcessFunction`、`KeyedProcessFunction`、`CoProcessFunction`、`KeyedCoProcessFunction`、`ProcessWindowFunction`、`ProcessAllWindowFunction`、广播系列函数；窗口迟到数据还可用 `.sideOutputLateData(tag)`（第 3 章）。

**split / select 已移除**：旧的 `DataStream#split` + `SplitStream#select` 在 1.x 早期就已废弃，并在 **Flink 1.12 中移除**。它的问题是不能连续 split、只能同类型；侧输出完全替代了它。

**4. 常见坑**

- `new OutputTag<String>("x")` 少写 `{}`：泛型擦除，运行时报无法推断类型。
- `getSideOutput` 必须在产生侧输出的那个算子返回的 `SingleOutputStreamOperator` 上调用，中间不能再接别的算子。
- 侧输出没有被消费（没接 Sink）：数据被丢弃，但不报错。

> **5. 结合项目**：本项目未涉及。

**6. 面试怎么问**

- Q：怎么把一条流按条件拆成多条？split 还能用吗？
  - 答：用 ProcessFunction + OutputTag 侧输出；split/select 已在 1.12 移除。侧输出支持不同类型、一次遍历。
- Q：OutputTag 为什么要写成匿名内部类？
  - 答：Java 泛型擦除，匿名子类可以通过反射拿到泛型参数，从而得到 TypeInformation。

---

## 2.8 广播流模式（Broadcast State Pattern）

**1. 是什么**

把一条「低频、数据量小」的流（规则、配置、维表）复制给下游**每一个并行实例**，并存进「广播状态」。另一条「高频、数据量大」的主流在处理时，就可以读取这份广播状态。好比总部给所有门店下发价目表，每个门店都有一份，收银时直接查。

**2. 原理**

```text
                       ruleStream.broadcast(ruleDesc)
  ruleStream ──────────────────────┬──────────────┬──────────────┐
  (低频)                            ▼              ▼              ▼
                            ┌────────────┐  ┌────────────┐  ┌────────────┐
  mainStream ──(keyBy 可选)─►│ instance 0 │  │ instance 1 │  │ instance 2 │
  (高频)                     │ Broadcast  │  │ Broadcast  │  │ Broadcast  │
                            │ State 副本  │  │ State 副本  │  │ State 副本  │
                            └────────────┘  └────────────┘  └────────────┘

  processBroadcastElement(rule, Context)        → 读写广播状态
  processElement(event, ReadOnlyContext)        → 只读广播状态
```

关键规则：

- **只有广播侧能修改状态**：主流侧拿到的是 `ReadOnlyBroadcastState`。原因是 Flink 不在实例之间同步状态，如果主流侧能改，各实例的副本就会不一致。
- **各实例状态要一致**：广播侧的处理逻辑必须是**确定性的**——同样的广播数据，每个实例都得出同样的状态。不能依赖本实例收到的主流数据、随机数、当前时间。
- **不保证广播数据在各实例中的到达顺序一致**：不同实例可能以不同顺序看到广播元素（与主流数据交错的顺序也不同），逻辑不能依赖到达顺序。
- **存储**：广播状态是 operator state 的一种，始终放在**堆内存**（不使用 RocksDB），所以必须小。
- **checkpoint**：每个实例都会快照自己的那份广播状态（避免所有实例读同一个文件造成热点）；恢复时扩容的新实例读取已有副本。

非 keyed 与 keyed 两种处理函数的区别：

| 对比项 | BroadcastProcessFunction | KeyedBroadcastProcessFunction |
|---|---|---|
| 主流 | 非 keyed DataStream | KeyedStream |
| keyed state | 不能用 | 能用（主流侧按当前 key） |
| 定时器 | 不能用 | 能用（`onTimer`） |
| 广播侧特有能力 | — | `ctx.applyToKeyedState(desc, fn)`：对**所有 key** 的某个 keyed state 做批量操作（如规则变更时清理） |
| 主流侧 Context | `ReadOnlyContext` | `ReadOnlyContext`（可 `getCurrentKey()`） |

**3. 怎么用**

```java
MapStateDescriptor<String, DimInfo> dimDesc =
    new MapStateDescriptor<>("dim", Types.STRING, TypeInformation.of(DimInfo.class));

BroadcastStream<DimInfo> dimBc = dimStream.broadcast(dimDesc);

events.keyBy(Event::getDeviceId)
    .connect(dimBc)
    .process(new KeyedBroadcastProcessFunction<String, Event, DimInfo, Event>() {
        @Override
        public void processElement(Event e, ReadOnlyContext ctx, Collector<Event> out) throws Exception {
            DimInfo d = ctx.getBroadcastState(dimDesc).get(e.getDeviceId());   // 只读
            out.collect(d == null ? e : e.withDim(d));
        }
        @Override
        public void processBroadcastElement(DimInfo d, Context ctx, Collector<Event> out) throws Exception {
            BroadcastState<String, DimInfo> st = ctx.getBroadcastState(dimDesc);
            if (d.isDeleted()) st.remove(d.getDeviceId()); else st.put(d.getDeviceId(), d);
        }
    });
```

- 一个 `broadcast()` 可以传多个 `MapStateDescriptor`，对应多份广播状态。
- 非 keyed 版本：`events.connect(dimBc).process(new BroadcastProcessFunction<...>() {...})`。

**4. 常见坑**

- **主流先到、广播还没到**：作业刚启动时广播状态为空，主流数据查不到维度。常用办法：主流侧先缓存到 keyed state，等广播到了再补发；或者在 `open()` 中预加载一份。
- **广播状态太大**：每个实例全量一份且在堆内存，维表上百万条时内存和 checkpoint 都吃紧。
- **在主流侧修改广播状态**：拿到的是只读视图，强行修改会抛异常；在 `processBroadcastElement` 里依赖非确定性逻辑，会导致实例间不一致。
- **广播状态与本地缓存二选一要想清楚**：用 BroadcastState，状态随 checkpoint 自动恢复；用算子本地 HashMap，checkpoint 不包含它，重启后必须重新加载。

> **5. 结合项目**：
> - **VPP 维表关联**：从 Async I/O 改为「周期刷新维表的自定义 Source + 广播流」。维表数据实际缓存在算子本地 HashMap 中（不写入 BroadcastState，**不进 checkpoint**），在 `open()` 中全量加载，之后由广播流周期刷新。好处：checkpoint 小、维表更新统一由 Source 周期拉取，主流不再逐条访问数据库；代价：重启时依赖 `open()` 重新加载，且本地 HashMap 的一致性要靠广播数据本身保证（每个实例收到相同的广播数据）。
> - **注册状态作业**：keyBy + ValueState 保留最新一条后，再关联广播维表。
> - 另有一个作业**声明了广播状态描述符，但没往 BroadcastState 里写**。`broadcast()` 必须传入描述符，这在 API 上是合法的；但该广播状态始终为空，实际起作用的是别处的缓存。面试时可以说明：这是把广播流仅当作「数据分发通道」使用，状态容错由本地重新加载兜底；同时也是一个可以改进的点（要么真正使用 BroadcastState，要么在代码中注释清楚意图）。

**6. 面试怎么问**

- Q：广播状态为什么只允许广播侧修改？
  - 答：Flink 不在实例间同步状态。只有广播侧的输入是每个实例都相同的，保证确定性处理后各副本才会一致；主流数据每个实例不同，如果能修改就会不一致。
- Q：BroadcastProcessFunction 和 KeyedBroadcastProcessFunction 的区别？
  - 答：后者主流是 KeyedStream，可以用 keyed state、定时器，广播侧还能通过 `applyToKeyedState` 遍历所有 key 的状态。
- Q：你们维表为什么从 Async I/O 改成广播？维表放 BroadcastState 还是本地 HashMap？
  - 答（可从这几个角度讲）：维表小、变化不频繁，广播后每条数据本地查找，没有网络 RT，也不再给数据库造成逐条查询压力；我们放本地 HashMap，不进 checkpoint，重启在 `open()` 里重载，换来更小的 checkpoint 和更简单的恢复。

---

## 2.9 Async I/O

**1. 是什么**

在算子里访问外部系统（数据库、Redis、HTTP）时，同步调用要等结果返回才能处理下一条，大部分时间在「干等」。Async I/O 让一个并行实例同时发出多个请求，谁先返回先处理谁。好比餐厅服务员：同步是点完一桌等上完菜再去下一桌；异步是挨桌点单，厨房出菜了再送。

**2. 原理**

```text
  AsyncWaitOperator（每个并行实例）
  ┌──────────────────────────────────────────────────────────────────┐
  │ 输入 x ──► asyncInvoke(x, resultFuture) ──► 发出异步请求（不阻塞）   │
  │              │                                                     │
  │              ▼                                                     │
  │   StreamElementQueue（容量 = capacity）                              │
  │   ┌────┬────┬────┬────┬────┐                                       │
  │   │ x1 │ x2 │ x3 │ x4 │... │  队列满 → 阻塞上游 → 反压               │
  │   └────┴────┴────┴────┴────┘                                       │
  │              │ 外部线程回调 resultFuture.complete(results)           │
  │              ▼                                                     │
  │   ordered：按输入顺序输出（x1 没回来，x2 回来了也要等）               │
  │   unordered：谁先完成谁输出；但不会跨越 watermark 输出                │
  │   超时：调用 timeout(x, resultFuture)，默认抛异常 → 作业失败重启       │
  └──────────────────────────────────────────────────────────────────┘

  吞吐估算（单实例）≈ capacity / 平均响应时间
  例：capacity=8，RT=10ms → 约 800 条/秒
```

- **ordered 与 unordered**：ordered 要等队头完成，存在「队头阻塞」，延迟更高；unordered 吞吐和延迟更好。使用事件时间时，unordered 以 watermark 为边界分段：同一段内乱序，不跨段。没有 watermark（处理时间）时完全无序。
- **与 checkpoint 的关系**：做快照时，队列中**尚未完成**的输入元素会被存入算子状态。恢复后这些元素重新调用 `asyncInvoke`。因此：Flink 内部状态是 exactly-once 的，但**外部请求可能被重复发起**，外部调用要幂等（查询天然幂等，写操作要小心）。
- **retry（1.16 起，FLIP-232）**：通过 `AsyncRetryStrategy` 按结果或异常重试，内置固定延迟和指数退避两种策略。重试时的超时是「包含所有重试在内的总超时」（待确认）。

**3. 怎么用 / 关键参数**

```java
public class DimLookup extends RichAsyncFunction<Event, Event> {
    private transient ExecutorService pool;          // 外部客户端不支持异步时，用线程池包装
    @Override public void open(OpenContext ctx) { pool = Executors.newFixedThreadPool(8); }

    @Override
    public void asyncInvoke(Event e, ResultFuture<Event> rf) {
        CompletableFuture.supplyAsync(() -> queryDim(e.getDeviceId()), pool)
            .whenComplete((dim, err) -> {
                if (err != null) rf.completeExceptionally(err);
                else rf.complete(Collections.singleton(e.withDim(dim)));
            });
    }

    @Override
    public void timeout(Event e, ResultFuture<Event> rf) {
        rf.complete(Collections.singleton(e));       // 超时降级：不关联维度直接下发，而不是让作业失败
    }

    @Override public void close() { pool.shutdown(); }
}

// 无序，超时 3 秒，容量 8
AsyncDataStream.unorderedWait(events, new DimLookup(), 3, TimeUnit.SECONDS, 8);

// 有序 + 重试：最多 3 次，固定间隔 100ms，结果为空或异常时重试
AsyncRetryStrategy<Event> retry =
    new AsyncRetryStrategies.FixedDelayRetryStrategyBuilder<Event>(3, 100L)
        .ifResult(RetryPredicates.EMPTY_RESULT_PREDICATE)
        .ifException(RetryPredicates.HAS_EXCEPTION_PREDICATE)
        .build();
AsyncDataStream.orderedWaitWithRetry(events, new DimLookup(), 3, TimeUnit.SECONDS, 8, retry);
```

| 参数 | 含义 | 建议 |
|---|---|---|
| `timeout` | 单条请求超时 | 大于外部 P99 RT；重写 `timeout()` 做降级 |
| `capacity` | 每个实例同时在途的最大请求数 | 不传时默认 100；受外部系统承载能力约束 |
| ordered / unordered | 输出是否保序 | 下游依赖顺序（如同 key 新旧覆盖）用 ordered |
| `AsyncRetryStrategy` | 重试策略 | `FixedDelayRetryStrategyBuilder` / `ExponentialBackoffDelayRetryStrategyBuilder` |

**4. 常见坑**

- 在 `asyncInvoke` 里同步阻塞查询：等于没用异步，还占着队列。必须用异步客户端，或交给自己的线程池。
- 没有重写 `timeout()`：默认抛 `TimeoutException`，一次超时就导致作业重启。
- `ResultFuture` 只能 complete 一次；异常要 `completeExceptionally`，不能吞掉，否则该元素永远不完成，直到超时。
- `RichAsyncFunction` **不支持访问状态**（`getState` 会抛异常），缓存只能用实例内存。
- capacity 过大：把外部数据库打挂；过小：吞吐上不去。并发总数 = capacity × 并行度。
- unordered 可能打乱同一 key 的先后顺序：如果下游按「后到覆盖」处理，会把旧数据覆盖到新数据上。

> **5. 结合项目**：
> - 201 作业同时用了 `unorderedWait`（capacity 8）和 `orderedWaitWithRetry`。面试时可以讲清选型逻辑：对顺序不敏感的环节用 unordered 换吞吐；需要保序、且外部查询可能暂时失败或结果为空的环节用带重试的 ordered。
> - VPP 作业原来用 Async I/O 关联维表，后来改成「周期刷新维表的自定义 Source + 广播流」，主流不再逐条访问外部存储（见 2.8、2.10）。

**6. 面试怎么问**

- Q：Async I/O 的原理？ordered 和 unordered 区别？
  - 答：队列 + 回调，单实例多请求并发；ordered 按输入顺序输出，有队头阻塞；unordered 先完成先输出，事件时间下不跨 watermark。
- Q：Async I/O 怎么保证 exactly-once？
  - 答：未完成的输入随 checkpoint 存入状态，恢复后重新发起请求。Flink 状态一致，但外部调用可能重复，需幂等。
- Q：capacity 怎么定？超时怎么处理？
  - 答：按「目标吞吐 × 外部 RT」估算并受外部承载上限约束；重写 `timeout()` 降级或配合重试策略，避免超时就重启。

---

## 2.10 维表关联方案对比

**1. 是什么**

维表关联就是「事实流的每条数据，补上维度信息」，比如给设备数据补上所属电站、分组。核心矛盾：**维表新鲜度** vs **性能** vs **一致性**。

**2. 原理：五种方案**

```text
  ① 预加载      open() 全量加载到内存 HashMap，（可选）定时线程全量刷新
  ② 广播        维表变更流 / 周期拉取 Source → broadcast → 每个实例一份
  ③ Async I/O   每条数据异步查外部存储，配本地缓存
  ④ Lookup Join SQL：JOIN dim FOR SYSTEM_TIME AS OF proc_time，按需查 + 缓存（第 5 章）
  ⑤ Temporal Join SQL：基于事件时间的版本表 join，关联「当时」的维度版本（第 5 章）
```

| 方案 | 维表规模 | 新鲜度 | 外部压力 | 一致性/语义 | 适用场景 |
|---|---|---|---|---|---|
| 预加载 | 小（几万~几十万） | 差，取决于刷新周期 | 低（周期全量） | 刷新瞬间各实例可能不一致 | 字典表、配置 |
| 广播 | 小~中 | 好（变更流秒级）/ 中（周期拉取） | 低 | 广播侧确定性则各实例一致；有「主流先到」问题 | 维表小且需要较实时更新 |
| Async I/O | 大 | 好（可配缓存 TTL） | 高（按 QPS） | 处理时间语义，查的是「查询时刻」的值 | 维表大、无法全量放内存 |
| Lookup Join | 大 | 好 | 中（带缓存） | 处理时间语义 | SQL 作业 |
| Temporal Join | 中 | 精确到事件时间版本 | 无（维表也是流） | 事件时间语义，可回溯 | 需要「按当时版本」关联（如汇率） |

**缓存策略**

```text
  ┌───────── 本地缓存 ─────────┐
  │ LRU（Guava/Caffeine）       │  maximumSize 控内存，expireAfterWrite 控新鲜度
  │ 缓存空值（防穿透）          │  查不到也缓存一个短 TTL 的空标记
  │ 全量缓存 + 定时刷新          │  适合小表
  └────────────────────────────┘
  Lookup Join（JDBC connector）：lookup.cache = PARTIAL，
    lookup.partial-cache.max-rows / expire-after-write / expire-after-access / cache-missing-key
  （1.16 起 FLIP-221 统一了 lookup 缓存配置，旧的 lookup.cache.max-rows、lookup.cache.ttl 已废弃；FULL 缓存支持哪些 connector 待确认）
```

**3. 怎么用：同步查询 + 本地 LRU 缓存**

```java
private transient Cache<String, Dim> cache;
@Override public void open(OpenContext ctx) {
    cache = Caffeine.newBuilder()
        .maximumSize(100_000)
        .expireAfterWrite(Duration.ofMinutes(5))
        .build();
}
private Dim lookup(String id) {
    return cache.get(id, k -> queryByJdbc(k));   // 未命中才查库
}
```

**4. 常见坑**

- 缓存 TTL 期间维表变了：关联结果是旧值。需要强一致就配合 CDC 变更主动失效缓存或触发重算。
- 多个并行实例各自缓存：缓存总量 = 单实例 × 并行度；如果先按维表 key keyBy，可提高命中率。
- 维表有删除：预加载/广播方案要处理 delete 事件，否则内存里永远有脏数据。
- 维表变更后，已经输出的历史结果不会自动更新；需要「维表变更 → 触发重算」机制。

> **5. 结合项目**：项目里三种做法都有：
> - **广播 + 本地缓存**：VPP 从 Async I/O 改为周期刷新维表的自定义 Source + 广播流；维表放算子本地 HashMap，不进 checkpoint，重启在 `open()` 重载。
> - **Async I/O**：201 作业，`unorderedWait`（capacity 8）和 `orderedWaitWithRetry`。
> - **同步查询 + 本地 LRU**：参与率作业在 ProcessFunction 里同步 JDBC 查询，配本地 LRU 缓存（TTL 5 分钟）；同时把维表的 MySQL CDC 变更经 `flatMap` 转成「重算触发消息」union 进主流，解决「维表变了但结果没更新」的问题。
> - **周期重同步**：每 8 小时从 StarRocks 回查校正，作为最终一致性的兜底。

**6. 面试怎么问**

- Q：Flink 维表关联有哪些方案？怎么选？
  - 答：按维表大小、更新频率、一致性要求选：小表预加载/广播，大表 Async I/O 或 Lookup Join + 缓存，要按事件时间版本关联用 Temporal Join。
- Q：维表变化后，已经算出的结果怎么办？
  - 答：缓存 TTL 只能保证后续数据用新值；历史结果要靠「维表变更触发重算」或周期性回查校正。

---

## 2.11 Sink

### 2.11.1 新版 Sink V2（SinkWriter / Committer）

**1. 是什么**

统一的流批 Sink 接口（FLIP-143 引入，FLIP-191 / FLIP-372 演进），通过 `ds.sinkTo(sink)` 使用。它把写出拆成两步：

- **SinkWriter**：每个并行实例一个，负责接收数据、缓冲、写出或预提交。
- **Committer**：在 checkpoint 完成后提交（两阶段提交的第二阶段），用于 exactly-once。

旧接口 `SinkFunction` / `addSink` / `TwoPhaseCommitSinkFunction` 在 1.x 后期已废弃，**2.0 中移除（迁入 legacy，待确认细节）**。

**2. 原理**

```text
   数据 ──► SinkWriter.write(element, ctx)        缓冲 / 写入事务
              │
   barrier ──► SinkWriter.flush(false)             at-least-once：此处把缓冲刷出
              │
              ▼  prepareCommit() → 产生 committable（如事务句柄）
           Committer 算子（随 checkpoint 保存 committable）
              │
   checkpoint 完成通知（notifyCheckpointComplete）
              ▼
           Committer.commit(requests)               exactly-once：此处提交事务；失败可 retryLater
```

- 1.19 起接口按能力拆分（FLIP-372）：基础 `Sink` + `SupportsCommitter`（两阶段提交）+ `SupportsWriterState`（Writer 有状态）+ `SupportsPreWriteTopology` / `SupportsPreCommitTopology` / `SupportsPostCommitTopology`（插入自定义拓扑，如小文件合并）。旧的 `TwoPhaseCommittingSink`、`StatefulSink` 已废弃。

**3. 怎么用：最简 at-least-once Sink**

```java
public class BatchHttpSink implements Sink<String> {
    @Override
    public SinkWriter<String> createWriter(WriterInitContext ctx) {   // 1.19+ 签名
        return new SinkWriter<String>() {
            private final List<String> buf = new ArrayList<>();
            @Override public void write(String e, Context c) throws IOException {
                buf.add(e);
                if (buf.size() >= 1000) flush(false);
            }
            @Override public void flush(boolean endOfInput) throws IOException {
                if (!buf.isEmpty()) { send(buf); buf.clear(); }   // checkpoint 前会被调用
            }
            @Override public void close() throws Exception { flush(true); }
        };
    }
}
ds.sinkTo(new BatchHttpSink()).name("http-sink").uid("http-sink");
```

**4. 常见坑**

- 只在 `write` 里按条数刷：低峰期数据停在缓冲里很久，要加定时刷新（如通过 `WriterInitContext#getProcessingTimeService()` 注册定时回调；若用额外线程，要注意线程安全）。
- `flush` 没把数据真正发出就返回：checkpoint 成功但数据丢失，破坏 at-least-once。
- Committer 的 `commit` 必须幂等：恢复后同一批 committable 可能被再次提交。

> **5. 结合项目**：下游写 StarRocks 主键模型用的是自定义 Stream Load 写入（见 2.11.4），靠 label 幂等和主键 upsert 保证重试不产生重复。

**6. 面试怎么问**

- Q：Sink V2 是怎么实现 exactly-once 的？
  - 答：Writer 在 checkpoint 时 prepareCommit 生成 committable（如事务），committable 随 checkpoint 保存；checkpoint 完成后 Committer 提交；失败恢复时重新提交，要求提交幂等。

### 2.11.2 KafkaSink

**1. 是什么**

Kafka 的 Sink V2 实现，支持三种投递保证。

**2. 原理**

```text
  NONE           ：发了就不管，不在 checkpoint 时 flush，故障可能丢也可能重
  AT_LEAST_ONCE  ：checkpoint 时 flush 生产者缓冲并等待 ack，不丢，可能重复
  EXACTLY_ONCE   ：Kafka 事务
     checkpoint n 开始 ──► 每个 subtask 开一个事务，持续写
     barrier 到达     ──► flush + preCommit，开启下一个事务
     checkpoint 完成  ──► commit 事务 n
     下游消费者 isolation.level=read_committed 才看不到未提交数据
     transactional.id = 前缀 + subtaskId + 计数器
```

**3. 怎么用**

```java
KafkaSink<Event> sink = KafkaSink.<Event>builder()
    .setBootstrapServers(BROKERS)
    .setRecordSerializer(KafkaRecordSerializationSchema.<Event>builder()
        .setTopic("dws_gateway")
        .setKeySerializationSchema(e -> e.getGatewayId().getBytes(StandardCharsets.UTF_8)) // 按 key 分区
        .setValueSerializationSchema(e -> toJsonBytes(e))
        .build())
    .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)       // 默认 NONE
    // EXACTLY_ONCE 时必须设置，且在共用同一 Kafka 集群的作业间唯一
    // .setTransactionalIdPrefix("job-a-gateway")
    // .setProperty("transaction.timeout.ms", "900000")
    .build();
```

**4. 常见坑**

- **默认投递保证是 NONE**，不显式设置就可能丢数据。
- EXACTLY_ONCE：`transaction.timeout.ms` 必须大于「checkpoint 间隔 + 最大恢复时间」，又不能超过 broker 的 `transaction.max.timeout.ms`（broker 默认 15 分钟）。KafkaSink 默认的事务超时较大（1 小时，待确认），常因超过 broker 上限而启动报错。
- EXACTLY_ONCE：下游数据可见延迟 ≈ checkpoint 间隔；消费者不设 `read_committed` 会读到未提交/回滚的数据。
- 多个作业用相同 `transactionalIdPrefix`：互相 fence，事务被中止。
- 按 key 分区时 key 为 null：Kafka 默认分区器会按粘性/轮询分配，同一业务 key 无法保证进入同一分区。

> **5. 结合项目**：下游写 Kafka 时以 `gateway_id` 作为消息 key，借助 Kafka 默认分区器按 key 哈希，保证同一网关的消息进入同一分区，下游消费可以按网关保序。

**6. 面试怎么问**

- Q：KafkaSink 三种投递保证的区别？
  - 答：NONE 不 flush；AT_LEAST_ONCE checkpoint 时 flush 等 ack；EXACTLY_ONCE 用 Kafka 事务配合两阶段提交，需 transactionalIdPrefix 和合理的事务超时。
- Q：开了 EXACTLY_ONCE，下游为什么还是读到重复数据？
  - 答：下游没设 `isolation.level=read_committed`；或者下游本身不是幂等消费。

### 2.11.3 JDBC Sink

**1. 是什么**

`flink-connector-jdbc` 提供的批量写数据库 Sink。

**2. 原理**

```text
  数据 ──► 攒批（batchSize 或 batchIntervalMs 任一满足）──► executeBatch
  checkpoint ──► flush（at-least-once）
  exactlyOnceSink ──► 基于 XA 事务的两阶段提交（需数据库支持 XA）
```

**3. 怎么用**

```java
ds.addSink(JdbcSink.sink(
    "INSERT INTO t(id, v) VALUES (?, ?) ON DUPLICATE KEY UPDATE v = VALUES(v)",   // upsert 保证幂等
    (ps, e) -> { ps.setString(1, e.getId()); ps.setLong(2, e.getV()); },
    JdbcExecutionOptions.builder()
        .withBatchSize(1000)
        .withBatchIntervalMs(200)
        .withMaxRetries(3)
        .build(),
    new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
        .withUrl(URL).withDriverName("com.mysql.cj.jdbc.Driver")
        .withUsername(USER).withPassword(PWD).build()));
```

- `JdbcSink.sink(...)` 返回的是旧的 `SinkFunction`；较新的 JDBC connector 版本提供了基于 Sink V2 的 builder 写法（版本待确认）。
- 默认值（待确认）：batchSize 5000，batchIntervalMs 0（不按时间刷），maxRetries 3。

**4. 常见坑**

- `batchIntervalMs` 为 0 时低峰期数据迟迟不写，只等攒满或 checkpoint。
- 用普通 INSERT：故障重放会主键冲突或重复，要用 upsert。
- XA exactly-once 对数据库有要求（如 MySQL 的 XA 限制），且每个并行度一个连接与事务，代价高。

> **5. 结合项目**：本项目未使用 JDBC Sink（JDBC 只用于参与率作业中的维表同步查询）；写 StarRocks 用的是自定义 Stream Load。

**6. 面试怎么问**

- Q：JDBC Sink 怎么做到不丢不重？
  - 答：checkpoint 时 flush 保证不丢；SQL 用 upsert 保证重放幂等；或使用 XA 的 exactlyOnceSink。

### 2.11.4 自定义 Sink（以 StarRocks Stream Load 为例）

**1. 是什么**

官方 connector 不满足需求（控制攒批、label、错误处理、多 BE 负载均衡）时，自己实现 Sink。

**2. 原理**

```text
  SinkWriter
   ├─ 攒批：按条数 / 字节数 / 时间间隔
   ├─ 生成 label（同一批数据重试时使用相同 label）
   ├─ 选择 BE：多个 BE 轮询（round-robin），分摊导入压力
   └─ HTTP PUT /api/{db}/{table}/_stream_load
        Header: label, format=json, ...
        StarRocks：同一 label 在保留期内只会成功导入一次 → 重试幂等
        主键模型：相同主键 upsert；可通过 __op 字段区分 upsert / delete
   checkpoint 前 flush → at-least-once；
   at-least-once + label 幂等 + 主键 upsert → 结果上不重不丢
```

**3. 怎么用：关键点**

- 在 `flush()` 里把缓冲区数据全部 Stream Load 成功才返回。
- 失败重试使用同一个 label；返回 "Label Already Exists" 视为已成功。
- 有删除语义时，结合主键模型的删除方式写入。

**4. 常见坑**

- label 每次重试都重新生成：失去幂等，可能重复导入（主键模型下影响较小，明细模型会重复）。
- 导入频率过高：StarRocks 版本数过多（too many versions），需要控制批次间隔和大小。
- 同步 HTTP 写入时间长，会拖慢 checkpoint 对齐，引发反压。

> **5. 结合项目**：下游 StarRocks 主键模型通过自定义 Stream Load 写入：用 label 保证重试幂等，多个 BE 轮询分摊负载；主键模型保证同一主键 upsert，重放数据只会覆盖、不会重复。

**6. 面试怎么问**

- Q：你们写 StarRocks 为什么自己实现 Sink？怎么保证不重复？
  - 答：需要控制攒批、label 和 BE 负载均衡；label 幂等 + 主键模型 upsert + checkpoint 前 flush，at-least-once 语义下结果幂等。

### 2.11.5 多个 Sink

**1. 是什么**

同一个流可以同时 `sinkTo` 多个目标，Flink 会把数据复制给每个 Sink。

**2. 原理**

```text
                      ┌──► StarRocks Sink
  ds ──► process ─────┤
                      └──► Kafka Sink
  每个 Sink 是独立的算子；任何一个反压，都会通过上游传导，拖慢整条链路；
  任何一个失败，整个作业（或所在 region）重启。
```

**3. 怎么用**

```java
SingleOutputStreamOperator<Event> result = ...;
result.sinkTo(starRocksSink).name("sr-sink").uid("sr-sink");
result.sinkTo(kafkaSink).name("kafka-sink").uid("kafka-sink");
```

**4. 常见坑**

- 两个 Sink 之间**没有原子性**：可能 StarRocks 已写入、Kafka 还没写入时失败，恢复后重放；所以两边都要幂等。
- 不设 `uid`：调整拓扑后 savepoint 中 Sink 状态（如 Kafka 事务状态）对不上。
- 一个慢 Sink 拖垮另一个：可以给慢 Sink 单独设并行度，或拆作业。

> **5. 结合项目**：同一个流同时写 StarRocks（自定义 Stream Load）和 Kafka（gateway_id 作为 key）两个 Sink。两者之间没有原子性：StarRocks 侧靠主键 upsert + label 幂等消化重放；Kafka 侧若不是 EXACTLY_ONCE，故障恢复后可能出现重复消息，需要下游消费方能容忍。

**6. 面试怎么问**

- Q：一个流写两个 Sink，能保证两个系统一致吗？
  - 答：不能原子一致；只能各自 exactly-once 或各自幂等，达到最终一致。

---

## 2.12 序列化与类型系统

### 2.12.1 TypeInformation 与 POJO 规则

**1. 是什么**

Flink 在网络传输、状态存储时都要序列化数据。它不用 Java 原生序列化，而是先通过 `TypeInformation` 描述类型，再生成专用的 `TypeSerializer`。类型越明确，序列化越快、越省空间。

**2. 原理**

```text
  TypeExtractor 分析类型
    ├─ 基础类型 / String / 数组        → BasicTypeInfo 等      高效
    ├─ Tuple / Row                    → TupleTypeInfo / RowTypeInfo
    ├─ 符合 POJO 规则的类              → PojoTypeInfo → PojoSerializer（支持状态 schema 演进）
    ├─ Avro / Value / Enum ...        → 对应 TypeInfo
    └─ 以上都不是                      → GenericTypeInfo → Kryo 序列化（回退）
```

**POJO 规则**（全部满足才是 POJO）：

- 类是 `public` 的，独立类或 `static` 内部类。
- 有 `public` 无参构造器。
- 所有非 static、非 transient 字段要么 `public`，要么有符合命名规范的 getter/setter。
- 字段类型本身也要能被 Flink 识别，否则该字段走 Kryo。

**3. 怎么用**

```java
// 检查是否是 POJO
TypeInformation<Event> ti = TypeInformation.of(Event.class);
System.out.println(ti);   // PojoType<...> 还是 GenericType<...>

// 禁用泛型回退，提前暴露问题（遇到需 Kryo 的类型直接报错）
env.getConfig().disableGenericTypes();   // 1.20 起也可用配置 pipeline.generic-types: false（待确认方法是否已废弃）
```

**4. 常见坑**

- 用了 Lombok `@Builder` 而没有无参构造器：变成 GenericType 走 Kryo。
- 字段是 `final`：不满足 POJO 规则。
- POJO 里的 `List` / `Map` 字段在 1.x 中通常走 Kryo（对常用集合类型的原生支持在新版本有改进，待确认版本）。

### 2.12.2 Kryo 回退及其代价

- **性能**：Kryo 比 PojoSerializer 慢，序列化后体积更大，大流量下 CPU 明显升高。
- **状态兼容性**：Kryo 序列化的状态**不支持 schema 演进**，类加一个字段，从 savepoint 恢复就可能失败。
- **升级风险**：Flink 2.0 将 Kryo 升级到新大版本，包含 Kryo 序列化的旧状态迁移需要注意（待确认细节）。
- **对策**：把状态和传输的类改成合规 POJO；或注册自定义序列化器；状态类型优先 POJO / Avro。

### 2.12.3 returns() 与类型擦除

Java 泛型在编译后被擦除。lambda 里的 `Tuple2<String, Long>`、`Collector<T>` 等泛型信息丢失，Flink 推断不出输出类型，报 "The return type of function ... could not be determined automatically"。

```java
ds.map(s -> Tuple2.of(s, 1L))
  .returns(Types.TUPLE(Types.STRING, Types.LONG));                 // 方式一：Types 工具类

ds.flatMap((String s, Collector<Tuple2<String, Long>> out) -> out.collect(Tuple2.of(s, 1L)))
  .returns(new TypeHint<Tuple2<String, Long>>() {});              // 方式二：TypeHint 匿名类

ds.map(new MapFunction<String, Tuple2<String, Long>>() {          // 方式三：匿名内部类，保留泛型
    public Tuple2<String, Long> map(String s) { return Tuple2.of(s, 1L); }
});
```

### 2.12.4 自定义序列化器

```java
// 方式一：为类型注册 Kryo 自定义序列化器（仍是 Kryo 体系）
env.getConfig().registerTypeWithKryoSerializer(MyType.class, MyKryoSerializer.class);  // 1.20 起推荐用 pipeline.serialization-config 配置（待确认）

// 方式二：@TypeInfo 注解 + TypeInfoFactory，让 Flink 用你提供的 TypeInformation
@TypeInfo(MyTypeInfoFactory.class)
public class MyType { ... }

// 方式三：状态描述符直接传 TypeSerializer
new ValueStateDescriptor<>("s", new MyTypeSerializer());
```

- 自己实现 `TypeSerializer` 时，必须同时实现 `TypeSerializerSnapshot`，否则状态无法做兼容性检查和迁移。

> **5. 结合项目**：本项目未涉及。

**6. 面试怎么问**

- Q：Flink 的 POJO 要满足什么条件？不满足会怎样？
  - 答：public 类、public 无参构造、字段 public 或有 getter/setter；不满足回退 Kryo，性能差、状态不能演进。
- Q：lambda 为什么要 `.returns()`？
  - 答：Java 类型擦除，Flink 拿不到泛型输出类型；用 `returns(Types...)`、`TypeHint` 或匿名类解决。
- Q：怎么发现作业里有 Kryo 回退？
  - 答：`disableGenericTypes()` 让其直接报错；或打印 TypeInformation 查看是否 GenericType。

---

## 2.13 迭代流（简要）

**1. 是什么**

让流的一部分结果「回流」到前面的算子再处理，形成环。用于迭代计算（如不断减 1 直到小于 0）。

**2. 原理**

```text
  input ──► IterativeStream(head) ──► map ──► filter(继续迭代) ──┐
                 ▲                              │                │
                 └──────── closeWith ───────────┘                │
                                      filter(结束) ──► 输出        │
```

**3. 怎么用**

```java
IterativeStream<Long> it = input.iterate();
DataStream<Long> minusOne = it.map(v -> v - 1);
it.closeWith(minusOne.filter(v -> v > 0));
DataStream<Long> done = minusOne.filter(v -> v <= 0);
```

**4. 常见坑**

- 环上的在途数据不能被 checkpoint 完整保证，官方不保证带迭代作业的处理语义。
- DataStream 的 `iterate()` 已废弃，2.0 中移除（待确认）；机器学习类迭代可使用 Flink ML 的迭代库。

> **5. 结合项目**：本项目未涉及。

**6. 面试怎么问**

- Q：Flink 流处理支持迭代吗？生产用吗？
  - 答：支持 `iterate/closeWith`，但容错语义不完整且已废弃，生产中很少使用。

---

## 2.14 本章面试速查

| 问题 | 一句话要点 |
|---|---|
| 懒执行 | API 只构建 Transformation，`execute()` 才生成 StreamGraph 并提交 |
| FLIP-27 | Enumerator（JM）发现分配分片 + Reader（TM）拉取读取；流批统一，无 checkpoint 锁 |
| KafkaSource 恢复用哪个位点 | 状态里的 offset 优先，起始位点只在无状态启动时生效 |
| min vs minBy | min 只改字段值；minBy 返回整条最小记录 |
| keyBy 原理 | hashCode → murmurHash → keyGroup → subtask |
| Rich 函数 | open/close/RuntimeContext；连接在 open 中创建 |
| 定时器 | 只能在 keyed 流上用；按 key+时间去重；noWatermarks 时事件时间定时器不触发 |
| union vs connect | 多条同类型合流 vs 两条可异构、共享状态 |
| left join | coGroup 或 KeyedCoProcessFunction |
| 侧输出 | OutputTag 匿名子类；split/select 1.12 已移除 |
| 广播状态 | 只能广播侧写；处理需确定性；堆内存；keyed 版有 applyToKeyedState |
| Async I/O | 队列 + 回调；ordered/unordered；capacity、timeout、重试；在途元素进 checkpoint |
| 维表方案 | 预加载 / 广播 / Async I/O / Lookup Join / Temporal Join，按规模与新鲜度选 |
| KafkaSink | 默认 NONE；EXACTLY_ONCE 需事务前缀 + 事务超时 + read_committed |
| 多 Sink | 无原子性，各自幂等 |
| Kryo 回退 | 慢、不能 schema 演进；`disableGenericTypes` 提前发现 |


---

# 第3章 时间、Watermark、窗口与定时器

> 本章以 Flink 1.20 为准。
> 架构运行时、基本算子、状态与容错、SQL/CDC 细节、调优运维分别在其他章。本章只讲「时间」相关的东西。

本章知识地图：

```text
                      ┌──────────────────────────────┐
                      │          时间语义             │
                      │ 事件时间 / 处理时间 / 摄入时间 │
                      └──────────────┬───────────────┘
                                     │ 事件时间需要「进度」
                                     ▼
                      ┌──────────────────────────────┐
                      │          Watermark           │
                      │ 生成 / 传播 / 空闲 / 对齐     │
                      └──────────────┬───────────────┘
                                     │ 驱动
              ┌──────────────────────┼──────────────────────┐
              ▼                      ▼                      ▼
     ┌────────────────┐    ┌──────────────────┐    ┌────────────────┐
     │      窗口       │    │      定时器       │    │   迟到数据处理  │
     │ 划分/触发/清理  │◄───│ 窗口底层也靠定时器 │    │ lateness/侧输出 │
     └────────────────┘    └──────────────────┘    └────────────────┘
```

一句话串起来：**时间语义决定「用哪个钟」，Watermark 是事件时间的「钟」，窗口和定时器是挂在这个钟上的「闹钟」。**

---

## 3.1 时间语义

### 3.1.1 三种时间：事件时间、处理时间、摄入时间

**1. 是什么**

- **事件时间（Event Time）**：事件真实发生的时间。通常是数据里自带的字段，比如设备上报时打的时间戳。
- **处理时间（Processing Time）**：算子处理这条数据时，所在机器的系统时钟。
- **摄入时间（Ingestion Time）**：数据进入 Flink Source 时的时间。已废弃。

类比：寄快递。
- 事件时间 = 寄件日期（写在快递单上）。
- 摄入时间 = 快递进入分拣中心的时间。
- 处理时间 = 你拆快递的时间。

统计「每天寄了多少件」，应该按寄件日期（事件时间），而不是按你哪天拆的（处理时间）。

**2. 原理**

```text
  设备产生事件          网络/Kafka 传输          Flink Source         Flink 窗口算子
  ─────●───────────────────────────────────────────●─────────────────────●──────►
       │                                           │                     │
   事件时间 t_e                              摄入时间 t_i           处理时间 t_p
   (数据字段里)                         (Source 读到时的系统时间)   (算子处理时的系统时间)

   一般有：t_e <= t_i <= t_p ，且三者之间的差值是不稳定的（网络抖动、积压、重放）
```

- 处理时间：不需要任何协调。算子直接读 `System.currentTimeMillis()`。结果依赖「什么时候跑」，**不可重现**。
- 事件时间：结果只依赖数据本身，**可重现**（重放历史数据结果一致）。代价是必须有 Watermark 来告诉算子「时间走到哪了」，要等待乱序数据，有延迟。
- 摄入时间：在 Source 处把系统时间当作时间戳，并自动生成 Watermark。它介于两者之间：比处理时间稳定（时间戳在源头就固定），但不能反映真实发生时间。

版本演进：
- 1.12 起，默认时间语义改为事件时间。`env.setStreamTimeCharacteristic(...)` 和 `TimeCharacteristic` 被标记废弃。
- 现在不再「全局选择时间语义」，而是**由算子自己决定**：用 `TumblingEventTimeWindows` 就是事件时间，用 `TumblingProcessingTimeWindows` 就是处理时间；定时器也分 `registerEventTimeTimer` 和 `registerProcessingTimeTimer`。
- 摄入时间不再作为独立概念。如果真需要，可以在 Source 处用 `WatermarkStrategy` + 时间戳分配器把系统时间写进去来模拟（一般不推荐）。

对比表：

| 维度 | 事件时间 | 处理时间 | 摄入时间（废弃） |
|---|---|---|---|
| 时间来源 | 数据字段 | 算子所在机器时钟 | Source 机器时钟 |
| 是否需要 Watermark | 需要 | 不需要 | 自动生成 |
| 结果可重现 | 是 | 否 | 部分（重放会变） |
| 延迟 | 较高（要等乱序） | 最低 | 低 |
| 处理乱序 | 能 | 不能 | 不能反映真实乱序 |
| 典型场景 | 计费、报表、对账、按业务时间统计 | 监控告警、防抖、超时、近似统计 | 基本不用 |

**3. 怎么用 / 关键参数**

```java
// 事件时间：在 Source 处指定时间戳和 Watermark
env.fromSource(kafkaSource,
        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((e, ts) -> e.getEventTime()),
        "kafka-source")
   .keyBy(Event::getDeviceId)
   .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
   .sum("value");

// 处理时间：不需要 Watermark
env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka-source")
   .keyBy(Event::getDeviceId)
   .window(TumblingProcessingTimeWindows.of(Duration.ofMinutes(1)))
   .sum("value");
```

说明：1.19 起窗口相关 API 增加了 `java.time.Duration` 的重载，旧的 `org.apache.flink.streaming.api.windowing.time.Time` 已标记废弃。

**4. 常见坑**

- 用了事件时间窗口，但 Source 用的是 `noWatermarks()`：窗口永远不触发（无界流场景）。
- 用处理时间做「按天统计」：任务重启、积压追数时，昨天的数据会被算进今天。
- 事件时间字段单位搞错（秒 vs 毫秒）：Flink 时间戳统一是**毫秒**。秒级时间戳会被当成 1970 年附近，窗口全错。
- 设备时钟不准（未来时间）：一条「未来」数据会把 Watermark 推得很远，导致后面正常数据全部被判为迟到。需要在分配时间戳前做合法性过滤。

**5. 结合项目**

> 项目基于 Flink 1.20 DataStream API。所有 source 都使用 `WatermarkStrategy.noWatermarks()`，没有使用事件时间，也没有使用窗口算子。
> 项目中的定时器全部是处理时间定时器（5 秒防抖、201 设备数据分发、状态清理）。
> 也就是说，整个作业在时间语义上走的是「处理时间」路线。面试时可以正面说明这一点，并能讲清楚：如果要按设备上报时间做精确统计，需要改为事件时间 + Watermark，以及会带来的延迟和乱序处理成本。

**6. 面试怎么问**

- 问：Flink 有哪几种时间语义？怎么选？
  - 答：事件时间、处理时间，摄入时间已废弃。要结果准确、可重放用事件时间；要低延迟、对准确性要求不高（监控、超时、防抖）用处理时间。
- 问：为什么事件时间能保证结果可重现？
  - 答：窗口归属和触发只取决于数据里的时间戳和由数据推导出的 Watermark，与机器时钟、处理速度无关。
- 问：1.12 之后时间语义设置有什么变化？
  - 答：默认事件时间，`setStreamTimeCharacteristic` 废弃，改由窗口分配器 / 定时器类型决定用哪种时间。

---

## 3.2 Watermark

### 3.2.1 Watermark 的定义与作用

**1. 是什么**

Watermark 是一条特殊的「时间进度」消息，混在数据流里往下游传。

`Watermark(t)` 的含义：**「时间戳 <= t 的数据，我认为都已经到齐了」**。下游算子收到它，就可以放心地把事件时间推进到 t，触发所有 <= t 的窗口和定时器。

类比：火车站的「检票截止」广播。广播说「10:00 的车停止检票」，意思是 10:00 及之前的乘客都该上车了，车可以开了。之后再来的乘客就是「迟到」。

注意「我认为」三个字：Watermark 是一种**启发式的承诺**，不是绝对保证。之后仍然可能来时间戳 <= t 的数据，这就是**迟到数据**。

**2. 原理**

```text
 数据流（按到达顺序从左往右，左边先到）：

   e6  e8  e10  W(7)  e12  e9  e13  W(11)  e10'  ──►
                 │          │              │      │
                 │          │              │      └─ 时间戳 10 <= 11，且在 W(11) 之后到达 ─► 迟到数据
                 │          │              └─ 宣告：<= 11 的数据都到齐了
                 │          └─ 时间戳 9 > 7，在 W(7) 之后到达也不算迟到（只和已到达的 W 比）
                 └─ 宣告：<= 7 的数据都到齐了

   判断是否迟到：看数据到达时，它的时间戳是否 <= 当前 Watermark
```

关键点：

- Watermark 是 `StreamElement` 的一种，和 `StreamRecord` 并列在流中传输。
- Watermark 必须**单调递增**。算子内部只会在收到更大的 Watermark 时才推进当前事件时间。
- 算子收到 Watermark 后做三件事：
  1. 更新自己的「当前 Watermark」（多输入时取最小值，见 3.2.5）。
  2. 触发所有时间戳 <= Watermark 的事件时间定时器（窗口触发也是靠这个）。
  3. 把 Watermark 广播给所有下游通道。
- 窗口 `[start, end)` 的「最大时间戳」是 `end - 1`。事件时间窗口在 `watermark >= end - 1` 时触发。

**乱序与延迟的取舍**：

```text
   Watermark 延迟设置小  ──►  延迟低，但迟到数据多，结果不准
   Watermark 延迟设置大  ──►  结果准，但窗口要等更久才输出
```

**3. 怎么用 / 关键参数**

- Watermark 通过 `WatermarkStrategy` 生成（见 3.2.2）。
- 在 `ProcessFunction` 中可以读当前 Watermark：`ctx.timerService().currentWatermark()`。
- 在 `ProcessWindowFunction` 中：`context.currentWatermark()`。

**4. 常见坑**

- **Watermark 不推进 → 窗口不触发**。排查顺序：
  1. 是否用了 `noWatermarks()`；
  2. 是否某个 Kafka 分区 / 某个并行实例没有数据（取最小值被拖住）；
  3. 时间戳单位是否正确；
  4. 是否所有数据都比当前 Watermark 小（全部迟到被丢弃）。
- Web UI 上每个算子的 Watermark 显示为「No Watermark」，说明它还没有收到任何 Watermark，或者某个输入一直没有 Watermark。
- 单条异常的「未来时间」数据会把 Watermark 一下推到很远，之后正常数据全成了迟到数据。

**5. 结合项目**

> 本项目所有 source 使用 `noWatermarks()`，下游不存在事件时间推进，因此 Watermark 机制在项目中没有实际生效。

**6. 面试怎么问**

- 问：Watermark 是什么？`watermark(t)` 代表什么？
  - 答：事件时间的进度标记，表示 <= t 的数据已到齐，可以触发 <= t 的窗口和定时器；它是启发式的，之后仍可能有迟到数据。
- 问：窗口什么时候触发？
  - 答：事件时间窗口在 `watermark >= window.end - 1`（即 `maxTimestamp`）时触发。
- 问：窗口迟迟不输出，你怎么排查？
  - 答：看 Web UI 的 Watermark；查 noWatermarks、空闲分区、时间戳单位、数据是否全部迟到。

---

### 3.2.2 Watermark 生成：WatermarkStrategy 与内置策略

**1. 是什么**

`WatermarkStrategy` 是一个「工厂」，它把两件事打包在一起：
- `TimestampAssigner`：从数据中抽取事件时间戳。
- `WatermarkGenerator`：根据看到的时间戳，决定什么时候发多大的 Watermark。

内置三种常用策略：

| 策略 | 含义 | Watermark 计算 |
|---|---|---|
| `forMonotonousTimestamps()` | 时间戳单调递增，没有乱序 | `maxTs - 1` |
| `forBoundedOutOfOrderness(d)` | 乱序有上界 d | `maxTs - d - 1` |
| `noWatermarks()` | 不生成 Watermark | 无 |

**2. 原理**

`forBoundedOutOfOrderness` 的工作过程（乱序上界 5s，窗口大小 10s）：

```text
 到达顺序：  e(3s)   e(8s)   e(6s)   e(12s)   e(9s)   e(16s)
 maxTs：      3       8       8       12       12       16
 Watermark： -2.001  2.999   2.999   6.999    6.999    10.999
                                                         │
          窗口 [0s,10s) 的 maxTimestamp = 9.999s           │
          当 Watermark = 10.999 >= 9.999 时触发 ◄───────────┘

 e(9s) 到达时 Watermark 是 6.999 < 9.999，窗口还没触发，所以 e(9s) 不算迟到。
```

为什么要 `- 1`：因为 `Watermark(t)` 表示「<= t 的数据都到了」。乱序上界 d 意味着时间戳等于 `maxTs - d` 的数据仍然可能到，所以只能承诺到 `maxTs - d - 1`。

周期性发射：
- 每条数据到来时调用 `onEvent`，只更新 `maxTs`。
- 每隔 `autoWatermarkInterval` 调用一次 `onPeriodicEmit`，发出 Watermark。
- 配置项：`pipeline.auto-watermark-interval`，默认 200ms。代码里用 `env.getConfig().setAutoWatermarkInterval(ms)`。
- 设为 0 会关闭周期性发射（标点式生成器不受影响）。

**3. 怎么用 / 关键参数**

```java
// 1. 有界乱序（最常用）
WatermarkStrategy<Event> s1 = WatermarkStrategy
        .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withTimestampAssigner((event, recordTs) -> event.getEventTime());

// 2. 单调递增
WatermarkStrategy<Event> s2 = WatermarkStrategy
        .<Event>forMonotonousTimestamps()
        .withTimestampAssigner((event, recordTs) -> event.getEventTime());

// 3. 空闲检测 + 对齐（后面小节详细讲）
WatermarkStrategy<Event> s3 = s1
        .withIdleness(Duration.ofMinutes(1))
        .withWatermarkAlignment("group-a", Duration.ofSeconds(20), Duration.ofSeconds(1));

// 4. 调整周期性发射间隔
env.getConfig().setAutoWatermarkInterval(200L);
```

`withTimestampAssigner` 的第二个参数 `recordTs` 是数据已经携带的时间戳。例如 KafkaSource 默认会把 Kafka 消息自带的时间戳作为记录时间戳；如果不调用 `withTimestampAssigner`，就沿用这个时间戳。

**4. 常见坑**

- 数据其实有乱序，却用了 `forMonotonousTimestamps()`：乱序数据全成迟到。
- 乱序上界设置过大（例如 1 小时）：窗口要多等 1 小时才输出，状态也多保留 1 小时。
- `autoWatermarkInterval` 设得太小（比如 1ms）：Watermark 消息过多，增加开销；设得太大：窗口触发不及时。
- `withTimestampAssigner` 里返回秒级时间戳。

**5. 结合项目**

> 本项目未涉及（所有 source 均为 `noWatermarks()`）。

**6. 面试怎么问**

- 问：`forBoundedOutOfOrderness` 的 Watermark 怎么算？为什么减 1？
  - 答：`maxTs - 乱序上界 - 1`；因为 Watermark(t) 承诺 <= t 已到齐，而 `maxTs - 乱序上界` 这个时间点的数据仍可能到。
- 问：Watermark 是每条数据都发吗？
  - 答：内置策略是周期性的，默认每 200ms 发一次，由 `pipeline.auto-watermark-interval` 控制；标点式生成器可以按数据发。

---

### 3.2.3 自定义 WatermarkGenerator：周期性与标点式

**1. 是什么**

当内置策略不够用时，实现 `WatermarkGenerator<T>` 接口：

```java
public interface WatermarkGenerator<T> {
    void onEvent(T event, long eventTimestamp, WatermarkOutput output);  // 每条数据调用
    void onPeriodicEmit(WatermarkOutput output);                         // 周期性调用
}
```

- **周期性（Periodic）**：在 `onEvent` 中只记录状态，在 `onPeriodicEmit` 中发 Watermark。适合高吞吐的常规场景。
- **标点式（Punctuated）**：在 `onEvent` 中遇到特殊数据（比如带结束标记的消息）就立刻发 Watermark。`onPeriodicEmit` 留空。适合数据里自带「进度标记」的场景。

**2. 原理**

```text
 周期性：
   数据 ─► onEvent(更新 maxTs) ─► onEvent ─► onEvent ─► ...
                      时钟每 200ms ─► onPeriodicEmit ─► emit W

 标点式：
   数据 ─► onEvent ─► 普通数据：不发
                    └► 标记数据：emit W（立即）
```

- 同一个 `WatermarkGenerator` 可以同时用两种方式。
- Flink 会过滤掉不增长的 Watermark，下游只看到单调递增的值。
- 标点式每条都可能发 Watermark，数据量大时开销高，一般只在「标记数据」时发。

**3. 怎么用 / 关键参数**

周期性：

```java
public class MyPeriodicGenerator implements WatermarkGenerator<Event> {
    private final long maxOutOfOrderness = 5_000L;
    private long maxTs = Long.MIN_VALUE + maxOutOfOrderness + 1;

    @Override
    public void onEvent(Event e, long eventTimestamp, WatermarkOutput output) {
        maxTs = Math.max(maxTs, eventTimestamp);
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        output.emitWatermark(new Watermark(maxTs - maxOutOfOrderness - 1));
    }
}
```

标点式：

```java
public class MyPunctuatedGenerator implements WatermarkGenerator<Event> {
    @Override
    public void onEvent(Event e, long eventTimestamp, WatermarkOutput output) {
        if (e.isEndOfBatchMarker()) {
            output.emitWatermark(new Watermark(eventTimestamp));
        }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        // 不需要
    }
}
```

挂到策略上：

```java
WatermarkStrategy<Event> strategy = WatermarkStrategy
        .<Event>forGenerator(ctx -> new MyPeriodicGenerator())
        .withTimestampAssigner((e, ts) -> e.getEventTime());
```

还有一种常见的自定义：**基于处理时间兜底的生成器**。数据长时间不来时，用「当前系统时间 - 某个延迟」作为 Watermark，防止 Watermark 卡住。这种做法会破坏事件时间的可重现性，需要谨慎。

**4. 常见坑**

- `maxTs` 初始值用 `Long.MIN_VALUE` 再减去延迟，会**整数下溢**变成很大的正数。正确初始值是 `Long.MIN_VALUE + 延迟 + 1`。
- 生成器对象不是线程共享的，每个并行实例 / 每个 split 都会有自己的生成器，不要在里面放静态共享变量。
- 标点式里每条数据都 `emitWatermark`，会产生大量 Watermark 消息。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：周期性和标点式 Watermark 有什么区别？
  - 答：周期性在 `onPeriodicEmit` 按 `autoWatermarkInterval` 发，开销小；标点式在 `onEvent` 中按数据特征立即发，适合数据自带进度标记的场景。
- 问：数据断流导致 Watermark 不动，自定义生成器能怎么处理？
  - 答：可以在 `onPeriodicEmit` 里结合处理时间兜底推进；更常用的是 `withIdleness` 把空闲源排除掉。

---

### 3.2.4 在 Source 处生成 vs 在算子后生成

**1. 是什么**

两种挂 Watermark 的位置：
- **Source 处**：`env.fromSource(source, strategy, name)`。推荐。
- **算子之后**：`stream.assignTimestampsAndWatermarks(strategy)`。在某个 map / filter 之后再分配。

**2. 原理**

关键区别：**Source 处可以做到「按分区（split）生成 Watermark」**。

```text
 在 Source 处（FLIP-27 Source，例如 KafkaSource）：

   Source 子任务 0
   ┌──────────────────────────────────────────────┐
   │ partition-0 ─► generator-0 ─► wm0 = 100       │
   │ partition-1 ─► generator-1 ─► wm1 =  80       │──► 输出 min(100,80) = 80
   └──────────────────────────────────────────────┘
   每个分区内部基本有序，乱序上界可以设得小。

 在算子之后：

   Source 子任务 0
   ┌──────────────────────────────────────────────┐
   │ partition-0 ┐                                  │
   │ partition-1 ┴─ 交错混在一起 ─► map ─► 一个 generator │
   └──────────────────────────────────────────────┘
   两个分区的数据交替到达，在 generator 看来乱序程度 = 分区之间的进度差，
   乱序上界必须设得更大，否则大量数据被判为迟到。
```

总结：
- Source 处：每个分区独立跟踪，然后取最小值输出。能感知分区空闲（`withIdleness` 对单个 split 生效）。也能参与 Watermark 对齐。
- 算子后：只能看到混合后的流，乱序被放大。适用于：时间戳要经过解析/转换才能拿到，或 Source 不支持（老的 SourceFunction）。

**3. 怎么用 / 关键参数**

```java
// 推荐：Source 处
DataStream<Event> s = env.fromSource(kafkaSource,
        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((e, ts) -> e.getEventTime())
                .withIdleness(Duration.ofMinutes(1)),
        "kafka");

// 算子后：需要先解析才能拿到时间戳
DataStream<Event> parsed = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka")
        .map(Parser::parse);
DataStream<Event> withWm = parsed.assignTimestampsAndWatermarks(
        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                .withTimestampAssigner((e, ts) -> e.getEventTime()));
```

**4. 常见坑**

- 算子后分配时，下游如果已经经过 `keyBy` / `rebalance`，数据来自多个上游，乱序更严重。尽量在离 Source 最近的地方分配。
- 在 Source 处已经分配了 Watermark，又在后面 `assignTimestampsAndWatermarks`：后者会**覆盖**时间戳并丢弃上游的 Watermark，用自己生成的。要明确只保留一处。
- 算子后分配，无法对单个 Kafka 分区做空闲检测，只能对整个子任务。

**5. 结合项目**

> 本项目未涉及（source 均为 `noWatermarks()`，也未在算子后分配 Watermark）。

**6. 面试怎么问**

- 问：Watermark 在 Source 处生成和在算子后生成有什么区别？
  - 答：Source 处可以按分区生成再取最小，分区内基本有序，乱序上界小；算子后只能看到混合流，乱序被放大；尽量放在 Source。
- 问：Kafka 多分区下 Watermark 怎么生成？
  - 答：KafkaSource 每个 split（分区）有独立生成器，reader 输出所有 split 中的最小 Watermark。

---

### 3.2.5 多并行度、多输入时 Watermark 的传播（取最小值）

**1. 是什么**

一个算子往往有多个上游通道（多个并行子任务，或者 union / connect / join 的多个输入）。算子的当前 Watermark = **所有输入通道 Watermark 的最小值**。

类比：一个班出去春游，集合点要等最慢的那个同学到了才能出发。

**2. 原理**

```text
   Source(并行度 3)                 keyBy           Window(并行度 2)

   S0: W=105 ──────────────┬────────────────────► WinOp0
                           │                      输入通道 wm: [105, 98, 120]
   S1: W=98  ──────────────┼──── 广播给所有下游 ──► 当前 wm = min = 98
                           │
   S2: W=120 ──────────────┴────────────────────► WinOp1
                                                  输入通道 wm: [105, 98, 120]
                                                  当前 wm = min = 98

   S1 推进到 110 后：
     WinOp0/1 的当前 wm = min(105, 110, 120) = 105
```

内部机制：
- 每个输入通道记录一个「该通道最新 Watermark」。
- 收到新的 Watermark 后更新该通道的值，重新计算所有**活跃**通道的最小值。
- 如果最小值变大了，才推进算子的事件时间，触发定时器，并向下游广播。
- Watermark 在 `keyBy` / `rebalance` 等分区时**广播**给所有下游子任务，不是按 key 路由。

双输入算子（`connect`、`join`、`coGroup`）：
- 两个输入的 Watermark 取最小值。
- 一个流快、一个流慢，算子的事件时间被慢的那个拖住。快的那边数据要在状态里缓存更久。

**3. 怎么用 / 关键参数**

- 不需要额外配置，这是框架行为。
- 观察：Web UI 中算子的「Watermarks」标签页可以看到每个子任务的当前 Watermark。指标：`currentInputWatermark`、`currentOutputWatermark`。

**4. 常见坑**

- **某一个并行实例 / 分区没数据，全局 Watermark 不动**。最典型：Kafka 有 3 个分区，Source 并行度 4，有一个子任务分不到分区；或者某个分区长时间没写入。解决：`withIdleness`。
- **数据倾斜**：某个分区积压严重，Watermark 被拖慢，下游窗口一直不触发，状态堆积。解决：Watermark 对齐（3.2.7），或者先处理积压。
- **双流 join，其中一个流长期无数据**：join 结果一直不出。

**5. 结合项目**

> 本项目未涉及（没有事件时间推进）。

**6. 面试怎么问**

- 问：多并行度下 Watermark 怎么传播？
  - 答：上游向所有下游通道广播；下游每个通道记录最新值，取所有活跃通道的最小值作为算子 Watermark，只有变大才向下游发。
- 问：为什么取最小值不取最大值？
  - 答：Watermark 是「之前的数据都到齐」的承诺，只有最慢的通道也到了，才能保证整体到齐；取最大值会把慢通道的数据误判为迟到。
- 问：一个 Kafka 分区没数据导致窗口不触发怎么办？
  - 答：`withIdleness` 标记空闲；或检查并行度与分区数是否匹配。

---

### 3.2.6 空闲分区：withIdleness

**1. 是什么**

`withIdleness(Duration)`：如果某个分区（split）在指定时间内一条数据都没有，就把它标记为**空闲（idle）**。下游计算最小值时**忽略空闲通道**。等它重新有数据，再恢复为活跃。

类比：春游集合时，有个同学请假了，就不等他了。他后来回来了，再算上他。

**2. 原理**

```text
  withIdleness(1min)

  partition-0: ─e─e─e─e─e─e─e─e─e─e─e─e─►   活跃，wm 持续推进到 200
  partition-1: ─e─e─────────────────────►   1 分钟无数据 ─► 标记 IDLE（wm 停在 50）

  未开启 idleness：输出 wm = min(200, 50) = 50  ← 卡住
  开启 idleness ： 输出 wm = 200（忽略 IDLE 的 partition-1）

  当 partition-1 又来数据：恢复 ACTIVE，它的 wm 重新参与计算
```

- 空闲状态用 `WatermarkStatus`（IDLE / ACTIVE）在流中传递。
- 如果一个 Source 子任务的所有 split 都空闲，这个子任务整体发出 IDLE 状态，下游算子忽略这个输入通道。
- 如果所有输入都空闲，算子的 Watermark 不推进（没有任何依据推进）。
- 判断空闲用的是**处理时间**的计时（多久没数据），与事件时间无关。

**3. 怎么用 / 关键参数**

```java
WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withTimestampAssigner((e, ts) -> e.getEventTime())
        .withIdleness(Duration.ofMinutes(1));
```

SQL 中对应的全局配置：`table.exec.source.idle-timeout`（第 5 章展开）。

**4. 常见坑**

- **idle 分区恢复后，它的数据可能全部迟到**。因为在它空闲期间，全局 Watermark 已经被其他分区推过去了。它恢复后带来的「旧」数据会被判为迟到。业务上要能接受，或加大 allowedLateness。
- idleness 时间设得太短：只是偶尔抖动的分区也被频繁标记为空闲，Watermark 跳跃，迟到数据增多。
- 设得太长：Watermark 卡住的时间就长。
- 所有分区都空闲时，Watermark 不会推进，窗口仍然不触发。这是预期行为。
- Source 并行度大于分区数时，分不到分区的子任务如何处理：FLIP-27 Source 中没有分配到 split 的 reader 会被视为空闲（待确认，不同版本 / 不同 connector 行为可能不同）。稳妥做法是让并行度 <= 分区数，或者配置 withIdleness。

**5. 结合项目**

> 本项目未涉及（没有使用 Watermark）。

**6. 面试怎么问**

- 问：`withIdleness` 解决什么问题？有什么副作用？
  - 答：解决部分分区无数据导致 Watermark 被拖住；副作用是空闲分区恢复后的数据可能因全局 Watermark 已前进而被判为迟到。
- 问：空闲是按什么时间判断的？
  - 答：按处理时间，一段时间内没有数据就标记 idle。

---

### 3.2.7 Watermark 对齐（Watermark Alignment，FLIP-182）

**1. 是什么**

Watermark 对齐：让同一组的多个 Source（或 split）**进度不要相差太远**。跑得快的先暂停读取，等慢的追上来。

它解决的问题：**下游状态被快源撑爆**。比如两个 Kafka topic 做 join，A 已经读到今天，B 还在读昨天。下游 Watermark 被 B 拖在昨天，A 读来的今天的数据只能全部缓存在状态里。

类比：多人接力赛跑，规定任何人不能领先最慢的人超过 20 米，超过就原地等。

**2. 原理**

```text
   对齐组 "group-a"，maxAllowedWatermarkDrift = 20s

   Source A (split a0): wm = 1000s ─┐
   Source A (split a1): wm =  990s  ├─► 上报给 JobManager 的 SourceCoordinator
   Source B (split b0): wm =  960s ─┘

   协调器计算组内最小 wm = 960s，允许的最大 wm = 960 + 20 = 980s
   周期性（updateInterval）把 980s 下发给各 reader：

   a0: 1000 > 980 ─► 暂停读取
   a1:  990 > 980 ─► 暂停读取
   b0:  960       ─► 继续读取，追上后 a0/a1 再恢复
```

版本演进：
- 1.15：FLIP-182 引入，按 Source 子任务级别对齐。
- 1.17：FLIP-217 支持 split 级别对齐（同一个 reader 里多个 split 之间也能对齐）。需要 Source 实现暂停/恢复 split 的能力，KafkaSource 支持。
- 只对 FLIP-27 新 Source（`env.fromSource`）有效。
- 有配置项控制「当 source 不支持 split 级对齐时是否允许继续运行」：`pipeline.watermark-alignment.allow-unaligned-source-splits`（默认值和是否已废弃，待确认）。

**3. 怎么用 / 关键参数**

```java
WatermarkStrategy<Event> strategy = WatermarkStrategy
        .<Event>forBoundedOutOfOrderness(Duration.ofSeconds(5))
        .withTimestampAssigner((e, ts) -> e.getEventTime())
        .withWatermarkAlignment(
                "group-a",               // 对齐组名，同名的 Source 互相对齐
                Duration.ofSeconds(20),  // 允许的最大漂移
                Duration.ofSeconds(1));  // 更新间隔（可不传，有默认值）

env.fromSource(sourceA, strategy, "source-a");
env.fromSource(sourceB, strategy, "source-b");
```

**4. 常见坑**

- 漂移设置太小：快的 Source 频繁暂停，吞吐下降。
- 只对 FLIP-27 Source 生效，老的 `SourceFunction` 不支持。
- 它限制的是 **Source 读取**，对下游算子之间的进度差无能为力。
- 对齐依赖 Watermark，如果某个 Source 空闲又没配 `withIdleness`，整个组都可能被它卡住。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：多源 join 时，一个源快一个源慢，下游状态膨胀怎么办？
  - 答：用 Watermark 对齐（`withWatermarkAlignment`），让快源在超过最大漂移时暂停读取，等慢源追上；1.17 起支持 split 级对齐。
- 问：Watermark 对齐是怎么实现的？
  - 答：reader 周期性上报 Watermark 给 SourceCoordinator，协调器算出组内最小值 + 最大漂移，下发给 reader，超过的暂停读取。

---

### 3.2.8 noWatermarks 的含义与影响

**1. 是什么**

`WatermarkStrategy.noWatermarks()`：**不生成任何 Watermark**。可以理解为「这个流不使用事件时间」。

**2. 原理**

```text
   Source(noWatermarks) ──► 数据（可能仍带有时间戳）──► 下游算子
                            没有 Watermark 消息
                            下游 currentWatermark = Long.MIN_VALUE

   影响：
   - 事件时间窗口：永不触发（无界流）
   - 事件时间定时器：永不触发（无界流）
   - 处理时间窗口 / 处理时间定时器：不受影响，照常工作
   - 有界流结束时：Flink 会发出 Long.MAX_VALUE 的 Watermark，
     这时事件时间窗口和定时器会一次性全部触发
```

- 记录仍可能带时间戳。例如 KafkaSource 会把 Kafka 消息时间戳附在记录上，`ctx.timestamp()` 能拿到值；只是没有 Watermark 推进。
- 如果上游 noWatermarks，下游又 union 了一个有 Watermark 的流，那么合并后的算子 Watermark 取最小值，会被 noWatermarks 那一路卡在 `Long.MIN_VALUE`。

**3. 怎么用 / 关键参数**

```java
env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "kafka-source");
```

适用场景：
- 只做 map / filter / 去重 / 关联等，不需要按事件时间触发的逻辑。
- 所有时间相关逻辑都用处理时间定时器。
- 计划在下游再用 `assignTimestampsAndWatermarks` 分配。

**4. 常见坑**

- 用 noWatermarks 却写了事件时间窗口 / `registerEventTimeTimer`：线上不报错，但永远不输出。测试时用有界数据跑却能输出（因为结束时会发 MAX_WATERMARK），很容易误以为没问题。
- 多流 union / connect 时，一路 noWatermarks 会让整个下游的事件时间卡住。

**5. 结合项目**

> 本项目所有 source 都使用 `WatermarkStrategy.noWatermarks()`。所以项目中没有事件时间窗口、没有事件时间定时器，所有定时器都是处理时间定时器（防抖、201 设备数据分发、状态清理），这与 noWatermarks 是一致的。
> 面试时可以说明：在这种配置下如果误用了事件时间定时器，它在无界流上永远不会触发，所以项目统一使用处理时间定时器。

**6. 面试怎么问**

- 问：`noWatermarks()` 下事件时间定时器会触发吗？
  - 答：无界流上不会；有界流结束时会因 MAX_WATERMARK 全部触发；处理时间定时器不受影响。
- 问：你们为什么用 noWatermarks？
  - 答：按项目事实回答：作业没有事件时间窗口，时间相关逻辑都用处理时间定时器实现，不需要 Watermark。

---

## 3.3 迟到数据处理

### 3.3.1 allowedLateness：允许迟到

**1. 是什么**

`allowedLateness(Duration)`：窗口触发（Watermark 越过窗口结束）之后，**窗口状态再保留一段时间**。这段时间内到来的迟到数据仍然会被加进窗口，并**再次触发**计算，输出更新后的结果。

类比：考试交卷铃响了（窗口触发），但老师说「5 分钟内交上来的还收，会重新算分」。

**2. 原理**

```text
 窗口 [0, 10)，maxTimestamp = 9.999，allowedLateness = 5s

 事件时间轴（Watermark）：
 ──────────┬───────────────────────┬───────────────────►
          9.999                 14.999
           │                       │
       wm 越过：第一次 FIRE      wm 越过：清理窗口状态（cleanup）
           │◄──── 迟到区间 ────────►│
           │ 迟到数据到来：加入窗口，再次 FIRE（输出更新结果）
                                    │
                                    之后再来的数据：被丢弃 / 进侧输出
```

- 窗口算子为每个窗口注册一个**清理定时器**，时间 = `window.maxTimestamp() + allowedLateness`。
- 判定「窗口已过期」：`window.maxTimestamp() + allowedLateness <= 当前 Watermark`。
- 在迟到区间内，默认的 `EventTimeTrigger.onElement` 发现 `window.maxTimestamp() <= currentWatermark`，直接返回 FIRE，所以**每来一条迟到数据就触发一次**。
- 默认 allowedLateness = 0。
- 只对事件时间窗口有意义。处理时间窗口没有迟到的概念。

**3. 怎么用 / 关键参数**

```java
stream.keyBy(Event::getDeviceId)
      .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
      .allowedLateness(Duration.ofSeconds(30))
      .sum("value");
```

**4. 常见坑**

- **下游会收到同一窗口的多次结果**。下游必须能处理「更新」：用 upsert 写入（按窗口 + key 作为主键覆盖），而不是 append。
- allowedLateness 越大，窗口状态保留越久，状态越大。
- `GlobalWindows` 上设置 allowedLateness 无意义（窗口永不过期）。

**5. 结合项目**

> 本项目未涉及（没有使用窗口算子）。

**6. 面试怎么问**

- 问：allowedLateness 的作用和副作用？
  - 答：窗口触发后保留状态一段时间，迟到数据会再次触发输出更新结果；副作用是状态保留更久、下游收到多次结果需要幂等 / upsert。
- 问：窗口状态什么时候清理？
  - 答：Watermark 越过 `maxTimestamp + allowedLateness` 时，由清理定时器清理。

---

### 3.3.2 sideOutputLateData：迟到数据侧输出

**1. 是什么**

`sideOutputLateData(OutputTag)`：比 allowedLateness 更晚到达的数据（窗口已被清理），不再丢弃，而是**发到一个侧输出流**里，由你自己决定怎么处理（落库、告警、离线补算）。

**2. 原理**

```text
                       ┌─────────────────────────────┐
  数据 ─────────────────►        WindowOperator        │──► 主输出：窗口结果
                       │                              │
                       │ 对每个所属窗口判断：            │
                       │   maxTs + lateness <= wm ?    │
                       │   是 ─► 跳过该窗口              │
                       │                              │
                       │ 如果所有窗口都被跳过，           │
                       │ 且 ts + lateness <= wm        │──► 侧输出：迟到数据（原样）
                       └─────────────────────────────┘
```

- 侧输出的是**原始数据**，不是聚合结果。
- 不设置侧输出时，这些数据被直接丢弃，只计数到指标 `numLateRecordsDropped`。

**3. 怎么用 / 关键参数**

```java
OutputTag<Event> lateTag = new OutputTag<Event>("late-data") {};  // 注意匿名子类，保留泛型信息

SingleOutputStreamOperator<Result> result = stream
        .keyBy(Event::getDeviceId)
        .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
        .allowedLateness(Duration.ofSeconds(30))
        .sideOutputLateData(lateTag)
        .aggregate(new MyAgg(), new MyProcessWindow());

DataStream<Event> late = result.getSideOutput(lateTag);
late.sinkTo(lateSink);
```

**4. 常见坑**

- `new OutputTag<Event>("late")` 不加 `{}`：泛型被擦除，运行时报类型推断错误。
- 侧输出只能从 `aggregate/reduce/process` 返回的 `SingleOutputStreamOperator` 上取，不能从后面的算子取。
- 只对事件时间窗口有效。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：窗口迟到的数据怎么处理？
  - 答：allowedLateness 内的再次触发更新；超过的用 `sideOutputLateData` 拿到原始数据，另行处理。
- 问：侧输出的是什么？
  - 答：原始迟到数据，不是聚合结果。

---

### 3.3.3 三道防线的配合

**1. 是什么**

处理乱序 / 迟到的三道防线，从前到后：

| 防线 | 手段 | 效果 | 代价 |
|---|---|---|---|
| 第一道 | Watermark 乱序延迟（`forBoundedOutOfOrderness`） | 窗口晚一点触发，等乱序数据 | 结果输出延迟 |
| 第二道 | `allowedLateness` | 触发后继续接收迟到数据，更新结果 | 状态更大，下游多次输出 |
| 第三道 | `sideOutputLateData` | 兜底，不丢数据 | 需要额外处理逻辑 |

还有「第四道」：离线批任务定期对账、修正（Lambda 思路）。

**2. 原理**

```text
  窗口 [0,10)，乱序延迟 2s，allowedLateness 5s

  数据时间戳 ts=8 的数据，看它到达时 Watermark 是多少：

  wm < 9.999         ──► 正常进入窗口（第一道防线兜住）
                         窗口在 wm >= 9.999 时触发，此时 maxTs 至少是 12
  9.999 <= wm < 14.999 ──► 迟到，加入窗口并再次触发（第二道防线兜住）
  wm >= 14.999       ──► 窗口已清理，进入侧输出（第三道防线兜住）

  时间轴（Watermark）：
  ─────────[正常]─────────┃──────[迟到但可更新]──────┃─────[侧输出]─────►
                       9.999                       14.999
```

设计思路：
- 第一道防线覆盖**绝大多数**乱序（比如 P99 延迟）。
- 第二道防线覆盖**少量较晚**的数据，用「多次输出」换准确性。
- 第三道防线兜底**极少量**异常延迟。

**3. 怎么用 / 关键参数**

```java
OutputTag<Event> lateTag = new OutputTag<Event>("late") {};

SingleOutputStreamOperator<Result> r = env
        .fromSource(source,
                WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(2))   // 第一道
                        .withTimestampAssigner((e, ts) -> e.getEventTime()),
                "src")
        .keyBy(Event::getDeviceId)
        .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
        .allowedLateness(Duration.ofSeconds(5))                                           // 第二道
        .sideOutputLateData(lateTag)                                                      // 第三道
        .aggregate(new MyAgg(), new MyProcessWindow());
```

**4. 常见坑**

- 把乱序延迟设得很大来「保证不丢」：输出延迟大，而且 allowedLateness 的意义被削弱。应先统计实际乱序分布再定。
- 下游不支持 upsert，却开了 allowedLateness：下游数据重复。
- 侧输出拿到了却没人消费：等于丢数据。

**5. 结合项目**

> 本项目未涉及（不使用事件时间窗口）。

**6. 面试怎么问**

- 问：Flink 如何处理乱序和迟到数据？
  - 答：三道防线：Watermark 延迟等待乱序；allowedLateness 让窗口触发后继续接收并更新；sideOutputLateData 兜底收集更晚的数据，必要时离线修正。
- 问：Watermark 延迟和 allowedLateness 有什么区别？
  - 答：前者推迟**第一次**触发；后者是触发**之后**还保留状态、允许更新。前者影响所有窗口的延迟，后者只在迟到数据出现时产生额外输出。

---

## 3.4 窗口

### 3.4.1 窗口总览：类型、keyed 与 non-keyed

**1. 是什么**

窗口把无界流切成有限的「桶」，在桶上做计算。

```text
 按「怎么切」分：
   时间窗口：滚动（Tumbling）、滑动（Sliding）、会话（Session）
   计数窗口：countWindow（底层是全局窗口 + 触发器）
   全局窗口：GlobalWindows（自定义 Trigger 决定何时计算）

 按「是否 keyBy」分：
   keyed 窗口：     stream.keyBy(...).window(...)     每个 key 各算各的，可并行
   non-keyed 窗口： stream.windowAll(...)            所有数据进一个窗口，并行度 = 1
```

一个窗口程序的完整骨架：

```java
stream
    .keyBy(...)                  // 可选：不 keyBy 就用 windowAll
    .window(...)                 // 必选：WindowAssigner，决定数据属于哪些窗口
    [.trigger(...)]              // 可选：何时计算，有默认
    [.evictor(...)]              // 可选：计算前/后剔除数据
    [.allowedLateness(...)]      // 可选：允许迟到
    [.sideOutputLateData(...)]   // 可选：迟到数据侧输出
    .reduce/aggregate/process(...); // 必选：窗口函数
```

**2. 原理**

keyed vs non-keyed：

```text
 keyed 窗口：
   Source ──keyBy(hash)──► Window 子任务 0 (key A, C 的窗口)
                       ├─► Window 子任务 1 (key B, D 的窗口)
                       └─► Window 子任务 2 (key E 的窗口)
   窗口状态的 key = (业务 key, 窗口)

 non-keyed 窗口（windowAll）：
   Source 子任务 0 ─┐
   Source 子任务 1 ─┼──► WindowAll（并行度强制为 1）
   Source 子任务 2 ─┘
   所有数据汇聚到一个子任务 ──► 单点瓶颈
```

**3. 怎么用 / 关键参数**

```java
// keyed
stream.keyBy(Event::getDeviceId)
      .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
      .sum("value");

// non-keyed：全局 TopN 之类
stream.windowAll(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
      .process(new MyProcessAllWindowFunction());
```

**4. 常见坑**

- `windowAll` 并行度为 1，数据量大时是瓶颈。常用的优化：先 `keyBy` + 窗口做局部聚合，再 `windowAll` 汇总（两阶段）。
- 旧的 `timeWindow()` 简写已被移除 / 废弃（会根据全局时间语义选择窗口类型），不要再用，显式写 `window(...)`。

**5. 结合项目**

> 本项目未涉及（没有使用窗口算子）。

**6. 面试怎么问**

- 问：Flink 窗口有哪些类型？
  - 答：时间窗口（滚动、滑动、会话）、计数窗口、全局窗口；按是否 keyBy 分为 keyed 窗口和 windowAll。
- 问：windowAll 有什么问题？怎么优化？
  - 答：并行度只能为 1，单点瓶颈；先 keyed 窗口预聚合，再 windowAll 汇总。

---

### 3.4.2 滚动窗口（Tumbling Window）

**1. 是什么**

固定大小、**不重叠**、首尾相接的窗口。每条数据只属于一个窗口。

类比：一页一页的日历，每天一页。

**2. 原理**

```text
 窗口大小 5 分钟：

 时间 ─┬─────────┬─────────┬─────────┬─────────►
      00:00     00:05     00:10     00:15
       │  窗口1   │  窗口2   │  窗口3   │
       [00:00, 00:05) [00:05, 00:10) [00:10, 00:15)

  事件 00:03 ─► 窗口1
  事件 00:05 ─► 窗口2（左闭右开）
```

窗口起点计算公式（`TimeWindow.getWindowStartWithOffset`）：

```text
 start = timestamp - (timestamp - offset) % size     （余数为负时再加 size 修正）
 简化理解（offset=0，timestamp>=0）：start = timestamp - timestamp % size
```

详细见 3.4.6。

**3. 怎么用 / 关键参数**

```java
// 事件时间滚动窗口
.window(TumblingEventTimeWindows.of(Duration.ofMinutes(5)))
// 处理时间滚动窗口
.window(TumblingProcessingTimeWindows.of(Duration.ofMinutes(5)))
// 带 offset：例如按北京时间（UTC+8）对齐天窗口
.window(TumblingEventTimeWindows.of(Duration.ofDays(1), Duration.ofHours(-8)))
```

**4. 常见坑**

- 天窗口不加 offset，默认按 UTC 零点切分，北京时间要到早上 8 点才「换天」。
- 窗口越大，单窗口状态越大（用增量聚合可以缓解）。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：滚动窗口的区间是开还是闭？
  - 答：左闭右开 `[start, end)`；`maxTimestamp = end - 1`。

---

### 3.4.3 滑动窗口（Sliding Window）

**1. 是什么**

固定大小、按**滑动步长**移动的窗口。窗口之间**可能重叠**，一条数据可能属于多个窗口。

类比：「最近 10 分钟的平均值，每 5 分钟更新一次」。

**2. 原理**

```text
 size = 10min，slide = 5min

 时间 ─┬────┬────┬────┬────┬────►
      00   05   10   15   20
       [────窗口A────)               [00, 10)
            [────窗口B────)          [05, 15)
                 [────窗口C────)     [10, 20)

  事件 07 ─► 属于 窗口A 和 窗口B（2 个窗口）
  一条数据属于的窗口个数 = size / slide（整除时）
```

- 分配时，从「最后一个包含该时间戳的窗口起点」往前，每隔 slide 生成一个窗口，共 `size / slide` 个。
- **每条数据会被复制到多个窗口的状态中**（见 3.4.11 性能问题）。
- `slide > size` 时，窗口之间有空隙，落在空隙里的数据不属于任何窗口（相当于采样）。

**3. 怎么用 / 关键参数**

```java
.window(SlidingEventTimeWindows.of(Duration.ofMinutes(10), Duration.ofMinutes(5)))
.window(SlidingProcessingTimeWindows.of(Duration.ofHours(1), Duration.ofMinutes(1)))
// 也有带 offset 的重载
```

**4. 常见坑**

- `size = 1 天, slide = 1 分钟`：每条数据要写进 1440 个窗口，状态和 CPU 都爆炸。
- 解决：改成「小滚动窗口预聚合 + 再汇总」，或在 SQL 中用 HOP TVF（有切片优化）。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：滑动窗口一条数据属于几个窗口？有什么性能问题？
  - 答：`size / slide` 个；数据会在多个窗口状态中重复存储和计算，比例大时状态和 CPU 开销都很大；可以用切片（pane）思想优化。

---

### 3.4.4 会话窗口（Session Window，含动态 gap）

**1. 是什么**

没有固定大小。同一个 key 的数据，只要相邻两条的间隔小于 **gap**，就属于同一个会话；超过 gap 没数据，会话结束。

类比：用户在网站上的一次访问。30 分钟没操作就算这次访问结束。

**2. 原理**

会话窗口是**合并型窗口**（`MergingWindowAssigner`）：

```text
 gap = 5min，同一个 key：

 事件：   e1(00:00)  e2(00:03)          e3(00:20)  e4(00:22)
 初始窗口：[00,05)   [03,08)            [20,25)    [22,27)
                │       │                    │       │
                └─合并──┘                    └─合并──┘
 结果：      会话1 [00:00, 00:08)          会话2 [00:20, 00:27)

 每来一条数据，先创建 [ts, ts+gap) 的窗口，再与已有重叠窗口合并
```

- 内部用 `MergingWindowSet` 维护「实际窗口 → 状态窗口」的映射。合并时把多个窗口的状态合并到一个状态命名空间里，避免数据搬迁。
- 因为要合并，窗口状态必须可合并：ReduceFunction / AggregateFunction（需实现 `merge`）/ ProcessWindowFunction（ListState）都可以。
- Trigger 必须支持合并（`canMerge()` 返回 true，并实现 `onMerge`）。
- 事件时间会话窗口在 `Watermark >= 会话结束 - 1` 时触发。如果迟到数据「桥接」了两个已存在的会话，会触发合并。

**动态 gap**：每条数据可以有不同的 gap，通过 `SessionWindowTimeGapExtractor` 从数据中提取。

**3. 怎么用 / 关键参数**

```java
// 固定 gap
.window(EventTimeSessionWindows.withGap(Duration.ofMinutes(5)))
.window(ProcessingTimeSessionWindows.withGap(Duration.ofMinutes(5)))

// 动态 gap：不同类型设备用不同的超时
.window(EventTimeSessionWindows.withDynamicGap(
        (SessionWindowTimeGapExtractor<Event>) e -> e.isFastDevice() ? 10_000L : 60_000L))
```

**4. 常见坑**

- 一直有数据的 key（gap 内永远有新数据），会话永远不结束，状态无限增长。需要配合自定义 Trigger 强制在一定时长后输出。
- AggregateFunction 的 `merge` 没实现（返回 null 或抛异常），会话合并时出错。
- 自定义 Trigger 未实现 `canMerge`/`onMerge`，用在会话窗口上会报错。

**5. 结合项目**

> 项目中没有使用会话窗口算子。
> 项目 ADS 层的「5 秒防抖」是用 KeyedProcessFunction + 处理时间定时器手写的「节流 + 尾部补发」（见 3.5.5），不是会话窗口：第一次变化立即输出，5 秒内的后续变化合并到一个定时器里补发。用定时器而不用窗口，好处是第一次变化不用等、只需保存聚合结果和两个小状态（上次输出时间、dirty 标记），没有窗口合并的开销。

**6. 面试怎么问**

- 问：会话窗口是怎么实现的？
  - 答：每条数据先生成 `[ts, ts+gap)` 窗口，再与重叠窗口合并；内部用 MergingWindowSet 维护映射，状态通过命名空间合并；Trigger 需支持合并。
- 问：动态 gap 怎么用？
  - 答：`withDynamicGap(SessionWindowTimeGapExtractor)`，按数据返回 gap。

---

### 3.4.5 全局窗口与计数窗口

**1. 是什么**

- **全局窗口（GlobalWindows）**：同一个 key 的所有数据都在**同一个**窗口里，窗口永不结束。默认 Trigger 是 `NeverTrigger`，**永不触发**。必须自己指定 Trigger。
- **计数窗口（countWindow）**：按数据条数划分。底层就是全局窗口 + 计数触发器。

**2. 原理**

```text
 countWindow(5)        = GlobalWindows + PurgingTrigger.of(CountTrigger.of(5))
                         每满 5 条触发一次并清空 ─► 滚动计数窗口

 countWindow(5, 2)     = GlobalWindows + CountEvictor.of(5) + CountTrigger.of(2)
                         每来 2 条触发一次，计算前只保留最近 5 条 ─► 滑动计数窗口

 key=A 的数据： 1 2 3 4 5 | 6 7 8 9 10 | ...
 countWindow(5)：   在 5、10 时输出
```

- 计数是**按 key** 计的，不是全局计数。
- 全局窗口的 `maxTimestamp` 是 `Long.MAX_VALUE`，不会被清理定时器清掉。状态清理完全依赖 Trigger 返回 PURGE。

**3. 怎么用 / 关键参数**

```java
// 计数窗口
stream.keyBy(Event::getDeviceId).countWindow(100).reduce(...);
stream.keyBy(Event::getDeviceId).countWindow(100, 10).process(...);

// 全局窗口 + 自定义触发器
stream.keyBy(Event::getDeviceId)
      .window(GlobalWindows.create())
      .trigger(PurgingTrigger.of(CountTrigger.of(100)))
      .reduce(...);
```

**4. 常见坑**

- `GlobalWindows` 不设 Trigger：永远不输出。
- 计数窗口凑不满就一直不输出（比如某个 key 只来了 3 条）。需要「数量或超时」触发的自定义 Trigger。
- 用了 FIRE 而不是 FIRE_AND_PURGE：全局窗口状态一直累积不清理。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：countWindow 底层怎么实现的？
  - 答：GlobalWindows + CountTrigger（滚动时用 PurgingTrigger 包装，滑动时加 CountEvictor）。
- 问：计数窗口凑不满怎么办？
  - 答：自定义 Trigger，满 N 条或超过 T 时间任一满足就触发。

---

### 3.4.6 窗口是如何划分的：epoch 对齐、offset、时区

**1. 是什么**

Flink 的时间窗口**不是**从「第一条数据到来」开始算的，而是**按 Unix epoch（1970-01-01 00:00:00 UTC）对齐**的。窗口边界是 `size` 的整数倍（再加 offset）。

类比：钟表上的整点。不管你几点开始看表，「一小时」的边界永远是整点。

**2. 原理**

源码中的计算（`TimeWindow.getWindowStartWithOffset`）：

```java
public static long getWindowStartWithOffset(long timestamp, long offset, long windowSize) {
    final long remainder = (timestamp - offset) % windowSize;
    // 处理负数时间戳
    if (remainder < 0) {
        return timestamp - (remainder + windowSize);
    } else {
        return timestamp - remainder;
    }
}
```

为什么按 epoch 对齐：
- 所有并行实例、所有 key 的窗口边界一致，不依赖数据到达顺序。
- 结果可重现：重放数据，窗口划分不变。
- 1 小时窗口天然落在整点，符合业务直觉。

**时区问题**：

```text
 天窗口 size = 1 天，offset = 0：按 UTC 零点切

 UTC 时间轴：   ┃ 2024-01-01 00:00 UTC ┃ 2024-01-02 00:00 UTC ┃
 北京时间：     ┃ 2024-01-01 08:00     ┃ 2024-01-02 08:00     ┃
                └── 一个「天窗口」实际覆盖北京时间 08:00 ~ 次日 08:00 ──┘

 想按北京时间零点切：offset = -8 小时
   北京 00:00 = UTC 前一天 16:00，16:00 = 00:00 - 8h，
   所以窗口起点要「往前挪 8 小时」，offset 取 -8h
   （等价地也可以写 +16h，因为 offset 是对 size 取模的）
```

offset 的其它用途：
- 让 1 小时窗口从每小时第 15 分钟开始：`of(Duration.ofHours(1), Duration.ofMinutes(15))`。
- offset 的绝对值必须小于 size，否则构造时报错。

**夏令时（DST）问题**：
- offset 是固定毫秒数。有夏令时的时区（美国大部分地区、澳洲部分州），一年中 UTC 偏移会变化 1 小时，换季那天一天只有 23 或 25 小时。
- 固定 offset 的 1 天窗口在夏令时期间会错位 1 小时。
- DataStream 窗口没有内置时区 / 夏令时支持。需要自己处理：比如在数据中先按本地时区算出「本地日期」作为 key 的一部分，再用 KeyedProcessFunction 处理（不用时间窗口）。
- SQL 中对 `TIMESTAMP_LTZ` 列开窗会使用 `table.local-time-zone` 对齐（是否完整处理夏令时边界，待确认，第 5 章讨论）。

**3. 怎么用 / 关键参数**

```java
// 北京时间天窗口
.window(TumblingEventTimeWindows.of(Duration.ofDays(1), Duration.ofHours(-8)))

// 每小时第 15 分钟开始的小时窗口
.window(TumblingEventTimeWindows.of(Duration.ofHours(1), Duration.ofMinutes(15)))

// 滑动窗口也有 offset 重载
.window(SlidingEventTimeWindows.of(Duration.ofDays(1), Duration.ofHours(1), Duration.ofHours(-8)))
```

**4. 常见坑**

- **天窗口不设 offset**：北京时间早上 8 点才换天，日报数据错位。
- **offset 符号写反**：写成 +8h，窗口变成北京时间 16:00 切天。
- **多时区业务用一个固定 offset**：不同时区的设备只有一个能对齐。
- **夏令时**：固定 offset 在换季期间错 1 小时。
- 周窗口：epoch（1970-01-01）是周四，7 天窗口默认从周四开始。要从周一开始需要设 offset（具体值需按时区计算，自己验证）。

**5. 结合项目**

> 项目有一个「每日能量」指标：按日取 max - min 再求和，并且有专门的零点归一化逻辑处理跨零点；设备分布在美国、澳洲等不同时区。
> 项目没有用 Flink 时间窗口来做「按日」划分。这正好对应本节的两个坑：多时区无法用一个固定 offset 对齐，且美国、澳洲存在夏令时，固定 offset 的天窗口会在换季期间错位。面试时可以用这个例子说明「为什么不能简单地用 TumblingEventTimeWindows.of(1 天, offset)」。

**6. 面试怎么问**

- 问：Flink 窗口的起始时间怎么算？为什么不是从第一条数据开始？
  - 答：按 epoch 对齐，`start = ts - (ts - offset) % size`；这样所有实例窗口边界一致、可重现。
- 问：按北京时间统计天窗口要怎么设置？
  - 答：`TumblingEventTimeWindows.of(Duration.ofDays(1), Duration.ofHours(-8))`。
- 问：跨多个时区、还有夏令时，怎么做按天统计？
  - 答：固定 offset 不行；先根据设备时区把时间戳转换成本地日期，作为 key 的一部分，用 KeyedProcessFunction + 状态维护当天的统计，并单独处理跨零点。

---

### 3.4.7 窗口生命周期：创建、触发、清理

**1. 是什么**

一个窗口的一生：
1. **创建**：属于这个窗口的第一条数据到达时，懒创建。没有数据的窗口不存在。
2. **触发**：Trigger 返回 FIRE 时，调用窗口函数输出结果。可以触发多次。
3. **清理**：时间超过 `maxTimestamp + allowedLateness` 时，删除窗口状态和触发器状态。

**2. 原理**

`WindowOperator.processElement` 的主流程：

```text
 数据到达
   │
   ▼
 WindowAssigner.assignWindows(element, ts)  ──► 得到所属窗口集合（滑动窗口可能多个）
   │
   ▼  对每个窗口：
 ┌─────────────────────────────────────────────────────────────┐
 │ 1. isWindowLate(window)? 是 ─► 跳过                           │
 │ 2. windowState.setCurrentNamespace(window)                  │
 │    windowState.add(element)       ◄── 增量聚合 / 追加到列表   │
 │ 3. TriggerResult r = trigger.onElement(element, ts, window) │
 │ 4. r.isFire()  ─► 取状态，调用窗口函数，emit                   │
 │    r.isPurge() ─► windowState.clear()                        │
 │ 5. registerCleanupTimer(window)  ◄── maxTs + allowedLateness │
 └─────────────────────────────────────────────────────────────┘
   │
   ▼
 所有窗口都被跳过且数据迟到 ─► 侧输出 / 丢弃

 Watermark / 处理时间推进 ─► 定时器触发 onEventTime / onProcessingTime
   ├─ 若时间 == 窗口触发时间 ─► Trigger 决定 FIRE
   └─ 若时间 == 清理时间   ─► clearAllState：清窗口状态、Trigger 状态、
                              ProcessWindowFunction 的 per-window 状态
```

时间轴：

```text
 窗口 [0,10)，allowedLateness = 5

  wm:  ──── 0 ──────── 9.999 ─────────── 14.999 ──────►
             │            │                  │
        第一条数据到来   EventTimeTrigger     清理定时器触发
        创建窗口状态     定时器触发 FIRE      删除全部状态
```

关键点：
- 窗口的触发和清理**本质都是定时器**（注册在内部的 TimerService 上，namespace = 窗口）。
- 窗口对象本身不是常驻对象，窗口「存在」体现为状态里有以该窗口为 namespace 的数据。

**3. 怎么用 / 关键参数**

- `ProcessWindowFunction.clear(Context)`：窗口清理时回调，用于清理你在 `context.windowState()` 中存的 per-window 状态。

**4. 常见坑**

- 在 `ProcessWindowFunction` 中使用 `context.windowState()` 却不在 `clear` 中清理：状态泄漏。
- 以为「没有数据的窗口也会输出 0」：不会，空窗口根本不存在。需要「补零」的场景要自己处理（比如定时器）。
- GlobalWindows 没有清理定时器（maxTimestamp = Long.MAX_VALUE），只能靠 PURGE。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：窗口什么时候创建、什么时候销毁？
  - 答：第一条属于它的数据到达时懒创建；Watermark（或处理时间）越过 `maxTimestamp + allowedLateness` 时由清理定时器清理。
- 问：没有数据的时间段会输出空窗口吗？
  - 答：不会，窗口是按数据懒创建的。

---

### 3.4.8 窗口函数：ReduceFunction、AggregateFunction、ProcessWindowFunction

**1. 是什么**

| 函数 | 类型 | 状态里存什么 | 能拿到窗口信息吗 | 输入输出类型 |
|---|---|---|---|---|
| ReduceFunction | 增量 | 一个聚合值（ReducingState） | 不能 | 输入 = 输出 |
| AggregateFunction | 增量 | 一个累加器（AggregatingState） | 不能 | IN、ACC、OUT 可不同 |
| ProcessWindowFunction | 全量 | 窗口内全部数据（ListState） | 能（窗口起止、Watermark、状态） | 任意 |

- **增量**：每来一条就更新聚合结果，状态小。
- **全量**：先把数据全攒下来，触发时一次性遍历。灵活（可以排序、求中位数），但状态大。

**组合使用**：增量函数 + ProcessWindowFunction。状态里只存增量结果，触发时把这**一个**结果交给 ProcessWindowFunction，再补上窗口信息。兼顾性能和灵活。

**2. 原理**

```text
 增量：
   e1 ─► acc = add(e1, acc0)
   e2 ─► acc = add(e2, acc)       状态中始终只有 1 个 acc
   e3 ─► acc = add(e3, acc)
   FIRE ─► getResult(acc) ─► 输出

 全量：
   e1, e2, e3 ─► ListState [e1, e2, e3]  状态中是全部数据
   FIRE ─► process(key, ctx, Iterable[e1,e2,e3], out)

 组合：
   e1, e2, e3 ─► acc（增量）
   FIRE ─► getResult(acc) ─► ProcessWindowFunction.process(key, ctx, Iterable[result], out)
                               Iterable 中只有 1 个元素，ctx 中可拿 window.getStart()/getEnd()
```

**3. 怎么用 / 关键参数**

```java
// AggregateFunction：求平均值
public class AvgAgg implements AggregateFunction<Event, long[], Double> {
    @Override public long[] createAccumulator() { return new long[]{0L, 0L}; } // sum, count
    @Override public long[] add(Event e, long[] acc) { acc[0] += e.getValue(); acc[1]++; return acc; }
    @Override public Double getResult(long[] acc) { return acc[1] == 0 ? 0.0 : (double) acc[0] / acc[1]; }
    @Override public long[] merge(long[] a, long[] b) { a[0] += b[0]; a[1] += b[1]; return a; }
}

// ProcessWindowFunction：补窗口信息
public class WrapWithWindow extends ProcessWindowFunction<Double, Result, String, TimeWindow> {
    @Override
    public void process(String key, Context ctx, Iterable<Double> in, Collector<Result> out) {
        Double avg = in.iterator().next();
        out.collect(new Result(key, ctx.window().getStart(), ctx.window().getEnd(), avg));
    }
}

// 组合使用
stream.keyBy(Event::getDeviceId)
      .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
      .aggregate(new AvgAgg(), new WrapWithWindow());

// reduce + ProcessWindowFunction 同理
// .reduce((a, b) -> a.getValue() > b.getValue() ? a : b, new MyPwf());
```

ProcessWindowFunction 的 Context 还提供：
- `currentProcessingTime()`、`currentWatermark()`
- `windowState()`：per-window 的 keyed 状态（窗口清理时需在 `clear` 中手动清）
- `globalState()`：跨窗口的 keyed 状态
- `output(OutputTag, value)`：侧输出

**4. 常见坑**

- 只用 ProcessWindowFunction 做简单求和：大窗口状态巨大。能增量就增量。
- AggregateFunction 的 `merge` 不实现：会话窗口合并时出错。
- `add` 中修改并返回同一个累加器对象是允许的，但不要在 `getResult` 中修改累加器（可能被多次触发调用）。
- 旧的 `WindowFunction`（apply）仍可用，但功能被 ProcessWindowFunction 覆盖，新代码用后者。
- `fold` 已被移除。

**5. 结合项目**

> 本项目未涉及（没有窗口算子）。

**6. 面试怎么问**

- 问：ReduceFunction、AggregateFunction、ProcessWindowFunction 有什么区别？
  - 答：前两个是增量聚合，状态只存一个值；Reduce 输入输出同类型，Aggregate 更通用；ProcessWindowFunction 全量缓存，能拿窗口元信息和状态，灵活但耗状态。
- 问：既要增量聚合又要窗口起止时间怎么办？
  - 答：`aggregate(aggFunc, processWindowFunc)` 或 `reduce(reduceFunc, processWindowFunc)` 组合。

---

### 3.4.9 Trigger 与 TriggerResult

**1. 是什么**

Trigger 决定窗口**什么时候计算**、**计算后要不要清空数据**。

TriggerResult 四个值：

| 结果 | 计算（调用窗口函数） | 清空窗口内容 |
|---|---|---|
| CONTINUE | 否 | 否 |
| FIRE | 是 | 否（内容保留，可以再次触发） |
| PURGE | 否 | 是 |
| FIRE_AND_PURGE | 是 | 是 |

注意：PURGE 只清空窗口**内容**，不清除窗口元数据和 Trigger 自己的状态。窗口最终的完全清理还是由清理定时器完成。

**2. 原理**

Trigger 的回调：

```java
public abstract class Trigger<T, W extends Window> {
    TriggerResult onElement(T element, long timestamp, W window, TriggerContext ctx); // 每条数据
    TriggerResult onEventTime(long time, W window, TriggerContext ctx);               // 事件时间定时器
    TriggerResult onProcessingTime(long time, W window, TriggerContext ctx);          // 处理时间定时器
    boolean canMerge();                                                               // 是否支持合并窗口
    void onMerge(W window, OnMergeContext ctx);                                       // 窗口合并时
    void clear(W window, TriggerContext ctx);                                         // 窗口清理时
}
```

内置 Trigger：

| Trigger | 行为 | 默认用于 |
|---|---|---|
| EventTimeTrigger | Watermark >= maxTimestamp 时 FIRE | 事件时间窗口 |
| ProcessingTimeTrigger | 处理时间 >= maxTimestamp 时 FIRE | 处理时间窗口 |
| CountTrigger | 计数达到 N 时 FIRE | 无（countWindow 用） |
| NeverTrigger | 永不触发 | GlobalWindows |
| ContinuousEventTimeTrigger | 按事件时间间隔周期性 FIRE | 无 |
| ContinuousProcessingTimeTrigger | 按处理时间间隔周期性 FIRE | 无 |
| PurgingTrigger | 包装另一个 Trigger，把 FIRE 变为 FIRE_AND_PURGE | 无 |
| DeltaTrigger | 当前数据与上次触发数据的差值超阈值时 FIRE | 无 |

`EventTimeTrigger` 的核心逻辑：

```text
 onElement：
   if window.maxTimestamp() <= 当前 Watermark ─► FIRE   （迟到数据在 allowedLateness 内，立刻再触发）
   else ─► 注册事件时间定时器 window.maxTimestamp()，CONTINUE

 onEventTime(time)：
   time == window.maxTimestamp() ? FIRE : CONTINUE
```

`ContinuousEventTimeTrigger` 典型用途：「天窗口，每 1 分钟输出一次当天累计」：

```text
 天窗口 [00:00, 24:00)，ContinuousEventTimeTrigger.of(1min)

  wm: 00:01  00:02  00:03  ...  23:59  24:00
       FIRE   FIRE   FIRE        FIRE   FIRE(窗口结束)
       输出当天截至目前的累计值（因为是 FIRE 不清空，结果是累计的）
```

**3. 怎么用 / 关键参数**

```java
// 天窗口内每分钟输出一次累计值（注意：基于事件时间推进，没数据就不触发）
stream.keyBy(Event::getDeviceId)
      .window(TumblingEventTimeWindows.of(Duration.ofDays(1), Duration.ofHours(-8)))
      .trigger(ContinuousEventTimeTrigger.of(Duration.ofMinutes(1)))
      .aggregate(new SumAgg());
```

自定义 Trigger：满 N 条提前触发，或窗口结束时触发：

```java
public class CountOrEndTrigger extends Trigger<Object, TimeWindow> {
    private final long maxCount;
    private final ReducingStateDescriptor<Long> countDesc =
            new ReducingStateDescriptor<>("count", Long::sum, Long.class);

    public CountOrEndTrigger(long maxCount) { this.maxCount = maxCount; }

    @Override
    public TriggerResult onElement(Object e, long ts, TimeWindow w, TriggerContext ctx) throws Exception {
        ctx.registerEventTimeTimer(w.maxTimestamp());           // 同一时间戳重复注册会去重
        ReducingState<Long> cnt = ctx.getPartitionedState(countDesc);
        cnt.add(1L);
        if (cnt.get() >= maxCount) {
            cnt.clear();
            return TriggerResult.FIRE;
        }
        return TriggerResult.CONTINUE;
    }

    @Override
    public TriggerResult onEventTime(long time, TimeWindow w, TriggerContext ctx) {
        return time == w.maxTimestamp() ? TriggerResult.FIRE : TriggerResult.CONTINUE;
    }

    @Override
    public TriggerResult onProcessingTime(long time, TimeWindow w, TriggerContext ctx) {
        return TriggerResult.CONTINUE;
    }

    @Override
    public void clear(TimeWindow w, TriggerContext ctx) throws Exception {
        ctx.deleteEventTimeTimer(w.maxTimestamp());
        ctx.getPartitionedState(countDesc).clear();
    }
}
```

**4. 常见坑**

- **`.trigger()` 会替换默认 Trigger**，不是叠加。自定义 Trigger 要记得自己处理「窗口结束时触发」，否则窗口只会按你的条件触发。
- **ContinuousEventTimeTrigger 依赖 Watermark**：某个 key 一直没数据或 Watermark 不推进，就不会周期输出。想要按墙上时钟定期输出，用 `ContinuousProcessingTimeTrigger`。
- 用 FIRE 时，增量聚合每次输出的是**累计值**；用 FIRE_AND_PURGE 时，每次输出的是**增量值**。下游要明确是哪种。
- Trigger 的 `clear` 不清理自己注册的定时器和状态：状态泄漏。
- 用在会话窗口上的自定义 Trigger 必须实现 `canMerge` 和 `onMerge`。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：TriggerResult 有哪几种？FIRE 和 FIRE_AND_PURGE 区别？
  - 答：CONTINUE / FIRE / PURGE / FIRE_AND_PURGE；FIRE 计算但保留内容（下次输出累计值），FIRE_AND_PURGE 计算后清空（下次输出增量）。
- 问：天窗口要每分钟输出一次当天累计，怎么做？
  - 答：`ContinuousEventTimeTrigger.of(1min)` 或 `ContinuousProcessingTimeTrigger`；SQL 中可以用 CUMULATE 窗口。
- 问：自定义 Trigger 要注意什么？
  - 答：会替换默认 Trigger；要处理窗口结束触发；`clear` 中删定时器和状态；合并窗口要实现 `canMerge/onMerge`。

---

### 3.4.10 Evictor

**1. 是什么**

Evictor 在 Trigger 触发之后、窗口函数执行**之前或之后**，从窗口中**剔除**部分数据。

```java
public interface Evictor<T, W extends Window> {
    void evictBefore(Iterable<TimestampedValue<T>> elements, int size, W window, EvictorContext ctx);
    void evictAfter(Iterable<TimestampedValue<T>> elements, int size, W window, EvictorContext ctx);
}
```

内置三种：
- `CountEvictor.of(n)`：只保留最近 n 条。
- `TimeEvictor.of(interval)`：只保留时间戳在「最大时间戳 - interval」之后的数据。
- `DeltaEvictor.of(threshold, deltaFunction)`：剔除与最后一条数据差值超过阈值的数据。

**2. 原理**

```text
 普通窗口：  数据 ─► 增量聚合状态（1 个值）─► FIRE ─► 窗口函数

 带 Evictor：数据 ─► ListState（全部数据）─► FIRE
                                           ─► evictBefore 剔除
                                           ─► 窗口函数（遍历剩余数据）
                                           ─► evictAfter 剔除
                                           ─► 剩余数据写回状态
```

- 使用 Evictor 时，窗口算子换成 `EvictingWindowOperator`。
- **Evictor 会让增量聚合失效**：因为要能剔除任意数据，必须保留所有原始数据。即使你写的是 `reduce/aggregate`，也是在触发时对全量数据计算。
- 默认不保证窗口内数据的顺序，Evictor 看到的数据顺序不一定是到达顺序或时间顺序。

**3. 怎么用 / 关键参数**

```java
stream.keyBy(Event::getDeviceId)
      .window(GlobalWindows.create())
      .trigger(CountTrigger.of(10))
      .evictor(CountEvictor.of(100))        // 每 10 条触发一次，计算最近 100 条
      .process(new MyPwf());
```

**4. 常见坑**

- 加了 Evictor 后状态暴增，因为增量聚合退化为全量。
- 依赖数据顺序的剔除逻辑不可靠。

**5. 结合项目**

> 本项目未涉及。

**6. 面试怎么问**

- 问：Evictor 是做什么的？有什么性能影响？
  - 答：在窗口函数前后剔除数据；会让窗口保存全量数据，增量聚合失效，状态变大。

---

### 3.4.11 窗口状态存储与性能问题

**1. 是什么**

窗口数据存在 **keyed state** 里。key 是业务 key，**namespace 是窗口**。不同的窗口函数对应不同的状态类型。

**2. 原理**

```text
 状态布局（以 RocksDB 为例，逻辑上）：

   [KeyGroup | key=deviceA | namespace=Window[0,60000)]     ─► acc / list
   [KeyGroup | key=deviceA | namespace=Window[60000,120000)] ─► acc / list
   [KeyGroup | key=deviceB | namespace=Window[0,60000)]     ─► acc / list

 定时器（触发 / 清理）也按 (key, namespace=窗口, timestamp) 存储

 状态类型：
   reduce        ─► ReducingState    每窗口 1 个值
   aggregate     ─► AggregatingState 每窗口 1 个累加器
   process       ─► ListState        每窗口 N 条原始数据
   evictor       ─► ListState        每窗口 N 条原始数据
```

**滑动窗口的数据复制问题**：

```text
 size = 1h, slide = 1min ─► 每条数据属于 60 个窗口

 一条数据 e 到来：
   Window[t-59min, t+1min) ◄─ add(e)
   Window[t-58min, t+2min) ◄─ add(e)
   ...
   Window[t, t+60min)      ◄─ add(e)
   共 60 次状态读写；如果是 ProcessWindowFunction，e 被存 60 份
   每个窗口都有自己的触发定时器、清理定时器

 优化思路（切片 / pane）：
   把时间轴切成 slide 大小的「片」，每条数据只写入 1 个片；
   窗口触发时合并它覆盖的 60 个片的结果。
   ─► 写放大从 60 倍降到 1 倍，读时合并 60 个小结果
```

- DataStream 窗口没有内置切片优化。可以手动实现：先 1 分钟滚动窗口预聚合，再用 KeyedProcessFunction 维护最近 60 个片的结果。
- Flink SQL 的窗口 TVF（TUMBLE/HOP/CUMULATE）在聚合时使用了切片（slicing）优化。

其它性能点：
- **窗口过大 + 全量函数**：天窗口 + ProcessWindowFunction，状态可能非常大。
- **大量 key × 窗口**：定时器数量 = key 数 × 活跃窗口数，定时器本身也占状态。
- **RocksDB 下 ListState 读取**：ProcessWindowFunction 触发时要反序列化全部数据，耗 CPU。
- **窗口集中触发**：所有 key 的窗口在同一个 Watermark 时刻触发，形成输出尖峰（整点毛刺）。

**3. 怎么用 / 关键参数**

- 能用 `aggregate` 就不要只用 `process`。
- 大滑动比例时改用「滚动预聚合 + 再聚合」。
- 合理设置 allowedLateness，避免窗口状态保留过久。

**4. 常见坑**

- 误以为滑动窗口状态大小与 size 无关：实际与 `size / slide` 成正比（每条数据的复制份数）。
- 用了 Evictor 却以为是增量聚合。

**5. 结合项目**

> 本项目未使用窗口算子。状态后端是 RocksDB 增量 checkpoint，项目中的状态主要来自去重 / Top1 的 MapState、ValueState（由 90 天 State TTL 清理），而不是窗口状态。

**6. 面试怎么问**

- 问：滑动窗口有什么性能问题？怎么优化？
  - 答：一条数据进 `size/slide` 个窗口，状态和定时器写放大；用切片思想（滚动预聚合再合并）优化，SQL 的 HOP TVF 内置了切片优化。
- 问：窗口状态存在哪？
  - 答：keyed state 中，namespace 是窗口；增量聚合存一个值，全量存 ListState。

---

## 3.5 定时器 Timer

### 3.5.1 定时器基础：注册与 onTimer

**1. 是什么**

定时器：在某个时间点「叫醒」你，回调 `onTimer`。分两种：
- **事件时间定时器**：`registerEventTimeTimer(ts)`，当 Watermark >= ts 时触发。
- **处理时间定时器**：`registerProcessingTimeTimer(ts)`，当机器时钟 >= ts 时触发。

只有 **keyed 流** 上能用（`KeyedProcessFunction`、`KeyedCoProcessFunction`、`KeyedBroadcastProcessFunction` 等，窗口内部也用）。定时器是**按 key** 的：触发时 `ctx.getCurrentKey()` 就是注册时的 key。

**2. 原理**

```text
                     ┌──────────────── 算子（单线程 mailbox 模型）────────────────┐
  数据 ─────────────►│ processElement(e, ctx)                                   │
                     │   ctx.timerService().registerXxxTimer(ts)                │
                     │        │                                                 │
                     │        ▼                                                 │
                     │  InternalTimerService                                    │
                     │   ├─ eventTimeTimersQueue      （按 ts 排序的优先队列）    │
                     │   └─ processingTimeTimersQueue （按 ts 排序的优先队列）    │
                     │                                                          │
  Watermark ────────►│ advanceWatermark(wm)：弹出所有 ts <= wm 的事件时间定时器    │
                     │   ─► 设置当前 key ─► onTimer(ts, ctx, out)                │
                     │                                                          │
  系统时钟 ──────────►│ ProcessingTimeService 只为「队首」定时器向系统时钟注册回调  │
                     │   到点后在 mailbox 中执行 ─► 弹出所有 ts <= now 的定时器    │
                     │   ─► onTimer ─► 再为新的队首注册回调                       │
                     └──────────────────────────────────────────────────────────┘
```

- `onTimer` 和 `processElement` 在同一个线程里串行执行（mailbox 模型），**不需要加锁**。
- 事件时间定时器的触发发生在算子处理 Watermark 时，**先触发定时器，再把 Watermark 往下游发**。所以 onTimer 中输出的数据不会被下游判为迟到。
- `onTimer` 中可以通过 `ctx.timeDomain()` 区分是事件时间还是处理时间触发，`ctx.timestamp()` 返回定时器时间。

**3. 怎么用 / 关键参数**

```java
public class TimeoutFunction extends KeyedProcessFunction<String, Event, String> {

    @Override
    public void processElement(Event e, Context ctx, Collector<String> out) throws Exception {
        long now = ctx.timerService().currentProcessingTime();
        ctx.timerService().registerProcessingTimeTimer(now + 60_000L);
        // 事件时间：ctx.timerService().registerEventTimeTimer(e.getEventTime() + 60_000L);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        if (ctx.timeDomain() == TimeDomain.PROCESSING_TIME) {
            out.collect("key=" + ctx.getCurrentKey() + " timer fired at " + timestamp);
        }
    }
}
```

TimerService 常用方法：
- `currentProcessingTime()` / `currentWatermark()`
- `registerEventTimeTimer(long)` / `registerProcessingTimeTimer(long)`
- `deleteEventTimeTimer(long)` / `deleteProcessingTimeTimer(long)`

**4. 常见坑**

- **在非 keyed 流上注册定时器**：运行时报错（Setting timers is only supported on a keyed streams）。
- **事件时间定时器 + noWatermarks**：永不触发。
- **注册过去的时间**：处理时间定时器会尽快触发；事件时间定时器在下一个 Watermark 到达时触发（如果已经 <= 当前 Watermark）。
- **定时器数量过多**：每个 key 每条数据都注册一个不同时间戳的定时器，定时器数量爆炸。用「时间取整」合并（见 3.5.2）。

**5. 结合项目**

> 项目中的定时器都是处理时间定时器，用在三个地方：ADS 层的 5 秒防抖、201 设备数据的分发、状态清理。这与 source 全部 `noWatermarks()` 是匹配的。

**6. 面试怎么问**

- 问：事件时间定时器和处理时间定时器的触发条件？
  - 答：事件时间：Watermark >= ts；处理时间：系统时钟 >= ts。
- 问：onTimer 和 processElement 会并发执行吗？
  - 答：不会，同一个 task 线程（mailbox）串行执行，不需要加锁。
- 问：为什么定时器只能在 keyed 流上用？
  - 答：定时器按 key 存储在 keyed state 中，触发时要恢复 key 上下文，并且要随 key group 做 checkpoint 和重分布。

---

### 3.5.2 定时器的去重、存储与 checkpoint

**1. 是什么**

- **去重**：同一个 key、同一个 namespace、同一个时间戳的定时器，**只保留一个**。重复注册不会触发多次。
- **持久化**：定时器存在状态里，随 checkpoint 一起保存，任务恢复后定时器还在。

**2. 原理**

```text
 定时器的唯一标识：(key, namespace, timestamp)
   KeyedProcessFunction 中 namespace 固定为 VoidNamespace
   窗口中 namespace = 窗口

 key=A：
   register(1000)  ─► 队列 {A@1000}
   register(1000)  ─► 队列 {A@1000}        重复，去重
   register(2000)  ─► 队列 {A@1000, A@2000}
 key=B：
   register(1000)  ─► 队列 {A@1000, A@2000, B@1000}   不同 key 不去重

 存储：每个 key group 一个优先队列（KeyGroupedInternalPriorityQueue）
   ─► checkpoint 时按 key group 写出
   ─► 扩缩容时，定时器跟着 key group 一起重新分配
```

**利用去重做「定时器合并（coalescing）」**：把时间戳取整，让同一个 key 的多个定时器落到同一个时间点。

```java
// 处理时间定时器取整到秒
long coalesced = ((ctx.timerService().currentProcessingTime() + 5_000L) / 1000) * 1000;
ctx.timerService().registerProcessingTimeTimer(coalesced);

// 事件时间定时器：取整到当前 Watermark 之后的下一秒
long wmCoalesced = ((ctx.timerService().currentWatermark() + 1000) / 1000) * 1000;
ctx.timerService().registerEventTimeTimer(wmCoalesced);
```

**3. 怎么用 / 关键参数**

- 去重是自动的，不需要配置。
- 定时器 checkpoint 是自动的。存储位置见 3.5.3。

**4. 常见坑**

- 以为「注册了两次就会触发两次」：不会。
- 定时器取整会让触发时间不精确，要确认业务能接受。
- 大量定时器使 checkpoint 变大、恢复变慢。

**5. 结合项目**

> 项目使用 RocksDB 增量 checkpoint，处理时间定时器（防抖、分发、状态清理）会随 checkpoint 一起保存，任务从 checkpoint 恢复后定时器仍然存在。

**6. 面试怎么问**

- 问：同一个 key 多次注册相同时间的定时器会怎样？
  - 答：按 (key, namespace, timestamp) 去重，只触发一次。
- 问：定时器会丢吗？任务重启后还在吗？
  - 答：定时器是 keyed state 的一部分，随 checkpoint/savepoint 保存，恢复后仍在。
- 问：定时器太多怎么优化？
  - 答：时间戳取整合并；不需要的及时删除；改用 State TTL 做清理。

---

### 3.5.3 RocksDB 状态后端下定时器的存储位置

**1. 是什么**

使用 RocksDB 状态后端时，定时器可以存在两个地方：
- **ROCKSDB**：存在 RocksDB 中（默认）。
- **HEAP**：存在 JVM 堆内存中。

配置项：`state.backend.rocksdb.timer-service.factory`，取值 `ROCKSDB` / `HEAP`，Flink 1.20 默认 `ROCKSDB`。

使用 HashMap（heap）状态后端时，定时器只能在堆上。

**2. 原理**

```text
 ROCKSDB 定时器：
   ┌──────────────────── TaskManager ────────────────────┐
   │ JVM 堆：只缓存每个 key group 队列的「头部」少量定时器  │
   │          （用于快速判断最早的定时器是否到期）           │
   │ RocksDB（本地磁盘 + 内存）：完整的定时器集合            │
   │          ─► 随 RocksDB 快照一起 checkpoint（可增量）   │
   └─────────────────────────────────────────────────────┘

 HEAP 定时器：
   ┌──────────────────── TaskManager ────────────────────┐
   │ JVM 堆：完整的定时器优先队列（读写快）                 │
   │          ─► checkpoint 时整体写出（不是增量）          │
   └─────────────────────────────────────────────────────┘
```

| 维度 | ROCKSDB | HEAP |
|---|---|---|
| 性能 | 较慢（序列化 + RocksDB 访问） | 快 |
| 容量 | 可以很大（受磁盘限制） | 受堆内存限制，定时器多时 GC 压力大 |
| checkpoint | 跟随 RocksDB 快照，可增量 | 每次全量写出 |
| 适用 | 定时器数量大 | 定时器数量少、追求性能 |

历史上，RocksDB 状态后端 + HEAP 定时器的组合在快照时有限制（定时器部分同步快照、与某些特性不兼容），新版本中的具体行为（待确认，以官方文档为准）。

**3. 怎么用 / 关键参数**

```yaml
# flink-conf / config.yaml
state.backend.type: rocksdb
state.backend.incremental: true
state.backend.rocksdb.timer-service.factory: ROCKSDB   # 或 HEAP
```

**4. 常见坑**

- 改成 HEAP 定时器后，定时器量大时 TaskManager 堆内存压力和 GC 变大，checkpoint 也变大（非增量）。
- 修改 timer-service.factory 后从旧 savepoint 恢复：兼容性需验证（待确认）。

**5. 结合项目**

> 项目状态后端是 RocksDB，增量 checkpoint。如果没有单独配置 `state.backend.rocksdb.timer-service.factory`，按默认值定时器存储在 RocksDB 中（实际取值以项目配置为准）。

**6. 面试怎么问**

- 问：RocksDB 状态后端下定时器存在哪？
  - 答：由 `state.backend.rocksdb.timer-service.factory` 决定，默认 ROCKSDB 存在 RocksDB 中，可改为 HEAP 放在堆上；前者容量大可增量，后者快但受内存限制。

---

### 3.5.4 删除定时器

**1. 是什么**

`deleteEventTimeTimer(ts)` / `deleteProcessingTimeTimer(ts)`：删除**当前 key** 下指定时间戳的定时器。

**2. 原理**

```text
 删除需要精确的 (key, namespace, timestamp)：
   当前 key 由上下文决定（processElement / onTimer 中的当前 key）
   timestamp 必须和注册时一模一样
   ─► 所以通常要把注册的时间戳存到 ValueState 里，删除时取出来

 定时器不存在时调用删除：无副作用
```

- RocksDB 定时器的删除涉及一次 RocksDB delete，有一定开销。
- 另一种思路是「不删除，触发时判断」：在 onTimer 中比对状态里记录的最新时间戳，不一致就忽略。省去删除开销，但定时器数量会更多。

**3. 怎么用 / 关键参数**

```java
private ValueState<Long> timerState;

@Override
public void processElement(Event e, Context ctx, Collector<Out> out) throws Exception {
    Long old = timerState.value();
    if (old != null) {
        ctx.timerService().deleteProcessingTimeTimer(old);   // 删除旧的
    }
    long next = ctx.timerService().currentProcessingTime() + 5_000L;
    ctx.timerService().registerProcessingTimeTimer(next);    // 注册新的
    timerState.update(next);
}
```

**4. 常见坑**

- 删除时时间戳和注册时不一致（比如重新计算了一次 `currentProcessingTime()`）：删不掉，旧定时器照常触发。
- 在 `onTimer` 结束后忘记清空保存时间戳的 ValueState，下一次误删。
- 只能删除当前 key 的定时器，不能跨 key 删除。

**5. 结合项目**

> 项目没有用到删除定时器。ADS 层的 5 秒防抖不需要「重置」定时器：定时器时间固定为「上次输出时间 + 5 秒」，5 秒内重复注册的是同一个时间戳，Flink 会自动去重。触发时再看 dirty 标记决定要不要输出。详见 3.5.5。

**6. 面试怎么问**

- 问：怎么删除定时器？要注意什么？
  - 答：`deleteXxxTimer(ts)`，只能删当前 key 下精确时间戳的定时器，所以需要用状态保存注册时的时间戳。

---

### 3.5.5 定时器典型场景：超时检测、防抖、延迟输出、状态清理

**1. 是什么**

| 场景 | 思路 |
|---|---|
| 超时检测 | 数据来时注册「当前时间 + 超时时长」的定时器；有新数据就重置；定时器触发说明超时 |
| 防抖（debounce） | 同一个 key 在时间 T 内的多次变化，只在最后一次变化 T 之后输出一次 |
| 延迟输出 | 数据先存状态，定时器到点后再输出（比如等待关联数据、等待更正） |
| 状态清理 | 定时器触发时 `state.clear()` |

**2. 原理**

防抖的时间线（5 秒防抖）：

```text
 key=A 的变化：
   t=0s   v1 ─► 存 v1，注册 timer@5s
   t=2s   v2 ─► 存 v2，删 timer@5s，注册 timer@7s
   t=4s   v3 ─► 存 v3，删 timer@7s，注册 timer@9s
   ...（5 秒内无新数据）
   t=9s   timer@9s 触发 ─► 输出 v3，清理状态

 输出：只有 v3（最后一次）

 ────0────2────4────────────9──────► 处理时间
     v1   v2   v3           ▲ 输出 v3
     └────┴────┴─ 每次都把闹钟往后推 5 秒
```

超时检测（例如设备 N 分钟未上报）：

```text
  t=0   上报 ─► timer@N
  t=3   上报 ─► 删 timer@N，注册 timer@(3+N)
  ...   之后没有上报
  t=3+N timer 触发 ─► 输出「设备离线」告警
```

状态清理：定时器 vs State TTL：

| 维度 | 定时器清理 | State TTL |
|---|---|---|
| 精确度 | 到点立即清理，并可触发输出 | 惰性清理 / 后台压缩时清理，不精确 |
| 清理时能否执行逻辑 | 能（比如输出、告警） | 不能 |
| 开销 | 每个 key 至少一个定时器 | 每个状态值附带时间戳，无定时器 |
| 时间语义 | 事件时间或处理时间 | 仅处理时间 |
| 适合 | 清理时要做业务动作；需要精确清理 | 单纯防止状态无限增长 |

**3. 怎么用 / 关键参数**

防抖实现示例（通用写法）：

```java
public class DebounceFunction extends KeyedProcessFunction<String, Event, Event> {
    private static final long DEBOUNCE_MS = 5_000L;
    private transient ValueState<Event> latest;
    private transient ValueState<Long> timerTs;

    @Override
    public void open(OpenContext openContext) {
        latest = getRuntimeContext().getState(new ValueStateDescriptor<>("latest", Event.class));
        timerTs = getRuntimeContext().getState(new ValueStateDescriptor<>("timerTs", Long.class));
    }

    @Override
    public void processElement(Event e, Context ctx, Collector<Event> out) throws Exception {
        latest.update(e);
        Long old = timerTs.value();
        if (old != null) {
            ctx.timerService().deleteProcessingTimeTimer(old);
        }
        long fireAt = ctx.timerService().currentProcessingTime() + DEBOUNCE_MS;
        ctx.timerService().registerProcessingTimeTimer(fireAt);
        timerTs.update(fireAt);
    }

    @Override
    public void onTimer(long ts, OnTimerContext ctx, Collector<Event> out) throws Exception {
        Event e = latest.value();
        if (e != null) {
            out.collect(e);
        }
        latest.clear();
        timerTs.clear();
    }
}
```

延迟输出示例要点：
- `processElement` 中把数据写入 ListState / MapState，注册 `now + delay` 的定时器。
- `onTimer` 中把到期的数据输出并删除。
- 如果使用 MapState<时间戳, 数据>，可以在 onTimer 里只处理 key <= 当前定时器时间的条目。

状态清理示例要点：
- 每次访问时注册（或重置）一个 `now + ttl` 的处理时间定时器。
- `onTimer` 中 `state.clear()`。
- 如果只是单纯清理，优先考虑 State TTL（状态章详细讲）。

**4. 常见坑**

- 防抖里每条数据都注册新定时器却不删旧的：会多次输出（除非 onTimer 中比对时间戳）。
- 防抖期间持续有数据（变化频率高于 5 秒），会**永远不输出**。需要加「最长等待时间」上限，比如首次变化后最多 30 秒必须输出一次。
- 超时检测用事件时间定时器：设备不上报时 Watermark 也不推进，超时永远不触发。超时检测几乎总是用处理时间。
- 状态清理定时器和业务定时器共用一个 onTimer：需要用状态或时间戳区分是哪类定时器。

**5. 结合项目**

> 项目 ADS / DWS 层的「5 秒防抖」，实际做法是**节流 + 尾部补发**，不是纯粹的防抖：
> 1. 某个 key 有变化时，如果距上次输出已超过 5 秒，就立即输出，并把输出时间记到 ValueState 里。
> 2. 如果还没到 5 秒，就只把「有未输出的变化」标记（dirty）置为 true，同时注册一个「上次输出时间 + 5 秒」的处理时间定时器。5 秒内不管来多少条，注册的都是同一个时间戳，定时器自动去重，始终只有一个。
> 3. 定时器触发时，如果 dirty 为 true，就补发一次最新结果，并更新输出时间。
>
> 效果：每个 key 最多每 5 秒输出一次，而且最后一次变化一定会被输出。它也避开了纯防抖「数据持续不断就永远不输出」的问题。整个项目都没有用到删除定时器，靠的就是「同一 key、同一时间戳的定时器只保留一个」这个特性。
> 201 设备数据的分发也使用了处理时间定时器。
> 状态清理：项目里有使用处理时间定时器做状态清理的地方；而去重和 Top1 的 MapState / ValueState 则不用定时器，统一靠 State TTL（90 天）清理。面试时可以讲清楚「什么时候用定时器清、什么时候用 TTL 清」：清理时要执行业务动作、需要精确时间用定时器；单纯防止状态无限增长用 TTL，开销更小。

**6. 面试怎么问**

- 问：怎么用 Flink 实现防抖？
  - 答：KeyedProcessFunction + ValueState 存最新值 + 处理时间定时器；每次数据到来删除旧定时器并注册 now+T，onTimer 输出最新值并清状态；注意高频变化时永不输出，可加最长等待上限。
- 问：如何检测设备超时未上报？
  - 答：每次上报重置处理时间定时器，定时器触发即超时；不能用事件时间定时器，因为没数据时 Watermark 不推进。
- 问：状态清理用定时器还是 TTL？
  - 答：需要清理时触发业务逻辑或精确清理用定时器；单纯控制状态大小用 TTL。

---

### 3.5.6 处理时间定时器在恢复后的行为

**1. 是什么**

任务从 checkpoint / savepoint 恢复后：
- **处理时间定时器**：如果它的时间在停机期间已经过去，恢复后会**立即触发**（补触发）；没过去的照常等待。
- **事件时间定时器**：等 Watermark 推进到它的时间才触发。

**2. 原理**

```text
 t=10:00   注册 timer@10:05（处理时间）
 t=10:02   checkpoint（定时器随之保存）
 t=10:03   任务失败
 t=10:20   任务从 10:02 的 checkpoint 恢复
           定时器服务启动，发现队首 timer@10:05 <= 当前时间 10:20
           ─► 立即触发 onTimer（迟到了 15 分钟）

 如果停机期间积累了大量过期定时器：
   恢复后集中触发 ─► 短时间大量 onTimer + 大量输出 ─► 下游尖峰
```

- 恢复时，定时器服务会为最早的处理时间定时器向系统时钟注册回调，已过期的会马上执行。
- 有界流 / 任务正常结束时，未到期的处理时间定时器的行为（是否触发）与版本和结束方式有关（待确认）；事件时间定时器会因为结束时的 MAX_WATERMARK 全部触发。

**3. 怎么用 / 关键参数**

- 没有专门参数控制「是否补触发」。
- 如果业务不希望补触发，在 onTimer 中自己判断：`if (ctx.timerService().currentProcessingTime() - timestamp > 阈值) { 按过期逻辑处理 }`。

**4. 常见坑**

- 防抖场景：恢复后定时器立即触发，输出的是 checkpoint 时保存的「最新值」。这个值可能比较旧，但 source 会从 checkpoint 位点重放，后续数据会再次更新。下游要按幂等 / upsert 处理。
- 超时检测场景：长时间停机恢复后，大量 key 同时判定超时，产生「告警风暴」。需要在 onTimer 中做保护（比如超时过久的只记日志不告警）。
- 处理时间定时器在恢复后的触发时间与原计划不同，**结果不可重现**，这是处理时间语义的固有特性。

**5. 结合项目**

> 项目的定时器全部是处理时间定时器，状态后端为 RocksDB 增量 checkpoint。任务从 checkpoint 恢复后，停机期间已过期的防抖 / 分发 / 清理定时器会在启动后集中触发。防抖输出的是 checkpoint 时保存的值，之后重放的数据会继续刷新结果。

**6. 面试怎么问**

- 问：任务重启后，处理时间定时器会怎样？
  - 答：定时器随 checkpoint 恢复；已过期的会立即触发，未到期的照常等；可能产生集中触发的尖峰。
- 问：事件时间定时器恢复后呢？
  - 答：等 Watermark 推进到对应时间才触发，与停机时长无关。

---

## 3.6 用 KeyedProcessFunction + 定时器手写一个窗口

**1. 是什么**

窗口算子本质上 = **keyed state（存窗口数据）+ 定时器（触发与清理）**。用 KeyedProcessFunction 可以手写一个，获得更大的灵活性：
- 自定义窗口划分（比如按设备本地时区、处理夏令时的「天」）。
- 自定义触发（提前输出、定期输出）。
- 自定义迟到处理。

面试中常让手写一个「事件时间滚动窗口」。

**2. 原理**

```text
 MapState<窗口起点, 累加值>

 processElement(e)：
   ts = e 的事件时间
   start = ts - ts % size   （epoch 对齐，可加 offset）
   end   = start + size
   if end - 1 <= 当前 Watermark ─► 迟到，侧输出
   else
      MapState[start] += e.value
      registerEventTimeTimer(end - 1)       ◄── 同一窗口重复注册会去重

 onTimer(ts)：
   start = ts + 1 - size
   输出 (key, start, start + size, MapState[start])
   MapState.remove(start)

  时间轴：
  ──[ 窗口 0 ]──[ 窗口 1 ]──[ 窗口 2 ]──►
           ▲           ▲
     wm>=end-1      wm>=end-1
     onTimer 输出并清理
```

**3. 怎么用 / 关键参数**

```java
public class MyTumblingWindow extends KeyedProcessFunction<String, Event, WindowResult> {

    public static final OutputTag<Event> LATE = new OutputTag<Event>("late") {};
    private final long size;
    private transient MapState<Long, Long> windowSum;   // windowStart -> sum

    public MyTumblingWindow(long sizeMs) { this.size = sizeMs; }

    @Override
    public void open(OpenContext openContext) {
        windowSum = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("windowSum", Long.class, Long.class));
    }

    @Override
    public void processElement(Event e, Context ctx, Collector<WindowResult> out) throws Exception {
        long ts = e.getEventTime();
        long start = TimeWindow.getWindowStartWithOffset(ts, 0L, size);
        long end = start + size;

        if (end - 1 <= ctx.timerService().currentWatermark()) {
            ctx.output(LATE, e);           // 窗口已经触发过，判为迟到
            return;
        }

        Long sum = windowSum.get(start);
        windowSum.put(start, (sum == null ? 0L : sum) + e.getValue());
        ctx.timerService().registerEventTimeTimer(end - 1);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<WindowResult> out) throws Exception {
        long start = timestamp + 1 - size;
        Long sum = windowSum.get(start);
        if (sum != null) {
            out.collect(new WindowResult(ctx.getCurrentKey(), start, start + size, sum));
            windowSum.remove(start);
        }
    }
}

// 使用
SingleOutputStreamOperator<WindowResult> r = stream
        .keyBy(Event::getDeviceId)
        .process(new MyTumblingWindow(60_000L));
DataStream<Event> late = r.getSideOutput(MyTumblingWindow.LATE);
```

可扩展点：
- **allowedLateness**：onTimer 中只输出不删除，另外注册 `end - 1 + lateness` 的清理定时器；迟到判断改为 `end - 1 + lateness <= wm`，在迟到区间内更新并立即输出。
- **处理时间版**：把 ts 换成 `currentProcessingTime()`，定时器换成处理时间定时器，没有迟到判断。
- **按本地时区划分天**：start 不用 epoch 取模，而是用 `java.time` 把时间戳转换到设备时区后取当天 00:00 的时间戳（能自然处理夏令时下 23 / 25 小时的天）。
- **提前输出**：额外注册周期性的处理时间定时器，在 onTimer 中用 `ctx.timeDomain()` 区分。

**4. 常见坑**

- 用 `ctx.timestamp()` 取事件时间时，若上游没有分配时间戳会返回 null，要判空。示例中直接从数据字段取。
- MapState 中旧窗口没清理：迟到数据被侧输出前没有写入，但如果 onTimer 因为 Watermark 停滞没触发，状态会一直累积。
- 一个 onTimer 中定时器时间与窗口起点的换算（`+1`、`-1`）写错，取不到状态。
- 滑动窗口手写时，一条数据要写多个窗口，就要考虑切片优化。

**5. 结合项目**

> 项目没有手写窗口，但思路相通：去重、Top1 用 KeyedProcessFunction + MapState / ValueState 实现，防抖用 KeyedProcessFunction + 处理时间定时器实现。「每日能量」按日取 max - min 并处理跨零点、跨时区（美国、澳洲），这类「按本地日期划分」的需求正是手写窗口比内置天窗口更合适的典型场景。

**6. 面试怎么问**

- 问：不用 window API，怎么用 ProcessFunction 实现一个滚动窗口？
  - 答：MapState<窗口起点, 累加值> + 事件时间定时器（end-1）；processElement 计算窗口起点并累加、注册定时器；onTimer 输出并删除；Watermark 已越过的判为迟到侧输出。
- 问：什么场景下要手写窗口而不是用内置窗口？
  - 答：需要按本地时区 / 夏令时划分、复杂提前触发、自定义迟到策略、滑动窗口要做切片优化等。

---

## 3.7 Flink SQL 中的窗口（简述）

> SQL 细节在第 5 章，这里只做对比。

**1. 是什么**

两套写法：
- **旧版 GROUP BY 窗口**（Group Window Aggregation）：`GROUP BY TUMBLE(ts, INTERVAL '1' MINUTE)`，配合 `TUMBLE_START / TUMBLE_END`。已不推荐。
- **窗口 TVF**（Windowing Table-Valued Functions，1.13 引入）：把窗口当作一个表函数，给每行数据加上 `window_start`、`window_end`、`window_time` 三列，然后再 `GROUP BY window_start, window_end`。

四种窗口 TVF：

| TVF | 对应 DataStream | 说明 |
|---|---|---|
| TUMBLE | 滚动 | `TUMBLE(TABLE t, DESCRIPTOR(ts), size)` |
| HOP | 滑动 | `HOP(TABLE t, DESCRIPTOR(ts), slide, size)`，注意参数顺序是先 slide 后 size |
| CUMULATE | 无直接对应（类似天窗口 + 连续触发） | `CUMULATE(TABLE t, DESCRIPTOR(ts), step, maxSize)`，比如天内每 1 分钟输出一次累计 |
| SESSION | 会话 | 1.19 起 SESSION TVF 支持较完整（具体版本范围待确认） |

**2. 原理**

CUMULATE 窗口：

```text
 CUMULATE(step = 1h, maxSize = 1d)

 00:00 ─────────────────────────────────────────── 24:00
 [00:00, 01:00)
 [00:00, 02:00)
 [00:00, 03:00)
  ...
 [00:00, 24:00)
 每个窗口起点相同，终点按 step 递增 ─► 每小时输出一次当天累计
```

窗口 TVF 的优势：
- 支持更多下游操作：窗口聚合、窗口 TopN、窗口 Join、窗口去重。
- 聚合时使用**切片（slicing）优化**：HOP 和 CUMULATE 中每条数据只写入一个切片，窗口触发时合并切片，避免滑动窗口的数据复制。
- 支持 mini-batch、local-global 两阶段聚合等优化。
- 结合 `TIMESTAMP_LTZ` 和 `table.local-time-zone`，窗口可以按会话时区对齐（夏令时处理细节待确认）。

**3. 怎么用 / 关键参数**

```sql
-- 旧版（不推荐）
SELECT device_id,
       TUMBLE_START(ts, INTERVAL '1' MINUTE) AS w_start,
       SUM(v)
FROM events
GROUP BY device_id, TUMBLE(ts, INTERVAL '1' MINUTE);

-- 窗口 TVF（推荐）
SELECT device_id, window_start, window_end, SUM(v)
FROM TABLE(
    TUMBLE(TABLE events, DESCRIPTOR(ts), INTERVAL '1' MINUTES))
GROUP BY device_id, window_start, window_end;

-- 天内每 10 分钟输出累计值
SELECT device_id, window_start, window_end, SUM(v)
FROM TABLE(
    CUMULATE(TABLE events, DESCRIPTOR(ts), INTERVAL '10' MINUTES, INTERVAL '1' DAY))
GROUP BY device_id, window_start, window_end;
```

**4. 常见坑**

- HOP 的参数顺序（slide 在前，size 在后）容易写反。
- 窗口 TVF 聚合的 GROUP BY 必须包含 `window_start` 和 `window_end`，否则不会被识别为窗口聚合，退化为普通无界聚合（状态无限增长）。
- 时间属性列必须是事件时间（声明了 WATERMARK）或处理时间（`PROCTIME()`）属性。

**5. 结合项目**

> 本项目使用 DataStream API，未涉及 SQL 窗口。

**6. 面试怎么问**

- 问：窗口 TVF 和旧版 GROUP BY 窗口有什么区别？
  - 答：TVF 先给数据加 window_start/end/time 列，可接聚合、TopN、Join、去重；内置切片优化；旧版只支持聚合，已不推荐。
- 问：要求「当天累计值每分钟输出一次」，SQL 怎么写？
  - 答：CUMULATE 窗口，step = 1 分钟，maxSize = 1 天。

---

## 3.8 本章高频面试题速查

| # | 问题 | 答题要点 |
|---|---|---|
| 1 | 三种时间语义及选择 | 事件时间准确可重现；处理时间低延迟不可重现；摄入时间已废弃 |
| 2 | Watermark 是什么 | 事件时间进度；W(t) 表示 <= t 的数据已到齐；启发式 |
| 3 | 有界乱序 Watermark 计算 | `maxTs - delay - 1`，默认每 200ms 周期性发射 |
| 4 | 多并行度 Watermark 传播 | 广播；下游取所有活跃输入的最小值；变大才下发 |
| 5 | 窗口不触发排查 | noWatermarks、空闲分区、时间戳单位、全部迟到、看 Web UI |
| 6 | withIdleness | 空闲分区不参与取最小；恢复后数据可能迟到 |
| 7 | Watermark 对齐 | 快源超过最大漂移暂停读取；FLIP-182，1.17 起 split 级 |
| 8 | 迟到数据三道防线 | 乱序延迟、allowedLateness、侧输出；再加离线修正 |
| 9 | 窗口起点如何计算 | epoch 对齐，`ts - (ts - offset) % size`；北京时间天窗口 offset = -8h |
| 10 | 滑动窗口性能 | 一条数据进 size/slide 个窗口；切片优化 |
| 11 | 会话窗口原理 | 每条数据一个 [ts, ts+gap) 窗口，重叠合并，MergingWindowSet |
| 12 | 增量 vs 全量窗口函数 | Reduce/Aggregate 存一个值；ProcessWindowFunction 存全部；可组合 |
| 13 | TriggerResult | CONTINUE/FIRE/PURGE/FIRE_AND_PURGE；FIRE 累计，FIRE_AND_PURGE 增量 |
| 14 | Evictor 影响 | 增量聚合失效，保存全量数据 |
| 15 | 定时器去重 | (key, namespace, timestamp) 唯一 |
| 16 | 定时器持久化与存储 | 随 checkpoint 保存；RocksDB 下由 timer-service.factory 决定 ROCKSDB/HEAP |
| 17 | 处理时间定时器恢复 | 过期的恢复后立即触发，可能集中爆发 |
| 18 | 防抖 / 超时实现 | KeyedProcessFunction + ValueState + 处理时间定时器，删旧注册新 |
| 19 | 手写窗口 | MapState<窗口起点, 累加值> + 事件时间定时器 end-1 |
| 20 | 窗口 TVF | TUMBLE/HOP/CUMULATE/SESSION；切片优化；替代旧 GROUP BY 窗口 |

项目相关的一句话总结（面试可直接用）：

> 项目基于 Flink 1.20 DataStream，source 全部 `noWatermarks()`，不使用事件时间和窗口算子。时间相关逻辑都用 KeyedProcessFunction + 处理时间定时器实现：ADS 层 5 秒防抖、201 设备数据分发、状态清理；去重和 Top1 的状态靠 90 天 State TTL 清理。「每日能量」需要按日 max - min 再求和，涉及美国、澳洲等有夏令时的时区和跨零点问题，所以没有用固定 offset 的天窗口，而是自己处理日期归属和零点归一化。状态后端是 RocksDB 增量 checkpoint，定时器随 checkpoint 持久化，恢复后过期的处理时间定时器会立即补触发。


---

# 第4章 状态、Checkpoint 与一致性

> 本章以 **Flink 1.20** 为准。涉及 2.0 的变化会单独注明。标「（待确认）」的地方，是参数名、默认值或版本号没有十足把握，面试前建议对照官方文档核对一次。

本章是面试最高频的一章。几乎所有 Flink 面试都会问到这几个问题：

- 状态有哪些类型？RocksDB 和 HashMap 状态后端怎么选？
- Checkpoint 是怎么做的？barrier 对齐是什么？
- 怎么保证 exactly-once？端到端 exactly-once 要满足什么条件？
- Checkpoint 和 Savepoint 有什么区别？
- Checkpoint 老是失败/超时，怎么排查？

先看一张全章知识地图，后面逐个展开。

```text
                         ┌──────────────── 状态（State）────────────────┐
                         │  Keyed State      Operator State   Broadcast  │
                         │  (按 key 隔离)    (按并行实例)     (全量复制)  │
                         │        │  Key Group 切分 / TTL 过期清理        │
                         └────────┼──────────────────────────────────────┘
                                  │ 存在哪里？
                         ┌────────▼──────── 状态后端 ─────────────────────┐
                         │  HashMapStateBackend   EmbeddedRocksDB(LSM)    │
                         └────────┼───────────────────────────────────────┘
                                  │ 怎么持久化？
     ┌────────────────────────────▼───────────── 快照 ───────────────────────────┐
     │ Checkpoint（自动、周期、可增量）           Savepoint（手动、可移植、可改拓扑）│
     │ barrier 对齐 / 非对齐 / 增量 / changelog   canonical / native / uid           │
     └────────────────────────────┼──────────────────────────────────────────────┘
                                  │ 出故障怎么办？
                         ┌────────▼──── 故障恢复 ─────────────────────────┐
                         │ 重启策略 + failover 策略 + 从 checkpoint 恢复   │
                         └────────┼───────────────────────────────────────┘
                                  │ 对外部系统也要一致
                         ┌────────▼──── 端到端一致性 ─────────────────────┐
                         │ Source 可重放 + Checkpoint + Sink 幂等/两阶段提交│
                         └────────────────────────────────────────────────┘
```

---

## 4.1 状态基础：什么是状态，为什么流计算需要状态

### 4.1.1 什么是状态

**是什么**

状态就是算子在处理数据过程中「记住的东西」。

类比：收银员数今天卖了多少瓶水。每来一单，他要拿出本子上的旧数字，加上这单，再写回去。这个本子就是状态。

- **无状态算子**：只看当前这一条数据就能出结果。例如 `map` 把字段转大写、`filter` 过滤空值。
- **有状态算子**：结果依赖之前的数据。例如累计求和、去重、窗口聚合、两条流 join、CEP 模式匹配。

**原理**

流是无界的，不能「把全部数据拿来再算」。要得到正确的累计结果，只能边来边算，把中间结果存下来。

```text
 无状态：  e1 ──▶ [ map ] ──▶ e1'      每条独立，算完就忘
 有状态：  e1 ──▶ [ sum ] ──▶ 10
           e2 ──▶ [ sum ] ──▶ 25       ← 依赖之前的 10
                    │
                 ┌──▼──┐
                 │state│ = 25          ← 中间结果必须存下来
                 └─────┘
```

流计算需要状态的三个原因：

1. **计算本身需要**：聚合、去重、join、窗口都要缓存历史。
2. **容错需要**：机器挂了，要能从某个一致的点恢复，而不是从头算。状态 + Source 位点一起快照，才能恢复。
3. **对外一致性需要**：Kafka offset、CDC 的 binlog 位点、两阶段提交里的待提交事务，本质上也是状态。

**Flink 为什么叫「有状态的流处理」**

很多早期流框架（例如 Storm）不管状态，开发者自己把中间结果写到 Redis/HBase。问题是：

- 外部存储每条都要网络 IO，慢。
- 故障恢复时，外部存储里的状态和 Source 位点不在同一个一致点，结果会错。

Flink 把状态放在算子本地（内存或本地 RocksDB），由框架统一快照（Checkpoint），统一恢复。这就是「状态由框架托管」的意义。

**常见坑**

- 以为「用了 Flink 就自动有状态」。实际上只有通过 Flink 的 State API（或框架内置算子）注册的状态才会进 checkpoint。自己在算子里 `new HashMap<>()` 放的数据，**不会**被快照，重启就丢。
- 状态只增不减，没有 TTL 或清理逻辑，最终撑爆内存或磁盘。

> **结合项目**：作者项目里，Top1 去重、注册状态保留最新一条、汇总作业的去重集合，都是典型的有状态计算，用的是 Flink 托管的 Keyed State，会进 checkpoint。而维表数据是放在算子里的本地 HashMap 中，**不进 checkpoint**，作业重启时重新加载。这是有意为之：维表可以从源头重新拉取，不需要快照。参与率作业基本无状态，checkpoint 里实际只有 Kafka offset 和 MySQL CDC 的 binlog 位点——这说明「Source 位点本身就是状态」。

**面试怎么问**

1. **什么是有状态计算？举例说明。**
   要点：结果依赖历史数据就是有状态。举去重、累计、窗口、join。强调状态 = 中间结果 + Source 位点。
2. **为什么不把状态都存到 Redis？**
   要点：每条数据都要网络 IO，吞吐低；更关键的是外部状态和 Source 位点不在同一个快照点，故障恢复后会重复或丢失。Flink 本地状态 + 统一 checkpoint 能保证一致。
3. **算子里自己定义的成员变量 HashMap 会不会被 checkpoint？**
   要点：不会。只有通过 `getRuntimeContext().getState(...)` 或 `CheckpointedFunction` 注册的托管状态才会。成员变量适合放「可以重建的缓存」，比如维表。

---

## 4.2 状态分类

```text
                           State
              ┌──────────────┴──────────────┐
           Managed（托管）                  Raw（原始）
   ┌──────────┼───────────────┐            算子自己序列化成字节
 Keyed State  Operator State  Broadcast State  （几乎不用）
 (KeyedStream (每个并行实例    (特殊的 Operator State，
   之后才能用)  一份)           每个实例一份完整副本)
   │
   ├─ ValueState<T>
   ├─ ListState<T>
   ├─ MapState<UK,UV>
   ├─ ReducingState<T>
   └─ AggregatingState<IN,OUT>
```

### 4.2.1 Managed State 与 Raw State

**是什么**

- **Managed State（托管状态）**：Flink 知道它的数据结构和序列化器。由状态后端管理存储，由框架负责快照、恢复、扩缩容时重新分配。
- **Raw State（原始状态）**：算子自己把数据序列化成字节数组写进快照。Flink 只知道是一段字节，不懂里面是什么。

类比：托管状态像把东西交给快递公司，快递公司知道包裹类型，能分拣、能拆分；原始状态像你自己封好一个黑箱子，快递公司只能整箱搬。

**原理**

| 对比项 | Managed | Raw |
|---|---|---|
| 数据结构 | Value/List/Map 等，Flink 已知 | 字节数组 |
| 序列化 | Flink 用 TypeSerializer 管理 | 用户自己做 |
| 扩缩容重分配 | 框架自动（按 Key Group 或 List 切分） | 不支持自动重分配 |
| 内存管理 | 可交给状态后端优化（RocksDB 托管内存） | 无 |
| 状态演进 | 支持（序列化器快照 + 兼容性检查） | 不支持 |
| 使用场景 | 几乎所有业务 | 自定义底层算子（实现 `StreamOperator`）时 |

**怎么用**

业务代码只用 Managed State。Raw State 只能在自定义 `AbstractStreamOperator` 的 `snapshotState(StateSnapshotContext)` 里通过 `getRawKeyedOperatorStateOutput()` / `getRawOperatorStateOutput()` 写出，面试知道有这个东西即可。

**常见坑**

- 用 Raw State 后改并行度，状态无法自动拆分。官方推荐一律使用 Managed State。

> 本项目未涉及（项目只用 Managed State）。

**面试怎么问**

1. **Managed State 和 Raw State 区别？**
   要点：谁负责序列化；能否自动重分配；能否被状态后端优化。业务一律用 Managed。

### 4.2.2 Keyed State 的五种类型

**是什么**

Keyed State 只能在 `keyBy` 之后的 `KeyedStream` 上使用。每个 key 有自己独立的一份状态，互不干扰。

类比：银行给每个客户一个独立的保险柜。处理张三的数据时，只能打开张三的柜子。

**原理**

Flink 在处理每条数据前，会根据数据的 key 设置「当前 key」（`setCurrentKey`）。之后你调用 `state.value()`，实际访问的是 `<当前 key, 当前 namespace>` 对应的那一份。

```text
  keyBy(userId)
      │
      ▼
  ┌─────────────────── 一个 KeyedProcessFunction 子任务 ───────────────────┐
  │  processElement(e)  → 框架先 setCurrentKey(e.userId)                    │
  │                                                                          │
  │   状态后端里的逻辑结构（以 ValueState 为例）：                           │
  │   ┌───────────┬───────────┬──────────┬──────────┐                       │
  │   │ KeyGroup  │   Key     │Namespace │  Value   │                       │
  │   ├───────────┼───────────┼──────────┼──────────┤                       │
  │   │    17     │  u_001    │ VoidNS   │   35     │ ← state.value() 拿到它 │
  │   │    17     │  u_009    │ VoidNS   │   12     │                       │
  │   │    42     │  u_123    │ VoidNS   │   80     │                       │
  │   └───────────┴───────────┴──────────┴──────────┘                       │
  └──────────────────────────────────────────────────────────────────────────┘
  Namespace：普通状态是 VoidNamespace；窗口里的状态 namespace 是窗口本身。
```

五种类型对比：

| 类型 | 存什么 | 主要方法 | 典型场景 |
|---|---|---|---|
| `ValueState<T>` | 单个值 | `value()` / `update()` / `clear()` | 保留最新一条、计数、上次时间戳、标志位 |
| `ListState<T>` | 一个列表 | `add()` / `addAll()` / `get()` / `update()` | 缓存一批事件、等待关联的数据 |
| `MapState<UK,UV>` | 一个 Map | `get()` / `put()` / `contains()` / `remove()` / `entries()` / `keys()` / `isEmpty()` | 去重集合、按子维度聚合、大集合按条目读写 |
| `ReducingState<T>` | 聚合后的单个值，输入输出同类型 | `add()` / `get()` | 增量求和、求最大值 |
| `AggregatingState<IN,OUT>` | 聚合后的值，输入输出可不同 | `add()` / `get()` | 求平均值（累加器存 sum+count） |

> 早期还有 `FoldingState`，已在 1.x 中删除，不用记。

**怎么用**

```java
public class LatestRecordFunction
        extends KeyedProcessFunction<String, Event, Event> {

    private transient ValueState<Event> latest;
    private transient MapState<String, Boolean> seen;

    @Override
    public void open(OpenContext ctx) {   // 1.19+ 推荐 open(OpenContext)，旧版是 open(Configuration)
        latest = getRuntimeContext().getState(
                new ValueStateDescriptor<>("latest", Event.class));
        seen = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("seen", Types.STRING, Types.BOOLEAN));
    }

    @Override
    public void processElement(Event e, Context ctx, Collector<Event> out) throws Exception {
        Event old = latest.value();
        if (old == null || e.getTs() >= old.getTs()) {
            latest.update(e);            // 保留最新一条
            out.collect(e);
        }
        if (!seen.contains(e.getSn())) { // 去重集合
            seen.put(e.getSn(), true);
        }
    }
}
```

AggregatingState 求平均：

```java
AggregatingStateDescriptor<Long, Tuple2<Long, Long>, Double> desc =
    new AggregatingStateDescriptor<>("avg",
        new AggregateFunction<Long, Tuple2<Long, Long>, Double>() {
            public Tuple2<Long, Long> createAccumulator() { return Tuple2.of(0L, 0L); }
            public Tuple2<Long, Long> add(Long v, Tuple2<Long, Long> acc) {
                return Tuple2.of(acc.f0 + v, acc.f1 + 1);
            }
            public Double getResult(Tuple2<Long, Long> acc) {
                return acc.f1 == 0 ? 0.0 : (double) acc.f0 / acc.f1;
            }
            public Tuple2<Long, Long> merge(Tuple2<Long, Long> a, Tuple2<Long, Long> b) {
                return Tuple2.of(a.f0 + b.f0, a.f1 + b.f1);
            }
        },
        Types.TUPLE(Types.LONG, Types.LONG));
```

**常见坑**

- **在 `open()` 之外取状态**：状态句柄要在 `open()` 中获取。构造函数里拿不到 RuntimeContext。
- **修改对象不调 update**：`latest.value().setX(1)` 后不调用 `update()`。在 HashMap 后端里看起来生效了（因为改的是同一个堆对象引用），换成 RocksDB 就丢了（RocksDB 每次 `value()` 都是反序列化出来的新对象）。**写法要和状态后端无关：改完一律 `update()`。**
- **在非 keyed 流上用 Keyed State**：会报 `Keyed state can only be used on a 'keyed stream'`。
- **在 `onTimer` 里访问状态**：可以访问，此时当前 key 是定时器所属的 key。
- **状态描述符名字重复**：同一个算子内，同名不同类型的描述符会冲突。
- **ListState.get() 在 RocksDB 下要反序列化整个列表**：列表很长时非常慢。

### 4.2.3 性能差异：RocksDB 下 MapState 与 ValueState<Map>

这是高频追问。

**原理**

RocksDB 是 KV 存储，Flink 把状态序列化成字节存进去。

```text
 ① ValueState<Map<String,Boolean>>：整个 Map 是「一个 value」
    RocksDB 中：
      key = [keyGroup][userKey=u_001][namespace]
      value = 序列化后的整个 Map {sn1:true, sn2:true, ..., sn10000:true}

    每次 contains(sn) / put(sn)：
      value() → 反序列化 1 万条 → 改一条 → update() → 再序列化 1 万条写回
      时间复杂度 O(N)，N 越大越慢，还产生大量写放大

 ② MapState<String,Boolean>：每个 Map 条目是 RocksDB 里「一行」
    RocksDB 中：
      key = [keyGroup][userKey=u_001][namespace][mapKey=sn1]  value = true
      key = [keyGroup][userKey=u_001][namespace][mapKey=sn2]  value = true
      ...

    contains(sn) → 一次点查（get）
    put(sn)      → 一次写（put），不需要读旧值
    时间复杂度 O(1)（相对 Map 大小）
    entries()/keys() → 按前缀做范围扫描（iterator），按序列化后字节顺序返回
```

对比结论：

| 对比项 | `ValueState<Map>` | `MapState` |
|---|---|---|
| 读一条 | 反序列化整个 Map | 点查一个条目 |
| 写一条 | 读整个 + 写整个 | 只写一个条目 |
| TTL 粒度 | 整个 Map 一起过期 | 每个条目独立过期 |
| 大小限制 | 单个 value 过大（几十 MB）会很慢，甚至超出 JNI 限制 | 条目可以很多 |
| 遍历 | 一次拿全 | 迭代器，惰性读取 |
| HashMap 后端下 | 差别不大（都是对象引用） | 差别不大 |

其他类型在 RocksDB 下的特点：

- **ListState**：Flink 给 RocksDB 配了 merge operator（StringAppendOperator）。`add()` 不需要先读，直接 merge 追加，写很快。但 `get()` 要把整个列表反序列化出来。
- **ValueState**：每次读写都是完整序列化/反序列化，value 越小越好。
- **ReducingState / AggregatingState**：`add()` 内部是「读 → 聚合 → 写」，每条数据一次读一次写。

HashMap 后端下，状态就是堆里的 Java 对象，读写不走序列化，速度快一个数量级，但受 JVM 堆大小限制，GC 压力大。

**常见坑**

- 在 RocksDB 下用 `ValueState<List<X>>` 或 `ValueState<Map<K,V>>` 存大集合，是最常见的性能坑。
- `MapState` 遍历时，迭代顺序是序列化后的字节序，**不是插入顺序**，也不是 Java 对象的自然顺序。
- `MapState.isEmpty()` 在 RocksDB 下也要做一次 seek，不是免费的。
- MapState 的 user key 序列化后必须是确定性的（同一对象每次序列化结果相同），否则查不到。

> **结合项目**：作者项目里，Top1 去重和汇总作业（按 user_id、battery_sn 做去重集合）用的都是 `MapState`，而注册状态作业「保留最新一条」用的是 `ValueState`。这和上面的最佳实践一致：集合类用 MapState，按条目读写；单值用 ValueState。在 RocksDB 增量 checkpoint 下，MapState 每次只改动少量条目，新增的 SST 也更小。

**面试怎么问**

1. **Keyed State 有哪几种？分别什么场景？**
   要点：五种，逐个说存什么和场景。补一句 Reducing/Aggregating 是「增量聚合」，状态里只存聚合结果，不存明细。
2. **RocksDB 下为什么推荐 MapState 而不是 ValueState<Map>？**
   要点：RocksDB 按 KV 存，ValueState<Map> 整个 Map 是一个 value，每次读写都要全量序列化，O(N)；MapState 每个条目一行，O(1) 点查。还要提 TTL 粒度不同。
3. **为什么改了状态对象一定要调用 update？**
   要点：HashMap 后端存的是对象引用，改了能生效是巧合；RocksDB 后端每次读都是反序列化的新对象，不 update 就不会写回。

### 4.2.4 Operator State 与 CheckpointedFunction

**是什么**

Operator State（也叫 non-keyed state）绑定到**算子的并行实例**，而不是 key。一个并行实例一份。

典型场景：Source 记录自己读到哪个分区的哪个 offset；Sink 缓冲还没写出去的数据。

类比：Keyed State 是每个客户一个保险柜；Operator State 是每个柜台（并行实例）一个抽屉。

**原理**

Operator State 只支持 List 形式（还有 Broadcast 形式的 Map，见下一小节）。之所以是 List，是为了扩缩容时能「拆分」和「合并」。

两种重分配方式：

```text
  原并行度 2，扩到 3

  ① Even-split（getListState）：所有实例的列表拼起来，再平均切给新实例
     旧 T0: [a, b, c]       合并 → [a, b, c, d, e]     新 T0: [a, b]
     旧 T1: [d, e]                                     新 T1: [c, d]
                                                       新 T2: [e]

  ② Union（getUnionListState）：所有实例的列表拼起来，每个新实例都拿全量
     旧 T0: [a, b, c]       合并 → [a, b, c, d, e]     新 T0: [a, b, c, d, e]
     旧 T1: [d, e]                                     新 T1: [a, b, c, d, e]
                                                       新 T2: [a, b, c, d, e]
     → 每个实例自己决定保留哪些（例如按分区号取模）
```

`CheckpointedFunction` 接口：

- `initializeState(FunctionInitializationContext ctx)`：初始化和恢复时调用。通过 `ctx.getOperatorStateStore()` 拿到状态，`ctx.isRestored()` 判断是否从快照恢复。也可以在这里通过 `ctx.getKeyedStateStore()` 获取 keyed state。
- `snapshotState(FunctionSnapshotContext ctx)`：每次 checkpoint 时调用，把内存里的数据刷到状态里。

**怎么用**

一个带缓冲的 Sink：

```java
public class BufferingSink implements SinkFunction<Row>, CheckpointedFunction {

    private final int threshold;
    private transient ListState<Row> checkpointedState;
    private final List<Row> buffer = new ArrayList<>();

    public BufferingSink(int threshold) { this.threshold = threshold; }

    @Override
    public void invoke(Row value, Context ctx) {
        buffer.add(value);
        if (buffer.size() >= threshold) {
            flushToExternal(buffer);   // 写外部系统
            buffer.clear();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
        checkpointedState.update(buffer);      // 把未刷出的数据放进状态
    }

    @Override
    public void initializeState(FunctionInitializationContext ctx) throws Exception {
        ListStateDescriptor<Row> desc = new ListStateDescriptor<>("buffer", Row.class);
        checkpointedState = ctx.getOperatorStateStore().getListState(desc);  // even-split
        // checkpointedState = ctx.getOperatorStateStore().getUnionListState(desc); // union
        if (ctx.isRestored()) {
            for (Row r : checkpointedState.get()) buffer.add(r);
        }
    }
}
```

> 注：`SinkFunction` / `SourceFunction` 在 1.x 后期已标记为废弃，2.0 移除，新代码应使用 Sink V2 和 FLIP-27 Source。这里只是演示 Operator State 的用法。

**常见坑**

- **Union 状态过大**：恢复时每个实例都要读全量，并行度 × 状态大小，容易让 JM 和 TM 内存吃紧，恢复变慢。老版 `FlinkKafkaConsumer` 用的就是 union list state，分区多、并行度高时 `_metadata` 会很大。
- **Operator State 全部放在 JVM 堆上**：即使使用 RocksDB 后端，Operator State 也在堆内存里，快照时直接写到 checkpoint 文件。所以不适合存大数据量。
- **旧接口 `ListCheckpointed`**：已废弃，不要再用。
- **snapshotState 里做重活**：这一步在 checkpoint 的同步阶段执行，会阻塞数据处理，拖慢 checkpoint。

> **结合项目**：作者项目里的 Kafka Source 和 MySQL CDC Source 的位点，属于 Source 算子内部的 Operator State（FLIP-27 Source 由 SourceReader 以 split 的形式快照）。参与率作业的 checkpoint 里基本只有这两类位点。业务层没有自己实现 `CheckpointedFunction`。

**面试怎么问**

1. **Operator State 和 Keyed State 的区别？**
   要点：作用域（并行实例 vs key）；数据结构（List/Broadcast vs 五种）；重分配方式（List 切分 vs Key Group）；Operator State 一律在堆上。
2. **even-split 和 union 重分布的区别？各用于什么场景？**
   要点：画上面的图。even-split 平均切；union 全量广播给每个实例，由实例自己挑。union 适合「每个实例需要知道全局信息才能决定自己负责哪部分」，代价是恢复时数据放大。

### 4.2.5 Broadcast State

**是什么**

Broadcast State 是一种特殊的 Operator State，形式是 Map。它配合广播流使用：一条低速的「规则流 / 配置流」被广播到下游**所有**并行实例，每个实例都保存一份完全相同的副本。

类比：公司发通知，每个部门都收到一份一模一样的通知存档。

**原理**

```text
   规则流（低速） ──broadcast()──┐
                                 ▼
   ┌──────────── 每个并行实例都有一份完整 BroadcastState ─────────────┐
   │  T0: {rule1, rule2}    T1: {rule1, rule2}    T2: {rule1, rule2}     │
   └────▲───────────────────────▲────────────────────▲───────────────────┘
        │                       │                    │
   主数据流 keyBy 后按 key 分到各实例，读取广播状态做匹配
```

规则：

- `processBroadcastElement()`：可以**读写**广播状态。
- `processElement()`：只能**只读**访问广播状态（`ReadOnlyBroadcastState`）。
- 原因：广播元素会到达每个实例，如果每个实例都用同样的确定性逻辑更新，副本就一致；主流数据只到某一个实例，如果允许它改广播状态，副本就不一致了。
- 快照：每个实例都会把自己那份写进 checkpoint（避免恢复时所有实例读同一个文件形成热点）。
- 恢复：并行度不变时各读各的；扩容时，新实例读取旧实例的某份副本（轮询分配）。
- 存储：广播状态**始终在堆内存里**，不会放进 RocksDB。

**怎么用**

```java
MapStateDescriptor<String, Rule> ruleDesc =
    new MapStateDescriptor<>("rules", Types.STRING, Types.POJO(Rule.class));

BroadcastStream<Rule> ruleBroadcast = ruleStream.broadcast(ruleDesc);

events.keyBy(Event::getDeviceId)
    .connect(ruleBroadcast)
    .process(new KeyedBroadcastProcessFunction<String, Event, Rule, Alert>() {
        @Override
        public void processBroadcastElement(Rule r, Context ctx, Collector<Alert> out) throws Exception {
            ctx.getBroadcastState(ruleDesc).put(r.getId(), r);       // 可写
        }
        @Override
        public void processElement(Event e, ReadOnlyContext ctx, Collector<Alert> out) throws Exception {
            for (Map.Entry<String, Rule> en : ctx.getBroadcastState(ruleDesc).immutableEntries()) {
                if (en.getValue().match(e)) out.collect(new Alert(e, en.getKey()));
            }
        }
    });
```

**常见坑**

- **广播状态更新逻辑必须是确定性的**。用了随机数、本地时间、外部查询结果来决定写什么，副本会不一致。
- **不要广播大数据量**：每个实例一份全量，内存放大 N 倍，checkpoint 也放大 N 倍。
- **两条流没有顺序保证**：主流数据可能先于规则到达。需要自己处理「规则还没到」的情况，比如先把数据缓存到 keyed state 里。
- `KeyedBroadcastProcessFunction` 的 `processBroadcastElement` 中可以通过 `ctx.applyToKeyedState()` 对所有 key 的 keyed state 做批量操作。

> **结合项目**：作者项目里**声明了**广播状态描述符，但维表数据实际放在算子本地的 HashMap 中，没有写进 BroadcastState，所以**不会进 checkpoint**，重启时重新加载维表。这种做法的好处是 checkpoint 不受维表大小影响；代价是重启后要等维表加载完才能正确关联。面试可以把它当作一个设计取舍来讲：「维表可以从源头重建，就不必进状态」。

**面试怎么问**

1. **Broadcast State 的原理？为什么 processElement 里只能只读？**
   要点：每个实例一份副本；只有广播侧的更新对所有实例一致，主流侧更新会导致副本分叉。
2. **动态规则 / 维表关联怎么做？**
   要点：小维表、变化慢 → 广播状态；大维表 → 异步 IO 查外部 + 缓存；能重建的维表也可以放本地缓存不进状态。说清楚各自的一致性和内存代价。

---

## 4.3 Key Group：原理、maxParallelism 与扩缩容

**是什么**

Key Group 是 Keyed State 重新分配的**最小单位**。Flink 不是把每个 key 单独分配给子任务，而是先把所有 key 哈希到固定数量的「桶」里，这些桶叫 Key Group。桶的数量 = **最大并行度（maxParallelism）**。

类比：图书馆有 128 个书架（Key Group），每本书（key）按编号固定放在某个书架上。管理员（子任务）人数可以变，但书架不变。管理员变多时，只是重新分配「谁管哪几个书架」，不需要把每本书重新编号。

**原理**

两步映射：

```text
  第 1 步：key → keyGroup（固定，只和 maxParallelism 有关）
     keyGroup = murmurHash( key.hashCode() ) % maxParallelism

  第 2 步：keyGroup → 子任务下标（和当前 parallelism 有关）
     operatorIndex = keyGroup * parallelism / maxParallelism

  每个子任务负责一段「连续」的 Key Group 区间（KeyGroupRange）
```

扩缩容示意（maxParallelism = 8，并行度 2 → 3）：

```text
 Key Group:     0   1   2   3   4   5   6   7

 并行度 2:     |---- T0 -----|---- T1 -----|
               [0 , 3]         [4 , 7]

 并行度 3:     |-- T0 --|-- T1 --|--- T2 ---|
               [0 , 2]   [3 , 5]   [6 , 7]

 恢复时：
   新 T0 读旧 T0 的 KG 0~2
   新 T1 读旧 T0 的 KG 3 + 旧 T1 的 KG 4~5
   新 T2 读旧 T1 的 KG 6~7
```

关键点：

- checkpoint 里 keyed state 是**按 Key Group 组织**的（每个 Key Group 有自己的偏移量索引）。恢复时，新子任务只需按 Key Group 区间去读对应的那段数据，是顺序读，不需要按 key 逐个重算哈希。
- 因为每个子任务的区间是连续的，所以 RocksDB 里 key 的前缀就是 keyGroup，读写一段区间很高效。
- 并行度最大只能扩到 maxParallelism，因为再多就有子任务分不到 Key Group。

**maxParallelism 默认值**

- 不手动设置时，Flink 按算子并行度自动计算：约为 `parallelism × 1.5` 向上取到 2 的幂，下限 128，上限 32768。
- 例：并行度 4 → 128；并行度 200 → 512。

**怎么用**

```java
env.setMaxParallelism(720);                 // 作业级
stream.keyBy(...).process(...).setMaxParallelism(720);   // 算子级
```

配置文件：`pipeline.max-parallelism: 720`。

选值建议：

- 作业上线前就定好，并且**以后不要改**。
- 取一个约数多的数，例如 720、1440、2048，扩缩容时每个子任务分到的 Key Group 数更均匀。
- 不宜过大：每个 Key Group 有元数据开销，checkpoint 和恢复时会有很多小段。

**常见坑**

- **修改 maxParallelism = 状态不兼容**。key 到 Key Group 的映射变了，旧状态读不回来。恢复时直接报错。
- **默认值依赖并行度**：如果第一次上线没显式设置，后来并行度从 4 改到 200，自动算出的 maxParallelism 可能变化（这种情况下 Flink 会尽量沿用快照里记录的值，但不要依赖它，显式设置最稳妥）。
- **Key Group 数据倾斜**：Key Group 数量少而并行度接近它时，有的子任务分到 2 个组，有的分到 1 个，负载不均。比如 maxParallelism=128、parallelism=100，有 28 个子任务负责 2 个组，其余 72 个负责 1 个组。
- **RocksDB 扩缩容恢复慢**：新子任务的区间跨越多个旧实例时，要下载多份 RocksDB 数据，再删除不属于自己的 Key Group 范围，恢复时间明显变长。

> **结合项目**：作者项目的 keyed 状态（MapState 去重、ValueState 最新记录）都依赖 Key Group 机制。项目材料里没有显式设置 maxParallelism 的信息，这里不做推断。面试时可以作为「上线前应确认的事项」提一句：核心作业应和 uid 一样，显式固定 maxParallelism。

**面试怎么问**

1. **Flink 扩缩容时 keyed state 怎么重新分配？**
   要点：key → Key Group 固定；Key Group → 子任务按区间分配；恢复时按区间读取。画图。
2. **maxParallelism 有什么用？能改吗？**
   要点：等于 Key Group 数，是并行度上限，也是状态重分配的粒度；改了状态不兼容；建议上线就显式设置。
3. **为什么不直接用 hash(key) % parallelism？**
   要点：那样并行度一变，几乎所有 key 都要换位置，状态需要逐 key 重新分发；Key Group 是「一致性哈希式」的中间层，扩缩容只需要整块搬迁。

---

## 4.4 State TTL（状态过期）

**是什么**

State TTL 给 keyed state 设置存活时间。超过时间的状态被视为过期，读不到，并在之后被清理掉。

类比：超市货架上的牛奶贴了保质期。过期的不能卖（读不到），店员会在某个时机下架（清理）。

**原理**

开启 TTL 后，Flink 会把用户的值包装成 `TtlValue`：`<用户值, 最后访问时间戳>`。每条多出 8 字节时间戳。

```text
   无 TTL：   key → value
   有 TTL：   key → ( value , lastAccessTimestamp )
                                   │
         读取时：now - lastAccessTimestamp >= ttl ? 过期 : 有效
```

TTL 的粒度：

- `ValueState`：整个值一个时间戳。
- `ListState`：**每个元素**一个时间戳。
- `MapState`：**每个 Map 条目**一个时间戳。
- `ReducingState` / `AggregatingState`：整个聚合值一个时间戳。

**关键配置**

| 配置 | 可选值 | 含义 |
|---|---|---|
| `UpdateType` | `OnCreateAndWrite`（默认） | 创建和写入时刷新时间戳 |
| | `OnReadAndWrite` | 读取也刷新时间戳（「最近访问」语义） |
| | `Disabled` | 不刷新（相当于 TTL 不生效） |
| `StateVisibility` | `NeverReturnExpired`（默认） | 过期了就当它不存在，即使还没被物理删除 |
| | `ReturnExpiredIfNotCleanedUp` | 只要还没被物理删除，就照样返回 |
| `TtlTimeCharacteristic` | `ProcessingTime` | 目前**只支持处理时间** |

**清理策略**

默认行为：

1. **读时清理**：读到过期数据时，顺手删除。如果一个 key 再也不被访问，它就永远不会被这种方式清理。
2. **后台清理**：从 Flink 1.10 起（待确认具体版本），如果状态后端支持，后台清理**默认开启**：HashMap 后端默认是增量清理，RocksDB 后端默认是 compaction filter 清理。可以用 `disableCleanupInBackground()` 关掉。

可显式配置的三种策略：

```text
 ① cleanupFullSnapshot()      全量快照清理
    做「全量」checkpoint/savepoint 时，过滤掉过期数据，不写进快照
    ✗ 不会清理本地正在运行的状态，只是让快照变小
    ✗ 对 RocksDB 增量 checkpoint 无效

 ② cleanupIncrementally(cleanupSize, runCleanupForEveryRecord)   增量清理（仅 HashMap 后端）
    后端维护一个遍历所有状态条目的全局迭代器
    每次访问状态（可选：每处理一条记录）时，往前检查 cleanupSize 个条目，删除过期的
    默认值：cleanupSize=5，runCleanupForEveryRecord=false
    ✗ 作业没数据进来时就不会清理

 ③ cleanupInRocksdbCompactFilter(queryTimeAfterNumEntries)   RocksDB compaction 过滤（仅 RocksDB）
    RocksDB 做 compaction 合并 SST 时，Flink 的 C++ FlinkCompactionFilter 检查时间戳，过期就丢弃
    每处理 queryTimeAfterNumEntries 条，才通过 JNI 回调取一次当前时间（默认 1000）
    ✗ 只在 compaction 时发生，冷数据所在的底层 SST 可能很久不 compaction
```

**怎么用**

```java
StateTtlConfig ttlConfig = StateTtlConfig
        .newBuilder(Duration.ofDays(90))   // 1.19+ 可用 Duration；更早用 Time.days(90)（待确认）
        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
        .cleanupFullSnapshot()                     // 全量快照时过滤
        .cleanupInRocksdbCompactFilter(1000)       // RocksDB compaction 时过滤
        .build();

MapStateDescriptor<String, Long> desc =
        new MapStateDescriptor<>("top1-dedup", Types.STRING, Types.LONG);
desc.enableTimeToLive(ttlConfig);
```

**常见坑**

1. **TTL 只支持处理时间**。如果你用事件时间做业务判断（比如「90 天内的数据去重」），但状态按处理时间过期，两者会不一致。比如回补三个月前的历史数据时，状态是刚写入的，不会过期；而作业停了 10 天再启动，这 10 天也算进 TTL 里。
2. **TTL 按条目计算，不是按 key**。MapState 中每个条目各有各的时间戳。一个用户的部分条目过期了，另一部分还在。用 `ValueState<Map>` 则整个 Map 一起过期，语义完全不同。
3. **`OnCreateAndWrite` 下读取不续期**。只读不写的热点数据也会过期。需要「最近访问」语义时改成 `OnReadAndWrite`，但每次读都要写时间戳，RocksDB 下多一次写，性能下降。
4. **开启/关闭 TTL 的兼容性**：在 1.x 中，原来没开 TTL 的状态改成开 TTL（或反过来）后从快照恢复，会因序列化器不兼容而失败（`StateMigrationException`）。2.0 是否放开此限制（待确认）。修改 TTL 时长本身是兼容的。
5. **savepoint 恢复不暂停 TTL**：时间戳是绝对时间。作业停 30 天再起，TTL 30 天的状态恢复后立刻全部过期。
6. **只配了过期、没有清理**：过期数据不可见，但还占磁盘/内存。如果依赖默认后台清理，RocksDB 的 compaction filter 只在 compaction 时生效，冷数据可能长期留在底层 SST。
7. **TTL 对 Operator State、Broadcast State 无效**，只作用于 keyed state。
8. **窗口状态不需要 TTL**：窗口状态由窗口触发和清理机制负责。Flink SQL 有单独的 `table.exec.state.ttl`，不在本章展开。

> **结合项目**：作者项目里，Top1 去重用的 MapState 配了 **TTL 90 天**，只配置了 `OnCreateAndWrite` 和 `NeverReturnExpired`，**没有显式配置清理策略**。按 Flink 的默认行为，后台清理是开启的，RocksDB 后端下会走 compaction filter 清理，因此过期数据并非永远不删，但删除时机取决于 compaction，不可控。另外两点要注意：一是 TTL 按处理时间算，如果回放历史数据，去重窗口和业务时间并不对齐；二是 MapState 按条目过期，同一个 key 下的去重条目会陆续过期，而不是整个 key 一起过期。可改进点：显式写上 `cleanupInRocksdbCompactFilter(...)`，让行为不依赖默认值，也便于代码评审。

**面试怎么问**

1. **State TTL 怎么配？有哪些清理策略？**
   要点：UpdateType、StateVisibility、只支持处理时间；三种清理：全量快照、增量（HashMap）、compaction filter（RocksDB）；还有读时清理和默认后台清理。
2. **设置了 TTL 为什么状态还是一直涨？**
   要点：过期 ≠ 删除。读时清理依赖访问；全量快照清理对增量 checkpoint 无效、也不清本地；compaction filter 依赖 compaction 发生；另外可能新 key 增长本身就很快。
3. **TTL 用的是事件时间还是处理时间？有什么问题？**
   要点：只有处理时间。回补历史数据、作业长时间停机都会让 TTL 和业务时间脱节。需要事件时间语义时，用 timer + 手动 clear 实现。

---

## 4.5 状态后端（State Backend）

状态后端决定两件事中的第一件：

```text
  ① 运行时状态放在哪？怎么读写？        → State Backend（状态后端）
       HashMapStateBackend：JVM 堆
       EmbeddedRocksDBStateBackend：TM 本地磁盘上的 RocksDB

  ② checkpoint 时快照写到哪？           → Checkpoint Storage（检查点存储）
       JobManagerCheckpointStorage：JM 内存
       FileSystemCheckpointStorage：HDFS / S3 / OSS 等文件系统
```

Flink 1.13 起把这两件事拆开了。拆开之前，两者混在一个类里，名字很容易误导。

### 4.5.1 新旧 API 对应关系

**是什么**

旧 API 的三种状态后端，名字描述的其实是「快照存哪」，而不是「状态存哪」，很容易误解。比如 `FsStateBackend` 的运行时状态其实在内存，不在文件系统。

**对应表**

| 旧 API（1.13 前） | 运行时状态 | 快照位置 | 新 API 等价组合 |
|---|---|---|---|
| `MemoryStateBackend` | JVM 堆 | JM 内存 | `HashMapStateBackend` + `JobManagerCheckpointStorage` |
| `FsStateBackend` | JVM 堆 | 文件系统 | `HashMapStateBackend` + `FileSystemCheckpointStorage` |
| `RocksDBStateBackend` | 本地 RocksDB | 文件系统 | `EmbeddedRocksDBStateBackend` + `FileSystemCheckpointStorage` |

- 旧类在 1.x 中已标记为废弃，**2.0 中已移除**。
- 1.20 配置项：`state.backend.type: hashmap | rocksdb`（1.17 前的键名是 `state.backend`）。2.0 还新增了 `forst`。

**怎么用**

```java
// 代码方式
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setStateBackend(new EmbeddedRocksDBStateBackend(true));   // true = 开启增量 checkpoint
env.getCheckpointConfig().setCheckpointStorage("s3://bucket/flink-checkpoints/my-job");
```

```yaml
# 配置文件方式（1.20 推荐用 config.yaml）
state.backend.type: rocksdb
state.backend.incremental: true
state.checkpoints.dir: s3://bucket/flink-checkpoints/my-job
# 1.20 中部分 checkpoint 配置项新增了 execution.checkpointing.* 前缀的新键名，
# 例如 execution.checkpointing.dir、execution.checkpointing.incremental，
# 旧键名仍兼容，2.0 中旧键名被移除（待确认具体映射）
```

> 实践建议：状态后端和 checkpoint 路径放在配置里，而不是硬编码在代码中。这样换后端、换路径不需要重新打包。

### 4.5.2 HashMapStateBackend

**是什么**

状态以 Java 对象的形式放在 TaskManager 的 JVM 堆里，底层是 `CopyOnWriteStateMap`（类似一个支持快照的 HashMap）。

**原理**

```text
   TaskManager JVM Heap
   ┌──────────────────────────────────────────────┐
   │  StateTable（每个 Key Group 一个 StateMap）   │
   │  ┌───────── KG 0 ─────────┐ ┌── KG 1 ──┐      │
   │  │ key→ Java 对象引用      │ │  ...     │      │
   │  └────────────────────────┘ └──────────┘      │
   └──────────────────────────────────────────────┘
          │ checkpoint
          ▼
   同步阶段：对 StateMap 做 Copy-On-Write 快照（只是标记版本，很快）
   异步阶段：后台线程把快照版本序列化，写到 checkpoint 存储
          → 期间如果有写入，写到新版本的条目上，不影响正在快照的旧版本
```

特点：

- 读写就是访问对象，**不序列化**，最快。
- 状态大小受堆内存限制；状态大时 GC 压力大，Full GC 可能长时间停顿。
- **不支持增量 checkpoint**（1.20 中 HashMap 后端只能做全量快照；changelog 可以给它提供增量效果，见 4.7.2）。

### 4.5.3 EmbeddedRocksDBStateBackend

**是什么**

每个 TaskManager 的每个有状态算子子任务，都内嵌一个 RocksDB 实例，数据存在 TM 本地磁盘（`state.backend.rocksdb.localdir`，默认在 TM 的临时目录下）。

**原理**

```text
   一个 Slot 里的有状态算子子任务
   ┌─────────────────────────────────────────────────────┐
   │ Java 算子 ──(序列化 key/value)── JNI ──▶ RocksDB(C++) │
   │                                       │              │
   │                     ┌─────────────────┴─────────┐    │
   │                     │ 每个状态描述符 = 一个      │    │
   │                     │ Column Family             │    │
   │                     └───────────────────────────┘    │
   │              native 内存（MemTable、Block Cache）     │
   │              本地磁盘（SST 文件）                     │
   └─────────────────────────────────────────────────────┘
```

特点：

- 状态大小只受本地磁盘限制，可以支撑 TB 级状态。
- 每次读写都要**序列化 + JNI 调用**，比 HashMap 慢（经验上慢一个数量级左右，与数据和访问模式有关）。
- **支持增量 checkpoint**。
- 内存在 JVM 堆外（native），默认由 Flink 的托管内存（managed memory）限制。
- 单个 key 或 value 序列化后最大 2^31 字节（JNI 限制）。

### 4.5.4 两种后端对比与选型

| 对比项 | HashMapStateBackend | EmbeddedRocksDBStateBackend |
|---|---|---|
| 状态位置 | JVM 堆 | 本地磁盘 + native 内存 |
| 读写开销 | 低，对象访问 | 高，序列化 + JNI |
| 状态上限 | 堆大小（通常几 GB） | 磁盘大小（可 TB 级） |
| GC 影响 | 大 | 小（数据不在堆上） |
| 增量 checkpoint | 不支持 | 支持 |
| 快照方式 | COW 快照 + 全量序列化 | RocksDB native checkpoint（硬链接 SST）+ 上传 |
| 修改对象不 update | 可能「碰巧」生效 | 一定丢失 |
| 定时器存储 | 堆 | 默认在 RocksDB（可配成堆） |
| 适用 | 状态小、要求低延迟 | 状态大、窗口长、key 多 |

**常见坑**

- **状态后端切换的兼容性**：1.13 之后，canonical 格式的 savepoint 可以在 HashMap 和 RocksDB 之间互相恢复；checkpoint 和 native 格式的 savepoint 不行。
- **RocksDB 不是越多越好**：一个 TM 上 slot 多、每个 slot 有多个有状态算子时，RocksDB 实例很多，每个实例都有固定开销。
- **本地磁盘性能很关键**：RocksDB 用云盘、机械盘时，读放大会让吞吐明显下降。

> **结合项目**：作者项目用的是 **EmbeddedRocksDBStateBackend + 增量 checkpoint**，checkpoint 存储在 **S3**，即新 API 下的「RocksDB 状态后端 + FileSystemCheckpointStorage」，对应旧 API 的 `RocksDBStateBackend`。选 RocksDB 的合理性在于：Top1 去重 TTL 长达 90 天，去重集合按 user_id、battery_sn 积累，状态会持续变大，HashMap 后端难以承受。

**面试怎么问**

1. **HashMapStateBackend 和 RocksDB 怎么选？**
   要点：按状态大小、延迟要求、是否需要增量 checkpoint 来选。大状态、长窗口、长 TTL 选 RocksDB。
2. **MemoryStateBackend / FsStateBackend / RocksDBStateBackend 分别对应新 API 什么？**
   要点：背对应表。强调旧名字描述的是快照位置，FsStateBackend 运行时状态其实在堆。
3. **HashMap 后端怎么做到异步快照不阻塞处理？**
   要点：CopyOnWriteStateMap，同步阶段只记录快照版本，异步阶段序列化旧版本，新写入复制出新条目。

### 4.5.5 Checkpoint 存储

**是什么**

checkpoint 存储决定快照数据最终写到哪里。

| 类型 | 写到哪 | 适用 |
|---|---|---|
| `JobManagerCheckpointStorage` | JM 堆内存 | 本地调试、极小状态。默认单个状态上限 5 MB（待确认），JM 挂了快照就没了 |
| `FileSystemCheckpointStorage` | 分布式文件系统（HDFS、S3、OSS 等） | 所有生产环境 |

**原理**

- 使用 FileSystemCheckpointStorage 时，TM 把状态文件直接上传到文件系统，然后把文件句柄（路径 + 大小等元数据）发给 JM。JM 汇总所有句柄，写出 `_metadata` 文件。
- 很小的状态（小于 `state.storage.fs.memory-threshold`，默认 20KB）不单独写文件，直接内联进 `_metadata`，避免产生海量小文件。
- 配置了 `state.checkpoints.dir` 却没有显式指定存储类型时，Flink 默认使用 FileSystemCheckpointStorage；两者都不配时用 JobManagerCheckpointStorage。

**常见坑**

- **S3 需要插件**：要把 `flink-s3-fs-hadoop` 或 `flink-s3-fs-presto` 放进 `plugins/` 目录。官方建议 checkpoint 用 presto 实现（待确认），StreamingFileSink/FileSink 只能用 hadoop 实现。
- **S3 是对象存储**：rename、list 操作慢且有限流。小文件多、并发高时，checkpoint 上传和清理都会变慢。可以考虑 `state.storage.fs.write-buffer-size`、熵注入（`s3.entropy.key`）来分散前缀热点。
- **路径要带作业名**：多个作业共用一个根目录时，Flink 会再按 jobId 分子目录，但人工排查时，有作业名一层更好找。

> **结合项目**：作者项目把 checkpoint 写在 S3，路径形如 `s3://.../flink-checkpoints/<作业名>/<jobId>/chk-N/_metadata`，按作业名分了一层目录，便于自动恢复脚本按作业定位。

### 4.5.6 RocksDB 原理：LSM、MemTable、SST、Compaction、Block Cache

**是什么**

RocksDB 是 Facebook 基于 LevelDB 开发的嵌入式 KV 存储引擎，底层数据结构是 **LSM-Tree（Log-Structured Merge Tree）**。

LSM 的核心思想：**把随机写变成顺序写**。写入先进内存，攒够了一次性顺序刷盘；磁盘上的文件不可修改，靠后台合并（compaction）来清理旧版本。

类比：记账。白天来一笔记一笔，先记在便签纸上（MemTable）；便签写满就整页归档（SST 文件）；周末把所有归档页整理合并，删掉作废的记录（compaction）。

**原理**

```text
 写路径：
   put(k,v)
     │
     ├─(1)─▶ WAL（Flink 关闭了 WAL，因为由 checkpoint 保证容错）
     │
     └─(2)─▶ ┌────────────────────┐
             │ Active MemTable     │ 内存，跳表，有序
             └─────────┬──────────┘
                       │ 写满（write_buffer_size）
                       ▼
             ┌────────────────────┐
             │ Immutable MemTable  │ 只读，等待刷盘（max_write_buffer_number 控制个数）
             └─────────┬──────────┘
                       │ flush
                       ▼
   磁盘  L0:  [SST][SST][SST]          ← 文件之间 key 范围可能重叠
         L1:  [SST][SST][SST][SST]     ← 每层内部 key 有序、不重叠
         L2:  [SST]...........[SST]    ← 每层容量约是上一层的 10 倍
         ...
                 ▲  后台 compaction：把上层文件和下层重叠的文件合并，
                    丢掉被覆盖的旧版本和删除标记，生成新 SST，删除旧 SST

 读路径：
   get(k)
     → Active MemTable → Immutable MemTable
     → Block Cache（缓存解压后的数据块、索引块、布隆过滤器）
     → L0 所有文件（逐个查，可用布隆过滤器跳过）
     → L1 → L2 ...（每层二分定位一个文件）
```

三种放大：

| 放大 | 含义 | 来源 |
|---|---|---|
| 写放大 | 一份数据实际被写磁盘多次 | compaction 反复重写 |
| 读放大 | 一次读要查多个地方 | 多层、L0 文件多 |
| 空间放大 | 磁盘占用大于有效数据 | 旧版本、删除标记未合并 |

Flink 里的关键映射：

- 每个状态描述符对应一个 **Column Family**，共享 WAL（已关闭）和 Block Cache，各自有 MemTable。
- 状态的 key = `[keyGroup 前缀][key][namespace]`（MapState 再加 `[userKey]`），所以同一个 Key Group 的数据在 SST 中是连续的。
- **checkpoint 时**：同步阶段让 RocksDB flush MemTable，并做一次 native checkpoint（对现有 SST 文件**创建硬链接**到本地快照目录，几乎不耗时）；异步阶段把这些 SST 上传到 DFS。因为 SST 不可修改，所以可以安全地异步上传，也天然支持增量。
- **TTL compaction filter** 就是挂在 compaction 这一步上的。

### 4.5.7 RocksDB 的内存模型与 managed memory

**原理**

RocksDB 的内存在 JVM 堆外，主要有三块：

```text
   ┌──────────────── RocksDB native 内存 ────────────────┐
   │  MemTable（写缓冲）  × 每个 Column Family × 个数       │
   │  Block Cache（读缓存：数据块、索引、布隆过滤器）       │
   │  其他：迭代器 pin 住的块、compaction 临时内存、元数据 │
   └──────────────────────────────────────────────────────┘
```

默认情况下（`state.backend.rocksdb.memory.managed: true`），Flink 会：

- 让同一个 slot 内所有 RocksDB 实例**共享**一个 Block Cache 和一个 WriteBufferManager。
- 总量 = 该 slot 分到的托管内存（managed memory）。托管内存总量由 `taskmanager.memory.managed.fraction`（默认 0.4，占 Flink 总内存的比例）或 `taskmanager.memory.managed.size` 决定。
- 其中写缓冲占比 `state.backend.rocksdb.memory.write-buffer-ratio`（默认 0.5），索引和过滤器的高优先级缓存占比 `state.backend.rocksdb.memory.high-prio-pool-ratio`（默认 0.1）。
- 也可用 `state.backend.rocksdb.memory.fixed-per-slot` 给每个 slot 固定一个值。

**为什么还会被 YARN 杀**

托管内存只是一个「软上限」，原因有：

- RocksDB 的 Block Cache 是「严格上限」配置为 false 的 LRU Cache，可能短暂超出。
- 迭代器 pin 住的块、compaction、索引和过滤器（未放入缓存时）等不完全受控。
- glibc 的内存分配器（malloc arena）碎片也会让 RSS 偏大。

常见缓解手段：

- 增大 `taskmanager.memory.jvm-overhead.fraction` / `.max`，给 native 内存留余量。
- 开启 `state.backend.rocksdb.memory.partitioned-index-filters`，让索引和过滤器分区缓存。
- 降低每个 TM 的 slot 数（减少 RocksDB 实例数）。
- 有的团队会换用 jemalloc 减少碎片（需要镜像/环境支持）。
- 打开 RocksDB native 指标观察：`state.backend.rocksdb.metrics.block-cache-usage`、`.cur-size-all-mem-tables`、`.estimate-table-readers-mem` 等。

### 4.5.8 RocksDB 常见调优参数

| 参数 | 作用 | 说明 |
|---|---|---|
| `state.backend.rocksdb.predefined-options` | 预设参数组 | `DEFAULT`、`SPINNING_DISK_OPTIMIZED`、`SPINNING_DISK_OPTIMIZED_HIGH_MEM`、`FLASH_SSD_OPTIMIZED` |
| `state.backend.rocksdb.localdir` | 本地数据目录 | 放在 SSD 上；可以配多个目录分摊 IO |
| `state.backend.rocksdb.memory.managed` | 是否用托管内存 | 默认 true，一般保持 |
| `taskmanager.memory.managed.fraction` | 托管内存比例 | 默认 0.4；RocksDB 作业可适当调大 |
| `state.backend.rocksdb.memory.write-buffer-ratio` | 写缓冲占比 | 写多读少可调大 |
| `state.backend.rocksdb.writebuffer.size` | 单个 MemTable 大小 | 托管内存开启时由 Flink 计算，手动配会被覆盖或受限（待确认） |
| `state.backend.rocksdb.writebuffer.count` | MemTable 个数上限 | 同上 |
| `state.backend.rocksdb.block.cache-size` | Block Cache 大小 | 同上 |
| `state.backend.rocksdb.block.blocksize` | 数据块大小 | 默认 4KB，点查多可保持小块 |
| `state.backend.rocksdb.thread.num` | 后台 flush/compaction 线程数 | 默认值较小（新版本为 2，待确认），磁盘好时可调大 |
| `state.backend.rocksdb.compaction.style` | compaction 风格 | `LEVEL`（默认）、`UNIVERSAL`、`FIFO` |
| `state.backend.rocksdb.use-bloom-filter` | 布隆过滤器 | 点查多时开启，减少读放大 |
| `state.backend.rocksdb.timer-service.factory` | 定时器存储位置 | `ROCKSDB`（默认）或 `HEAP`；定时器少时用 HEAP 更快 |
| `state.backend.incremental` | 增量 checkpoint | 大状态必开 |
| `state.backend.rocksdb.checkpoint.transfer.thread.num` | 上传/下载 SST 的线程数 | 默认 4（待确认）；状态大、恢复慢时调大 |

**调优思路（按问题定位）**

```text
  症状                              → 首先看
  ─────────────────────────────────────────────────────────────
  吞吐低、反压在有状态算子          → 读放大：block cache 命中率、L0 文件数、布隆过滤器
  写多、磁盘 IO 打满                → compaction 线程数、写缓冲大小
  checkpoint 异步阶段慢             → SST 上传量（增量大小）、传输线程数、S3 带宽
  恢复慢                            → 下载量、transfer 线程数、local recovery
  容器被杀（YARN -104 / 137）       → native 内存：托管内存、jvm-overhead、slot 数
```

**常见坑**

- **反复 update 大 value**：RocksDB 不是原地更新，每次写都生成新版本，写放大严重。
- **定时器放在 RocksDB**：定时器极多时性能好；定时器少但频繁注册删除时，HEAP 更快。注意 HEAP 定时器不支持异步快照（同步阶段写出），定时器多时会拖慢 checkpoint 同步阶段（待确认）。
- **磁盘满**：TTL 不清理 + compaction 跟不上，会让本地磁盘写满，任务失败。

> **结合项目**：作者的监控诊断脚本把重启原因归类，其中一类是「容器内存超限被 YARN 杀（-104），排查 RocksDB native 内存」。这正对应上面讲的：RocksDB 内存在堆外，托管内存只是软上限，超出 YARN 容器限制就会被杀。排查方向是 native 内存占用、jvm-overhead 预留、单 TM 的 slot 数。

**面试怎么问**

1. **讲一下 RocksDB 的原理（LSM 读写路径）。**
   要点：写 MemTable → Immutable → flush 成 L0 SST → compaction 到下层；读 MemTable → Block Cache → 各层 SST；三种放大。Flink 关闭 WAL，因为由 checkpoint 容错。
2. **RocksDB 状态后端为什么天然适合增量 checkpoint？**
   要点：SST 文件不可修改，checkpoint 时硬链接一下就固定了快照内容；两次 checkpoint 之间只有新生成的 SST 需要上传。
3. **RocksDB 作业被 YARN 杀了，怎么排查？**
   要点：看退出码（-104 物理内存超限）；RocksDB 内存在堆外，托管内存是软上限；开 native 指标看 block cache 和 memtable；调大 jvm-overhead 或托管内存、减少 slot、开分区索引过滤器。

### 4.5.9 ForSt 与 Flink 2.0 存算分离（简要）

**是什么**

ForSt（For Streaming）是 Flink 社区基于 RocksDB 分叉出的状态存储。目标是把状态的**主存储放到远端 DFS（如 S3）**，本地磁盘只做缓存，即「存算分离」（Disaggregated State Management）。

**为什么需要**

传统 RocksDB 后端的问题：

- 状态必须全部在本地磁盘。云上本地盘贵、容量有限。
- 扩缩容和恢复要先把状态完整下载到本地，状态越大越慢。
- checkpoint 时要上传 SST，和业务 IO 争抢带宽，存在尖峰。

**原理（简要）**

```text
   传统：  算子 ─▶ 本地 RocksDB（主存储） ──checkpoint 上传──▶ S3（备份）
   ForSt： 算子 ─▶ ForSt ─▶ S3/DFS（主存储）
                    └─ 本地磁盘只做缓存
           checkpoint 时数据已经在 DFS 上，基本只需要记录文件引用
           恢复/扩缩容时不必先完整下载状态
```

- 远端读的延迟高，所以 2.0 同时引入了**异步状态访问 API**（State API V2，FLIP-424/425 等），让算子在等待状态读取时可以继续处理别的数据。
- SQL 算子率先适配异步状态；DataStream 也可以使用新的异步状态接口。

**版本说明**

- ForSt 状态后端在 **Flink 2.0** 中作为存算分离的核心能力发布（实验性质，待确认成熟度）。
- 1.20 中是否已有实验版 ForSt 模块（待确认）。面试中以「2.0 新特性」来讲最稳妥。
- 配置：`state.backend.type: forst`（2.0，待确认其余参数）。

> 本项目未涉及（项目基于 Flink 1.20 + RocksDB）。

**面试怎么问**

1. **了解 Flink 2.0 的存算分离吗？**
   要点：ForSt 把主存储放到 DFS，本地只做缓存；配合异步状态 API 隐藏远程访问延迟；好处是 checkpoint 轻、扩缩容和恢复快、不受本地盘限制。

---

## 4.6 Checkpoint 原理

### 4.6.1 Chandy-Lamport 分布式快照思想

**是什么**

Checkpoint 就是在**不停止整个作业**的前提下，给所有算子的状态拍一张「全局一致」的快照。

难点：分布式系统没有全局时钟，各个算子处理进度不同。如果每个算子各自在本地时间 12:00 拍一张，拼起来的不是一个一致的状态——可能某条数据在上游已经算进去了，在下游还没算进去。

类比：统计一家银行所有网点的总现金。各网点之间一直有运钞车在路上。如果每个网点各自在同一时刻清点，路上的钱可能被漏算或者重复算。Chandy-Lamport 的办法是：发一个「清点信号」沿着运钞路线传播，每个网点收到信号就清点自己，并把信号之后才到的钱不计入本次。

**原理**

Chandy-Lamport 算法（1985）的要点：

1. 发起者记录自己的状态，然后向所有出边发送一个特殊消息 **marker**。
2. 一个进程第一次收到 marker 时：记录自己的状态，再向所有出边发送 marker。
3. 对于每条入边：从「自己记录状态」到「这条边上收到 marker」之间到达的消息，记录为**通道状态**（在途数据）。
4. 所有进程都收到所有入边的 marker 后，快照完成。快照 = 所有进程状态 + 所有通道状态。

Flink 的实现叫 **ABS（Asynchronous Barrier Snapshotting，异步屏障快照）**，是 Chandy-Lamport 在 DAG 流处理上的变体：

```text
  Chandy-Lamport                       Flink ABS（对齐模式）
  ─────────────────────────────────    ──────────────────────────────────────
  marker                               barrier（带 checkpointId）
  需要记录通道中的在途消息             通过「对齐」让在途消息为空，不必记录通道状态
  任意拓扑（可以有环）                 DAG（有环的迭代流另有处理）
  ─                                    非对齐模式（unaligned）会记录在途数据，
                                       思想上更接近原始 Chandy-Lamport
```

结论：**对齐 checkpoint 用「阻塞等待」换「不用存在途数据」；非对齐 checkpoint 用「存在途数据」换「不阻塞」。**

### 4.6.2 barrier 的注入、传播与对齐

**原理：完整流程**

```text
  ① JM 的 CheckpointCoordinator 定时触发，向所有 Source 子任务发送 triggerCheckpoint(n)

  ② Source 收到后：
       记录当前读取位置（Kafka offset / binlog 位点）→ 快照自己的状态
       向下游所有输出通道广播 barrier(n)
       barrier(n) 像一条普通数据一样随数据流流动，不会超车（对齐模式下）

  ③ 中间算子：收到所有输入通道的 barrier(n) 后（对齐），快照自己的状态，向下游广播 barrier(n)

  ④ 每个子任务快照完成后，异步上传状态，向 JM 发送 ack（携带状态句柄）

  ⑤ JM 收到所有子任务（包括 Sink）的 ack → 写 _metadata → checkpoint n 完成
       → 向所有子任务发送 notifyCheckpointComplete(n)
       （两阶段提交的 Sink 在这一步提交事务）
```

```text
   时间 ─────────────────────────────────────────────────────────────▶

   Source ──[e9][e8][B5][e7][e6][B4][e5]──▶ Map ──▶ ... ──▶ Sink
                     │
                     barrier 把流切成两段：
                     B5 之前的数据属于 checkpoint 5 及更早，
                     B5 之后的数据属于 checkpoint 6
```

barrier 的本质：**在数据流中画一条线，线前面的数据的影响全部进入快照，线后面的数据的影响全部不进入快照。**

**多输入时的对齐（Exactly-Once 模式）**

一个算子有两个输入通道，比如 `union` 或 `keyBy` 之后来自多个上游子任务：

```text
 第 1 步：通道 1 的 barrier 先到

   通道1:  ... a5 a4 [B] ═══▶ ┐
                              ├──▶ [ 算子 ]  状态 S
   通道2:  ... b6 b5 b4 [B] b3 ═══▶ ┘

 第 2 步：通道 1 收到 B，「阻塞」通道 1；通道 2 继续处理 b3

   通道1:  ... a5 a4  ║阻塞║  （a4、a5 留在输入缓冲区，不处理）
   通道2:  ... b6 b5 b4 [B] ──▶ 处理 b3 ──▶ S 更新

 第 3 步：通道 2 的 B 也到了 → 对齐完成

   两个通道 barrier 之前的数据都已处理完，之后的数据都还没处理
   此时状态 S 恰好对应「barrier 这条线」

 第 4 步：快照状态 S（同步阶段），向下游广播 B，解除阻塞，继续处理 a4、a5、b4...

 ─────────────────────────────────────────────────────────
  对齐时间（alignment duration）= 第一个 barrier 到达 ~ 最后一个 barrier 到达
  反压严重时，慢通道的 barrier 迟迟不到，快通道一直被阻塞 → 对齐时间变长
```

**At-Least-Once 模式为什么会重复**

```text
  At-Least-Once：通道 1 收到 B 后「不阻塞」，继续处理 a4、a5

   通道1:  ... a5 a4 [B] ──▶ 继续处理 a4、a5（状态里已包含 a4、a5 的影响）
   通道2:  ... b4 [B] b3 ──▶ 处理 b3，然后 B 到 → 拍快照

   快照中的状态 S 已包含 a4、a5 的结果
   但 Source 记录的位点在 a4 之前（a4、a5 在 barrier 之后）

   故障恢复：状态恢复到 S（含 a4、a5），Source 从 a4 重放
            → a4、a5 被再处理一次 → 重复计算，但不会丢失
```

所以：

- **不对齐 = 状态里可能混进了「barrier 之后」的数据**，恢复后这些数据又被重放一次，就是 at-least-once。
- **单输入通道的算子**，没有对齐问题，两种模式效果一样。
- At-least-once 的好处：没有对齐阻塞，延迟更低，反压时 checkpoint 也更容易完成。

**怎么用**

```java
env.enableCheckpointing(180_000L, CheckpointingMode.EXACTLY_ONCE);
// env.enableCheckpointing(180_000L, CheckpointingMode.AT_LEAST_ONCE);
// 注：1.20 中 CheckpointingMode 迁移到 org.apache.flink.core.execution 包，
//     旧的 org.apache.flink.streaming.api.CheckpointingMode 被标记废弃（待确认）
```

**常见坑**

- 以为 AT_LEAST_ONCE「更省资源所以一定更好」。对于没有多输入通道的作业（全是 forward 连接），两者效果相同；对于有 keyBy 的作业，at-least-once 会让有状态算子的结果出现重复计算。
- 以为 EXACTLY_ONCE 模式下 Sink 输出也是 exactly-once。checkpoint mode 只管**Flink 内部状态**，外部输出还要看 Sink（见 4.12）。

> **结合项目**：作者项目中，VPP 相关作业用 **EXACTLY_ONCE**，201 设备数据、日志、FleetView、ChatBI 作业用 **AT_LEAST_ONCE**。这是一个合理的按业务分级的取舍：VPP 涉及聚合、去重等有状态计算，内部状态的准确性更重要；设备数据、日志类作业以搬运和明细写入为主，下游 StarRocks 主键模型能用 upsert 吸收重复，at-least-once 换来更低的对齐开销。

**面试怎么问**

1. **讲一下 Flink checkpoint 的原理。**
   要点：Chandy-Lamport 变体 ABS；JM 触发 → Source 注入 barrier → 对齐 → 快照 → ack → JM 写 metadata → notifyComplete。画图。
2. **barrier 对齐是什么？为什么需要？**
   要点：多输入时等所有通道 barrier 到齐，期间阻塞先到的通道；目的是让状态恰好对应 barrier 那条线，不混入后面的数据。
3. **at-least-once 模式为什么会重复？**
   要点：不阻塞先到 barrier 的通道，barrier 之后的数据也进了状态，但位点在它之前，恢复后重放导致重复。

### 4.6.3 异步快照：同步阶段与异步阶段

**是什么**

子任务做快照时，不能长时间暂停数据处理。Flink 把快照分成两个阶段：

- **同步阶段**：在任务主线程中执行，会**阻塞数据处理**，必须尽量短。
- **异步阶段**：在后台线程执行，与数据处理并行。

**原理**

```text
  任务主线程（mailbox 线程）收到对齐好的 barrier(n)：
  ┌──────────────────────────────── 同步阶段 ─────────────────────────────────┐
  │ 1. prepareSnapshotPreBarrier()   例如 Sink 先 flush 缓冲                   │
  │ 2. 向下游广播 barrier(n)          （先发 barrier，让下游尽早开始对齐）       │
  │ 3. 调用用户 snapshotState()       CheckpointedFunction 把内存数据写入状态   │
  │ 4. 状态后端做「快照准备」：                                                │
  │      HashMap：CopyOnWriteStateMap 标记快照版本                             │
  │      RocksDB：flush MemTable + 创建 native checkpoint（硬链接 SST）        │
  │      Operator State：直接拷贝/序列化（通常很小）                            │
  └────────────────────────────────────────────────────────────────────────────┘
                          │ 交给后台线程
                          ▼
  ┌──────────────────────────────── 异步阶段 ─────────────────────────────────┐
  │ 5. HashMap：序列化快照版本，写入 DFS                                       │
  │    RocksDB：把（新增的）SST 上传到 DFS                                     │
  │ 6. 得到状态句柄，向 JM 发送 acknowledgeCheckpoint(n, handles)              │
  └────────────────────────────────────────────────────────────────────────────┘
  主线程在第 4 步之后立刻继续处理数据
```

Web UI 中对应的指标：

| 指标 | 含义 | 偏大说明 |
|---|---|---|
| Trigger → Start Delay | 从触发到子任务收到第一个 barrier | 反压，barrier 在路上排队 |
| Alignment Duration | 对齐耗时 | 多输入通道进度差异大，反压或倾斜 |
| Sync Duration | 同步阶段 | flush 大、snapshotState 太重、HEAP 定时器多 |
| Async Duration | 异步阶段 | 状态大、上传慢、DFS 慢 |
| Checkpointed Data Size | 本次持久化的数据量（增量时只算新增） | 状态变化量大 |
| End to End Duration | 从触发到 ack 的总时长 | 以上之和 |

**常见坑**

- 同步阶段做了重活（例如在 `snapshotState` 里同步写外部系统），会让整个作业卡住。
- 以为「异步快照就不会影响性能」。异步上传会占用网络和磁盘带宽，状态很大时依然会影响吞吐。

### 4.6.4 Unaligned Checkpoint（非对齐检查点）

**是什么**

非对齐 checkpoint（1.11 引入）让 barrier **越过**缓冲区中的在途数据，直接到达算子输出端，不再等待对齐。代价是要把这些被越过的在途数据一起存进快照。

**原理**

```text
 对齐 checkpoint：barrier 在队列里排队，前面有大量数据（反压）就一直等

   输入缓冲  [d9][d8][d7][d6][B][d5][d4]  ──▶ 算子 ──▶ 输出缓冲 [o3][o2][o1]
                              ↑ 要等 d4、d5 处理完 B 才到算子

 非对齐 checkpoint：barrier 一进入输入缓冲区就「插队」

   ① 第一个 barrier 到达输入缓冲区，算子立即响应
   ② barrier 直接放到输出缓冲区的最前面，发往下游（越过 o1~o3）
   ③ 快照内容 = 算子状态
                + 输入缓冲区中 barrier 之前的数据（d4、d5…）
                + 输出缓冲区中被越过的数据（o1~o3）
                + 其他输入通道中，直到该通道 barrier 到达之前的数据
   ④ 恢复时：先把这些在途数据重新灌回缓冲区，再继续处理
```

**代价**

- checkpoint 体积变大（包含在途数据，和网络缓冲区大小成正比）。
- 恢复时要先回放在途数据，恢复变慢。
- 写到 DFS 的数据量和小文件增多，对 S3 等存储压力大。
- 只在 **EXACTLY_ONCE** 模式下有意义，且要求 `maxConcurrentCheckpoints = 1`。
- **Savepoint 总是对齐的**，不受这个配置影响。

**对齐超时（aligned checkpoint timeout）**

折中方案：先按对齐方式做，对齐时间超过阈值后再自动切换成非对齐。

```java
CheckpointConfig cc = env.getCheckpointConfig();
cc.enableUnalignedCheckpoints();                          // execution.checkpointing.unaligned.enabled
cc.setAlignedCheckpointTimeout(Duration.ofSeconds(30));   // execution.checkpointing.aligned-checkpoint-timeout，默认 0 = 一开始就非对齐
```

**适用场景**

- 反压严重、对齐时间长、checkpoint 经常超时。
- 状态本身不大（在途数据相对状态是主要部分时，代价反而明显）。
- 更根本的手段是**解决反压**；另一种互补方案是**缓冲区自动调节（buffer debloating）**，减少在途数据量，让 barrier 更快到达（调优细节见调优章节）。

**常见坑**

- 非对齐 checkpoint 不能解决「状态太大、上传慢」导致的超时，它只解决「barrier 走得慢」。
- 某些连接方式在早期版本中不支持非对齐（例如部分 broadcast/pointwise 场景），1.20 的具体限制（待确认）。

> **结合项目**：作者项目使用的是默认的对齐 checkpoint（EXACTLY_ONCE 或 AT_LEAST_ONCE），材料中没有开启非对齐 checkpoint 的信息。监控脚本关注 checkpoint 端到端耗时 p95 是否超过间隔，这正是判断「是否需要考虑非对齐或排查反压」的入口指标。

**面试怎么问**

1. **非对齐 checkpoint 的原理？什么时候用？**
   要点：barrier 越过在途数据，在途数据入快照；解决反压下对齐慢；代价是快照大、恢复慢；只支持 exactly-once；可配对齐超时折中。
2. **反压时 checkpoint 为什么会超时？怎么办？**
   要点：barrier 在缓冲区排队，到不了算子，对齐也慢。办法：先解决反压根因（倾斜、慢 Sink、资源）；临时用非对齐或 buffer debloating。

---

## 4.7 增量 Checkpoint 与 Changelog

### 4.7.1 RocksDB 增量 Checkpoint

**是什么**

全量 checkpoint 每次都把所有状态写一遍。增量 checkpoint 只上传**上一次 checkpoint 之后新产生的数据**，其余部分引用之前已上传的文件。

类比：每天备份手机相册。全量是每天把所有照片打包一次；增量是只备份今天新拍的照片，旧照片引用之前的备份。

**原理**

RocksDB 的 SST 文件不可修改。checkpoint 时 RocksDB native checkpoint 会给当前所有 SST 创建硬链接，Flink 对比上一次 checkpoint 已上传的文件列表，只上传新的 SST。

```text
  chk-1：本地 SST = {01, 02, 03}           上传 01, 02, 03
  chk-2：本地 SST = {01, 02, 03, 04, 05}   只上传 04, 05；引用 01~03
  chk-3：compaction 把 01,02,04 合并成 06
         本地 SST = {03, 05, 06}           只上传 06；引用 03, 05

  JM 端 SharedStateRegistry 做引用计数：
     01：chk-1 ✓  chk-2 ✓  chk-3 ✗
     当保留的 checkpoint（num-retained）都不再引用 01 时，删除 01
```

目录结构：

```text
  <checkpoint-dir>/<jobId>/
    ├── shared/       增量 checkpoint 共享的 SST 文件，多个 chk-N 共同引用，由 JM 按引用计数清理
    ├── taskowned/    由 TaskManager 拥有、JM 永远不会删除的状态文件（待确认具体用途，
    │                 如部分 changelog / 非对齐相关的文件）
    ├── chk-41/
    │     ├── _metadata          元数据：所有状态句柄、共享文件引用、算子 ID 等
    │     └── <exclusive 文件>   本次独有的数据（如 RocksDB 的 MANIFEST/元数据、Operator State）
    ├── chk-42/
    └── chk-43/
```

**关键点**

- 开启：`state.backend.incremental: true`，或 `new EmbeddedRocksDBStateBackend(true)`。
- **只对 RocksDB 有效**（HashMap 后端需借助 changelog 实现类似效果）。
- 「增量」大小取决于**写入量 + compaction 产生的新文件**。compaction 可能让某一次 checkpoint 突然变大。
- **恢复时需要下载全部引用的 SST**，不比全量恢复快。增量只是让 checkpoint 更快、更省带宽。
- 不能单独删除某个 `chk-N` 目录来清理空间：后面的 checkpoint 可能还引用 `shared/` 中的文件。
- 某个 `chk-N` 不是自包含的：它依赖 `shared/` 目录。**拷贝 checkpoint 到别处时必须连同 shared/ 一起拷贝。**

**Restore Mode（恢复模式，1.15+）**

从增量 checkpoint 恢复时，新作业是否「接管」旧文件，有三种模式：

| 模式 | 行为 | 说明 |
|---|---|---|
| `NO_CLAIM`（默认） | 不接管旧文件；新作业的第一次 checkpoint 强制做**全量** | 安全，旧 checkpoint 可以被多个作业重复使用；代价是第一次 checkpoint 较大 |
| `CLAIM` | 新作业接管旧快照，旧文件可能在不需要时被新作业删除 | 恢复后不能再用这份旧快照启动别的作业 |
| `LEGACY` | 1.15 之前的行为，不明确所有权 | 已废弃，2.0 移除 |

```bash
flink run -s s3://.../chk-42 -restoreMode claim ...   # CLI 参数名（待确认，也有 -rm 简写）
# 配置项：execution.savepoint-restore-mode，1.20 中可能更名为 execution.state-recovery.claim-mode（待确认）
```

> **结合项目**：作者项目使用 **RocksDB 增量 checkpoint**，S3 上的目录结构正是 `<作业名>/<jobId>/chk-N/_metadata`，加上 `shared/`、`taskowned/` 两个目录，`num-retained=3` 表示最多保留最近 3 个 chk-N。自动恢复脚本用 `flink run -s` 指向某个 chk-N 恢复，此时会生成**新的 jobId**。按 Flink 默认的 NO_CLAIM 语义推断：新作业不会删除旧 jobId 目录下的文件，并且恢复后的第一次 checkpoint 是全量的，所以旧 jobId 的目录需要另行清理，恢复后第一次 checkpoint 耗时也可能偏长（在超时 180s、可容忍失败 0 的配置下尤其要关注）。

**面试怎么问**

1. **增量 checkpoint 的原理？**
   要点：RocksDB SST 不可变；每次只传新 SST；shared 目录 + JM 引用计数清理；只有 RocksDB 支持。
2. **增量 checkpoint 能加快恢复吗？**
   要点：不能，恢复仍需下载所有引用的文件；它加快的是 checkpoint 本身。加快恢复靠 local recovery。
3. **能不能手动删掉旧的 chk-N 目录省空间？**
   要点：可以删 chk-N 本身的独有文件，但不能删 shared/ 中仍被引用的 SST；交给 Flink 的 num-retained 机制清理最安全。

### 4.7.2 Changelog State Backend（通用增量 Checkpoint）

**是什么**

Changelog State Backend（FLIP-158，1.15 起可用于生产，待确认）是一种**通用的基于日志的增量 checkpoint**。它包在任意状态后端外面（HashMap 或 RocksDB），把每一次状态修改**持续地**写成变更日志（changelog）上传到 DFS。

目标：让 checkpoint **又快又稳定**，不受 RocksDB compaction 带来的尖峰影响。

**原理**

```text
                       ┌─────────────── Changelog State Backend ──────────────┐
  state.update(x) ───▶ │ ① 写底层状态后端（HashMap / RocksDB）                 │
                       │ ② 同时把变更追加到 changelog（DSTL）                  │
                       └──────────────┬───────────────────────┬───────────────┘
                                      │ 持续上传（不等 checkpoint）│ 周期性物化
                                      ▼                        ▼
                               DFS: changelog 片段      DFS: 底层后端的快照（materialization）

  checkpoint 时：只需把「最近还没上传的少量变更」刷出去 → 很快
  checkpoint 内容 = 最近一次物化的快照 + 之后的 changelog

  恢复时：加载物化快照 → 重放之后的 changelog
```

- DSTL：Durable Short-term Log，持久化短期日志。
- 物化（materialization）：周期性地对底层状态后端做一次正常快照，然后截断之前的 changelog，防止日志无限增长。

**怎么用**

```yaml
state.changelog.enabled: true                    # 1.20 中键名可能为 state.changelog.enabled 或 state.backend.changelog.enabled（待确认）
state.changelog.storage: filesystem
dstl.dfs.base-path: s3://bucket/changelog
state.changelog.periodic-materialize.interval: 10min   # 物化间隔（待确认键名与默认值）
```

**优缺点**

| 优点 | 缺点 |
|---|---|
| checkpoint 时长短且稳定，可以把间隔调到秒级 | 额外的 DFS 存储（物化快照 + changelog 两份） |
| 端到端延迟低（两阶段提交 Sink 的可见延迟跟着降低） | 额外的网络上传开销 |
| 让 HashMap 后端也有增量效果 | 恢复时要重放 changelog，可能变慢 |
| 不受 compaction 尖峰影响 | 开关切换有兼容性限制（早期版本中开启/关闭需要从 savepoint 恢复，待确认） |

> 本项目未涉及（项目用 RocksDB 原生增量 checkpoint，未开启 changelog）。

**面试怎么问**

1. **changelog state backend 解决什么问题？**
   要点：RocksDB 增量 checkpoint 受 compaction 影响，大小和耗时不稳定；changelog 持续上传变更，checkpoint 时只刷尾部，时间短且稳定；代价是存储和恢复重放。

---

## 4.8 Checkpoint 配置、目录结构与失败排查

### 4.8.1 关键配置

| 配置（代码方法） | 配置项 | 默认 | 含义 |
|---|---|---|---|
| `enableCheckpointing(interval)` | `execution.checkpointing.interval` | 不开启 | 触发间隔 |
| `setCheckpointingMode` | `execution.checkpointing.mode` | EXACTLY_ONCE | 对齐语义 |
| `setCheckpointTimeout` | `execution.checkpointing.timeout` | 10 min | 超过即判定失败 |
| `setMinPauseBetweenCheckpoints` | `execution.checkpointing.min-pause` | 0 | 上一次结束到下一次开始的最小间隔 |
| `setMaxConcurrentCheckpoints` | `execution.checkpointing.max-concurrent-checkpoints` | 1 | 同时进行的 checkpoint 数 |
| `setTolerableCheckpointFailureNumber` | `execution.checkpointing.tolerable-failed-checkpoints` | 0 | 连续失败多少次后让作业失败 |
| `setExternalizedCheckpointCleanup` / `setExternalizedCheckpointRetention`（1.20 新名，待确认） | `execution.checkpointing.externalized-checkpoint-retention` | `NO_EXTERNALIZED_CHECKPOINTS`（待确认） | 作业取消后是否保留 checkpoint |
| — | `state.checkpoints.num-retained`（1.20 新键 `execution.checkpointing.num-retained`，待确认） | 1 | 保留最近几个完成的 checkpoint |
| `enableUnalignedCheckpoints` | `execution.checkpointing.unaligned.enabled` | false | 非对齐 |
| `setAlignedCheckpointTimeout` | `execution.checkpointing.aligned-checkpoint-timeout` | 0 | 对齐超时后转非对齐 |
| — | `execution.checkpointing.checkpoints-after-tasks-finish.enabled` | true（1.15+） | 部分任务结束后仍可 checkpoint（FLIP-147） |

各参数要点：

- **interval**：间隔越短，故障后重放的数据越少，两阶段提交 Sink 的可见延迟越低；但 checkpoint 开销越大。
- **timeout**：应大于正常 checkpoint 端到端耗时的 p99，并留余量。
- **minPause**：保证两次 checkpoint 之间作业有时间「干活」。当 checkpoint 耗时接近 interval 时，没有 minPause 会导致 checkpoint 一个接一个，作业大部分时间都在做 checkpoint。设置 minPause 后，实际间隔 = max(interval, 上次耗时 + minPause)，并且 maxConcurrent 实际被限制为 1。
- **maxConcurrent**：大于 1 时可以在上一个没完成时开始下一个；通常保持 1。
- **tolerableCheckpointFailureNumber**：只统计部分失败原因（例如超时、checkpoint 过程中的 IO 异常、task 侧快照失败等）；有些情况（例如触发时任务还没全部 RUNNING 导致的拒绝）不计入。设为 0 表示「一次失败就让作业 failover」。
- **externalized checkpoint 保留策略**：
  - `RETAIN_ON_CANCELLATION`：作业取消（cancel）后保留 checkpoint，可以用来手动恢复。
  - `DELETE_ON_CANCELLATION`：取消后删除；作业失败（FAILED）时仍然保留。
  - `NO_EXTERNALIZED_CHECKPOINTS`：不外部化。
- **num-retained**：保留多个，可以在最新的 checkpoint 损坏时退回更早的版本。增量模式下多保留几个，不会成倍增加存储（共享 SST）。

**怎么用**

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.enableCheckpointing(180_000L, CheckpointingMode.EXACTLY_ONCE);   // 3 分钟

CheckpointConfig cc = env.getCheckpointConfig();
cc.setCheckpointTimeout(180_000L);                // 180s
cc.setMinPauseBetweenCheckpoints(30_000L);        // 30s
cc.setMaxConcurrentCheckpoints(1);
cc.setTolerableCheckpointFailureNumber(0);
cc.setExternalizedCheckpointCleanup(
        CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
// 1.20 推荐：cc.setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION)（待确认）
```

```yaml
execution.checkpointing.interval: 3min
execution.checkpointing.timeout: 180s
execution.checkpointing.min-pause: 30s
execution.checkpointing.tolerable-failed-checkpoints: 0
execution.checkpointing.externalized-checkpoint-retention: RETAIN_ON_CANCELLATION
state.checkpoints.num-retained: 3
```

> **结合项目**：作者项目的配置是：**间隔 3 分钟、超时 180s、minPause 30s、可容忍失败次数 0、num-retained=3、RETAIN_ON_CANCELLATION**。可以这样分析：
> - 超时（180s）等于间隔（3min），意味着只要某次 checkpoint 端到端超过 3 分钟就会失败；
> - 可容忍失败次数为 0，**一次 checkpoint 超时就会触发作业 failover 重启**；
> - 重启策略是 `fixedDelayRestart(6, 30s)`，固定延迟策略的重启次数在作业生命周期内累计，checkpoint 频繁超时会很快耗尽 6 次机会，作业进入 FAILED；
> - 所以监控脚本把「checkpoint end-to-end 耗时 p95 是否超过 interval」作为预警指标，并把「Checkpoint 连续失败触发重启」单独归类为一种重启原因；
> - RETAIN_ON_CANCELLATION 保证作业被取消后 checkpoint 还在，自动恢复脚本才有东西可用。
> 面试时可以主动说出这组配置的取舍：可容忍 0 次保证了「状态不会长时间不持久化」，代价是稳定性；如果出现偶发的 S3 抖动导致超时，适当放宽可容忍次数（例如 1~3）是一个可讨论的改进点。

### 4.8.2 Checkpoint 目录结构

```text
 s3://bucket/flink-checkpoints/<作业名>/            ← state.checkpoints.dir（用户指定）
   └── <jobId>/                                    ← Flink 自动生成，每次新提交 jobId 都不同
         ├── shared/                               ← 增量共享文件（RocksDB SST）
         ├── taskowned/                            ← TM 拥有、JM 不删除的文件
         ├── chk-1201/
         │     ├── _metadata                       ← 这个文件存在，才说明 checkpoint 完整完成
         │     └── 8f3a...-...                     ← 本次独有的状态文件
         ├── chk-1202/
         │     └── _metadata
         └── chk-1203/                             ← 正在进行中：可能还没有 _metadata
```

要点：

- **`_metadata` 是 checkpoint 完成的标志**。JM 在所有 ack 到齐后才写这个文件。没有 `_metadata` 的 chk-N 是未完成或失败的，不能用来恢复。
- `_metadata` 里记录：checkpoint ID、每个算子（按 OperatorID）的状态句柄、文件路径、Key Group 范围、master 状态等。
- 恢复时 `-s` 指向 `chk-N` 目录或 `_metadata` 文件都可以。
- 小于 `state.storage.fs.memory-threshold` 的状态直接内联在 `_metadata` 里。
- 绝对路径：checkpoint 的 `_metadata` 中引用的是**绝对路径**，所以 checkpoint 不能随意挪动位置（savepoint 在 1.11+ 使用相对路径，可以整体移动目录）。

> **结合项目**：自动恢复脚本的逻辑正是基于这个结构：**在 S3 上找到最新 jobId 目录下编号最大、并且带 `_metadata` 的 chk-N**，然后用 `flink run -s` 恢复。「带 _metadata」这个条件很关键，它排除了正在进行或失败了的 checkpoint。脚本在 restore 模式下找不到可用 checkpoint 时直接报错，**绝不全新启动**，原因是作业里有 MySQL CDC Source，全新启动会重新跑一遍全量快照，对源库和下游都有冲击。

### 4.8.3 Checkpoint 失败的常见原因与排查

```text
  失败/超时
     │
     ├─ Start Delay 大 ──────────▶ barrier 在路上走得慢 → 反压
     │                             排查：反压源头（慢 Sink、数据倾斜、外部调用慢、资源不足）
     │                             手段：解决反压、非对齐 checkpoint、buffer debloating
     │
     ├─ Alignment 大 ────────────▶ 多个输入通道进度差很大 → 倾斜 / 某个上游慢
     │
     ├─ Sync Duration 大 ─────────▶ snapshotState 太重、Sink flush 太慢、HEAP 定时器多
     │
     ├─ Async Duration 大 ────────▶ 状态大 / 增量大 / DFS 写入慢（S3 限流、网络带宽）
     │                             手段：增量 checkpoint、调大上传线程、检查 compaction 尖峰
     │
     ├─ 个别子任务一直不 ack ──────▶ 该子任务所在 TM 卡死（Full GC、磁盘满、线程阻塞）
     │
     ├─ Declined ─────────────────▶ 任务不在 RUNNING（重启中、部分任务结束且未开 FLIP-147）
     │
     └─ 异常失败 ─────────────────▶ DFS 权限/配额、文件系统插件缺失、序列化异常、
                                   两阶段提交 Sink 的 preCommit 失败（如 Kafka 事务异常）
```

**常见坑**

- checkpoint 失败 ≠ 作业失败。是否触发 failover 由 `tolerableCheckpointFailureNumber` 决定。
- 「checkpoint 超时 → 作业重启 → 恢复时又要追数据 → 反压更严重 → 下一次 checkpoint 还超时」的恶性循环。
- 有界 Source 读完后任务进入 FINISHED，1.14 之前会导致后续 checkpoint 全部失败（Declined），1.15 起 FLIP-147 默认开启，部分任务结束后仍可继续 checkpoint。

> **结合项目**：作者项目里，有的作业带一个**有界的引导 Source**（先读一批引导数据，读完就结束）。引导 Source 结束后作业继续运行并正常 checkpoint，这依赖 FLIP-147「任务结束后的 checkpoint」能力（推断）。在 1.20 中该能力默认开启。监控诊断脚本会看 checkpoint end-to-end 耗时 p95 是否超过 interval，并把「Checkpoint 连续失败触发重启」作为一类重启原因，这和上面的排查树是一致的。

**面试怎么问**

1. **checkpoint 超时怎么排查？**
   要点：按 Web UI 指标拆分：Start Delay（反压）、Alignment（倾斜）、Sync（同步重活）、Async（状态大/存储慢）；再看是否个别子任务卡住。给出对应手段。
2. **minPauseBetweenCheckpoints 有什么用？**
   要点：防止 checkpoint 首尾相连、作业一直在做 checkpoint；设置后并发 checkpoint 实际为 1。
3. **tolerableCheckpointFailureNumber 设成 0 有什么影响？**
   要点：一次失败就 failover；严格保证状态及时持久化，但对存储抖动敏感，会消耗重启次数。

---

## 4.9 Savepoint

### 4.9.1 Savepoint 与 Checkpoint 的区别

**是什么**

Savepoint 是**用户手动触发**的、**可移植**的全局一致快照，用于有计划的运维操作：升级代码、改并行度、迁移集群、升级 Flink 版本、A/B 测试。

类比：Checkpoint 是游戏的自动存档，系统定时存，主要防止崩溃丢进度，旧档会被覆盖；Savepoint 是玩家手动存档，存在你指定的位置，可以长期保留，换个版本的游戏也尽量能读。

**原理：底层机制相同，目的和管理方式不同**

| 对比项 | Checkpoint | Savepoint |
|---|---|---|
| 目的 | 故障自动恢复 | 计划内的运维（升级、迁移、改并行度） |
| 触发 | Flink 定时自动 | 用户手动（CLI / REST / stop 时） |
| 生命周期 | Flink 管理，按 num-retained 自动删除 | 用户管理，Flink 不会删除 |
| 格式 | 状态后端原生格式，可以增量 | 默认 canonical（统一格式）；也可选 native |
| 增量 | 支持 | canonical 不支持；native 格式（RocksDB）可复用增量 checkpoint 的文件机制，但 savepoint 自身是自包含的（待确认细节） |
| 对齐 | 可对齐/非对齐 | 总是对齐 |
| 跨状态后端 | 不支持 | canonical 格式支持 |
| 可移动目录 | 不保证（绝对路径） | 支持（1.11+ 相对路径） |
| 改拓扑/改代码 | 能力有限 | 主要用途 |
| 速度 | 快（增量） | canonical 较慢（全量、统一序列化） |

一句话：**checkpoint 为恢复而生，追求轻量快速；savepoint 为运维而生，追求可移植和兼容。**

### 4.9.2 canonical 格式与 native 格式（1.15+）

- **canonical（规范格式）**：所有状态后端使用统一的序列化格式。可以从 HashMap 后端的 savepoint 恢复到 RocksDB 后端，反之亦然。缺点是 RocksDB 状态需要全量遍历、重新序列化，大状态下很慢。
- **native（原生格式）**：直接使用状态后端的原生格式（RocksDB 就是 SST 文件）。速度接近 checkpoint，但不能切换状态后端。

```bash
flink savepoint <jobId> s3://bucket/savepoints -type native     # 原生格式
flink stop --savepointPath s3://bucket/savepoints -type canonical <jobId>   # stop 时生成（待确认 -type 是否适用于 stop）
```

### 4.9.3 触发与恢复

```bash
# 1) 运行中触发 savepoint，作业继续运行
flink savepoint <jobId> [targetDirectory]
# YARN 下需带上 yarn application id：
flink savepoint <jobId> [targetDirectory] -yid <yarnAppId>

# 2) 优雅停止：先做 savepoint 再停止（推荐用于升级）
flink stop --savepointPath s3://bucket/savepoints <jobId>
#    --drain（-d）：在停止前发送 MAX_WATERMARK，触发所有窗口和定时器；
#                   适合「永久下线」，不适合「升级后继续跑」（会提前输出窗口结果）

# 3) cancel 时做 savepoint（已废弃，推荐用 stop）
flink cancel -s [targetDirectory] <jobId>

# 4) 从 savepoint / checkpoint 恢复
flink run -s s3://bucket/savepoints/savepoint-xxxx [--allowNonRestoredState] -c Main app.jar

# 5) 删除 savepoint：直接删除目录，或
flink savepoint -d <savepointPath>
```

`stop` 和 `cancel` 的区别：

- `stop`：Source 先停止发送数据，savepoint 完成后再结束，savepoint 之后不会有任何新数据被处理，两阶段提交的 Sink 会提交最后的事务。是「干净」的停止。
- `cancel`：立刻取消，正在进行的事务可能被中止。

**allowNonRestoredState**

- 恢复时，Flink 会检查快照里每个算子的状态，在新作业里是否都有对应的算子（按 OperatorID 匹配）。
- 如果快照中有某个算子的状态在新作业中找不到对应算子（比如删除了一个有状态算子），默认**报错拒绝恢复**。
- 加上 `--allowNonRestoredState`（`-n`）后，跳过这些找不到主人的状态，继续启动。
- 反过来，新作业中新增的有状态算子在快照里没有状态，这种情况**总是允许**，它会以空状态启动。

**常见坑**

- `--allowNonRestoredState` 是「静默丢状态」。如果因为某个算子的 uid 变了（或没设 uid、自动生成的 ID 变了），它的状态会被**悄悄丢弃**，作业还能正常启动，问题很难发现。
- 用 `--drain` 停止后再恢复，窗口结果会重复或提前输出。

> **结合项目**：作者项目的启动参数里**带了 `--allowNonRestoredState`**，同时**核心作业设置了 uid，部分作业没设**。这两个事实放在一起要特别注意：没设 uid 的算子，其 OperatorID 由 Flink 根据拓扑结构自动生成，一旦修改作业逻辑（例如在前面加一个算子、改变算子链），ID 可能变化；而 `--allowNonRestoredState` 会让 Flink 跳过匹配不上的旧状态、以空状态启动，**不会报错**。结果就是去重状态、最新记录状态被悄悄清空。所以「给所有有状态算子补上 uid」是一个明确的待改进点。自动恢复脚本用的是 checkpoint（chk-N）而不是 savepoint，同样适用 `-s` 和 OperatorID 匹配规则。

### 4.9.4 uid 与 uidHash：修改作业拓扑时的状态兼容性

**是什么**

Flink 用 **OperatorID** 把快照中的状态和新作业中的算子对应起来。

- 设置了 `uid("xxx")`：OperatorID = hash(uid)，稳定。
- 没设置：Flink 根据 StreamGraph 的结构（算子在拓扑中的位置、上下游、链接关系等）自动生成哈希。拓扑一变，ID 就可能变。

**原理**

```text
   快照 _metadata                         新作业
   ┌──────────────────────────┐          ┌──────────────────────────┐
   │ OperatorID: a1b2…  state │◀── 匹配 ──│ uid("dedup-top1") → a1b2…│  ✓ 恢复
   │ OperatorID: c3d4…  state │◀── 匹配 ──│ uid("latest-reg") → c3d4…│  ✓ 恢复
   │ OperatorID: e5f6…  state │    ✗     │ 自动生成 → 9z8y…（拓扑变了）│  空状态启动
   └──────────────────────────┘          └──────────────────────────┘
          e5f6 找不到主人 → 默认报错；加 -n 则丢弃
```

**uidHash（setUidHash）**

- 用途：旧作业当初没有设置 uid，现在想补上 uid，又想恢复旧状态。
- 做法：从旧作业的 Web UI 或日志中查到该算子自动生成的 OperatorID（32 位十六进制哈希），在新作业中 `setUidHash("这串哈希")`，强制新算子使用这个 ID，从而接上旧状态。
- 这是一个「补救手段」，不是常规用法。官方建议是一开始就设置 uid。

**怎么用**

```java
stream
    .keyBy(Event::getUserId)
    .process(new Top1DedupFunction())
    .uid("dedup-top1")              // 稳定的状态标识
    .name("Top1 去重");              // 只是显示名，不影响状态匹配

// 补救：旧作业没设 uid，用旧的自动生成 ID 接上状态
stream.keyBy(...).process(new OldFunction())
    .setUidHash("2e588ce1c86a9d46e2e85186773ce4fd");   // 示例哈希
```

也可以开启自动检查（待确认配置名）：`pipeline.auto-generate-uids: false`，禁止自动生成 uid，强制所有算子显式设置。

**修改作业时的兼容性一览**

| 修改 | 能否从 savepoint 恢复 |
|---|---|
| 修改无状态算子的逻辑 | 可以 |
| 新增有状态算子 | 可以（新算子空状态） |
| 删除有状态算子 | 需要 `--allowNonRestoredState` |
| 修改有状态算子的处理逻辑，不改状态类型 | 可以（uid 不变） |
| 修改状态的数据类型 | 取决于序列化器是否支持演进（见 4.10） |
| 修改并行度 | 可以（keyed state 按 Key Group 重分配，operator state 按 List 规则） |
| 修改 maxParallelism | 不可以 |
| 修改算子链（chaining） | 设了 uid 就可以；没设 uid 可能失败 |
| 交换有状态算子的顺序 | 设了 uid 就可以 |
| 修改状态描述符的名字 | 相当于新状态，旧状态丢失 |
| 开启/关闭 TTL | 1.x 中不兼容（见 4.4） |

**常见坑**

- **uid 在一个作业内必须唯一**，重复会在构建作业图时报错。
- **Source 和 Sink 也要设 uid**。Kafka Source 的 offset、两阶段提交 Sink 的事务状态都是状态。
- SQL 作业的算子 ID 由优化器生成，改 SQL 后通常无法从 savepoint 恢复（SQL 章节展开）。
- `name()` 不是 `uid()`。

**面试怎么问**

1. **为什么要给算子设置 uid？**
   要点：状态按 OperatorID 匹配；不设 uid 时 ID 由拓扑自动生成，改代码后可能变化，导致状态恢复失败或被丢弃。
2. **checkpoint 和 savepoint 的区别？**
   要点：目的（故障恢复 vs 运维）、触发、生命周期、格式（native/canonical）、增量、可移植性。
3. **作业升级（改代码）的标准流程？**
   要点：所有有状态算子已有 uid → `flink stop --savepointPath` → 新代码 `flink run -s`；有删除算子时加 `-n` 并确认丢弃的是预期状态；状态类型变化先确认序列化器兼容。

### 4.9.5 State Processor API

**是什么**

State Processor API 可以用批处理的方式**离线读取、修改、生成** savepoint / checkpoint。

用途：

- 排查问题：读出状态，看看某个 key 当前存的是什么。
- 数据修复：修正错误的状态值。
- 状态迁移：修改状态结构、拆分或合并算子、给没有 uid 的算子迁移状态。
- 冷启动：用历史数据离线计算出初始状态，写成 savepoint，作业从它启动（「状态引导」，bootstrap）。

**怎么用（1.17+ 新 API，基于 DataStream 批模式）**

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.setRuntimeMode(RuntimeExecutionMode.BATCH);

SavepointReader savepoint = SavepointReader.read(
        env, "s3://bucket/savepoints/savepoint-xxxx", new EmbeddedRocksDBStateBackend());

// 读取 keyed state
DataStream<KeyedResult> result = savepoint.readKeyedState(
        OperatorIdentifier.forUid("dedup-top1"),
        new KeyedStateReaderFunction<String, KeyedResult>() {
            MapState<String, Long> seen;
            @Override
            public void open(OpenContext ctx) {          // 旧版为 open(Configuration)
                seen = getRuntimeContext().getMapState(
                        new MapStateDescriptor<>("top1-dedup", Types.STRING, Types.LONG));
            }
            @Override
            public void readKey(String key, Context ctx, Collector<KeyedResult> out) throws Exception {
                for (Map.Entry<String, Long> e : seen.entries()) {
                    out.collect(new KeyedResult(key, e.getKey(), e.getValue()));
                }
            }
        });

// 写：SavepointWriter.newSavepoint(...) / fromExistingSavepoint(...)
//      .withOperator(OperatorIdentifier.forUid("xxx"), transformation)
//      .removeOperator(...)
//      .write(path);
```

**常见坑**

- 状态描述符名字、类型、序列化器必须和作业里完全一致，否则读不出来。
- 写出的 savepoint 中 maxParallelism 要和目标作业一致。
- 旧的 `Savepoint.load(...)`（基于 DataSet）在新版本中已废弃，2.0 随 DataSet 移除。

> 本项目未涉及。

**面试怎么问**

1. **State Processor API 能做什么？**
   要点：离线读、改、写状态；排查、修复、迁移、冷启动引导。

---

## 4.10 状态演进（State Schema Evolution）

**是什么**

作业升级时，状态里存的数据类型可能需要改，比如 POJO 加一个字段。状态演进指的是：从旧 savepoint 恢复时，Flink 能把按旧结构序列化的状态，正确读取并转换成新结构。

**原理**

```text
   快照中除了状态数据，还保存了「序列化器快照」（TypeSerializerSnapshot）
   = 当时序列化器的配置和数据结构描述（例如 POJO 的字段列表）

   恢复时：
     旧序列化器快照  ──resolveSchemaCompatibility(新序列化器)──▶ 兼容性结果
       ├─ COMPATIBLE_AS_IS                 直接用
       ├─ COMPATIBLE_AFTER_MIGRATION       用旧序列化器读出 → 用新序列化器写回（迁移）
       ├─ COMPATIBLE_WITH_RECONFIGURED_SERIALIZER   重配置后可用
       └─ INCOMPATIBLE                     报错，恢复失败

   HashMap 后端：恢复时全部反序列化进内存，就地完成迁移
   RocksDB 后端：数据是字节，迁移时需要遍历该状态全部数据，读旧写新（大状态较慢）
```

**支持什么变更**

| 类型 | 支持的变更 | 不支持 |
|---|---|---|
| **POJO** | 增加字段（新字段初始化为 Java 默认值）；删除字段（旧值丢弃） | 修改已有字段的类型；修改类名或包名；POJO 本身作为 keyed state 的 **key** 时不支持演进 |
| **Avro（SpecificRecord / GenericRecord）** | 按 Avro 的 schema 解析规则：增加带默认值的字段、删除字段、部分类型提升（如 int → long） | Avro 规则不允许的变更；修改 Avro 类的命名空间/类名；Avro 类型作为 key 时不支持 |
| **Kryo（泛型兜底）** | **不支持** | 任何变更都可能导致反序列化失败 |
| **Tuple、Scala case class、基本类型** | 不支持 | — |
| **自定义 TypeSerializer** | 自己实现 `TypeSerializerSnapshot` 的兼容性逻辑 | — |

POJO 的判定条件（不满足就会退化成 Kryo）：

- public 类，非内部非静态类；
- 有 public 无参构造函数；
- 所有非 static、非 transient 字段要么是 public，要么有标准的 getter/setter。

**怎么用**

```java
// 1. 确认类型被识别为 POJO，而不是退化成 Kryo
env.getConfig().disableGenericTypes();   // 一旦有类型走 Kryo 就报错，提前暴露问题
// 1.20 中也可通过配置 pipeline.generic-types: false（待确认）

// 2. 状态描述符显式给出 TypeInformation
new ValueStateDescriptor<>("latest", TypeInformation.of(DeviceRecord.class));
```

**常见坑**

- **状态类型退化成 Kryo 而不自知**：比如 POJO 里有个字段是没有 setter 的 `List`，或者类不是 public。之后任何变更都会导致恢复失败。上线前用 `disableGenericTypes()` 检查。
- **改了 key 的类型**：key 的序列化结果决定了它落在哪个 Key Group，key 不支持演进。
- **把「改字段类型」当成「加字段 + 删字段」**：例如 `int count` 改成 `long count`，在 POJO 中是不支持的。
- **Avro 新增字段没给默认值**：违反 Avro 兼容规则。

> 本项目未涉及（材料中没有状态类型变更的信息）。面试时可以把它和 uid 一起作为「作业升级」的话题来讲。

**面试怎么问**

1. **作业升级时状态类型变了怎么办？**
   要点：依赖序列化器快照做兼容性检查；POJO 可加删字段不能改类型，Avro 按 Avro 规则；Kryo 不支持；key 不支持演进；不兼容时用 State Processor API 离线迁移。
2. **如何避免状态类型走 Kryo？**
   要点：满足 POJO 规则、显式 TypeInformation、`disableGenericTypes()` 提前暴露。

---

## 4.11 故障恢复

### 4.11.1 重启策略（Restart Strategy）

**是什么**

任务失败后，Flink 决定「要不要重启、隔多久重启、最多重启几次」的规则。

**四种策略**

```text
 ① fixed-delay（固定延迟）
    最多重启 N 次，每次间隔固定 T
    失败 ─T─▶ 重启 ─失败─ T ─▶ 重启 … 超过 N 次 → 作业 FAILED
    注意：次数是作业生命周期内累计的，不会因为稳定运行一段时间而重置

 ② failure-rate（失败率）
    在一个时间窗口内失败次数超过 N 就放弃，例如「5 分钟内最多失败 3 次」
    适合长期运行作业：偶发失败不会累积到上限

 ③ exponential-delay（指数退避，1.15 引入，1.19 起在开启 checkpoint 时成为默认，见 FLIP-364）
    重启间隔从初始值开始按倍数增长，到上限后不再增长；
    作业稳定运行一段时间后，间隔重置回初始值
    1s → 2s → 4s → 8s … → max-backoff

 ④ none / no-restart（不重启）
    失败就 FAILED
```

默认策略：

- 没开 checkpoint：不重启。
- 开了 checkpoint 且没配置重启策略：1.19 之前默认是 fixed-delay（`Integer.MAX_VALUE` 次，1s 间隔）；1.19 起默认是 exponential-delay（待确认细节参数）。

**怎么用**

```java
// 代码方式（RestartStrategies 在 1.19/1.20 中已标记废弃，推荐配置方式，待确认）
env.setRestartStrategy(RestartStrategies.fixedDelayRestart(6, Time.seconds(30)));
```

```yaml
restart-strategy.type: fixed-delay
restart-strategy.fixed-delay.attempts: 6
restart-strategy.fixed-delay.delay: 30s

# restart-strategy.type: failure-rate
# restart-strategy.failure-rate.max-failures-per-interval: 3
# restart-strategy.failure-rate.failure-rate-interval: 5min
# restart-strategy.failure-rate.delay: 30s

# restart-strategy.type: exponential-delay
# restart-strategy.exponential-delay.initial-backoff: 1s
# restart-strategy.exponential-delay.max-backoff: 5min
# restart-strategy.exponential-delay.backoff-multiplier: 2.0
# restart-strategy.exponential-delay.reset-backoff-threshold: 1h
# restart-strategy.exponential-delay.jitter-factor: 0.1
```

**常见坑**

- fixed-delay 的次数**不会重置**。一个跑了半年的作业，偶尔失败累计也会耗尽次数。长期运行的作业更适合 failure-rate 或 exponential-delay。
- 无限重启（attempts 很大、间隔很短）会掩盖问题，还可能把外部系统打爆（每次重启都重新建立连接、重放数据）。
- 重启策略只管 **TaskManager 侧任务失败**。JobManager 挂了要靠 **HA** 恢复（YARN 上 AM 重启 + ZooKeeper 等 HA 服务）。

> **结合项目**：作者项目用的是 **`fixedDelayRestart(6, 30s)`**。结合「可容忍 checkpoint 失败次数 0」，每一次 checkpoint 超时都会消耗一次重启机会；6 次用完作业就会 FAILED，这就是为什么项目还配了**外部的自动恢复脚本**：在 Flink 内部重启耗尽后，由脚本找到最新的有效 checkpoint，用 `flink run -s` 重新提交。这是「Flink 内部重启 + 外部兜底恢复」的两层机制。可以讨论的改进：换成 failure-rate 或 exponential-delay，避免长期运行累计耗尽次数。

### 4.11.2 Failover 策略：full 与 region

**是什么**

一个任务失败后，「要重启哪些任务」。

- **full**：重启整个作业的所有任务。
- **region**（默认，`jobmanager.execution.failover-strategy: region`）：只重启受影响的「pipelined region」。

**原理**

```text
  Pipelined Region：由 pipelined（流水线式）数据交换连在一起的任务集合
  流作业中，所有数据交换都是 pipelined 的：

  ① 有 keyBy / rebalance（all-to-all 连接）：整个作业连成一个 region
     S1 ─┬─▶ A1 ─┐
         ╳        ├─▶ ...      → 任何一个失败，整个作业重启（效果和 full 一样）
     S2 ─┴─▶ A2 ─┘

  ② 只有 forward 连接（embarrassingly parallel）：每条链是一个独立 region
     S1 ──▶ M1 ──▶ K1      region 1
     S2 ──▶ M2 ──▶ K2      region 2     → M2 失败只重启 region 2

  批作业中，blocking 数据交换把作业切成多个 region，失败只需重算部分阶段
```

- region 策略重启某个 region 时，会从最近一次 checkpoint 恢复该 region 的状态；对 Source 来说，只重置该 region 对应的 split 位点。
- 对绝大多数有 keyBy 的流作业，region 等同于 full。

> 本项目未涉及专门配置（使用默认 region 策略；项目作业中普遍有 keyBy，实际效果通常等同整作业重启，此为按 Flink 机制推断）。

### 4.11.3 从 Checkpoint 恢复的完整流程

```text
  ① 故障检测
     TM 心跳超时 / 任务抛异常 / 容器被 YARN 杀（如 -104）/ checkpoint 失败超过容忍次数
                 │
  ② JM 查询重启策略：还能重启吗？延迟多久？
                 │ 能
  ③ 按 failover 策略确定要重启的任务集合（region / full），取消这些任务
                 │
  ④ 从 CompletedCheckpointStore 取最近一次完成的 checkpoint
     （开启 HA 时，checkpoint 指针存在 ZooKeeper / K8s ConfigMap 中，JM 换了也能找到）
                 │
  ⑤ 重新申请资源（slot），重新部署任务
     给每个任务分配状态句柄：
       keyed state：按新并行度计算 KeyGroupRange，分配对应的状态句柄
       operator state：按 even-split / union / broadcast 规则分配
                 │
  ⑥ 任务启动，状态后端恢复：
       HashMap：从 DFS 读取并反序列化到堆
       RocksDB：下载 SST 到本地（或用 local recovery 的本地副本），打开 RocksDB 实例
       非对齐 checkpoint：恢复在途数据到缓冲区
                 │
  ⑦ Source 恢复位点（Kafka offset、binlog 位点），从该位点开始重新读
     两阶段提交 Sink：对恢复出来的待提交事务执行 commit（幂等提交），中止其他残留事务
                 │
  ⑧ 正常处理数据，重放从 checkpoint 位点到故障时刻之间的数据
```

两种恢复入口：

| 入口 | 场景 | 用哪个快照 |
|---|---|---|
| Flink 内部自动恢复 | 任务失败，重启策略允许 | JM 内存/HA 中记录的最近 checkpoint，jobId 不变 |
| 手动/脚本 `flink run -s` | 作业已经 FAILED 或被 cancel，重新提交 | 指定的 savepoint 或 retained checkpoint，jobId 是新的 |

> **结合项目**：作者项目的自动恢复脚本属于第二种入口：在 S3 上找**最新 jobId 目录下编号最大、且带 `_metadata` 的 chk-N**，用 `flink run -s` 恢复；restore 模式下找不到就**报错退出，绝不全新启动**。原因是作业带 MySQL CDC Source，全新启动会重新做全量快照读取。这个设计体现了一个重要原则：**有状态作业宁可启动失败，也不要静默地从空状态开始**。可以补充的风险点：最新的 jobId 目录如果是一次刚启动就失败、还没完成任何 checkpoint 的作业，脚本需要能回退到上一个 jobId 目录去找（材料中只说找最新 jobId 下的，是否回退未提及，不展开）。

### 4.11.4 本地恢复（Local Recovery）

**是什么**

TaskManager 在把快照上传到 DFS 的同时，在本地磁盘也保留一份副本。恢复时，如果任务被调度回原来的 TM，直接读本地副本，不用从 DFS 下载。

**原理**

```text
  checkpoint：  状态 ──┬──▶ DFS（主副本，权威）
                       └──▶ TM 本地磁盘（次副本）

  恢复：        任务重新调度到原 TM（JM 会优先尝试，即「粘性调度」）
                  ├─ 本地副本存在且完整 → 读本地（快）
                  └─ 否则              → 从 DFS 下载（回退）
```

- 配置：`state.backend.local-recovery: true`（1.20 中可能更名为 `execution.state-recovery.from-local`，待确认），本地目录 `taskmanager.state.local.root-dirs`。
- RocksDB 增量 checkpoint 下，本地副本基本就是硬链接的 SST，额外磁盘开销小。
- HashMap 后端需要额外写一份本地文件，开销更大。

**局限**

- 只在**任务失败但 TM 还活着**时有用。TM 进程挂了或容器被杀，本地副本也就没了（除非使用持久卷，且新 TM 能挂载到原目录）。
- 非对齐 checkpoint 的在途数据部分不支持本地恢复（待确认）。

> 本项目未涉及（材料中没有 local recovery 的配置信息）。

**面试怎么问（4.11 整节）**

1. **Flink 有哪些重启策略？怎么选？**
   要点：fixed-delay、failure-rate、exponential-delay、none；长期作业不宜用次数累计的 fixed-delay；1.19 起开启 checkpoint 默认 exponential-delay。
2. **region failover 是什么？流作业里有用吗？**
   要点：只重启 pipelined region；流作业有 all-to-all 连接时整个作业就是一个 region，效果等于 full。
3. **讲一下作业从 checkpoint 恢复的完整过程。**
   要点：检测 → 重启策略 → failover 范围 → 取最近 checkpoint → 重新部署分配状态句柄 → 状态后端恢复 → Source 回到位点、2PC Sink 提交残留事务 → 重放。

---

## 4.12 端到端一致性

### 4.12.1 「Exactly-Once」到底是什么意思

**是什么**

这是面试最容易答错的点：

> **Flink 的 exactly-once 指的是「状态一致性」：每条数据对状态的影响恰好被计算一次。不是说每条数据物理上只被处理一次。**

故障恢复时，checkpoint 之后的数据会被**重放、重新处理**。物理上，数据被处理了两次。但因为状态先回滚到了 checkpoint 时的样子，再重放，所以最终状态里，每条数据的影响只有一次。这也被称为 **effectively-once**（效果上的一次）。

```text
  时间轴：   chk-5 完成       e1  e2  e3   ×故障
              │               │   │   │
  状态：     S5  ──────────▶ S5+e1 → +e2 → +e3   （丢失）

  恢复：     状态回滚到 S5 ──▶ Source 回到 chk-5 位点，重放 e1 e2 e3
            S5 → +e1 → +e2 → +e3

  物理上 e1~e3 被处理了 2 次；状态上它们的影响只有 1 次 ✓
  但如果第一次处理时已经把 e1~e3 的结果写到了外部系统 → 外部系统看到 2 次 ✗
```

所以有三个级别：

| 级别 | 含义 | 实现 |
|---|---|---|
| At-most-once | 可能丢，不重复 | 不开 checkpoint，失败后从最新位置继续 |
| At-least-once | 不丢，可能重复 | checkpoint AT_LEAST_ONCE；或者 EXACTLY_ONCE 但 Sink 非幂等非事务 |
| Exactly-once（端到端） | 不丢不重 | 下面三个条件同时满足 |

### 4.12.2 端到端 Exactly-Once 的三个条件

```text
   ┌────────────┐      ┌─────────────────────────┐      ┌────────────────────┐
   │  Source     │ ───▶ │  Flink 内部               │ ───▶ │  Sink               │
   │  可重放      │      │  Checkpoint EXACTLY_ONCE │      │  幂等写 或 事务写   │
   └────────────┘      └─────────────────────────┘      └────────────────────┘
   Kafka（offset）      barrier 对齐 + 状态快照            主键 upsert / 2PC
   CDC（binlog 位点）   位点和状态在同一个快照里
   文件（偏移量）
```

1. **Source 可重放**：能记录读取位置，并能从该位置重新读。Kafka、CDC（binlog 未被清理的前提下）、文件都可以；Socket 就不行。
2. **Flink 内部 exactly-once**：checkpoint 模式为 EXACTLY_ONCE（对齐或非对齐），Source 位点和算子状态在同一个快照中。
3. **Sink 端不重复**：
   - **幂等写入**：同样的数据写多次，结果一样（主键覆盖、去重 label）。
   - **事务写入**：数据只在 checkpoint 成功后才对外可见（两阶段提交、WAL）。

### 4.12.3 两阶段提交（2PC）

**是什么**

让外部系统的「写入可见」和 Flink 的「checkpoint 完成」绑定在一起：checkpoint 成功才提交，失败就回滚。

类比：网购付款。你先下单（预提交，钱冻结但没扣），等平台确认（checkpoint 完成）后才真正扣款（提交）；平台没确认，订单取消，钱解冻（回滚）。

**原理**

```text
  Sink 子任务                                JobManager
  ───────────────────────────────────────    ──────────────────────
  beginTransaction(txn-5)
  写 e1、e2、e3 到 txn-5（外部不可见）
        │
  收到 barrier(5)
  preCommit(txn-5)：flush，txn-5 进入「待提交」
  把 txn-5 的句柄存入状态 ─────────────────▶ ack(5)
  beginTransaction(txn-6)，继续写后续数据
                                              所有任务 ack 齐 → chk-5 完成
                                              写 _metadata
  notifyCheckpointComplete(5) ◀──────────── 通知
  commit(txn-5)：外部可见 ✓

  ── 故障情况 ──
  A. preCommit 之前/期间失败：chk-5 不会完成 → 恢复到 chk-4 → abort 残留的 txn-5
  B. chk-5 已完成，但 commit 前挂了：
     恢复到 chk-5，状态里有 txn-5 的句柄 → 恢复时重新 commit(txn-5)
     → 要求 commit 必须「幂等」，且事务在超时前不能被外部系统自动中止
```

关键要求：

- 外部系统支持事务，或者能模拟事务（例如先写临时文件，提交时原子 rename）。
- **commit 必须幂等**：恢复时可能重复调用。
- **事务超时时间 > checkpoint 间隔 + 最长故障恢复时间**：否则事务在提交前就被外部系统中止了，数据丢失。
- 数据可见延迟 = checkpoint 间隔（加 checkpoint 耗时）。

**API 演进**

| API | 说明 |
|---|---|
| `TwoPhaseCommitSinkFunction<IN, TXN, CONTEXT>` | 旧 API，基于 `SinkFunction`。实现 `beginTransaction`、`invoke`、`preCommit`、`commit`、`abort`。1.x 后期废弃，2.0 移除 |
| Sink V2（FLIP-143 / FLIP-191 / FLIP-372） | 拆成 `SinkWriter`（写数据，checkpoint 前通过 `prepareCommit` 产出 committable）和 `Committer`（在 checkpoint 完成后提交 committable）。committable 由框架存入状态，失败后会重试提交 |

Sink V2 的结构：

```text
   SinkWriter ──(barrier 前 flush + prepareCommit 产出 committables)──▶ CommitterOperator
       │                                                                    │
       └ 写入外部事务（未提交）                         checkpoint 完成后 Committer.commit(committables)
                                                        committables 保存在状态中，恢复后可重试
   1.20 中相关接口为 TwoPhaseCommittingSink / SupportsCommitter 等（FLIP-372 有重构，待确认具体接口名）
```

**怎么用（旧 API 示意）**

```java
public class MyTxnSink extends TwoPhaseCommitSinkFunction<Row, MyTxn, Void> {
    public MyTxnSink() {
        super(new KryoSerializer<>(MyTxn.class, new ExecutionConfig()), VoidSerializer.INSTANCE);
    }
    @Override protected MyTxn beginTransaction() { return MyTxn.begin(); }
    @Override protected void invoke(MyTxn txn, Row value, Context ctx) { txn.write(value); }
    @Override protected void preCommit(MyTxn txn) { txn.flush(); }
    @Override protected void commit(MyTxn txn) { txn.commitIdempotently(); }   // 必须幂等
    @Override protected void abort(MyTxn txn) { txn.rollback(); }
}
```

**常见坑**

- **commit 失败不会让 checkpoint 失败**：checkpoint 已经完成了，commit 是之后的事。commit 失败只能重试，重试不成功可能导致数据丢失或作业失败。
- **at-least-once 模式下 2PC 没意义**：内部状态都可能重复。
- **事务超时设置不当**：作业故障停了很久再恢复，残留事务早已被外部系统中止，commit 时发现事务不存在。

### 4.12.4 Kafka Exactly-Once

**原理**

Kafka 从 0.11 起支持事务和幂等 producer。Flink 的 `KafkaSink` 基于 Kafka 事务实现两阶段提交：

```text
  KafkaSink（EXACTLY_ONCE）
   ├─ 每个 Sink 子任务每个 checkpoint 周期一个 Kafka 事务
   │    transactional.id = <prefix>-<subtaskId>-<checkpointId>（大致规则，待确认具体格式）
   ├─ barrier 到达：flush，事务进入 preCommit
   ├─ checkpoint 完成：commitTransaction()
   └─ 恢复时：用相同 transactional.id 前缀初始化 producer，
             让 Kafka 中止上一代残留的未提交事务（fencing），
             并提交状态中记录的待提交事务

  下游消费者
   └─ 必须设置 isolation.level=read_committed，才看不到未提交/已中止的数据
      默认 read_uncommitted 会读到未提交数据 → exactly-once 失效
```

**关键参数**

| 参数 | 位置 | 说明 |
|---|---|---|
| `setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)` | KafkaSink | 可选 `NONE`（默认）、`AT_LEAST_ONCE`、`EXACTLY_ONCE` |
| `setTransactionalIdPrefix("xxx")` | KafkaSink | EXACTLY_ONCE 必填，**不同作业必须不同**，否则会互相 fence 掉对方的事务 |
| `transaction.timeout.ms` | Producer 配置 | 必须 ≤ broker 的 `transaction.max.timeout.ms`（broker 默认 15 分钟），并且要大于 checkpoint 间隔 + 最长恢复时间 |
| `isolation.level=read_committed` | 下游 Consumer | 只读已提交数据 |
| `enable.idempotence` | Producer | 事务模式会自动开启 |

**怎么用**

```java
KafkaSink<String> sink = KafkaSink.<String>builder()
        .setBootstrapServers(brokers)
        .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                .setTopic("dwd_topic")
                .setValueSerializationSchema(new SimpleStringSchema())
                .build())
        .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
        .setTransactionalIdPrefix("vpp-dwd-job")            // 每个作业唯一
        .setProperty("transaction.timeout.ms", "900000")     // 15 分钟，≤ broker 上限
        .build();

stream.sinkTo(sink).uid("kafka-sink-dwd");
```

```java
// 下游 Flink 作业读取时
KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers(brokers)
        .setTopics("dwd_topic")
        .setGroupId("downstream")
        .setProperty("isolation.level", "read_committed")
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .build();
```

**常见坑**

- **下游没设 read_committed**：最常见，exactly-once 白做。
- **事务超时太短**：Kafka 客户端默认 `transaction.timeout.ms` 是 60 秒；checkpoint 间隔是 3 分钟的话，事务在提交前就被 broker 中止，Flink 侧报错。KafkaSink 是否覆盖该默认值（待确认），务必显式设置。
- **事务超时太长 + 作业长时间宕机**：残留事务一直不结束，会阻塞下游 read_committed 消费者（LSO，Last Stable Offset 卡住），表现为下游「不消费」。
- **可见延迟**：下游只能看到已提交的数据，延迟约等于 checkpoint 间隔。3 分钟间隔意味着下游数据延迟 3 分钟以上。
- **transactionalIdPrefix 冲突**：两个作业用同一个前缀会相互 fence。
- **Kafka Source 的 offset 提交**：KafkaSource 只在 checkpoint 完成时把 offset 提交回 Kafka，**仅用于监控 lag**，恢复时以 checkpoint 状态中的 offset 为准，与 Kafka 中提交的 offset 无关。

> **结合项目**：作者项目的 Kafka Sink **没有设置 DeliveryGuarantee**，按 KafkaSink 的默认值推断为 **NONE**：不保证投递，checkpoint 时也不会 flush 等待确认，故障时可能丢数据也可能重复。即使上游作业是 EXACTLY_ONCE 模式，这一段也不是端到端 exactly-once。改进方向：至少设为 AT_LEAST_ONCE（checkpoint 时 flush 并等待 ack，保证不丢）；若下游需要不重复，再评估 EXACTLY_ONCE 带来的延迟（≈3 分钟）和下游 read_committed 配置成本。

### 4.12.5 幂等写入与事务写入的取舍

**是什么**

- **幂等写入**：写多少次结果都一样。典型是按主键 upsert：重放的数据覆盖掉之前写过的同一行。
- **事务写入**：只有 checkpoint 成功才对外可见。

**原理对比**

```text
  幂等写入（at-least-once 写 + 幂等存储 = 效果上的 exactly-once）
     故障前已写：  (k1,v1) (k2,v2)
     恢复重放：    (k1,v1) (k2,v2)  → 主键相同，覆盖 → 最终结果一致 ✓
     中间状态：    故障到恢复期间，外部可能短暂看到「新数据回退到旧值再前进」的过程

  事务写入
     未提交数据外部不可见；checkpoint 完成才提交
     任何时刻外部只看到「某次 checkpoint 对应的一致结果」
```

| 对比项 | 幂等写入 | 事务写入（2PC） |
|---|---|---|
| 对外部系统要求 | 有主键 / 唯一约束 / 去重 label | 支持事务或可模拟事务 |
| 延迟 | 低，实时可见 | 高，≈ checkpoint 间隔 |
| 实现复杂度 | 低 | 高（超时、残留事务、fencing） |
| 适用数据 | 结果可以按 key 覆盖（维度、最新状态、聚合结果） | 追加型数据（明细日志、无主键的流水） |
| 中间结果 | 可能短暂不一致（恢复过程中可见回退） | 始终一致 |
| 非确定性计算 | 若重放产生不同的结果（如用了处理时间、随机数），可能留下「多余」的行 | 回滚后整体重算，不留残留 |

**常见坑**

- **幂等的前提是「重放结果确定」**。如果主键里包含处理时间、UUID，重放会生成新主键，变成重复数据。
- **聚合结果的增量写入不幂等**：比如向外部做 `count = count + 1`，重放就重复加。要写「最终值」而不是「增量」。
- **主键模型的部分列更新**：重放时旧数据可能覆盖新数据（乱序），需要用版本列或条件更新保护（待结合具体存储确认）。

> **结合项目**：作者项目下游是 **StarRocks 主键模型**，通过**自定义 Stream Load** 写入：
> - **label 保证幂等**：StarRocks 对同一个 label 的导入只会成功一次，重复提交同一个 label 会被拒绝（在 label 保留期内，待确认保留时长配置），可以防止同一批次重复导入；
> - **主键 upsert**：即使数据以不同批次重放，按主键覆盖，结果不重复；
> - StarRocks connector **没有配置 `sink.semantic`**，推断为默认的 **at-least-once**。
> 所以项目的端到端一致性路线是 **「Source 可重放 + checkpoint + Sink 幂等」**，而不是两阶段提交。这对 VPP、设备数据这类有主键、按 key 覆盖的结果数据是合适的：延迟低，实现简单。代价是故障恢复期间，下游可能短暂看到被重放覆盖的旧值。对 AT_LEAST_ONCE 的作业（设备数据、日志、FleetView、ChatBI），重复由主键 upsert 吸收；但无主键的明细数据（例如部分日志）如果是追加写，重放仍可能产生重复（材料未说明这些表的主键情况，不展开）。

**面试怎么问（4.12 整节）**

1. **Flink 的 exactly-once 是指每条数据只处理一次吗？**
   要点：不是。是状态一致性，故障后数据会被重放、物理上处理多次，但状态先回滚，所以影响只算一次。端到端还要 Sink 配合。
2. **如何实现端到端 exactly-once？**
   要点：Source 可重放 + checkpoint EXACTLY_ONCE + Sink 幂等或事务。讲 2PC 流程（preCommit 在 barrier、commit 在 notifyCheckpointComplete），以及 commit 幂等、事务超时。
3. **写 Kafka 怎么保证 exactly-once？有哪些坑？**
   要点：KafkaSink EXACTLY_ONCE + transactionalIdPrefix 唯一 + transaction.timeout.ms 合理（≤ broker 15 分钟上限，> checkpoint 间隔）+ 下游 read_committed；可见延迟 = checkpoint 间隔；残留事务阻塞 LSO。

---

## 4.13 本章面试速答清单

下面是本章高频题的一句话版本，适合面试前快速过一遍。

| # | 问题 | 一句话答案 |
|---|---|---|
| 1 | 什么是状态 | 算子处理过程中需要记住的中间结果，包括 Source 位点 |
| 2 | Keyed State 有几种 | Value、List、Map、Reducing、Aggregating；按 key 隔离，keyBy 后才能用 |
| 3 | RocksDB 下 MapState vs ValueState<Map> | MapState 每条目一行、O(1)；ValueState<Map> 整体序列化、O(N) |
| 4 | Operator State 重分配 | even-split 平均切；union 每个实例拿全量 |
| 5 | Broadcast State 为什么只读 | 主流数据只到一个实例，改了会让各副本不一致 |
| 6 | Key Group | key → KG 固定（maxParallelism 个），KG → 子任务按区间分；改 maxParallelism 不兼容 |
| 7 | TTL 坑 | 只支持处理时间；按条目过期；过期不等于删除；开关 TTL 不兼容 |
| 8 | 状态后端怎么选 | 小状态低延迟 HashMap；大状态、长 TTL、要增量用 RocksDB |
| 9 | 旧后端对应 | Memory=HashMap+JM 存储；Fs=HashMap+FS 存储；RocksDB=EmbeddedRocksDB+FS 存储 |
| 10 | RocksDB 原理 | LSM：MemTable → SST → compaction；读走 MemTable、BlockCache、各层 SST |
| 11 | RocksDB 被 YARN 杀 | native 内存超容器限制；托管内存是软上限；加 jvm-overhead、减 slot |
| 12 | Checkpoint 原理 | Chandy-Lamport 变体 ABS：barrier 注入、对齐、快照、ack、写 _metadata、通知完成 |
| 13 | 对齐的作用 | 让状态恰好对应 barrier 那条线；不对齐就会混入 barrier 后的数据 → at-least-once |
| 14 | 同步/异步阶段 | 同步：flush + 快照准备（COW / 硬链接 SST），阻塞处理；异步：上传 DFS |
| 15 | 非对齐 checkpoint | barrier 越过在途数据，在途数据入快照；解决反压下对齐慢；快照大、恢复慢 |
| 16 | 增量 checkpoint | 只传新 SST；shared 目录 + 引用计数；只 RocksDB；不加快恢复 |
| 17 | changelog | 持续上传变更日志 + 周期物化；checkpoint 快且稳；存储和恢复有代价 |
| 18 | minPause | 防止 checkpoint 首尾相连 |
| 19 | _metadata | 完成标志 + 所有状态句柄；没有它的 chk-N 不能恢复 |
| 20 | Checkpoint vs Savepoint | 自动/手动；故障恢复/运维；Flink 管理/用户管理；可增量/默认 canonical 全量 |
| 21 | uid | 状态按 OperatorID 匹配；不设 uid 改拓扑后 ID 变，状态丢失或恢复失败 |
| 22 | allowNonRestoredState | 跳过找不到对应算子的状态；会静默丢状态 |
| 23 | 状态演进 | POJO 可加删字段不可改类型；Avro 按 Avro 规则；Kryo 不支持；key 不支持 |
| 24 | 重启策略 | fixed-delay（次数累计）、failure-rate、exponential-delay（1.19 起默认）、none |
| 25 | region failover | 只重启 pipelined region；有 keyBy 的流作业等于 full |
| 26 | local recovery | 本地留副本，任务回到原 TM 时免下载；TM 挂了无效 |
| 27 | exactly-once 含义 | 状态一致（effectively-once），不是物理上只处理一次 |
| 28 | 端到端 EO | Source 可重放 + checkpoint EO + Sink 幂等/事务 |
| 29 | 2PC | barrier 时 preCommit，checkpoint 完成后 commit；commit 幂等；事务超时要够长 |
| 30 | Kafka EO | EXACTLY_ONCE + 唯一 transactionalIdPrefix + 事务超时 + 下游 read_committed |

> **结合项目的一段话总结（面试自我介绍可用）**：我们的实时作业基于 Flink 1.20 DataStream，跑在 YARN Application 模式上。状态后端是 RocksDB，开了增量 checkpoint，存在 S3，间隔 3 分钟、超时 180 秒、minPause 30 秒，保留 3 个，取消时保留。VPP 这类有聚合和去重的作业用 EXACTLY_ONCE，设备数据和日志类用 AT_LEAST_ONCE。去重用 MapState 加 90 天 TTL，最新状态用 ValueState。下游 StarRocks 主键模型，Stream Load 用 label 做幂等，靠主键 upsert 吸收重放，所以端到端走的是「可重放 Source + checkpoint + 幂等 Sink」这条路，而不是两阶段提交。故障恢复上，Flink 内部是固定延迟重启 6 次，外部有脚本兜底：从 S3 找最新的、带 _metadata 的 checkpoint 恢复，找不到就报错，不会全新启动，避免 CDC 重跑全量。已知的改进点有三个：部分作业没设 uid 而启动参数带了 allowNonRestoredState，有静默丢状态的风险；可容忍 checkpoint 失败次数是 0，对 S3 抖动比较敏感；TTL 没有显式配置清理策略、Kafka Sink 没有设置投递保证。


---

# 第5章 Flink SQL、CDC 与连接器

> 本章以 **Flink 1.20**、**Flink CDC 3.x** 为准。
> 架构运行时、DataStream 算子、时间窗口原理、状态容错原理、调优运维在其他章，本章只讲 SQL 层、CDC 和连接器。
> 不确定的参数或行为标注「（待确认）」，面试前建议对照官方文档再核一遍。

本章结构：

```text
5.1 Table API 与 SQL 架构        5.6 聚合优化
5.2 动态表与 Changelog           5.7 UDF
5.3 DDL 与时间属性               5.8 SQL 作业的状态兼容
5.4 常见查询                     5.9 Flink CDC
5.5 Join 全家                    5.10 连接器与格式
                                 5.11 面试专题：为什么不用 Flink SQL
```

---

## 5.1 Table API 与 SQL 架构

### 5.1.1 从 SQL 到作业：Calcite 解析、优化、代码生成

**是什么**

Flink SQL 是一层“翻译器”。
你写声明式的 SQL，Flink 把它翻译成 DataStream 那一层的算子（Transformation），最后和手写 DataStream 作业一样跑。
类比：SQL 像点菜，DataStream 像自己下厨。点菜省事，但厨房怎么做由“厨师”（优化器）决定。

**原理**

Flink 用 Apache Calcite 做 SQL 解析和优化，自己扩展了大量流式规则（这套 planner 早期叫 Blink planner，1.14 起是唯一 planner）。

```text
 SQL 文本 / Table API 调用
        │
        ▼
 ① Parse     Calcite 解析成 SqlNode（语法树）
        │
        ▼
 ② Validate  结合 Catalog 校验表、字段、类型、函数
        │
        ▼
 ③ Convert   SqlNode → RelNode（关系代数逻辑计划）
        │
        ▼
 ④ Optimize  逻辑优化（谓词下推、投影裁剪、子查询改写……，规则驱动）
             物理优化（选择具体实现：Join 类型、聚合策略、是否两阶段……，代价驱动）
             流式特有：推导 ChangelogMode（是否产生 -U/+U）、mini-batch 插入、watermark 推导
        │
        ▼
 ⑤ ExecNode  物理计划 → ExecNode 图（也是 Compiled Plan 序列化的对象）
        │
        ▼
 ⑥ Translate ExecNode → Transformation；
             表达式、聚合函数等用代码生成（Codegen，生成 Java 源码，Janino 运行时编译）
        │
        ▼
 StreamGraph → JobGraph → 提交到集群（之后和 DataStream 作业一样）
```

几个要点：
- **代码生成**：把 `a + b > 10` 这种表达式直接生成 Java 类，避免解释执行和虚函数调用，性能接近手写。
- **二进制数据结构**：内部用 `RowData`（如 `BinaryRowData`），不是 `Row`，按内存布局直接读写，减少序列化。
- **ChangelogMode 推导**：优化器会推导每个算子输出的是 insert-only 还是带更新的流，决定下游要不要处理回撤。
- 用 `EXPLAIN` 可以看到抽象语法树、优化后的逻辑计划、物理计划。

**怎么用**

```sql
EXPLAIN PLAN FOR
SELECT user_id, COUNT(*) FROM orders GROUP BY user_id;

-- 显示 changelog 模式和估算信息
EXPLAIN CHANGELOG_MODE, ESTIMATED_COST
SELECT user_id, COUNT(*) FROM orders GROUP BY user_id;
```

**常见坑**
- SQL 算子的 uid 由优化器生成，改了 SQL，计划可能变，savepoint 就对不上（见 5.8）。
- 生成的类太大时，可能触发 JVM 单方法 64KB 限制。Flink 有代码拆分机制（`table.generated-code.max-length`，待确认默认值），字段特别多的宽表要留意。
- `EXPLAIN` 是排查“为什么这里出现回撤 / 为什么没走两阶段聚合”的第一工具，面试可以主动提。

> **结合项目**：本项目业务作业以 DataStream API 为主，没有用 Flink SQL 写业务逻辑，因此没有经过 Calcite 优化这条链路。理解这条链路，主要用于回答“为什么不用 Flink SQL”（见 5.11）。

**面试怎么问**
1. **Flink SQL 是怎么执行的？**
   要点：Calcite 解析 → 校验 → 转 RelNode → 规则 + 代价优化 → ExecNode → Transformation → 代码生成 → 和 DataStream 一样调度执行。
2. **SQL 和 DataStream 性能谁好？**
   要点：SQL 有代码生成、二进制行格式、MiniBatch、两阶段聚合等自动优化，常规场景不比手写差；复杂业务逻辑、精细状态控制时 DataStream 更灵活。

---

### 5.1.2 TableEnvironment

**是什么**

TableEnvironment 是 Table API / SQL 的入口。
它负责：注册 Catalog、表、函数；执行 SQL；把 Table 转成作业提交。

**原理**

```text
TableEnvironment（纯 SQL / Table API，可流可批）
     └── StreamTableEnvironment（多了和 DataStream 互转的能力，依赖 StreamExecutionEnvironment）

TableEnvironment 内部持有：
  CatalogManager   管理 Catalog / Database / Table
  FunctionCatalog  管理函数
  TableConfig      各种 table.* 配置
  Planner          把 Table 翻译成 Transformation
```

**怎么用**

```java
// 纯 SQL 作业
TableEnvironment tEnv = TableEnvironment.create(
        EnvironmentSettings.inStreamingMode());

// 需要和 DataStream 混用
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
StreamTableEnvironment tEnv2 = StreamTableEnvironment.create(env);

// 配置
tEnv.getConfig().set("table.exec.state.ttl", "1 d");
tEnv.getConfig().set("table.exec.mini-batch.enabled", "true");

// 执行
tEnv.executeSql("CREATE TABLE ...");
TableResult r = tEnv.executeSql("INSERT INTO sink SELECT ...");

// 多条 INSERT 合并成一个作业（共享 source）
StatementSet set = tEnv.createStatementSet();
set.addInsertSql("INSERT INTO sink_a SELECT ... FROM src");
set.addInsertSql("INSERT INTO sink_b SELECT ... FROM src");
set.execute();
```

SQL Client 里对应写法：

```sql
EXECUTE STATEMENT SET
BEGIN
  INSERT INTO sink_a SELECT ... FROM src;
  INSERT INTO sink_b SELECT ... FROM src;
END;
```

**常见坑**
- 每条 `executeSql("INSERT ...")` 都会单独提交一个作业。多个 INSERT 想共用一个 source，要用 StatementSet。
- `StreamTableEnvironment` 和 DataStream 混用时，最后既有 `executeSql` 又有 `env.execute()`，容易提交出两个作业。混用时一般通过 `toDataStream` 等转回来，最后统一 `env.execute()`。

> **结合项目**：本章未涉及。项目作业由 `StreamExecutionEnvironment` 构建，没有用 TableEnvironment 写业务。

**面试怎么问**
1. **TableEnvironment 和 StreamTableEnvironment 区别？**
   要点：后者可以和 DataStream 互转；纯 SQL 用前者即可。
2. **一个 SQL 作业写多个 sink 怎么办？**
   要点：StatementSet，source 只读一次，优化器还会复用公共子计划。

---

### 5.1.3 Catalog

**是什么**

Catalog 是“元数据字典”。
它存库、表、视图、函数的定义。类比 Hive Metastore：表结构存一处，所有作业都能用。

**原理**

```text
       catalog              database             object
  ┌──────────────┐     ┌───────────────┐     ┌──────────────┐
  │ default_     │ ──▶ │ default_      │ ──▶ │ 表 / 视图 /  │
  │ catalog      │     │ database      │     │ 函数         │
  └──────────────┘     └───────────────┘     └──────────────┘
  三段式全名：catalog.database.table
```

常见实现：

| Catalog | 存在哪 | 特点 |
|---|---|---|
| GenericInMemoryCatalog | 内存 | 默认（`default_catalog`）；作业结束元数据就没了；每个作业都要重写 DDL |
| HiveCatalog | Hive Metastore | 持久化；既能存 Hive 表，也能存 Kafka 等 Flink 表（以属性形式存）；可读写 Hive 表 |
| JdbcCatalog | MySQL / PostgreSQL 等 | 直接映射库里已有的表，免写 DDL，一般只读元数据 |
| Paimon / Iceberg Catalog | 湖存储 + 文件系统或 Metastore | 湖仓场景主流 |

1.18 起有 Catalog Store（把 Catalog 自身的配置持久化），1.20 引入了 Materialized Table（物化表，待确认细节），都是往“统一元数据”方向走。

**怎么用**

```sql
CREATE CATALOG my_hive WITH (
  'type' = 'hive',
  'hive-conf-dir' = '/opt/hive/conf'
);
USE CATALOG my_hive;
SHOW DATABASES;

-- 临时表只在当前会话有效，不落 Catalog
CREATE TEMPORARY TABLE tmp_src (...) WITH (...);
```

**常见坑**
- 用内存 Catalog 时，每个作业都要重复写 Kafka 表 DDL，表结构改了要改所有作业。
- HiveCatalog 里存的 Flink 表（如 Kafka 表），Hive 本身查不了，只是借 Metastore 存元数据。
- 临时表（TEMPORARY）优先级高于同名持久表，会“遮住”持久表。

> **结合项目**：本项目未涉及。

**面试怎么问**
1. **Flink 的 Catalog 有哪些？HiveCatalog 有什么用？**
   要点：内存 / Hive / JDBC / 湖格式 Catalog；HiveCatalog 用于元数据持久化、复用 DDL、读写 Hive 表。

---

### 5.1.4 DataStream 与 Table 互转

**是什么**

DataStream 和 Table 可以互相转换。
典型用法：复杂逻辑用 DataStream，标准聚合 / Join 用 SQL，两者拼在一个作业里。

**原理**

```text
            fromDataStream          （insert-only 流 → 表）
DataStream ───────────────────▶ Table
            fromChangelogStream     （带 RowKind 的 Row 流 → 动态表）

            toDataStream            （仅支持 insert-only 表）
Table ─────────────────────────▶ DataStream
            toChangelogStream       （任意表 → 带 RowKind 的 Row 流）
```

- `fromDataStream`：把普通流当成只追加的表。可以通过 `Schema` 声明 rowtime 和 watermark（可沿用 DataStream 上已有的 watermark：`SOURCE_WATERMARK()`）。
- `fromChangelogStream`：输入是 `DataStream<Row>`，每个 Row 带 `RowKind`。可以指定 `ChangelogMode`（如 upsert 模式需要主键）。
- `toChangelogStream`：输出 `DataStream<Row>`，用 `row.getKind()` 区分 +I / -U / +U / -D。
- `toAppendStream` / `toRetractStream` 是旧 API，已标记废弃。

**怎么用**

```java
StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);

// 1. DataStream → Table，并声明事件时间
DataStream<Order> orders = ...; // 已经 assignTimestampsAndWatermarks
Table t = tEnv.fromDataStream(orders,
        Schema.newBuilder()
              .columnByMetadata("rowtime", "TIMESTAMP_LTZ(3)")
              .watermark("rowtime", "SOURCE_WATERMARK()")
              .build());
tEnv.createTemporaryView("orders", t);

// 2. 聚合（会产生更新）
Table agg = tEnv.sqlQuery(
        "SELECT user_id, COUNT(*) AS cnt FROM orders GROUP BY user_id");

// 3. Table → changelog 流
DataStream<Row> changelog = tEnv.toChangelogStream(agg);
changelog.process(new ProcessFunction<Row, String>() {
    @Override
    public void processElement(Row row, Context ctx, Collector<String> out) {
        switch (row.getKind()) {
            case INSERT:
            case UPDATE_AFTER:  out.collect("upsert " + row); break;
            case UPDATE_BEFORE: /* 可忽略 */ break;
            case DELETE:        out.collect("delete " + row); break;
        }
    }
});

// 4. changelog 流 → Table（upsert 模式，需要主键）
DataStream<Row> cdc = ...; // Row 上已设置 RowKind
Table dim = tEnv.fromChangelogStream(cdc,
        Schema.newBuilder().primaryKey("id").build(),
        ChangelogMode.upsert());
```

**常见坑**
- 对聚合结果调用 `toDataStream` 会直接报错，因为它只接受 insert-only 表，要用 `toChangelogStream`。
- `fromDataStream` 不声明时间属性，SQL 里就没法开事件时间窗口。
- POJO 字段顺序和 Table 列顺序不一定一致，最好显式 `Schema` 或 `select` 指定。

> **结合项目**：本项目业务作业以 DataStream 为主，没有 Table 互转。若要改造，比如“汇总作业的去重计数”可以 `fromDataStream` 后用 SQL 的 `COUNT(DISTINCT)`，再 `toChangelogStream` 写 StarRocks，借用 SQL 自带的撤回和引用计数（见 5.6.4）。这是改造思路，不是现状。

**面试怎么问**
1. **聚合结果怎么转回 DataStream？**
   要点：`toChangelogStream`，按 RowKind 处理；`toDataStream` 只支持 insert-only。
2. **DataStream 和 SQL 能混用吗？什么场景？**
   要点：能；复杂预处理 / 自定义 source 用 DataStream，标准聚合 / Join 用 SQL；注意时间属性传递。

---

## 5.2 动态表与 Changelog

### 5.2.1 动态表与持续查询

**是什么**

批处理里，表是静止的，查询跑一次就结束。
流处理里，表是**不断变化**的（动态表），查询**一直在跑**（持续查询），结果表也跟着变。
类比：批是拍照片，流是看监控录像，结果随画面实时更新。

**原理**

```text
   流                动态表（输入）        持续查询           动态表（结果）         流
 ───────▶  ┌────────────────────┐   ┌──────────────┐   ┌────────────────────┐  ───────▶
 事件 1,2,3 │ 每来一条就“插入”一行 │──▶│ SELECT ...   │──▶│ 结果随输入不断变化  │  changelog
           └────────────────────┘   │ GROUP BY ... │   └────────────────────┘  （+I/-U/+U/-D）
                                    └──────────────┘
```

核心等价关系：**流 ⇔ 表的变更日志（changelog）**。
- 流可以“回放”成一张表（不断 apply 变更）。
- 表的每次变化也可以写成一条变更记录，变成流。

这就是“流表二象性”。Flink SQL 的所有算子，本质都是“输入 changelog → 输出 changelog”。

**怎么用**

```sql
-- 输入：点击流（只追加）
-- 持续查询：每个用户的点击数，结果会不断更新
SELECT user_id, COUNT(url) AS cnt
FROM clicks
GROUP BY user_id;
```

```text
输入            结果表变化                 输出 changelog
(Mary,./home)   Mary:1                    +I(Mary,1)
(Bob,./cart)    Mary:1, Bob:1             +I(Bob,1)
(Mary,./prod)   Mary:2, Bob:1             -U(Mary,1)  +U(Mary,2)
```

**常见坑**
- 持续查询的结果不是“最终值”，是“到目前为止的值”，下游必须能处理更新。
- 结果的正确性依赖状态，状态无限增长是 SQL 作业最常见的问题（见 5.4.1 TTL）。

> **结合项目**：项目汇总作业里“分组变化时先 delete 旧分组、再 insert 新分组”，本质就是在 DataStream 里手工实现了一套 changelog 语义，思路和动态表一致。

**面试怎么问**
1. **什么是动态表？什么是流表二象性？**
   要点：表随时间变化；流是表的 changelog，表是流的物化；持续查询把输入 changelog 变成输出 changelog。

---

### 5.2.2 RowKind：+I、-U、+U、-D

**是什么**

changelog 里每条记录都带一个“动作标记”，叫 RowKind。

| RowKind | 简写 | 含义 |
|---|---|---|
| INSERT | +I | 新增一行 |
| UPDATE_BEFORE | -U | 更新前的旧值（撤回旧值） |
| UPDATE_AFTER | +U | 更新后的新值 |
| DELETE | -D | 删除一行 |

**原理**

一次“更新”可以有两种表达方式：

```text
方式 A（retract 风格）：-U(Mary,1)  +U(Mary,2)    先撤回旧值，再发新值
方式 B（upsert 风格）：            +U(Mary,2)    只发新值，靠主键覆盖
```

- -U 存在的意义：下游如果不是按主键覆盖，而是“累加”（比如再做一次 SUM），必须知道旧值，才能先减掉。
- 如果下游是按主键覆盖（比如写主键表），-U 就多余了，优化器会尽量省掉（这叫 upsert 化，能减少一半消息）。

**怎么用**

```java
Row row = Row.ofKind(RowKind.UPDATE_AFTER, "Mary", 2L);
RowKind kind = row.getKind();
```

**常见坑**
- `-U` 和 `+U` 是两条独立消息，可能被分到不同分区，乱序时下游结果会错。所以 changelog 流在 shuffle 时要按主键分区。
- 写 Kafka 普通 `json` 格式时，RowKind 信息会丢失；要么用 `upsert-kafka`，要么用 `debezium-json` / `canal-json` 这种 changelog 格式。

> **结合项目**：项目里自定义的 CDC JSON 用 `op` 字段表达动作，配合 before / data 两个镜像；下游写 StarRocks 时用 `__op` 区分 upsert 和 delete。这和 RowKind 是同一个思想，只是自己定义的协议。

**面试怎么问**
1. **RowKind 有哪几种？为什么要有 -U？**
   要点：四种；-U 用于让下游撤回旧值，对非幂等的累加计算是必须的；按主键覆盖的 sink 可以不要 -U。

---

### 5.2.3 append-only 流、retract 流、upsert 流

**是什么**

按“流里含哪些 RowKind”，Flink 把动态表转成流分三类：

| 类型 | 包含的消息 | 需要主键吗 | 例子 |
|---|---|---|---|
| append-only | 只有 +I | 否 | 日志、点击流、窗口聚合结果 |
| retract | +I、-U、+U、-D（更新 = 撤回 + 新增） | 否 | 无主键的聚合结果 |
| upsert | +I、+U、-D（没有 -U） | 是（唯一键） | 写 upsert-kafka、写主键表 |

**原理**

```text
            同一次更新 Mary: 1 → 2

retract 流:  -U(Mary,1) ──▶ +U(Mary,2)      2 条消息，下游自己能算出差值
upsert  流:              +U(Mary,2)        1 条消息，下游按 key=Mary 覆盖

append 流:  不允许出现更新；出现了就报错
            "Table sink doesn't support consuming update changes ..."
```

优化器会根据 sink 能接受的模式（`ChangelogMode`）倒推：
- sink 只接受 insert-only，而上游有更新 → 编译期直接报错。
- sink 是 upsert 模式且声明了主键 → 上游可以不产生 -U，减少消息量。
- 上游是 upsert 流，而下游算子需要 -U（比如再聚合）→ Flink 会插入 **ChangelogNormalize** 算子，把每个 key 的最新值存进状态，补出 -U。这个算子有状态，开销不小。

**怎么用**

```sql
-- 看每个算子的 changelog 模式
EXPLAIN CHANGELOG_MODE
SELECT user_id, COUNT(*) FROM clicks GROUP BY user_id;
-- 输出里会有 changelogMode=[I,UB,UA] 这样的信息
```

**常见坑**
- 读 `upsert-kafka` 或 CDC 表后接聚合，会出现 ChangelogNormalize，状态大小 ≈ 全量 key 数。要配 TTL 或接受这部分状态。
- sink 主键和查询的 group key 不一致时，优化器可能插入 `SinkUpsertMaterializer` 算子来保证正确性，这个算子状态也会很大（可通过 `table.exec.sink.upsert-materialize` 控制，待确认取值）。

> **结合项目**：项目写 StarRocks 主键模型，本质就是 upsert 语义：同主键覆盖、`__op` 标记删除，不需要 -U。这也是主键模型适合实时写入的原因。

**面试怎么问**
1. **retract 流和 upsert 流有什么区别？**
   要点：retract 用 -U/+U 两条，不需要主键；upsert 只发新值，需要唯一键；upsert 消息量少，但对 sink 有要求。
2. **ChangelogNormalize 是什么？**
   要点：upsert 源转成完整 changelog 时补 -U 的有状态算子，状态 ≈ key 数；读 upsert-kafka / 部分 CDC 场景会出现。

---

### 5.2.4 什么查询会产生回撤

**是什么**

“回撤”就是输出里出现 -U / -D。
产生回撤的根本原因：**之前已经输出的结果，被后来的数据改变了**。

**原理**

| 查询 | 是否产生更新 | 原因 |
|---|---|---|
| 简单过滤、投影 | 否（输入 append 则输出 append） | 一进一出 |
| 无窗口的 GROUP BY 聚合 | **是** | 每来一条，组的结果就变 |
| 窗口 TVF 聚合 | 否 | 窗口结束才输出一次 |
| OVER 窗口 | 否 | 每行输出一次，不改历史 |
| Regular Join（inner，输入都是 append） | 否 | 只新增匹配 |
| Regular Join（outer） | **是** | 先输出补 NULL 的行，匹配到后要撤回它 |
| Interval Join | 否 | 时间范围确定后不再变化（outer 时由 watermark 触发补 NULL） |
| Top-N | **是** | 名次变化 |
| 去重保留最后一条 / 事件时间去重 | **是** | 后来的数据替换先前的 |
| 去重保留第一条（处理时间） | 否 | 第一条定下来就不变 |
| 输入本身是 CDC / upsert 流 | **是** | 源头就有更新删除 |

经验口诀：**“改历史就有回撤；窗口和时间范围能封口就没有”**。

**怎么用**

```sql
-- 外连接产生回撤的例子
SELECT o.id, p.amount
FROM orders o LEFT JOIN payments p ON o.id = p.order_id;
-- 订单先到：+I(1, NULL)
-- 支付后到：-D(1, NULL)  +I(1, 100)
```

**常见坑**
- 回撤会级联放大：上游一次更新，下游每一层聚合都要“撤回 + 新增”，消息量翻倍。
- 多层聚合（先按用户聚合，再按地区聚合）是回撤的高发区，记得开 MiniBatch 减少中间更新（见 5.6）。

> **结合项目**：项目汇总作业里，设备分组变化时“先 delete 旧分组、再 insert 新分组”，就是手工实现的回撤：旧分组要减掉、新分组要加上。区别是 SQL 的回撤由引擎保证，手写版本要自己处理引用计数等细节。

**面试怎么问**
1. **哪些 SQL 会产生回撤？怎么避免？**
   要点：非窗口聚合、outer join、Top-N、去重保留最后一条、CDC 源；尽量用窗口 TVF、Interval Join、处理时间保留第一条，sink 用 upsert 模式减少 -U。

---

## 5.3 DDL 与时间属性

### 5.3.1 WATERMARK 定义与事件时间属性

**是什么**

在 DDL 里声明“哪一列是事件时间、允许乱序多久”。
声明后，这一列就成了**时间属性**，可以用来开事件时间窗口、做 Interval Join、Temporal Join。

**原理**

```text
CREATE TABLE ... (
  ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND   ← 声明 ts 为 rowtime；watermark = 已见最大 ts - 5s
)

source 读数据 ──▶ 计算 watermark 表达式 ──▶ 周期性发出 watermark（默认周期同 DataStream 的 autoWatermarkInterval）
```

- 事件时间列类型必须是 `TIMESTAMP(3)` 或 `TIMESTAMP_LTZ(3)`。
- 如果原始字段是毫秒数（BIGINT），先用计算列转换：`TO_TIMESTAMP_LTZ(ts_ms, 3)`。
- 1.18 起支持在 DDL 的 WITH 里配 watermark 对齐、空闲检测等（`scan.watermark.idle-timeout`、`scan.watermark.alignment.group` 等，待确认），也可以全局配 `table.exec.source.idle-timeout`。

**怎么用**

```sql
CREATE TABLE orders (
  order_id   STRING,
  user_id    STRING,
  amount     DECIMAL(10, 2),
  ts_ms      BIGINT,
  ts AS TO_TIMESTAMP_LTZ(ts_ms, 3),                -- 计算列
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND     -- 事件时间 + 5 秒乱序
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'g1',
  'scan.startup.mode' = 'group-offsets',
  'format' = 'json'
);
```

**常见坑**
- Kafka 某些分区没数据，watermark 不推进，窗口永不触发。要配空闲超时（`table.exec.source.idle-timeout`）。
- 时间属性经过某些操作（比如非窗口聚合后）会变成普通 TIMESTAMP，后面就不能再开事件时间窗口了。
- `TIMESTAMP` 与 `TIMESTAMP_LTZ` 混用导致 8 小时偏差（见 5.9.9 时区）。

> **结合项目**：本项目以 DataStream 方式定义 WatermarkStrategy，不在 DDL 中定义；SQL DDL 写法本项目未涉及。

**面试怎么问**
1. **Flink SQL 怎么定义事件时间？**
   要点：`WATERMARK FOR col AS col - INTERVAL ...`；列类型 TIMESTAMP(3)/LTZ(3)；BIGINT 先用计算列转；空闲分区配 idle-timeout。

---

### 5.3.2 PROCTIME() 与计算列

**是什么**

- **计算列**：不在原始数据里，由表达式算出来的虚拟列，比如 `amount * 2`、`TO_TIMESTAMP_LTZ(ts, 3)`。
- **处理时间属性**：用 `PROCTIME()` 声明的计算列，表示“机器当前时间”。Lookup Join 必须用它。

**原理**

```text
原始字段 ──▶ 读取时按表达式实时计算 ──▶ 计算列（不存储，不写入 sink）
PROCTIME() ──▶ 返回 TIMESTAMP_LTZ(3)，取当前系统时间
```

- 计算列是虚拟的。表作为 sink 时，计算列不参与写入。
- `PROCTIME()` 不需要 watermark。

**怎么用**

```sql
CREATE TABLE orders (
  order_id STRING,
  amount   DECIMAL(10, 2),
  cost AS amount * 0.9,        -- 普通计算列
  proc_time AS PROCTIME()      -- 处理时间属性
) WITH (...);

-- Lookup Join 用处理时间
SELECT o.order_id, d.name
FROM orders AS o
JOIN dim_user FOR SYSTEM_TIME AS OF o.proc_time AS d
ON o.user_id = d.id;
```

**常见坑**
- 处理时间结果不可重放：作业回溯历史数据时，所有数据的 proctime 都是“现在”，窗口结果和当初不同。
- 计算列里调用非确定性函数（如 `NOW()`），在有更新的流里可能导致撤回对不上（非确定性更新问题，Flink 1.16 起有 `table.optimizer.non-deterministic-update.strategy` 检查，待确认）。

> **结合项目**：本项目未涉及（项目维表关联走 DataStream 实现）。

**面试怎么问**
1. **计算列能写到 sink 吗？PROCTIME 有什么用？**
   要点：计算列是虚拟列不写入；PROCTIME 用于处理时间窗口和 Lookup Join。

---

### 5.3.3 METADATA 列

**是什么**

连接器除了数据本身，还带一些“附加信息”：Kafka 的 topic、partition、offset、消息时间戳、headers；CDC 的库名、表名、操作时间等。
METADATA 列就是把这些附加信息读成表的列。

**原理**

```text
Kafka Record:
  ┌──────────┬───────────┬────────┬───────────┬─────────┬────────────┐
  │ topic    │ partition │ offset │ timestamp │ headers │ key/value  │
  └──────────┴───────────┴────────┴───────────┴─────────┴────────────┘
       │          │          │          │                    │
       ▼          ▼          ▼          ▼                    ▼
   METADATA   METADATA   METADATA   METADATA             普通物理列
```

- `VIRTUAL` 表示只读：作为 sink 时不写回。
- 不加 `VIRTUAL` 的元数据列，在 sink 端是可写的（比如写 Kafka 的 timestamp、headers）。
- 元数据的 key 名称由连接器定义，各连接器不同。

**怎么用**

```sql
CREATE TABLE kafka_src (
  `topic`     STRING          METADATA VIRTUAL,
  `partition` INT             METADATA VIRTUAL,
  `offset`    BIGINT          METADATA VIRTUAL,
  `event_ts`  TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
  id STRING,
  name STRING
) WITH ('connector' = 'kafka', ...);

-- MySQL CDC 源上的元数据（以连接器文档为准）
CREATE TABLE mysql_src (
  db_name    STRING           METADATA FROM 'database_name' VIRTUAL,
  table_name STRING           METADATA FROM 'table_name' VIRTUAL,
  op_ts      TIMESTAMP_LTZ(3) METADATA FROM 'op_ts' VIRTUAL,
  id INT,
  name STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH ('connector' = 'mysql-cdc', ...);
```

**常见坑**
- 元数据 key 写错不会自动容错，会直接报错，要查对应连接器文档。
- Kafka 的 `timestamp` 是消息时间（生产时间或 broker 追加时间），不一定是业务时间。

> **结合项目**：本项目未涉及（项目在自定义 JSON 里直接携带所需字段）。

**面试怎么问**
1. **怎么在 SQL 里拿到 Kafka 的 offset 和 partition？**
   要点：METADATA 列；只读加 VIRTUAL；key 名以连接器文档为准。

---

### 5.3.4 PRIMARY KEY NOT ENFORCED

**是什么**

在 Flink 表上声明主键，但 Flink **不负责校验唯一性**，只当作“提示信息”。
`NOT ENFORCED` 是必须写的，Flink 不支持 ENFORCED 模式。

**原理**

主键在 Flink 里的作用：

```text
              ┌──────────────────────────────────────────────┐
              │ PRIMARY KEY (id) NOT ENFORCED                │
              └──────────────────────────────────────────────┘
                 │              │               │             │
                 ▼              ▼               ▼             ▼
       sink 走 upsert 模式   upsert-kafka   Temporal Join   优化器推导唯一键
       （JDBC ON DUPLICATE  必须有主键     版本表必须有    （省掉 -U、选择更省
        KEY UPDATE 等）     作为 Kafka key  主键            状态的算子实现）
```

- Flink 相信你声明的主键是唯一的。如果数据其实不唯一，结果就会错，Flink 不会报错。

**怎么用**

```sql
CREATE TABLE user_sink (
  user_id STRING,
  cnt     BIGINT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://host:3306/db',
  'table-name' = 'user_cnt'
);
```

**常见坑**
- Flink 主键和目标库的主键 / 唯一索引不一致，会写出重复数据或覆盖错行。
- 写 JDBC 时不声明主键，就是 append 模式，上游有更新会编译报错。

> **结合项目**：项目写 StarRocks 主键模型，主键唯一性由 StarRocks 保证；Flink 侧用自定义 Stream Load 写入，不涉及 SQL DDL 中的主键声明。

**面试怎么问**
1. **为什么是 NOT ENFORCED？主键有什么用？**
   要点：Flink 不管存储，无法校验唯一性；主键用于 upsert sink、upsert-kafka、版本表和优化器推导。

---

## 5.4 常见查询

### 5.4.1 分组聚合与 State TTL

**是什么**

不带窗口的 `GROUP BY`，结果随数据持续更新。
因为“永远不知道某个 key 还会不会再来数据”，所以每个 key 的聚合状态默认**永久保存**。
State TTL 就是给这些状态设一个“过期时间”，长期不访问就清掉。

**原理**

```text
            keyBy(group key)
 input ──────────────────────▶ GroupAggFunction
                                 │
                                 │ 每个 key 一个累加器（ValueState）
                                 │ 来一条：读累加器 → accumulate/retract → 写回
                                 │ 输出：首次 +I，之后 -U 旧值 / +U 新值
                                 ▼
                               output
State TTL（table.exec.state.ttl）：
   key 超过 TTL 没被访问 → 状态被清除 → 之后再来数据，当作全新 key 从 0 开始算
```

- `table.exec.state.ttl` 默认 0，表示永不过期。
- 1.18 起可以用 `STATE_TTL` hint 给单个 Join / 聚合算子设 TTL，不用全局一刀切（FLIP-292）。
- 也可以通过 Compiled Plan 修改单个算子的 TTL（见 5.8）。

**怎么用**

```sql
SET 'table.exec.state.ttl' = '36 h';

SELECT DATE_FORMAT(ts, 'yyyy-MM-dd') AS dt, shop_id, SUM(amount) AS gmv
FROM orders
GROUP BY DATE_FORMAT(ts, 'yyyy-MM-dd'), shop_id;

-- 1.18+：只给这个聚合设 TTL
SELECT /*+ STATE_TTL('orders' = '1d') */ user_id, COUNT(*)
FROM orders
GROUP BY user_id;
```

**常见坑**
- TTL 太短：key 过期后再来数据，累计值从 0 开始，结果“变小”，而且不会报错。
- TTL 太长或不设：状态无限增长，checkpoint 越来越慢。
- 按天聚合时，TTL 要大于一天加上迟到时间，常设 25~36 小时。
- TTL 基于处理时间，不是事件时间。回溯历史数据时要注意。

> **结合项目**：项目的汇总作业用 DataStream 手工维护状态，没有用 SQL 分组聚合，`table.exec.state.ttl` 本项目未涉及。状态清理策略属于状态章内容。

**面试怎么问**
1. **Flink SQL 分组聚合的状态会无限增长吗？怎么办？**
   要点：会；配 `table.exec.state.ttl` 或 1.18+ 的 STATE_TTL hint；按天的聚合可以改窗口 TVF（窗口结束自动清状态）。
2. **TTL 过期会带来什么问题？**
   要点：结果从 0 重算，数据不准且无报错；TTL 要覆盖业务周期 + 迟到时间。

---

### 5.4.2 去重：ROW_NUMBER = 1

**是什么**

按某个 key 只保留一条记录：第一条或最后一条。
Flink 没有专门的去重语法，用 `ROW_NUMBER() ... WHERE rn = 1` 这种写法，优化器会识别成专门的 Deduplicate 算子。

**原理**

```text
ROW_NUMBER() OVER (PARTITION BY k ORDER BY <时间属性> ASC|DESC) = 1

  ORDER BY proctime ASC   → 处理时间保留第一条：状态只存“这个 key 来过没有”
                             之后同 key 数据直接丢弃 → 输出 append-only（最省）
  ORDER BY proctime DESC  → 处理时间保留最后一条：状态存上一条完整数据
                             新数据来了：-U 旧行 +U 新行 → 有更新
  ORDER BY rowtime ASC/DESC → 事件时间去重：按事件时间比较，乱序时可能替换已输出的行
                             → 有更新
```

| 写法 | 状态内容 | 输出 |
|---|---|---|
| proctime ASC（保留第一条） | 每个 key 一个标记 | append-only |
| proctime DESC（保留最后一条） | 每个 key 一行 | 有更新 |
| rowtime ASC / DESC | 每个 key 一行 | 有更新 |

注意：ORDER BY 必须是**时间属性**，才能被识别成去重算子；用普通字段会被当成 Top-N。

**怎么用**

```sql
-- 每个网关只保留最新一条上报（事件时间）
SELECT gateway_id, power, ts
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY ts DESC) AS rn
  FROM gateway_report
)
WHERE rn = 1;

-- 订单去重：同一 order_id 只要第一条（处理时间，append-only）
SELECT order_id, amount
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY proc_time ASC) AS rn
  FROM orders
)
WHERE rn = 1;
```

**常见坑**
- 外层必须是 `rn = 1`（或 `rn <= 1`、`rn < 2`），写成别的就不是去重了。
- 去重状态同样受 `table.exec.state.ttl` 控制，不设会无限增长。
- 保留最后一条会产生回撤，下游要能处理更新。

> **结合项目**：项目“每个网关保留最新一条”（Top1）用 KeyedProcessFunction + MapState 手写实现。等价的 SQL 就是上面的 `PARTITION BY gateway_id ORDER BY ts DESC` + `rn = 1`。手写版本的优点是可以自定义比较逻辑和输出格式；SQL 版本更简洁，且自动产生 -U/+U。

**面试怎么问**
1. **Flink SQL 怎么去重？保留第一条和最后一条有什么区别？**
   要点：ROW_NUMBER = 1；ORDER BY 必须是时间属性；处理时间保留第一条是 append-only、最省状态；保留最后一条有更新。
2. **为什么 ORDER BY 普通字段不行？**
   要点：会走 Top-N 算子而不是 Deduplicate 算子，状态更大、实现更重。

---

### 5.4.3 Top-N

**是什么**

按某个 key 分组，取排序后的前 N 条。比如“每个类目销量前 3 的商品”。

**原理**

```text
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS rn
  FROM t
) WHERE rn <= 3

每个 partition key 维护一个有序结构（TopN buffer）：
  新数据进来 ──▶ 插入有序集合 ──▶ 若影响前 N 名 ──▶ 输出名次变化：
                                                -U 旧的第 k 名，+U 新的第 k 名
```

Flink 按输入特性选择不同实现（大致）：

| 实现 | 适用输入 | 状态 |
|---|---|---|
| AppendOnlyTopN | 输入只追加 | 只保留前 N 条 |
| UpdatableTopN（快速更新） | 输入有更新，但排序字段单调且有唯一键 | 较小 |
| RetractableTopN | 输入有任意回撤 | 需要保留全部输入，最大 |

**无排名输出优化**：外层 SELECT 不输出 `rn` 列，那么某条数据名次从 2 变 3 时就不用更新它，能大幅减少下游更新量。

**怎么用**

```sql
-- 无排名输出优化：外层不选 rn
SELECT category, product_id, sales
FROM (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS rn
  FROM product_sales
)
WHERE rn <= 3;
```

窗口 Top-N（每个窗口结束输出一次，不产生回撤）：

```sql
SELECT *
FROM (
  SELECT *, ROW_NUMBER() OVER (
           PARTITION BY window_start, window_end ORDER BY cnt DESC) AS rn
  FROM (
    SELECT window_start, window_end, item, COUNT(*) AS cnt
    FROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '10' MINUTES))
    GROUP BY window_start, window_end, item
  )
)
WHERE rn <= 3;
```

**常见坑**
- 输入是普通 GROUP BY 的结果（有回撤）时，可能走 RetractableTopN，状态很大。
- 用 `rn` 当 sink 主键的一部分，名次变化会导致大量 delete + insert。
- Top-N 缓存大小影响性能（`table.exec.rank.topn-cache-size`，待确认）。

> **结合项目**：项目 Top1 是 N=1 的特例，而且 ORDER BY 的是时间，所以对应的是“去重”而不是通用 Top-N。项目没有通用 Top-N 场景。

**面试怎么问**
1. **Flink SQL Top-N 怎么写？怎么优化？**
   要点：ROW_NUMBER + rn <= N；外层不输出 rn；尽量让输入 append-only；能用窗口 Top-N 就用窗口版本。
2. **Top-N 和去重的关系？**
   要点：去重是 N=1 且按时间属性排序的特例，有专门更轻的算子。

---

### 5.4.4 窗口 TVF 聚合：TUMBLE / HOP / CUMULATE / SESSION

**是什么**

窗口表值函数（Window TVF）是 1.13 起推荐的窗口写法。
它把每行数据“打上窗口标签”（加 `window_start`、`window_end`、`window_time` 三列），再按窗口 GROUP BY。
旧写法 `GROUP BY TUMBLE(ts, INTERVAL ...)` 叫 Group Window Aggregation，已不推荐。

**原理**

```text
原表 ──▶ TUMBLE/HOP/CUMULATE/SESSION(TABLE t, DESCRIPTOR(ts), ...) ──▶ 加三列
          window_start | window_end | window_time
                 │
                 ▼
   GROUP BY window_start, window_end, ...  ──▶ 窗口结束（watermark 越过 window_end）才输出
                                              输出 append-only，输出后清理状态

四种窗口：
TUMBLE   |----10m----|----10m----|----10m----|        滚动，不重叠
HOP      |----10m----|                                滑动，size=10m slide=5m
              |----10m----|
CUMULATE |-1m-|                                        累积，step=1m max=1d
         |---2m---|                                    同一天内窗口不断变长
         |-----3m-----| ...
SESSION  |--会话1--|   gap   |----会话2----|            会话，空闲 gap 超时则关闭
```

**切片（Slice）优化**：HOP 和 CUMULATE 会把时间切成小片，每个片只聚合一次，多个窗口共享切片结果，避免一条数据被重复计算。窗口 TVF 聚合还自带类似 Local-Global 的两阶段优化。

SESSION 窗口 TVF 在流模式下 1.19 起支持（之前只能用旧 Group Window 写法）。

**怎么用**

```sql
-- 滚动：每 10 分钟各设备的上报次数
SELECT window_start, window_end, device_id, COUNT(*) AS cnt
FROM TABLE(TUMBLE(TABLE reports, DESCRIPTOR(ts), INTERVAL '10' MINUTES))
GROUP BY window_start, window_end, device_id;

-- 滑动：每 5 分钟输出最近 1 小时
SELECT window_start, window_end, SUM(amount)
FROM TABLE(HOP(TABLE orders, DESCRIPTOR(ts), INTERVAL '5' MINUTES, INTERVAL '1' HOUR))
GROUP BY window_start, window_end;

-- 累积：当天 0 点到现在的 UV，每分钟输出一次（替代“按天 GROUP BY + TTL”）
SELECT window_start, window_end, COUNT(DISTINCT user_id) AS uv
FROM TABLE(CUMULATE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '1' MINUTES, INTERVAL '1' DAY))
GROUP BY window_start, window_end;

-- 会话（1.19+ 流模式）
SELECT window_start, window_end, user_id, COUNT(*)
FROM TABLE(SESSION(TABLE clicks PARTITION BY user_id, DESCRIPTOR(ts), INTERVAL '30' MINUTES))
GROUP BY window_start, window_end, user_id;
```

**常见坑**
- GROUP BY 必须包含 `window_start, window_end`，否则不会被识别成窗口聚合，退化成普通聚合（状态无限增长）。
- 迟到数据（watermark 已越过窗口结束）默认直接丢弃，SQL 层没有 DataStream 那样的侧输出。
- HOP 的 size 必须是 slide 的整数倍；CUMULATE 的 max size 必须是 step 的整数倍。
- 窗口 TVF 的输入一般要求 append-only，CDC 源上能否用要看版本（待确认）。

> **结合项目**：本项目未用 SQL 窗口。窗口原理（触发、迟到）见窗口章。

**面试怎么问**
1. **窗口 TVF 和旧版 Group Window 有什么区别？**
   要点：TVF 是标准 SQL 语义；支持 CUMULATE；支持切片共享和两阶段优化；可以接窗口 Top-N、窗口去重、窗口 Join。
2. **“当天累计 UV，每分钟更新”怎么写？**
   要点：CUMULATE(step=1min, max=1day) + COUNT(DISTINCT)；比按天 GROUP BY + TTL 更好：append 输出、状态到点清理。

---

### 5.4.5 OVER 窗口

**是什么**

对每一行，计算“它前面一段范围内”的聚合值，**每行都输出一行**。
比如“每笔订单 + 该用户最近 1 小时的累计金额”。它和 GROUP BY 不同：GROUP BY 是多行合一行。

**原理**

按 user_id 分区、按 ts 排序，求“最近 1 小时金额合计”（RANGE 1 小时）。
某用户 4 笔订单：10:00 金额 10，10:20 金额 20，10:50 金额 30，11:30 金额 40。

```text
 行       包含的范围                  SUM
 10:00   [09:00, 10:00]   → 10         10
 10:20   [09:20, 10:20]   → 10,20      30
 10:50   [09:50, 10:50]   → 10,20,30   60
 11:30   [10:30, 11:30]   → 30,40      70
```

- 范围定义两种：`ROWS`（按行数，如前 10 行）、`RANGE`（按时间区间，如前 1 小时）。
- `ORDER BY` 必须是时间属性，且只能升序。
- 事件时间下，数据先按时间缓存，watermark 到了再按序计算，所以输出是 append-only。

**怎么用**

```sql
SELECT order_id, user_id, amount,
       SUM(amount) OVER w AS amt_1h,
       COUNT(*)    OVER w AS cnt_1h
FROM orders
WINDOW w AS (
  PARTITION BY user_id
  ORDER BY ts
  RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW
);

-- 按行数：最近 5 笔
SELECT order_id,
       AVG(amount) OVER (PARTITION BY user_id ORDER BY ts
                         ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS avg_5
FROM orders;
```

**常见坑**
- 只能 `... PRECEDING AND CURRENT ROW`，不支持 FOLLOWING。
- 一个 SELECT 里多个 OVER 必须是相同的窗口定义（分区和排序）。
- 范围很大时（比如 RANGE 7 天），要缓存 7 天的明细，状态很大。

> **结合项目**：本项目未涉及。

**面试怎么问**
1. **OVER 窗口和 GROUP BY 窗口的区别？**
   要点：OVER 每行输出一行，带上下文聚合；GROUP BY 窗口多行聚成一行；OVER 的 ORDER BY 必须是时间属性升序。

---

## 5.5 Join 全家

先看总览，后面逐个讲：

```text
                       ┌──────────────── 需要时间属性吗 ────────────────┐
                       │                                                │
               不需要                                                需要
                 │                                                    │
          Regular Join                         ┌──────────────────────┼─────────────────────┐
     （双流全量状态，可无限增长）                │                      │                     │
                                        Interval Join          Temporal Join           Lookup Join
                                    （双流 + 时间范围，        （事件时间版本表，       （处理时间，
                                      watermark 清状态）        关联“当时”的版本）       实时查外部维表）
```

### 5.5.1 Regular Join

**是什么**

最普通的 `a JOIN b ON a.k = b.k`。
两边任何时刻来的数据，都能和对方**历史上所有**数据匹配。

**原理**

```text
   左流 ──keyBy(k)──┐                         ┌── 左表状态：k → 左边所有行
                    ├──▶ StreamingJoinOperator┤
   右流 ──keyBy(k)──┘                         └── 右表状态：k → 右边所有行

  左边来一条：存进左状态 → 去右状态找所有匹配 → 输出
  右边来一条：存进右状态 → 去左状态找所有匹配 → 输出
  outer join：没匹配时先输出补 NULL 行；对方来了再撤回（-D）并输出匹配行（+I）
```

- 状态按 join key 存，若输入有唯一键，状态可以按唯一键组织（更省）。
- 不设 TTL 时状态**无限增长**。
- 输入有更新（比如 CDC 表）时，Join 能正确处理回撤：对方状态里删掉旧行，并撤回之前的结果。

**怎么用**

```sql
SET 'table.exec.state.ttl' = '1 d';

SELECT o.order_id, o.amount, p.pay_time
FROM orders o
LEFT JOIN payments p ON o.order_id = p.order_id;

-- 1.18+：左右两边不同 TTL
SELECT /*+ STATE_TTL('o' = '1d', 'p' = '12h') */ o.order_id, p.pay_time
FROM orders o JOIN payments p ON o.order_id = p.order_id;
```

**常见坑**
- 状态无限增长：必须配 TTL；TTL 过期后，晚到的另一边就匹配不上了，结果会“少”。
- 左外连接会产生大量回撤，下游压力翻倍。
- 两个 CDC 表做 Regular Join，相当于把两张表全量放进状态。
- 1.19 起 Regular Join 也支持 MiniBatch（减少状态访问和中间回撤，FLIP-415，待确认）。

> **结合项目**：项目没有用 SQL Regular Join。项目里维表类关联走广播 / 缓存 / 异步 IO 方式（对比见 5.5.4）。

**面试怎么问**
1. **Regular Join 的状态有什么问题？**
   要点：两边全量保存，无限增长；用 TTL、STATE_TTL hint；或者改用 Interval / Temporal / Lookup Join。
2. **Left Join 为什么会有回撤？**
   要点：先输出补 NULL，右边到了要撤回 NULL 行再输出匹配行。

---

### 5.5.2 Interval Join

**是什么**

两条流按 key 关联，同时要求两边的时间差在一个范围内。
比如“下单后 15 分钟内的支付”。时间范围之外的数据不需要保存，所以状态有界。

**原理**

```text
条件：p.ts BETWEEN o.ts AND o.ts + INTERVAL '15' MINUTE

  orders   o1(10:00) ────────────────────▶ 可匹配 [10:00, 10:15] 的支付
  payments              p1(10:05) ✓        p2(10:20) ✗

状态清理：watermark 推进到 10:15 之后，o1 不可能再被匹配 → 从状态删除
          outer join 时，这时才输出 o1 补 NULL 的行（因此不需要回撤）
```

- 两边都必须是时间属性（都事件时间或都处理时间）。
- 输入必须是 append-only。
- 输出是 append-only（outer 情况下补 NULL 行由 watermark 触发输出一次）。

**怎么用**

```sql
SELECT o.order_id, o.amount, p.pay_time
FROM orders o, payments p
WHERE o.order_id = p.order_id
  AND p.ts BETWEEN o.ts AND o.ts + INTERVAL '15' MINUTE;
```

**常见坑**
- 时间条件写成非时间属性字段，会退化成 Regular Join。
- 一侧 watermark 不推进（空闲分区），状态不清理、outer 结果不输出。
- 范围设太大，状态也很大。

> **结合项目**：本项目未涉及。

**面试怎么问**
1. **Interval Join 和 Regular Join 区别？**
   要点：多了时间范围条件；状态靠 watermark 清理，有界；输出 append-only；要求两边都是时间属性且 append-only。

---

### 5.5.3 Temporal Join（事件时间版本表）

**是什么**

左边是事实流，右边是一张“有历史版本”的表（版本表）。
每条事实数据，关联**它发生那一刻**右表的版本。
典型例子：订单关联下单时刻的汇率。汇率后来变了，已经算过的订单不受影响。

**原理**

版本表的条件：**有主键 + 有事件时间属性**。CDC 表、upsert-kafka 表，或者“按主键去重保留最后一条”的视图都可以。

```text
汇率表（版本表）按主键 currency 保存多个版本：
  USD: [09:00 → 7.10]  [10:00 → 7.20]  [11:00 → 7.15]

订单：o1(USD, 09:30) ──▶ 用 09:00 的版本 7.10
      o2(USD, 10:30) ──▶ 用 10:00 的版本 7.20

执行方式：
  左边订单先缓存在状态里
  等 watermark（取两边最小）越过订单时间
  → 此时右表在该时间点的版本已经确定 → 关联输出 → 清理不再需要的旧版本
```

- 输出是 append-only，每条订单只输出一次。
- 状态：左边未触发的订单 + 右边每个 key 的若干版本（watermark 推进后清理旧版本）。
- 有延迟：要等 watermark，延迟 ≈ 乱序时间 + 右流 watermark 推进的速度。
- 处理时间的 Temporal Join 只支持 Lookup 源（就是 5.5.4 的 Lookup Join）。

**怎么用**

```sql
-- 版本表：CDC 表，有主键 + 事件时间
CREATE TABLE currency_rates (
  currency    STRING,
  rate        DECIMAL(10, 4),
  update_time TIMESTAMP(3),
  WATERMARK FOR update_time AS update_time - INTERVAL '5' SECOND,
  PRIMARY KEY (currency) NOT ENFORCED
) WITH ('connector' = 'mysql-cdc', ...);

SELECT o.order_id, o.price * r.rate AS amount_cny
FROM orders AS o
LEFT JOIN currency_rates FOR SYSTEM_TIME AS OF o.order_time AS r
ON o.currency = r.currency;
```

**常见坑**
- 右表长时间没更新，watermark 不前进，左边订单一直卡着不输出。可以给版本表配空闲超时，或用心跳数据推进。
- `FOR SYSTEM_TIME AS OF` 后面必须是左表的时间属性列。
- join 条件必须包含版本表的主键。

> **结合项目**：项目维表关联没有用 Temporal Join。项目维表是“当前值”语义（广播 / 缓存 / 查库），不是“当时版本”语义；参与率作业用 CDC 监听维表变更是为了**触发重算**，和 Temporal Join“按时间点取版本”的目的不同。

**面试怎么问**
1. **Temporal Join 和 Lookup Join 的区别？**
   要点：Temporal 按事件时间取历史版本，结果可重放，要等 watermark；Lookup 按处理时间查当前值，低延迟但不可重放。
2. **什么是版本表？**
   要点：有主键 + 事件时间属性的表，如 CDC、upsert-kafka、去重视图。

---

### 5.5.4 Lookup Join（维表关联）

**是什么**

事实流每来一条，就去外部存储（MySQL、HBase、Redis 等）**查一次**维表当前值。
维表数据不进 Flink 状态。类比：每个顾客结账时，收银员现场查价格表。

**原理**

```text
                         ┌──────────────── Lookup Join 算子 ──────────────┐
 事实流 ──(proc_time)──▶ │ 1. 取 join key                                  │
                         │ 2. 查缓存 ──命中──▶ 直接关联输出                 │
                         │      │未命中                                     │
                         │      ▼                                          │
                         │ 3. 同步 / 异步查外部库 ──▶ 放入缓存 ──▶ 输出     │
                         └─────────────────────────────────────────────────┘
                                         │
                                         ▼
                                   MySQL / HBase / ...
```

**缓存**（1.16 起统一的 lookup cache 配置，以 JDBC 为例）：

| 参数 | 含义 |
|---|---|
| `lookup.cache` | `NONE`（默认，不缓存）/ `PARTIAL`（按需缓存访问过的 key） |
| `lookup.partial-cache.max-rows` | 缓存最大行数 |
| `lookup.partial-cache.expire-after-write` | 写入后多久过期 |
| `lookup.partial-cache.expire-after-access` | 访问后多久过期 |
| `lookup.partial-cache.cache-missing-key` | 是否缓存“查不到”的结果（默认 true） |
| `lookup.max-retries` | 查询失败重试次数 |

老参数 `lookup.cache.max-rows`、`lookup.cache.ttl` 已废弃。另有 FULL 全量缓存模式（定期全量加载），看连接器是否支持（待确认）。

**异步 Lookup**：连接器实现了 AsyncLookupFunction 时可以异步查询。用 `LOOKUP` hint 控制：

```text
同步：  查 ─等─ 查 ─等─ 查 ─等─        吞吐受限于单次 RTT
异步：  查查查查查 ... 结果陆续回来      同时有 capacity 个请求在飞
        output-mode: ORDERED（保序） / ALLOW_UNORDERED（不保序，吞吐更高）
```

全局默认：`table.exec.async-lookup.buffer-capacity`（默认 100）、`table.exec.async-lookup.timeout`（默认 3 分钟）、`table.exec.async-lookup.output-mode`（默认 ORDERED）。

**怎么用**

```sql
CREATE TABLE dim_gateway (
  gateway_id STRING,
  program_id STRING,
  PRIMARY KEY (gateway_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://host:3306/db',
  'table-name' = 'gateway',
  'lookup.cache' = 'PARTIAL',
  'lookup.partial-cache.max-rows' = '100000',
  'lookup.partial-cache.expire-after-write' = '10 min'
);

SELECT r.gateway_id, r.power, d.program_id
FROM reports AS r
LEFT JOIN dim_gateway FOR SYSTEM_TIME AS OF r.proc_time AS d
ON r.gateway_id = d.gateway_id;

-- 1.16+：异步 + 查不到重试（解决维表数据晚到）
SELECT /*+ LOOKUP('table'='d', 'async'='true', 'output-mode'='allow_unordered',
                  'capacity'='200', 'timeout'='60s',
                  'retry-predicate'='lookup_miss', 'retry-strategy'='fixed_delay',
                  'fixed-delay'='5s', 'max-attempts'='3') */
       r.gateway_id, d.program_id
FROM reports AS r
JOIN dim_gateway FOR SYSTEM_TIME AS OF r.proc_time AS d
ON r.gateway_id = d.gateway_id;
```

**常见坑**
- 维表更新不会回刷已输出的结果（不是 Temporal 语义）。
- 缓存过期时间内，读到的是旧值；缓存太大会撑爆 TaskManager 堆内存。
- 维表比事实数据晚到（比如设备刚注册），会关联不上。可以用 `retry-predicate = lookup_miss` 重试。
- JDBC 连接器的 lookup 是同步的还是支持异步，取决于版本（待确认），不支持异步时 `async` hint 不生效。
- 高 QPS 直接打到 MySQL，可能把业务库打挂。

> **结合项目**：项目维表关联用了三种 DataStream 方案，分别对应 SQL 里的不同 Join：
> - **广播流 + 本地缓存**：维表变更以流的形式广播，全量放在每个并行度本地。效果类似 Lookup 的 FULL 缓存 + 实时更新，也接近“处理时间版本表”的语义。
> - **同步 JDBC + LRU 缓存**：就是 Lookup Join 的 `lookup.cache = PARTIAL` + 同步查询。
> - **早期的 Async I/O**：对应 Lookup Join 的 `async = true`。
> 参与率作业用 CDC 监听 3 张维表（program_unify、iot_gateway、program_device_unify），目的是“维表变了触发重算”。这个需求 Lookup Join 和 Temporal Join 都做不到（它们都不会回刷历史结果），所以只能用 DataStream 实现。这是“为什么不用 SQL”的一个具体理由。

**面试怎么问**
1. **Flink SQL 维表关联怎么做？怎么优化？**
   要点：Lookup Join（`FOR SYSTEM_TIME AS OF proc_time`）；开 PARTIAL 缓存；开异步；缓存未命中重试；或改广播维表。
2. **维表更新了，已经关联过的数据怎么办？**
   要点：Lookup Join 不处理；要么接受，要么用 Regular Join（两边都是 changelog，状态大），要么像项目那样用 CDC 监听维表变更，在 DataStream 里自己触发重算。
3. **Lookup Join 关联不上（维表晚到）怎么办？**
   要点：lookup_miss 重试；或者事实流延迟处理；或者改 Temporal Join 等 watermark。

---

### 5.5.5 四种 Join 对比

| | Regular | Interval | Temporal（事件时间） | Lookup |
|---|---|---|---|---|
| 语法特征 | 普通 `JOIN ON` | `ON` + 时间范围 | `FOR SYSTEM_TIME AS OF 左表 rowtime` | `FOR SYSTEM_TIME AS OF 左表 proctime` |
| 右边是什么 | 流 / 动态表 | 流 | 版本表（主键 + 事件时间） | 外部存储 |
| 状态 | 两边全量，无限增长 | 时间范围内，watermark 清理 | 左边待触发数据 + 右边版本 | 无（只有可选缓存） |
| 输出 | inner + append 输入时 append；outer 有回撤 | append | append | append |
| 延迟 | 低 | 等 watermark（outer） | 等 watermark | 低（受外部查询影响） |
| 结果可重放 | 是 | 是 | 是 | 否（取查询时刻的值） |
| 典型场景 | 两张 CDC 表关联、少量数据 | 订单-支付、曝光-点击 | 汇率、价格、历史配置 | 维表补字段 |

> **结合项目**：项目没有 Interval Join 和 Temporal Join 的场景；维表类关联都对应 Lookup 语义（见 5.5.4）。

**面试怎么问**
1. **Flink SQL 有哪几种 Join？分别适用什么场景？**
   要点：按上表讲状态、输出、延迟、是否可重放四个维度，并给出典型场景。

---

## 5.6 聚合优化

聚合是 SQL 作业最容易出性能问题的地方。四个优化的关系：

```text
问题                         优化手段
─────────────────────────   ───────────────────────────
每条数据都读写一次状态        MiniBatch（攒批，同 key 合并后读写一次）
group key 有热点（倾斜）      Local-Global（先本地预聚合，再全局聚合）
COUNT(DISTINCT) 热点          Split Distinct（按 distinct 字段打散成两层）
COUNT(DISTINCT) 遇到回撤       引用计数（引擎内置，保证正确性）
```

### 5.6.1 MiniBatch

**是什么**

把一小段时间（或一定条数）的数据先攒在内存里，按 key 合并后，再一次性读写状态、一次性输出。
类比：快递员不是每收一件就跑一趟仓库，而是攒一车再去。

**原理**

```text
不开 MiniBatch：
  a,a,a,b,a ──▶ 读状态(a) 写状态(a) 输出 ×4 次 + b 1 次  → 5 次状态访问，输出 5 次（含多次 -U/+U）

开 MiniBatch：
  a,a,a,b,a ──▶ 内存 buffer: {a:[4 条], b:[1 条]}
             ──（到达 allow-latency 或 size）──▶ a 读写状态 1 次，b 1 次
                                              输出：a 只发一次最终变化
```

- 触发条件：时间到（`allow-latency`）或条数到（`size`）。
- 在 source 后插入 watermark 风格的 MiniBatch 标记，下游按标记统一触发。
- 收益：状态访问次数大幅下降（RocksDB 场景尤其明显）；下游回撤也被合并，减少中间结果。
- 代价：增加最多 `allow-latency` 的延迟。

**怎么用**

```sql
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '5 s';
SET 'table.exec.mini-batch.size' = '5000';
```

**常见坑**
- 三个参数要一起配，只开 enabled 不配 latency 会报错或不生效（待确认具体表现）。
- 对窗口 TVF 聚合不需要（它有自己的切片机制）。
- buffer 在内存中，size 太大有 OOM 风险。

> **结合项目**：项目没有用 SQL 聚合，MiniBatch 本项目未涉及。项目写 StarRocks 的 Stream Load 攒批写入是 sink 端的“攒批”，和 MiniBatch 不是一回事。

**面试怎么问**
1. **MiniBatch 解决什么问题？代价是什么？**
   要点：减少状态访问和中间回撤；代价是延迟和内存。

---

### 5.6.2 Local-Global 两阶段聚合

**是什么**

先在上游每个并行度里做“局部聚合”，再 shuffle 到下游做“全局聚合”。
和 MapReduce 的 Combiner 一样，用来解决 group key 热点（数据倾斜）。

**原理**

```text
不开：                           开 Local-Global：
 src1: a a a a b ─┐              src1: a a a a b ──▶ Local: a=4, b=1 ─┐
 src2: a a a c ───┼─▶ key=a 的    src2: a a a c   ──▶ Local: a=3, c=1 ─┼─▶ Global: a=7 ...
 src3: a a a a ───┘   单个 task   src3: a a a a   ──▶ Local: a=4      ─┘
                      收 11 条                         key=a 的 task 只收 3 条
```

- Local 阶段基于 MiniBatch 攒的数据做预聚合，**不存状态**，每批输出累加器。
- Global 阶段用 `merge` 合并累加器。
- 前提：开启 MiniBatch；所有聚合函数实现了 `merge` 方法。

**怎么用**

```sql
SET 'table.exec.mini-batch.enabled' = 'true';
SET 'table.exec.mini-batch.allow-latency' = '5 s';
SET 'table.exec.mini-batch.size' = '5000';
SET 'table.optimizer.agg-phase-strategy' = 'TWO_PHASE';   -- 默认 AUTO
```

**常见坑**
- 自定义 AggregateFunction 没实现 `merge`，就不会走两阶段。
- 对 COUNT(DISTINCT) 效果有限：Local 阶段只能在本批里去重，全局还是要看所有 distinct 值，热点没根本解决，这时要用 Split Distinct。

> **结合项目**：项目没有用 SQL 聚合，本项目未涉及。

**面试怎么问**
1. **Flink SQL 数据倾斜怎么处理？**
   要点：普通聚合开 MiniBatch + Local-Global；COUNT DISTINCT 用 Split Distinct；Join 倾斜要从业务上打散 key。

---

### 5.6.3 Split Distinct（拆分 Distinct 聚合）

**是什么**

把 `COUNT(DISTINCT user_id)` 拆成两层：先按 `(group key, hash(user_id) % N)` 打散去重计数，再按 group key 求和。
解决“某个分组的 distinct 值非常多，单个 task 扛不住”的问题。

**原理**

```text
原 SQL：
  SELECT day, COUNT(DISTINCT user_id) FROM t GROUP BY day

优化器自动改写成（示意）：
  SELECT day, SUM(cnt)
  FROM (
    SELECT day, COUNT(DISTINCT user_id) AS cnt
    FROM t
    GROUP BY day, MOD(HASH_CODE(user_id), 1024)     ← 第一层：打散到 1024 个桶
  )
  GROUP BY day                                      ← 第二层：每个 day 只有 ≤1024 条输入

同一个 user_id 一定落在同一个桶 → 桶内去重即全局去重 → 求和不会重复
```

**怎么用**

```sql
SET 'table.optimizer.distinct-agg.split.enabled' = 'true';
SET 'table.optimizer.distinct-agg.split.bucket-num' = '1024';  -- 默认 1024

-- 多个 distinct 共享状态：用 FILTER 代替 CASE WHEN
SELECT day,
       COUNT(DISTINCT user_id) AS total_uv,
       COUNT(DISTINCT user_id) FILTER (WHERE flag IN ('android', 'iphone')) AS app_uv,
       COUNT(DISTINCT user_id) FILTER (WHERE flag IN ('wap', 'other'))      AS web_uv
FROM t
GROUP BY day;
```

使用 FILTER 时，优化器知道三个指标都是对 `user_id` 去重，可以共用一份 distinct 状态（MapView），用位图标记每个值属于哪些 FILTER。

**常见坑**
- 第一层聚合的输出是更新流，第二层要处理回撤，消息量会增加，最好配合 MiniBatch。
- 不支持自定义的含 distinct 的 UDAF（待确认）。

> **结合项目**：项目的去重计数是 DataStream 两次 keyBy 实现：第一次按“分组 + 去重对象”keyBy，第二次按分组 keyBy 汇总。思路和 Split Distinct 的两层结构很像：都是先把 distinct 值打散，再在分组维度汇总。

**面试怎么问**
1. **COUNT DISTINCT 倾斜怎么办？**
   要点：开 Split Distinct；原理是按 distinct 字段 hash 打散成两层聚合；多个 distinct 用 FILTER 共享状态。

---

### 5.6.4 COUNT DISTINCT 的状态与撤回时的引用计数

**是什么**

`COUNT(DISTINCT x)` 在流上要记住“已经出现过的所有 x”，否则无法判断新来的 x 是不是重复。
当输入带回撤（比如上游是 CDC 表或分组会变化）时，还要能正确“减掉”某个 x。这就需要**引用计数**。

**原理**

```text
状态结构（每个 group key 一份）：
   MapView<x, count>   存在 MapState 里（RocksDB 时按 entry 读写，不用整体反序列化）

来 +I(x)：count[x] += 1
           若 count 从 0 → 1，distinct 计数 +1
来 -D(x)/-U(x)：count[x] -= 1
           若 count 从 1 → 0，删除 x，distinct 计数 -1
           若 count 仍 > 0，distinct 计数不变

例：分组 P 下 user_id = u1 有两台网关 g1、g2
   +I(P, u1)  from g1   → count[u1]=1   UV=1
   +I(P, u1)  from g2   → count[u1]=2   UV=1
   -D(P, u1)  from g1   → count[u1]=1   UV=1   ✓ u1 仍在
   -D(P, u1)  from g2   → count[u1]=0   UV=0   ✓

如果只用 Set（没有引用计数）：
   第三步 g1 离开 → 直接 remove(u1) → UV=0   ✗ 错了，g2 还在
```

- 输入是 append-only 时，不需要撤回，状态只需记录“出现过”。
- 输入带回撤时，优化器会让 distinct 状态记录计数。
- MapView 在状态后端里是真正的 MapState，不是整个 Map 存成一个 value。

**怎么用**

```sql
-- 上游是 CDC 表，user 会在分组间移动；Flink 自动处理引用计数
SELECT program_id, COUNT(DISTINCT user_id) AS user_cnt
FROM gateway_cdc        -- changelog 源，含更新和删除
GROUP BY program_id;
```

**常见坑**
- distinct 值很多时，状态很大（每个值一个 entry），要配 TTL 或改用近似算法（HyperLogLog 类 UDAF，但 HLL 不支持撤回）。
- 用 Set 手写去重时，最容易忘记引用计数。

> **结合项目**：这是项目最好的对比点。
> 项目汇总作业用 DataStream 两次 keyBy + MapState 实现设备、电池、用户的去重计数。网关分组变化时，先对旧分组发 delete，再对新分组发 insert，思路和 SQL 的 retract 一致。
> 已知问题：去重集合**没有引用计数**。同一个 user_id 挂了多台网关，其中一台网关离开该分组，就会把 user_id 从集合里删掉，导致用户数偏少。
> Flink SQL 的 `COUNT(DISTINCT)` 在撤回场景下自带引用计数，天然没有这个问题。
> 修复思路：把 MapState 的 value 从“存在标记”改成“计数”，insert 加 1、delete 减 1，减到 0 才真正删除并让计数减 1。这和 SQL 内部的做法相同。

**面试怎么问**
1. **Flink SQL 的 COUNT DISTINCT 状态是怎么存的？有回撤时怎么处理？**
   要点：每个分组一个 MapView（底层 MapState）；有回撤时 value 是引用计数，计数归零才真正减少 distinct 数。
2. **你们为什么手写去重？有什么问题？**
   要点：可如实讲项目两次 keyBy + MapState 的方案和缺少引用计数的问题，再讲修复思路，体现对 SQL 内部实现的理解。

---

## 5.7 UDF

**是什么**

内置函数不够用时，自己写函数。Flink 有四类：

| 类型 | 输入 → 输出 | 类比 | SQL 可用 |
|---|---|---|---|
| ScalarFunction | 一行 → 一个值 | `UPPER()` | 是 |
| TableFunction（UDTF） | 一行 → 多行 | Hive 的 explode | 是（LATERAL TABLE） |
| AggregateFunction（UDAF） | 多行 → 一个值 | `SUM()` | 是 |
| TableAggregateFunction（UDTAF） | 多行 → 多行 | “每组 Top2” | **只在 Table API** |

1.19 起还有 AsyncScalarFunction（异步标量函数，适合调外部服务，待确认版本）。

**原理**

```text
UDF 运行在生成代码里：
   生成的算子 ──▶ 调用 udf.eval(...) ──▶ 结果

类型推导：通过反射 eval 方法签名 + @DataTypeHint / @FunctionHint 注解得到输入输出类型
生命周期：open(FunctionContext) → eval ... → close()

UDAF 的方法：
   createAccumulator()   创建累加器（存进状态）
   accumulate(acc, ...)  处理一条 +I/+U
   retract(acc, ...)     处理一条 -U/-D（输入有回撤时必须实现）
   merge(acc, its)       合并多个累加器（两阶段聚合、会话窗口需要）
   getValue(acc)         输出结果
```

**怎么用**

```java
// 1. ScalarFunction
public class MaskPhone extends ScalarFunction {
    public String eval(String phone) {
        if (phone == null || phone.length() < 7) return phone;
        return phone.substring(0, 3) + "****" + phone.substring(7);
    }
}

// 2. TableFunction：一行拆多行
@FunctionHint(output = @DataTypeHint("ROW<word STRING, len INT>"))
public class SplitFunc extends TableFunction<Row> {
    public void eval(String str) {
        if (str == null) return;
        for (String s : str.split(",")) {
            collect(Row.of(s, s.length()));
        }
    }
}

// 3. AggregateFunction：加权平均
public class WeightedAvg extends AggregateFunction<Double, WeightedAvg.Acc> {
    public static class Acc { public long sum = 0; public long count = 0; }

    @Override public Acc createAccumulator() { return new Acc(); }
    @Override public Double getValue(Acc acc) {
        return acc.count == 0 ? null : (double) acc.sum / acc.count;
    }
    public void accumulate(Acc acc, long value, int weight) {
        acc.sum += value * weight; acc.count += weight;
    }
    public void retract(Acc acc, long value, int weight) {   // 支持回撤
        acc.sum -= value * weight; acc.count -= weight;
    }
    public void merge(Acc acc, Iterable<Acc> it) {           // 支持两阶段
        for (Acc a : it) { acc.sum += a.sum; acc.count += a.count; }
    }
}

// 注册
tEnv.createTemporarySystemFunction("mask_phone", MaskPhone.class);
tEnv.createTemporarySystemFunction("split_func", SplitFunc.class);
tEnv.createTemporarySystemFunction("wavg", WeightedAvg.class);
```

```sql
-- SQL 方式注册
CREATE TEMPORARY FUNCTION mask_phone AS 'com.example.MaskPhone';

SELECT mask_phone(phone) FROM users;

-- UDTF：LATERAL TABLE
SELECT t.id, s.word, s.len
FROM t, LATERAL TABLE(split_func(t.tags)) AS s(word, len);

SELECT t.id, s.word
FROM t LEFT JOIN LATERAL TABLE(split_func(t.tags)) AS s(word, len) ON TRUE;

SELECT user_id, wavg(score, weight) FROM t GROUP BY user_id;
```

TableAggregateFunction 只能在 Table API 里用：

```java
table.groupBy($("category"))
     .flatAggregate(call(Top2.class, $("price")).as("price", "rank"))
     .select($("category"), $("price"), $("rank"));
```

**常见坑**
- 输入有回撤但 UDAF 没实现 `retract`，会编译报错。
- 没实现 `merge`，就走不了 Local-Global 和会话窗口合并。
- UDF 默认被认为是确定性的。如果函数每次结果不同（随机数、查外部），要重写 `isDeterministic()` 返回 false，否则优化器可能做常量折叠导致错误。
- 累加器是存在状态里的，字段类型变了会导致状态不兼容。
- UDF 里调外部服务（HTTP、DB）会拖慢整个算子，最好用异步或改 Lookup Join。

> **结合项目**：本项目未涉及（项目以 DataStream 自定义 Function 为主）。

**面试怎么问**
1. **Flink 有哪几种 UDF？**
   要点：四种，按输入输出行数区分；UDTAF 只能在 Table API 用。
2. **自定义 UDAF 要实现哪些方法？**
   要点：createAccumulator、accumulate、getValue 必须；有回撤要 retract；两阶段 / 会话窗口要 merge。

---

## 5.8 SQL 作业的状态兼容与 Compiled Plan

**是什么**

SQL 作业的状态结构、算子 ID 都由优化器自动生成，用户控制不了。
所以“改了 SQL 还能不能从 savepoint 恢复”是 SQL 作业的老大难问题。
Compiled Plan 是 Flink 1.15 引入的机制（FLIP-190），把优化后的执行计划固化成 JSON 文件。

**原理**

```text
改 SQL 后从 savepoint 恢复，可能失败的原因：

  SQL 变化 ──▶ 优化器重新生成计划 ──▶ ① 算子拓扑变了（算子链、uid 变化）
                                      ② 状态类型变了（新增聚合字段，累加器 Row 结构变了）
                                      ③ 优化规则变了（Flink 版本升级后同一 SQL 计划不同）
                                     → 状态对不上，恢复失败或需要丢弃部分状态

能不能恢复（经验，不是官方保证）：
  ✓ 大概率可以：不改变有状态算子的改动，比如改 sink 表的 WITH 参数（部分情况）
  ✗ 基本不行：新增 / 删除聚合指标、改 GROUP BY 字段、改 Join 条件、加 / 删 distinct
  ? 看情况：  加 WHERE 过滤、改投影字段（可能改变算子链和 uid）
```

**Compiled Plan 解决什么**：

```text
COMPILE PLAN 'plan.json' FOR INSERT INTO ...      ← 生成并保存计划
          │
          ▼
  plan.json：ExecNode 图 + 每个算子的配置（含 state TTL）+ 版本号
          │
          ▼
EXECUTE PLAN 'plan.json'                           ← 直接按 JSON 执行，不再走优化器
```

- 主要目的：**Flink 版本升级时**，同一条 SQL 的计划保持不变，状态可以恢复。
- 可以手工修改 JSON 里单个算子的 state TTL（这是 1.18 之前给单个算子设 TTL 的办法）。
- **不能**让“修改过的 SQL”自动兼容旧状态。改了业务逻辑，仍然要重新编译计划，状态大概率不兼容。
- 1.18 起有 `table.exec.uid.generation` 等配置控制 SQL 算子 uid 生成方式（待确认取值和默认值）。

**怎么用**

```sql
-- 生成计划
COMPILE PLAN 'file:///tmp/plan.json' FOR
INSERT INTO sink SELECT user_id, COUNT(*) FROM src GROUP BY user_id;

-- 文件已存在就不重新编译（复用旧计划）；强制重编译另有配置 table.plan.force-recompile（待确认）
COMPILE PLAN 'file:///tmp/plan.json' IF NOT EXISTS FOR INSERT INTO ...;

-- 执行计划
EXECUTE PLAN 'file:///tmp/plan.json';

-- 或者一步到位
COMPILE AND EXECUTE PLAN 'file:///tmp/plan.json' FOR INSERT INTO ...;
```

SQL 状态不兼容时的常见做法：

```text
1. 新旧作业并行跑（双跑），新作业从更早的 Kafka offset 回溯，追平后切换下游
2. 接受状态丢失：新作业不带状态启动，从合适的 offset 开始（适合窗口类、可重算的指标）
3. 用 State Processor API 改写状态（成本高，SQL 状态结构难以手工处理）
4. 改动前评估：把可能频繁改的逻辑拆成独立作业
```

**常见坑**
- 以为 Compiled Plan 能解决“改 SQL 兼容状态”，其实主要解决“升级 Flink 版本兼容状态”。
- 用 `--allowNonRestoredState` 跳过不匹配的状态，作业能起来，但相关指标从 0 开始，容易造成数据错误而不自知。

> **结合项目**：项目以 DataStream 为主，可以给每个算子手动设 uid，改逻辑时能更精细地控制状态兼容。这是项目选择 DataStream 的一个合理理由（详见 5.11）。CDC 作业在运维脚本里恢复时只从 checkpoint / savepoint 恢复、绝不全新启动，同样体现了“状态不能随便丢”的原则。

**面试怎么问**
1. **改了 Flink SQL 还能从 savepoint 恢复吗？**
   要点：一般不能保证；算子 uid 和状态结构由优化器生成；新增聚合字段、改 group key 基本不兼容；方案是双跑回溯或接受状态丢失。
2. **Compiled Plan 是什么？**
   要点：1.15 起，把 ExecNode 计划持久化为 JSON；保证跨 Flink 版本升级的状态兼容；可改单算子 TTL；不解决 SQL 逻辑变更。

---

## 5.9 Flink CDC

> 版本说明：Flink CDC 原名 Ververica CDC Connectors，2024 年捐赠给 Apache 基金会，3.1 起为 Apache 版本，包名改为 `org.apache.flink.cdc.*`（之前是 `com.ververica.cdc.*`）。3.x 各小版本对应的 Flink 版本以官方兼容表为准（待确认 3.x 哪个小版本开始正式支持 1.20）。

### 5.9.1 原理：读 binlog + Debezium 引擎

**是什么**

CDC（Change Data Capture，变更数据捕获）：实时捕获数据库的增删改。
Flink CDC 的 MySQL 连接器 = “先读一份全量快照，再接着读 binlog 增量”，而且**全量和增量无缝衔接**，不丢不重。
类比：先给仓库拍一张照片（快照），再盯着出入库记录本（binlog）实时更新。

**原理**

```text
              MySQL
  ┌─────────────────────────────┐
  │ 表数据 ──── SELECT（快照）───┼──────────┐
  │                             │          │
  │ binlog（ROW 格式）           │          ▼
  │  ├ Write_rows  (insert)     │   ┌─────────────────────────────┐
  │  ├ Update_rows (before/after)──▶│ Flink CDC MySQL Source        │
  │  └ Delete_rows (before)     │   │  伪装成一个 MySQL 从库        │
  └─────────────────────────────┘   │  （用 server-id 注册复制连接） │
                                    │  内嵌 Debezium 解析 binlog    │
                                    │  快照 + binlog 合并           │
                                    └──────────────┬──────────────┘
                                                   ▼
                              Debezium SourceRecord → 反序列化器
                              → SQL：RowData（+I/-U/+U/-D）
                              → DataStream：JSON 字符串等
```

为什么必须 **ROW 格式**：
- STATEMENT 格式记录的是 SQL 语句（比如 `UPDATE t SET a=a+1 WHERE ...`），不知道具体改了哪些行、改前改后是什么。
- ROW 格式记录每一行的前后镜像，CDC 才能还原出 before / after。
- 还要 `binlog_row_image = FULL`，否则 before / after 可能只有部分列。

数据库要求（MySQL）：
- `binlog_format = ROW`、`binlog_row_image = FULL`。
- 账号权限：`SELECT, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT`，以及 `RELOAD`（1.x 加锁需要，2.x 起视情况，待确认）。
- 建议开启 GTID，主从切换后能按 GTID 继续读。

**怎么用**

```sql
CREATE TABLE orders_cdc (
  id INT,
  user_id STRING,
  amount DECIMAL(10, 2),
  update_time TIMESTAMP(3),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = 'mysql-host',
  'port' = '3306',
  'username' = 'cdc_user',
  'password' = '***',
  'database-name' = 'shop',
  'table-name' = 'orders',
  'server-id' = '5401-5404',
  'server-time-zone' = 'Asia/Shanghai',
  'scan.startup.mode' = 'initial'
);
```

```java
// DataStream API（3.x 包名）
MySqlSource<String> source = MySqlSource.<String>builder()
        .hostname("mysql-host").port(3306)
        .databaseList("shop")
        .tableList("shop.orders", "shop.users")     // 库名.表名，支持正则
        .username("cdc_user").password("***")
        .serverId("5401-5404")
        .serverTimeZone("Asia/Shanghai")
        .startupOptions(StartupOptions.initial())
        .deserializer(new JsonDebeziumDeserializationSchema())  // 输出 Debezium JSON
        .build();

env.enableCheckpointing(60_000);   // 增量快照依赖 checkpoint 记录进度
env.fromSource(source, WatermarkStrategy.noWatermarks(), "mysql-cdc")
   .setParallelism(4)
   .print();
```

**常见坑**
- 数据库是 MIXED / STATEMENT 格式，或 row image 不是 FULL，会报错或数据不全。
- 没开 checkpoint，增量快照阶段的进度无法保存，binlog 阶段也无法提交 offset，作业重启会重来。
- `tableList` 要写“库名.表名”，只写表名匹配不到。

> **结合项目**：项目上游有一个 MySQL CDC 作业读 binlog，统一采集业务库的变更，再按表分发到 Kafka（见 5.9.7）。

**面试怎么问**
1. **Flink CDC 的原理？**
   要点：伪装从库读 ROW 格式 binlog，内嵌 Debezium 解析；先全量快照再增量 binlog；2.x 起增量快照算法保证无锁衔接。
2. **为什么 binlog 必须是 ROW 格式？**
   要点：STATEMENT 只有 SQL 没有行的前后镜像，无法还原变更；FULL image 保证 before / after 完整。

---

### 5.9.2 1.x 的全局读锁问题

**是什么**

Flink CDC 1.x 直接用 Debezium 的快照机制。为了保证“快照”和“binlog 起点”对得上，需要加锁。

**原理**

```text
Debezium 快照流程（1.x）：
  1. FLUSH TABLES WITH READ LOCK   ← 全局读锁，整个库禁止写入！
  2. 记录当前 binlog 位置
  3. 开启一致性读事务（REPEATABLE READ + 一致性快照）
  4. 释放全局锁
  5. 单线程 SELECT 全表
  6. 从第 2 步的位置开始读 binlog
```

三大问题：
1. **加锁**：全局读锁会阻塞业务写入。锁本身时间短，但如果有长事务 / 慢查询，FLUSH 会等它们结束，期间所有写都被挡住，可能造成线上故障。
2. **单并行度**：快照只能一个线程读，亿级大表要读几个小时。
3. **不支持断点续传**：快照阶段做不了 checkpoint（或者 checkpoint 一直等），中途失败只能从头读。

**怎么用**

1.x 时代的缓解办法（了解即可）：`'debezium.snapshot.locking.mode' = 'none'` 不加锁（可能不一致）；从从库读；加大 checkpoint 容忍失败次数。

**常见坑**
- 大表快照几小时，checkpoint 超时失败，作业反复重启，快照永远读不完。

> **结合项目**：本项目基于 Flink 1.20，使用的 CDC 版本属于增量快照时代，不涉及 1.x 全局锁。

**面试怎么问**
1. **Flink CDC 1.x 有什么问题？2.x 怎么解决的？**
   要点：1.x 全局读锁 + 单并行 + 无法断点续传；2.x 用增量快照算法：chunk 切分 + 高低水位合并，无锁、并行、可续传。

---

### 5.9.3 2.x 增量快照算法（chunk 切分 + 高低水位）

**是什么**

把大表按主键切成很多小块（chunk），每块独立读、独立合并 binlog，最后统一切到 binlog 读取。
全程**不加锁**、**多并行**、**按 chunk 断点续传**。
思路参考 Netflix 的 DBLog 论文。区别是 DBLog 通过写一张水位表在日志里打标记，Flink CDC 直接用当前 binlog 位点（类似 `SHOW MASTER STATUS`）作为水位，不需要往源库写数据。

**原理**

**第一步：切分 chunk（JobManager 上的 Enumerator 做）**

```text
表 orders，主键 id 1 ~ 1,000,000，chunk size = 8096（默认值，scan.incremental.snapshot.chunk.size）

  [1, 8097)  [8097, 16193)  [16193, ...)  ...  [..., +∞)
   chunk-0      chunk-1       chunk-2            chunk-N

主键均匀（自增 id）：按步长直接算边界
主键不均匀：反复 SELECT MAX(id) ... LIMIT 等查询找边界（较慢）
```

**第二步：每个 chunk 的读取（TaskManager 上的 Reader 并行做）**

```text
对 chunk-k [lo, hi)：

  ① 记录低水位 LW = 当前 binlog 位点
  ② SELECT * FROM orders WHERE id >= lo AND id < hi      （无锁普通查询）
  ③ 记录高水位 HW = 当前 binlog 位点
  ④ 读 binlog 区间 [LW, HW]，只保留 id ∈ [lo, hi) 的事件
  ⑤ 把这些事件 upsert / delete 到第②步的结果上
  ⑥ 输出合并后的结果（相当于“chunk 在 HW 时刻的快照”），记录 chunk-k 完成及其 HW

时间线：
  ──LW────────[SELECT 期间，有人改了 id=5]────────HW──▶ binlog
                    ▲                               │
                    └─── 在 ④⑤ 中被修正 ──────────────┘
  如果 LW == HW（这段时间没有变更），直接跳过④⑤
```

**第三步：切换到 binlog 读取（单个 Reader）**

```text
所有 chunk 完成后，生成一个 binlog split：
  起点 = 所有 chunk 中最小的 HW

  读到一条 binlog 事件 e（位点 pos，主键 id）：
    找到 id 所在的 chunk-k
    if pos > chunk-k.HW     → 输出（快照里还没有它）
    else                    → 丢弃（快照合并时已经包含）
  当 pos 超过所有 chunk 中最大的 HW 后，不再判断，全部输出
```

**为什么能保证一致**：每个 chunk 输出的都是它在 HW 时刻的准确状态，binlog 阶段只补 HW 之后的变更，所以不丢不重（在有主键的前提下）。

**断点续传**：
- Enumerator 在 checkpoint 中记录：哪些 chunk 已分配、已完成、各自的 HW。
- 失败恢复后，只重读未完成的 chunk。

**并行**：
- 快照阶段：多个 Reader 并行读不同 chunk。
- binlog 阶段：只有一个 Reader 在读 binlog，其他 Reader 空闲。可以配 `scan.incremental.close-idle-reader.enabled` 关闭空闲 Reader（需要开启“作业部分任务结束后仍可 checkpoint”的能力，待确认具体配置）。

**新增表**：`scan.newly-added-table.enabled = true` 后，从 savepoint 重启并在 tableList 加入新表，可以只对新表做快照，老表继续读 binlog（待确认对 DataStream 和 SQL 的支持差异）。

**怎么用**

```sql
'scan.incremental.snapshot.enabled' = 'true',                 -- 2.x 起默认开启
'scan.incremental.snapshot.chunk.size' = '8096',               -- 每个 chunk 的行数
'scan.snapshot.fetch.size' = '1024',                           -- 每次 fetch 行数
'scan.incremental.snapshot.chunk.key-column' = 'id',           -- 指定切分列（无主键表必需）
'scan.incremental.close-idle-reader.enabled' = 'true'
```

**常见坑**
- binlog 阶段是单并行度，高峰期可能成为瓶颈。只能靠下游并行处理，或拆成多个 CDC 作业（每个作业负责一部分表）。
- 切分列不均匀（如 UUID 字符串主键），切分阶段会很慢、chunk 大小不均。
- 快照阶段并行度大，会对源库产生较大查询压力。建议读从库、错峰执行。

> **结合项目**：项目 CDC 作业“没有主键的表被排除”，正好符合增量快照“要有主键或指定 chunk key”的要求；无主键表在快照和 binlog 合并时没法按 key 去重，一致性无法保证，排除是合理的。

**面试怎么问**
1. **讲一下 Flink CDC 2.x 增量快照算法。**
   要点：按主键切 chunk；每个 chunk 读前后记录低 / 高水位；把水位区间内该 chunk 的 binlog 合并到快照结果；所有 chunk 完成后从最小高水位读 binlog，按 chunk 高水位过滤已包含事件；chunk 粒度 checkpoint。
2. **为什么不需要锁？**
   要点：不依赖“快照时刻”的全局一致，而是每个 chunk 用自己的水位区间做修正，最终都对齐到各自 HW，再由 binlog 补齐。
3. **为什么必须有主键？**
   要点：chunk 切分需要有序且唯一的列；binlog 合并到快照需要按 key upsert；没有主键要指定 chunk key，且一致性弱化。

---

### 5.9.4 启动模式

**是什么**

决定 CDC 作业**第一次启动**（没有 checkpoint / savepoint）时从哪里开始读。
从 checkpoint / savepoint 恢复时，以状态中记录的位点为准，不看启动模式。

**原理**

| 模式（SQL `scan.startup.mode`） | DataStream | 行为 |
|---|---|---|
| `initial`（默认） | `StartupOptions.initial()` | 先全量快照，再读 binlog |
| `earliest-offset` | `StartupOptions.earliest()` | 不做快照，从最早的 binlog 开始读（要求 binlog 从建表起完整保留） |
| `latest-offset` | `StartupOptions.latest()` | 不做快照，只读启动后的新变更 |
| `specific-offset` | `StartupOptions.specificOffset(...)` | 从指定 binlog 文件 + 位置，或指定 GTID 集合开始 |
| `timestamp` | `StartupOptions.timestamp(ms)` | 从指定时间戳之后的 binlog 开始（需要扫描 binlog 定位，可能较慢） |
| `snapshot` | `StartupOptions.snapshot()` | 只读全量快照，读完就结束（有界），3.x 新增（待确认具体版本） |

```text
时间线：           过去 ─────────────────────── 启动时刻 ───────▶ 将来
earliest-offset   [最早 binlog ─────────────────────────────────▶
initial           [全量快照（启动时刻的数据）] + [binlog ───────▶
latest-offset                                  [binlog ───────▶
timestamp                    [ts ───────────────────────────────▶
snapshot          [全量快照] 结束
```

**怎么用**

```sql
'scan.startup.mode' = 'specific-offset',
'scan.startup.specific-offset.file' = 'mysql-bin.000003',
'scan.startup.specific-offset.pos' = '4',
-- 或 'scan.startup.specific-offset.gtid-set' = '24DA167-...:1-7'

'scan.startup.mode' = 'timestamp',
'scan.startup.timestamp-millis' = '1700000000000'
```

**常见坑**
- **全新启动 = 重新执行启动模式**。`initial` 模式下全新启动，会把所有表重新快照一遍，下游会收到大量重复数据（op 为快照读的记录）。
- `latest-offset` 会丢掉启动前的变更，只适合“只要增量”的场景。
- `earliest-offset` 在 binlog 被清理过的库上基本没法用。

> **结合项目**：项目 CDC 作业使用 `initial` / `latest` 两种启动模式。因为全新启动会重新跑 initial 全量快照，所以运维脚本恢复作业时**绝不全新启动**，只从 checkpoint / savepoint 恢复。这是 CDC 作业运维的核心纪律。

**面试怎么问**
1. **Flink CDC 有哪些启动模式？**
   要点：initial、earliest、latest、specific-offset、timestamp、snapshot；只对首次启动生效。
2. **CDC 作业重启需要注意什么？**
   要点：必须从 checkpoint / savepoint 恢复；全新启动 initial 会重新全量；binlog 保留时间要大于最长停机时间。

---

### 5.9.5 server-id 与主键要求

**是什么**

- **server-id**：MySQL 复制协议里，每个从库要有一个唯一编号。CDC 伪装成从库，也要有。
- **主键**：增量快照算法依赖主键切 chunk 和合并数据。

**原理**

```text
MySQL 主库
   ├── 真实从库        server-id = 2
   ├── CDC 作业 A     server-id = 5401~5404（4 个并行 Reader，每个一个）
   └── CDC 作业 B     server-id = 5501~5502

规则：
  1. 同一个 MySQL 集群里，所有复制客户端的 server-id 不能重复
  2. 范围大小 ≥ Source 并行度（每个 Reader 要一个）
  3. 重复时，后连上的会把先连上的“踢掉”，两边互相踢，反复断连重连
```

主键要求：
- 增量快照默认按主键切分；无主键表必须配 `scan.incremental.snapshot.chunk.key-column`。
- 联合主键默认用第一个字段切分（待确认）。
- 无主键表在 SQL 里也没法声明 PRIMARY KEY，下游 upsert 无从谈起。

**怎么用**

```sql
'server-id' = '5401-5404'      -- 范围写法，大小要 ≥ 并行度
```

**常见坑**
- 不配 server-id 时会随机生成一个，多个作业可能撞上（概率低但可能），或者和 DBA 规划冲突。建议统一规划。
- 改了并行度但没改 server-id 范围，范围不够会报错。

> **结合项目**：项目除了主 CDC 作业，参与率作业也直连 MySQL CDC 监听 3 张维表。两个 CDC 作业连的是同一 MySQL 时，server-id 范围必须错开，否则会互相踢连接。无主键表在项目里直接被排除。

**面试怎么问**
1. **server-id 有什么用？冲突了会怎样？**
   要点：MySQL 复制协议标识从库；每个并行 Reader 一个；冲突会互相踢，反复重连。

---

### 5.9.6 CDC 消息格式（Debezium JSON）

**是什么**

CDC 输出的每条变更，标准格式是 Debezium JSON：带变更前后镜像、操作类型、来源信息。

**原理**

```json
{
  "before": { "id": 1, "name": "old", "amount": 10 },
  "after":  { "id": 1, "name": "new", "amount": 20 },
  "source": {
    "connector": "mysql", "db": "shop", "table": "orders",
    "file": "mysql-bin.000003", "pos": 4567, "gtid": "...",
    "server_id": 1, "ts_ms": 1700000000000, "snapshot": "false"
  },
  "op": "u",
  "ts_ms": 1700000000123
}
```

| op | 含义 | before | after | 对应 RowKind |
|---|---|---|---|---|
| `r` | 快照读（read） | null | 有 | +I |
| `c` | 插入（create） | null | 有 | +I |
| `u` | 更新（update） | 有 | 有 | -U + +U |
| `d` | 删除（delete） | 有 | null | -D |

- `source.ts_ms`：变更在数据库发生的时间（binlog 事件时间）；快照阶段的值可能是 0（待确认）。
- 顶层 `ts_ms`：连接器处理这条记录的时间。
- 用 `source.ts_ms` 和当前时间之差可以监控 CDC 延迟。

和 canal-json 对比：

```json
{
  "data": [ { "id": 1, "name": "new" } ],
  "old":  [ { "name": "old" } ],
  "type": "UPDATE",
  "database": "shop", "table": "orders",
  "pkNames": ["id"], "es": 1700000000000, "ts": 1700000000123, "isDdl": false
}
```

canal 的 `data` 是数组，`old` 只含被修改的字段。

**怎么用**

```sql
-- Kafka 里存的是 Debezium JSON，Flink SQL 直接当 changelog 表读
CREATE TABLE ods_orders (
  id INT, name STRING, amount INT,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'ods_orders',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'debezium-json'
);
```

**常见坑**
- 快照数据 op 是 `r`，下游如果只认 `c/u/d`，会把快照数据丢掉。
- `debezium-json` 格式默认不带 schema 部分；如果 Kafka 里的消息带 `schema` + `payload` 包装，要配 `'debezium-json.schema-include' = 'true'`。
- Debezium 原生对时间、DECIMAL 的编码方式比较特殊（时间可能是数字、DECIMAL 可能是 base64），要配置反序列化选项（如 `decimal.handling.mode`，待确认在 Flink CDC 中的写法）。

> **结合项目**：项目 CDC 消息是**自定义 JSON**，有 `op`、`before`、`data` 三个关键字段，用 `data` 而不是 Debezium 的 `after` 表示变更后的数据（命名上更像 canal）。好处是下游各作业解析简单、字段统一；代价是不能直接用 Flink 内置的 `debezium-json` / `canal-json` 格式，如果下游要改用 Flink SQL，需要自定义 format 或先转换格式。

**面试怎么问**
1. **Debezium 的消息格式？op 有哪些？**
   要点：before / after / source / op / ts_ms；op 有 r、c、u、d；update 拆成 -U、+U。
2. **你们 CDC 消息格式是怎样的？为什么自定义？**
   要点：自定义 JSON（op、before、data），下游统一解析；取舍是和 Flink SQL 内置格式不兼容。

---

### 5.9.7 CDC → Kafka 与直连模式的取舍

**是什么**

两种架构：
- **CDC → Kafka**：一个 CDC 作业读 binlog，写到 Kafka（通常每张表一个 topic），下游作业都消费 Kafka。
- **直连**：每个下游作业自己连 MySQL 读 CDC。

**原理**

```text
模式一：CDC → Kafka（ODS 层）

  MySQL ──binlog──▶ CDC 作业 ──▶ Kafka: ods_table_a ──▶ 作业1、作业2
                    （1 个连接）  Kafka: ods_table_b ──▶ 作业3
                                 Kafka: ods_table_c ──▶ 作业1、作业4

模式二：直连

  MySQL ──binlog──▶ 作业1（CDC + 业务）
        ──binlog──▶ 作业2（CDC + 业务）
        ──binlog──▶ 作业3（CDC + 业务）     每个作业一个复制连接 + 各自的全量快照
```

| 对比项 | CDC → Kafka | 直连 |
|---|---|---|
| 对 MySQL 压力 | 1 个复制连接，全量只读一次 | N 个连接，每个作业都可能全量读一次 |
| 下游复用 | 多个作业共享一份数据 | 不共享 |
| 回溯重放 | 改 Kafka offset 即可，不碰 MySQL | 只能重读 binlog 或重新全量 |
| 链路延迟 | 多一跳 Kafka（通常是毫秒到秒级） | 少一跳 |
| 运维组件 | 多维护 Kafka topic、保留期 | 简单 |
| server-id 管理 | 只需规划一个作业 | 每个作业都要规划 |
| 一致性 | 要保证同一主键进同一分区（按主键做 key）才能保序 | 天然有序 |
| 适用 | 多个下游、ODS 分层、数据量大 | 单一用途、少量表、要求最低延迟 |

**怎么用**

```java
// CDC → Kafka：按表路由到不同 topic（DataStream，示意）
KafkaSink<String> sink = KafkaSink.<String>builder()
    .setBootstrapServers("kafka:9092")
    .setRecordSerializer(new KafkaRecordSerializationSchema<String>() {
        @Override
        public ProducerRecord<byte[], byte[]> serialize(String json, KafkaSinkContext ctx, Long ts) {
            String table = parseTable(json);            // 从消息解析表名
            String pk    = parsePrimaryKey(json);       // 用主键做 key，保证同 key 有序
            return new ProducerRecord<>("ods_" + table,
                    pk.getBytes(StandardCharsets.UTF_8),
                    json.getBytes(StandardCharsets.UTF_8));
        }
    })
    .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
    .build();
```

**常见坑**
- Kafka 消息 key 为空或随机分区：同一主键的 update 被打到不同分区，下游乱序，可能“先删后插”变成“先插后删”。
- Kafka topic 保留期太短：下游作业停久了，数据被清理，只能回到 CDC 重新全量。
- CDC 作业写 Kafka 一般用 at-least-once，下游要能处理重复（按主键幂等）。

> **结合项目**：项目是典型的“CDC → Kafka”模式：一个 MySQL CDC 作业读 binlog，按表写到多个 ODS topic（每张表一个），下游各作业复用这些 topic。
> 例外是参与率作业：它直连 MySQL CDC 监听 3 张维表（program_unify、iot_gateway、program_device_unify），只用于“维表变更触发重算”。按上表的取舍，这类“表少、用途单一”的场景适合直连：链路更短；代价是多一个复制连接、多一份 server-id 规划。

**面试怎么问**
1. **为什么 CDC 先写 Kafka，而不是每个作业直连 MySQL？**
   要点：降低源库压力（一个连接、一次全量）；下游复用；可通过 offset 回溯；解耦。代价是多一跳延迟、多一个组件、要注意按主键分区保序。
2. **那为什么还有作业直连？**
   要点：用途单一、表少，链路越短越好；按项目讲参与率作业“维表变更触发重算”。

---

### 5.9.8 Flink CDC 3.x：YAML Pipeline 与 Schema Evolution

**是什么**

Flink CDC 3.x 提供“端到端数据集成”能力：写一个 YAML 文件，就能把整库同步到 StarRocks / Doris / Paimon / Kafka 等，并自动处理表结构变更（加列、改列等）。
不用写 Java，也不用写 SQL DDL。

**原理**

```text
            YAML 定义
                │
                ▼
  ┌──────────┐   ┌───────────────┐   ┌──────────┐   ┌──────────┐
  │ Source   │──▶│ Transform /   │──▶│ Schema   │──▶│ Sink     │
  │ (mysql)  │   │ Route         │   │ Operator │   │ (starrocks│
  └──────────┘   └───────────────┘   └────┬─────┘   │ doris ...)│
                                          │         └──────────┘
                                          ▼
                              SchemaRegistry（JobManager 上的协调者）
   遇到 DDL：暂停数据 → 让 sink 刷完旧数据 → 在下游执行对应 DDL → 恢复数据流
```

- 数据在 pipeline 内部带着 schema 信息流动（不是固定 RowData 结构），所以能跟随上游变化。
- `route`：把多张源表映射到目标表（可以分库分表合并）。
- `transform`：投影、计算列、过滤（3.1 起，待确认）。
- `schema.change.behavior`：`exception`、`evolve`、`try_evolve`、`lenient`、`ignore`（默认值各版本可能不同，待确认）。

**怎么用**

```yaml
source:
  type: mysql
  hostname: mysql-host
  port: 3306
  username: cdc_user
  password: "***"
  tables: shop.\.*
  server-id: 5601-5604
  server-time-zone: Asia/Shanghai

sink:
  type: starrocks
  jdbc-url: jdbc:mysql://sr-fe:9030
  load-url: sr-fe:8030
  username: root
  password: ""

route:
  - source-table: shop.orders_\.*
    sink-table: ods.ods_orders        # 分表合并

pipeline:
  name: mysql-to-starrocks
  parallelism: 4
  schema.change.behavior: lenient
```

```text
提交：bin/flink-cdc.sh mysql-to-starrocks.yaml
```

**常见坑**
- 不是所有 DDL 都能同步（比如改主键、某些类型变更），下游不支持的变更要看行为配置。
- 自动建表的分桶、副本数等参数要通过 sink 配置项指定，默认值未必适合生产。
- YAML pipeline 和 SQL 作业是两种形态，状态不互通。

> **结合项目**：本项目未涉及（项目使用自定义 CDC 作业 + Kafka 分发，没有用 3.x YAML Pipeline）。

**面试怎么问**
1. **Flink CDC 3.x 有什么新特性？**
   要点：YAML Pipeline 整库同步；schema evolution（SchemaRegistry 协调，暂停-刷写-执行 DDL-恢复）；route / transform；进入 Apache 基金会。

---

### 5.9.9 Flink CDC 常见坑汇总

**1. binlog 被清理**

```text
作业停机 3 天 ──▶ MySQL binlog 只保留 2 天 ──▶ 恢复时 checkpoint 里的位点已不存在
报错类似：The connector is trying to read binlog starting at ..., but this is no longer available on the server.
```
- 预防：binlog 保留期（`binlog_expire_logs_seconds` / 老版本 `expire_logs_days`）大于最长停机时间，常设 7 天；监控 CDC 延迟；开 `heartbeat.interval` 让低流量时位点也能推进（待确认对位点推进的具体效果）。
- 发生后：只能重新全量（全新启动 initial）或从某个仍存在的位点 `specific-offset` / `timestamp` 启动并接受数据缺口。

**2. server-id 冲突**：两个作业互相踢，日志里反复出现复制连接断开。按作业规划不重叠的范围。

**3. 大表快照慢**：
- 提高 Source 并行度，调整 `chunk.size`、`fetch.size`。
- 读从库，避开业务高峰。
- 快照阶段下游写入可能成为瓶颈（大量 `r` 数据涌入），下游要能扛住。
- checkpoint 间隔不能太长，否则失败后重读的 chunk 多。

**4. 时区**：
- MySQL `TIMESTAMP` 存的是 UTC，`DATETIME` 不带时区。Debezium 对两者的编码不同，处理不当会差 8 小时。
- 配 `server-time-zone`（SQL）/ `serverTimeZone`（DataStream）与 MySQL 会话时区一致。
- Flink SQL 侧注意 `TIMESTAMP` 和 `TIMESTAMP_LTZ` 的区别，以及 `table.local-time-zone`。

**5. DDL 变更**：
- SQL 连接器的表结构是 DDL 固定的：上游加列，下游看不到；删列，下游读到 null；改类型，可能解析失败。
- DataStream + JSON 方式对加列比较宽容（JSON 多一个字段），但下游解析代码和 sink 表要同步修改。
- 3.x Pipeline 可以自动同步部分 DDL。
- 生产上 DDL 变更要有流程：先改下游表，再改上游。

**6. 无主键表**：增量快照无法保证一致性，最好排除或指定唯一列做 chunk key。

**7. MySQL 主从切换**：基于 file + pos 的位点在新主库上不成立，开启 GTID 才能续读。

> **结合项目**：项目 CDC 作业的几条纪律正好对应上面的坑：无主键表排除（坑 6）；恢复作业绝不全新启动，避免重新跑 initial 快照（坑 1 的反面，也是启动模式的关键）；主 CDC 作业与参与率作业的 CDC 连接要规划不同 server-id（坑 2）。项目 CDC 消息用自定义 JSON，对上游加列比较宽容（坑 5）。

**面试怎么问**
1. **Flink CDC 生产上遇到过哪些问题？**
   要点：按 binlog 清理、server-id 冲突、大表快照、时区、DDL、无主键、主从切换逐个讲“现象-原因-解决”。
2. **CDC 作业挂了很久，binlog 被清了怎么办？**
   要点：预防为主（保留期、监控、告警）；发生后只能重新全量或从可用位点启动，接受缺口并做数据修复。

---

## 5.10 连接器与格式

> 版本说明：Flink 1.15 之后，Kafka、JDBC、Elasticsearch 等连接器陆续从主仓库拆出（externalized），独立发版，版本号形如 `3.x.y-1.20`。具体哪个版本对应 Flink 1.20 以官方兼容表为准（待确认）。

### 5.10.1 Kafka connector

**是什么**

Flink 读写 Kafka 的标准连接器。SQL 里 `'connector' = 'kafka'`，DataStream 里是 `KafkaSource` / `KafkaSink`。

**原理**

```text
读：
  KafkaSource（FLIP-27 新 Source 架构）
   ├ JobManager：SplitEnumerator 负责发现分区、分配分区给 Reader
   │              周期性分区发现：新增分区自动分配
   └ TaskManager：SourceReader 拉取数据，offset 存在 Flink 状态里
                  checkpoint 完成后再把 offset 提交回 Kafka（仅供监控，不用于恢复）

写：
  KafkaSink
   ├ none          不保证
   ├ at-least-once checkpoint 时 flush，保证不丢，可能重复（默认）
   └ exactly-once  Kafka 事务：checkpoint 时预提交，checkpoint 完成后提交
                   下游消费者必须设 isolation.level=read_committed 才看不到未提交数据
```

**启动模式 `scan.startup.mode`**：

| 值 | 含义 |
|---|---|
| `group-offsets`（默认） | 从消费组已提交的 offset 开始；没有已提交 offset 时的行为取决于 `properties.auto.offset.reset`（待确认默认值） |
| `earliest-offset` | 最早 |
| `latest-offset` | 最新 |
| `timestamp` | 配 `scan.startup.timestamp-millis` |
| `specific-offsets` | 配 `scan.startup.specific-offsets = 'partition:0,offset:42;partition:1,offset:300'` |

和 CDC 一样：**只对首次启动生效**，从 checkpoint 恢复时以状态里的 offset 为准。

**key / value format**：Kafka 消息分 key 和 value，可以分别指定格式和字段。

**怎么用**

```sql
CREATE TABLE kafka_gateway (
  gateway_id STRING,
  power      DOUBLE,
  ts         TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'gateway_report',                  -- 或 'topic-pattern' = 'ods_.*'
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'g_report',
  'scan.startup.mode' = 'group-offsets',
  'scan.topic-partition-discovery.interval' = '60 s',   -- 分区发现间隔（默认值待确认）
  'key.format' = 'raw',
  'key.fields' = 'gateway_id',                  -- 用 gateway_id 作为消息 key
  'value.format' = 'json',
  'value.fields-include' = 'ALL',               -- value 里也包含 key 字段；EXCEPT_KEY 则不含
  'sink.partitioner' = 'default',               -- 有 key 时按 key hash 分区
  'sink.delivery-guarantee' = 'at-least-once'
);

-- 临时覆盖启动位置
SELECT * FROM kafka_gateway /*+ OPTIONS('scan.startup.mode'='earliest-offset') */;
```

**常见坑**
- exactly-once 写 Kafka：要设 `sink.transactional-id-prefix`；Kafka 事务超时（producer 的 `transaction.timeout.ms`）要大于 checkpoint 间隔且不超过 broker 的 `transaction.max.timeout.ms`，否则报错或事务被中止。
- exactly-once 下游没配 `read_committed`，照样会读到未提交数据。
- 消费组 offset 提交只用于监控，延迟监控看的是 checkpoint 完成后提交的值，checkpoint 间隔长时“看起来延迟大”。
- 普通 `kafka` 连接器 + `json` 格式只能写 append 流，写更新流会报错。

> **结合项目**：项目下游作业消费 CDC 写出的 ODS topic（每张表一个），用的是 DataStream 的 KafkaSource。项目写 Kafka 时用 **gateway_id 作为消息 key**：同一网关的数据进入同一分区，保证该网关数据在 Kafka 内有序，下游按网关处理时也不会乱序。SQL 的等价写法就是 `'key.fields' = 'gateway_id'`。

**面试怎么问**
1. **Kafka 连接器怎么保证 exactly-once？**
   要点：读：offset 存状态，随 checkpoint 一致；写：两阶段提交的 Kafka 事务，checkpoint 预提交、完成后提交，下游 read_committed。
2. **为什么写 Kafka 要指定 key？**
   要点：按 key 分区保证同 key 有序；CDC / 更新流尤其重要；也方便下游按 key 并行。

---

### 5.10.2 upsert-kafka

**是什么**

把 Kafka topic 当成一张“按主键更新”的表：同 key 的新消息覆盖旧消息，value 为 null 表示删除（墓碑消息）。

**原理**

```text
写（sink）：
  +I / +U  ──▶ key=主键, value=整行
  -D       ──▶ key=主键, value=null（tombstone）
  -U       ──▶ 丢弃（upsert 语义不需要）

读（source）：
  key=1, value={..}  ──▶ 当成 UPSERT
  key=1, value=null  ──▶ 当成 DELETE
  因为 Kafka 里没有 before，下游需要 -U 时，Flink 插入 ChangelogNormalize：
  状态里存每个 key 的最新值，补出 -U → 状态 ≈ 全部 key 数
```

**怎么用**

```sql
CREATE TABLE user_cnt_kafka (
  user_id STRING,
  cnt     BIGINT,
  PRIMARY KEY (user_id) NOT ENFORCED          -- 必须有主键，作为 Kafka key
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'user_cnt',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json',
  'sink.buffer-flush.max-rows' = '1000',      -- 攒批，同 key 只保留最后一条，减少写入
  'sink.buffer-flush.interval' = '1 s'
);

INSERT INTO user_cnt_kafka
SELECT user_id, COUNT(*) FROM clicks GROUP BY user_id;
```

**常见坑**
- topic 最好配 `cleanup.policy=compact`，否则历史版本一直堆积。
- 读 upsert-kafka 会产生 ChangelogNormalize，状态大；可以配 TTL，但过期后会误判“新 key”。
- upsert-kafka 不支持指定启动模式为任意位置（一般从最早读才能还原完整表，待确认是否支持 scan.startup.mode）。

> **结合项目**：本项目未涉及（项目写 Kafka 用 DataStream KafkaSink）。

**面试怎么问**
1. **kafka 和 upsert-kafka 连接器的区别？**
   要点：前者 append；后者按主键 upsert，null value 表示删除；读 upsert-kafka 需要 ChangelogNormalize 补 -U。

---

### 5.10.3 JDBC connector

**是什么**

读写关系型数据库（MySQL、PostgreSQL、Oracle 等）。作为 source 是有界扫描；作为维表支持 Lookup；作为 sink 支持 append 和 upsert。

**原理**

```text
sink 模式由 DDL 是否有主键决定：
  无主键 → append：INSERT INTO ...
  有主键 → upsert：
     MySQL      INSERT ... ON DUPLICATE KEY UPDATE ...
     PostgreSQL INSERT ... ON CONFLICT (pk) DO UPDATE ...
     -D         DELETE FROM ... WHERE pk = ?

攒批：
  数据 ──▶ 内存 buffer（同主键合并，只保留最新） ──▶ 满足任一条件就 flush：
          条数达到 sink.buffer-flush.max-rows（默认 100）
          时间达到 sink.buffer-flush.interval（默认 1s）
          checkpoint 时
```

**怎么用**

```sql
CREATE TABLE mysql_sink (
  program_id STRING,
  device_cnt BIGINT,
  PRIMARY KEY (program_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mysql://host:3306/db?rewriteBatchedStatements=true',
  'table-name' = 'program_stat',
  'username' = '***',
  'password' = '***',
  'sink.buffer-flush.max-rows' = '500',
  'sink.buffer-flush.interval' = '2 s',
  'sink.max-retries' = '3'
);

-- 并行读取：按数值列切分
-- 'scan.partition.column' = 'id', 'scan.partition.num' = '4',
-- 'scan.partition.lower-bound' = '1', 'scan.partition.upper-bound' = '1000000'
```

**常见坑**
- JDBC sink 在 SQL 里是 at-least-once，靠主键 upsert 做到结果幂等；无主键时重放会重复。DataStream 有基于 XA 的 exactly-once sink（`JdbcSink.exactlyOnceSink`），但对数据库要求高。
- MySQL 要加 `rewriteBatchedStatements=true`，批量写才真正生效。
- Flink 主键和库表的唯一索引不一致，upsert 结果会错。
- JDBC source 是一次性扫描，不是 CDC，不会感知后续变化。

> **结合项目**：项目用同步 JDBC + LRU 缓存查维表，相当于 JDBC connector 的 Lookup 能力（见 5.5.4）；业务结果写 StarRocks，不走 JDBC sink。

**面试怎么问**
1. **JDBC sink 怎么做到 upsert？怎么保证不重复？**
   要点：声明主键即 upsert，用数据库方言语句；at-least-once + 幂等 upsert；攒批参数 max-rows、interval。

---

### 5.10.4 StarRocks connector 与 Stream Load

**是什么**

StarRocks 是 MPP 分析型数据库。Flink 写 StarRocks 的标准方式是 **Stream Load**：通过 HTTP 把一批数据推给 StarRocks，作为一个导入事务。
官方 Flink 连接器（flink-connector-starrocks）就是对 Stream Load 的封装。

**原理**

**Stream Load 流程**：

```text
  客户端（Flink sink）
      │ HTTP PUT /api/{db}/{table}/_stream_load
      │ Header: label, format=json, columns, partial_update ...
      ▼
  FE（:8030） ──307 重定向──▶ 某个 BE（Coordinator）
                                 │ 1. 解析数据
                                 │ 2. 按分区 / 分桶分发到各 tablet 副本所在 BE
                                 │ 3. 写 MemTable → 落盘
                                 ▼
                              FE 提交事务 → publish 版本 → 数据可见
                                 │
      ◀──────────── 返回 JSON：Status = Success / Label Already Exists / Fail ...

  也可以直接 PUT 到 BE（:8040），省掉 FE 重定向
```

**Label 幂等**：每次导入带一个 label。同一个 label 在保留期内只能成功一次，重复提交会返回 `Label Already Exists`。
所以失败重试时用**同一个 label**，就能保证不重复导入。label 保留时长由 FE 配置控制（`label_keep_max_second`，默认值待确认）。

**主键模型（Primary Key）**：

```text
写入：按主键查内存中的主键索引 → 标记旧行删除 + 写入新行（Delete + Insert，即 Merge-On-Write）
查询：不需要读时合并，查询性能好
因此：天然支持 upsert、delete、部分列更新，适合实时更新场景
```

- **`__op` 删除**：导入时加一个隐藏列 `__op`，`0` 表示 upsert，`1` 表示 delete。
- **partial update（部分列更新）**：Header `partial_update: true` + `columns: id,col_a`，只更新指定列，其他列保持原值。
- **条件更新**：`merge_condition` 指定一个列，只有新值大于等于旧值才更新（可用来防止乱序覆盖，待确认版本支持情况）。

**Flink 连接器的语义 `sink.semantic`**：

```text
at-least-once（默认）：
   数据攒批 ─(大小 / 时间 / checkpoint 触发)─▶ Stream Load
   作业失败从 checkpoint 恢复，会重发部分数据 → 主键模型下 upsert 幂等，结果仍正确

exactly-once：
   基于 Stream Load 事务接口的两阶段提交（sink.version=V2，待确认最低连接器版本）
   checkpoint 时 prepare 事务 ──▶ checkpoint 完成后 commit
   代价：数据要等 checkpoint 完成才可见，延迟 ≈ checkpoint 间隔；
        事务超时要大于 checkpoint 间隔
```

**怎么用**

```sql
CREATE TABLE sr_sink (
  gateway_id STRING,
  program_id STRING,
  power      DOUBLE,
  PRIMARY KEY (gateway_id) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://sr-fe:9030',
  'load-url' = 'sr-fe1:8030;sr-fe2:8030',
  'database-name' = 'dws',
  'table-name' = 'gateway_latest',
  'username' = '***',
  'password' = '***',
  'sink.semantic' = 'at-least-once',              -- 默认
  'sink.label-prefix' = 'job_gateway',            -- exactly-once 时用于清理残留事务
  'sink.buffer-flush.interval-ms' = '5000',
  'sink.properties.format' = 'json',
  'sink.properties.strip_outer_array' = 'true',
  'sink.properties.partial_update' = 'true',      -- 部分列更新
  'sink.properties.columns' = 'gateway_id,power'
);
```

连接器写主键表时，会根据 RowKind 自动填 `__op`（+I/+U → 0，-D → 1，-U 默认忽略，待确认对应开关名）。

手写 Stream Load 的 JSON 示例（删除一行）：

```text
curl --location-trusted -u user:pwd -XPUT \
  -H "label:job_x_20261203_000123" \
  -H "format:json" -H "strip_outer_array:true" \
  -H "columns:gateway_id,program_id,power,__op" \
  -d '[{"gateway_id":"g1","program_id":"p1","power":0,"__op":1}]' \
  http://sr-be:8040/api/dws/gateway_latest/_stream_load
```

**常见坑**
- 导入太频繁（每秒很多次小批量）：版本数过多，触发 `too many versions` 类错误，compaction 跟不上。要攒批，控制导入频率。
- label 生成规则不对：每次重试都换新 label，就失去了幂等能力；label 太长或含非法字符也会失败。
- partial update 时 columns 必须包含主键；同一批里混合部分列和整行写入要小心。
- at-least-once + 非主键模型（明细 / 聚合模型）会导致重复或重复累加。
- 乱序：同一主键的两条更新如果分在不同批次、不同并行度写入，后写的覆盖先写的，可能“旧覆盖新”。写入前按主键 keyBy 可以保证同主键在同一个 sink 并行度内有序。

**Doris 对比**（flink-doris-connector）：

| | StarRocks | Doris |
|---|---|---|
| 写入方式 | Stream Load | Stream Load |
| 更新模型 | 主键模型 | Unique Key 模型（推荐 Merge-on-Write） |
| 删除标记 | `__op` = 1 | 隐藏列 `__DORIS_DELETE_SIGN__`（连接器 `sink.enable-delete`） |
| 部分列更新 | `partial_update` | `partial_columns`（待确认） |
| exactly-once | `sink.semantic = exactly-once` | `sink.enable-2pc`（默认开启） + `sink.label-prefix`（必填） |

> **结合项目**：项目下游写 StarRocks 主键模型，用的是**自定义 Stream Load**：
> - **label 幂等**：失败重试时复用 label，同一批数据不会重复导入。
> - **多个 BE 轮询**：直接向 BE 发 Stream Load 并轮询，分散导入压力，也省去 FE 重定向。
> - **`__op` 删除**：用 `__op = 1` 表达删除，和 CDC 的 delete 事件对应。
> - **partial update**：只更新部分列，多个作业可以各自更新同一张表的不同列。
> 项目里使用官方 StarRocks connector 的地方**没有配置 `sink.semantic`**，即默认 at-least-once。因为目标是主键模型，重放的数据按主键覆盖，结果是幂等的，所以 at-least-once 在这里是可以接受的。面试时可以主动说明这一点：没用 exactly-once 不是疏忽，而是主键模型 + upsert 已经保证了最终结果正确，同时避免了“数据要等 checkpoint 才可见”的延迟。

**面试怎么问**
1. **Flink 写 StarRocks 怎么保证不丢不重？**
   要点：Stream Load + label 幂等；at-least-once + 主键模型 upsert 幂等；或 exactly-once 用事务接口两阶段提交，代价是可见性延迟。
2. **StarRocks 主键模型怎么删除和部分更新？**
   要点：`__op` 列，0 upsert、1 delete；`partial_update` + `columns`；主键模型是 Delete + Insert 的 Merge-On-Write。
3. **为什么自己写 Stream Load 而不用官方 connector？**
   要点：可如实回答需要精细控制（label 规则、BE 轮询、`__op` / partial update 的组合）；同时说明官方 connector 也支持这些能力，自定义的代价是维护成本。

---

### 5.10.5 文件系统、Hive、Paimon、Iceberg（湖仓趋势）

**是什么**

- **文件系统 / Hive**：把流数据按分区写成文件（Parquet、ORC），供离线查询。
- **Paimon / Iceberg**：湖表格式。在文件之上加了“表”的能力：快照、ACID、更新删除、增量读。
- **湖仓（Lakehouse）趋势**：用一套便宜的存储（HDFS / 对象存储）同时服务实时和离线，减少 Kafka + 数据库的多份存储。

**原理**

```text
文件系统 sink 写入流程：
  数据 ──▶ in-progress 文件 ──(滚动条件)──▶ pending 文件 ──(checkpoint 完成)──▶ finished 文件
  分区提交：分区数据写完后（按处理时间或 watermark 判断）
           → 写 _SUCCESS 文件 / 在 Metastore 添加分区 → 下游可见

Paimon（流式湖仓，源自 Flink Table Store）：
  每个 bucket 一棵 LSM 树：写入先进内存 → 刷成有序文件 → 后台 compaction 合并
  主键表 merge-engine：deduplicate（默认）/ partial-update / aggregation / first-row
  changelog-producer：none / input / lookup / full-compaction（决定下游流读能否拿到完整 changelog）
  支持流读（像 Kafka 一样订阅变更）和批读

Iceberg：
  快照 + manifest 管理文件；Flink 每次 checkpoint 提交一个快照
  v2 格式支持行级删除（equality delete / position delete），可做 upsert
  多引擎生态（Spark、Trino、Flink）成熟
```

**怎么用**

```sql
-- 文件系统 sink（按天/小时分区）
CREATE TABLE fs_sink (
  user_id STRING, amount DOUBLE, dt STRING, hr STRING
) PARTITIONED BY (dt, hr) WITH (
  'connector' = 'filesystem',
  'path' = 'hdfs:///warehouse/orders',
  'format' = 'parquet',
  'sink.rolling-policy.file-size' = '128MB',
  'sink.rolling-policy.rollover-interval' = '15 min',
  'sink.partition-commit.trigger' = 'partition-time',
  'sink.partition-commit.delay' = '1 h',
  'partition.time-extractor.timestamp-pattern' = '$dt $hr:00:00',
  'sink.partition-commit.policy.kind' = 'success-file'
);

-- Paimon 主键表
CREATE CATALOG paimon WITH ('type' = 'paimon', 'warehouse' = 'hdfs:///paimon');
USE CATALOG paimon;
CREATE TABLE ods_orders (
  id INT, amount DOUBLE, update_time TIMESTAMP(3),
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'bucket' = '4',
  'merge-engine' = 'deduplicate',
  'changelog-producer' = 'lookup'
);
```

**常见坑**
- 不开 checkpoint，文件永远停留在 in-progress / pending，下游看不到数据。
- checkpoint 间隔短 → 小文件多。需要合并（文件系统 `auto-compaction`，湖表的 compaction）。
- 分区提交依赖 watermark 时，watermark 不推进，分区永远不提交。
- Paimon 流读需要合适的 changelog-producer，否则下游拿不到正确的 -U。

> **结合项目**：本项目未涉及（项目 ODS 在 Kafka，结果在 StarRocks）。

**面试怎么问**
1. **Flink 写 HDFS 怎么保证 exactly-once？为什么要开 checkpoint？**
   要点：两阶段提交：文件 in-progress → pending → checkpoint 完成后 finished；分区提交策略。
2. **了解 Paimon / Iceberg 吗？湖仓有什么好处？**
   要点：LSM + 主键表 / 快照 + 行级删除；流批一体、存储便宜、可更新、可流读；趋势是部分替代 Kafka ODS + 数据库的组合。

---

### 5.10.6 格式：json、debezium-json、canal-json、avro

**是什么**

format 决定“字节流 ↔ 表行”怎么转换。分两类：
- **普通格式**：json、csv、avro、raw、protobuf、parquet、orc —— 只能表达 append（INSERT）。
- **changelog 格式**：debezium-json、canal-json、maxwell-json、ogg-json —— 能表达增删改，读出来带 RowKind。

**原理**

```text
debezium-json：{"before":..,"after":..,"op":"u"}  ──▶ -U(before) +U(after)
canal-json：   {"data":[..],"old":[..],"type":"UPDATE"} ──▶ -U +U（data 是数组，可能一条消息多行）
json：         {"id":1,"name":"a"}                 ──▶ +I
avro：         二进制 + schema                       ──▶ +I（avro-confluent 搭配 Schema Registry）
```

常用参数：

| 格式 | 参数 | 说明 |
|---|---|---|
| json | `json.ignore-parse-errors` | 解析失败跳过（默认 false） |
| json | `json.fail-on-missing-field` | 缺字段报错（默认 false） |
| json | `json.timestamp-format.standard` | `SQL`（默认）或 `ISO-8601` |
| debezium-json | `debezium-json.schema-include` | 消息是否带 schema 包装 |
| canal-json | `canal-json.database.include` / `canal-json.table.include` | 按库 / 表过滤（正则） |
| avro-confluent | `avro-confluent.url` | Schema Registry 地址（旧版参数名不同，待确认） |

CDC 消息“至少一次”投递导致重复时，可以设 `table.exec.source.cdc-events-duplicate = true`（需要声明主键），Flink 会加 ChangelogNormalize 去重。

**怎么用**

```sql
CREATE TABLE ods_canal (
  id INT, name STRING,
  PRIMARY KEY (id) NOT ENFORCED
) WITH (
  'connector' = 'kafka',
  'topic' = 'canal_topic',
  'properties.bootstrap.servers' = 'kafka:9092',
  'format' = 'canal-json',
  'canal-json.table.include' = 'orders',
  'canal-json.ignore-parse-errors' = 'true'
);
```

**常见坑**
- `json.ignore-parse-errors = true` 会静默丢数据，要配合监控。
- JSON 时间格式不匹配（`2024-01-01T00:00:00Z` vs `2024-01-01 00:00:00`）导致解析失败。
- changelog 格式写入 Kafka 时，update 会被拆成两条消息（-U、+U），消费者要成对处理。

> **结合项目**：项目 CDC 消息是自定义 JSON（`op` + `before` + `data`），结构上介于 debezium-json（before / after / op）和 canal-json（data / old / type）之间，**不能直接用**任何一个内置 changelog 格式解析。如果要接 Flink SQL，有三种办法：自定义 format（实现 DeserializationFormatFactory）；在 DataStream 里解析后 `fromChangelogStream`；或在 CDC 作业里改为输出标准 debezium-json。

**面试怎么问**
1. **debezium-json 和 canal-json 有什么区别？**
   要点：debezium 是 before / after / op，单行；canal 是 data / old / type，data 是数组，old 只含变化字段。
2. **普通 json 和 changelog 格式的区别？**
   要点：前者只有 INSERT；后者带 RowKind，能表达更新删除。

---

## 5.11 面试专题：为什么不用 Flink SQL

**是什么**

面试官看到“项目全是 DataStream”，常会问“为什么不用 Flink SQL”。
这个问题考的是：你是否了解 SQL 的能力边界，以及技术选型的权衡。不要回答“不会写 SQL”。

**原理（答题框架）**

```text
       SQL 的优势                          项目场景里 DataStream 的理由
 ──────────────────────────        ─────────────────────────────────────────────
 开发快、可读性好                    业务逻辑非标准：维表变更要触发重算，
 自动优化（MiniBatch、两阶段、        SQL 的 Lookup / Temporal Join 都不会回刷历史结果
   Split Distinct、Codegen）
 COUNT DISTINCT 自带引用计数         上游 CDC 消息是自定义 JSON（op / before / data），
 Join / 窗口 / 去重开箱即用            内置 debezium-json / canal-json 不能直接解析
                                    写 StarRocks 需要精细控制：label 幂等、BE 轮询、
                                      __op 删除、partial update 组合
                                    状态可控：DataStream 可手动设 uid，
                                      SQL 改逻辑后 savepoint 很难兼容
                                    维表方案灵活：广播 + 本地缓存、LRU 缓存、Async I/O
```

**怎么用（参考回答）**

> 我们主要用 DataStream，原因有几个：
> 第一，业务逻辑不是标准的聚合和 Join。比如参与率的计算，维表变了要触发重算，SQL 的 Lookup Join 和 Temporal Join 都不会回刷历史结果，所以我们用 CDC 监听维表，在 DataStream 里自己触发。
> 第二，上游 CDC 的消息是我们自定义的 JSON，下游写 StarRocks 也是自定义 Stream Load，带 label 幂等、`__op` 删除和部分列更新，用 DataStream 控制更直接。
> 第三，SQL 作业改逻辑后很难从 savepoint 恢复，而 DataStream 可以手动给算子设 uid、自己掌控状态结构，迭代时更可控。
> 不过 SQL 也有明显优势。比如我们汇总作业里手写的去重计数，就缺少引用计数，同一个用户有多台网关时，一台网关离开分组就会把用户删掉；而 SQL 的 COUNT DISTINCT 在撤回时自带引用计数，不会有这个问题。所以我认为标准的 ETL、窗口统计、整库同步适合用 SQL，复杂的有状态业务逻辑用 DataStream，两者可以混用。

**常见坑**
- 只说 DataStream 的好处，不承认 SQL 的优势，显得片面。
- 说“SQL 性能差”是不准确的，常规场景下 SQL 有代码生成和自动优化，性能不差。
- 说出的理由要和项目事实对得上，不要扩展成项目里没有的场景。

> **结合项目**：“状态可控”是 DataStream 的通用优势，其余理由和对比点都来自本项目的实际做法：DataStream 为主；CDC → Kafka 的自定义 JSON；参与率作业直连 CDC 监听维表触发重算；自定义 Stream Load 写 StarRocks 主键模型；两次 keyBy + MapState 的去重计数及其引用计数缺陷；KeyedProcessFunction + MapState 的 Top1；广播 / LRU / Async I/O 三种维表方案。

**面试怎么问**
1. **为什么不用 Flink SQL？**
   要点：按上面四点（非标准逻辑、自定义协议、写入控制、状态兼容）+ 承认 SQL 优势（引用计数、自动优化）+ 给出选型原则。
2. **如果让你用 SQL 重写，哪些部分适合？**
   要点：Top1 → ROW_NUMBER 去重；去重计数 → COUNT DISTINCT（顺便修复引用计数问题）；同步 JDBC 维表 → Lookup Join + PARTIAL 缓存；“维表变更触发重算”仍保留 DataStream，通过 `fromChangelogStream` / `toChangelogStream` 混用。
3. **项目里手写逻辑和 SQL 内部实现有什么相通之处？**
   要点：分组变化先删后插 ≈ retract；每网关最新一条 ≈ 去重保留最后一条；两次 keyBy 去重 ≈ Split Distinct 的两层聚合；label 幂等 + 主键模型 ≈ upsert sink 的幂等写。

---

## 本章面试速查

| 问题 | 一句话答案 |
|---|---|
| Flink SQL 执行流程 | Calcite 解析 → 校验 → RelNode → 优化 → ExecNode → Transformation + Codegen |
| 动态表 | 流是表的 changelog，持续查询把输入 changelog 变成输出 changelog |
| 四种 RowKind | +I、-U、+U、-D；-U 用于让下游撤回旧值 |
| 什么会产生回撤 | 非窗口聚合、outer join、Top-N、去重保留最后一条、CDC 源 |
| 状态无限增长 | `table.exec.state.ttl`、1.18+ `STATE_TTL` hint、改窗口 TVF |
| 去重 | ROW_NUMBER = 1，ORDER BY 时间属性；proctime 保留第一条最省 |
| 四种 Join | Regular（全量状态）、Interval（时间范围）、Temporal（事件时间版本）、Lookup（查外部维表） |
| 聚合优化 | MiniBatch、Local-Global、Split Distinct、FILTER 共享 distinct 状态 |
| COUNT DISTINCT 回撤 | MapView 存引用计数，归零才减 |
| 改 SQL 能否恢复 | 一般不能；Compiled Plan 解决版本升级，不解决逻辑变更 |
| CDC 增量快照 | chunk 切分 + 高低水位合并 binlog + 最小 HW 起读 binlog 过滤 |
| CDC 启动模式 | initial / earliest / latest / specific-offset / timestamp / snapshot，只对首次启动有效 |
| server-id | 每个 Reader 一个，全集群唯一，冲突会互踢 |
| CDC → Kafka | 一次读多处用、可回溯、减压；注意主键做 key 保序 |
| StarRocks 写入 | Stream Load + label 幂等；主键模型 `__op` 删除、partial update；at-least-once + 主键幂等 |
| upsert-kafka | 主键做 key，null value 删除；读时需 ChangelogNormalize |


---

# 第6章 内存模型、调优、运维与高频面试题

> 本章定位：前五章讲「Flink 是什么、怎么工作」，本章讲「怎么调、怎么查、怎么运维」。
> 以 **Flink 1.20** 为准。用到原理时一句话带过，并注明「见第 X 章」。
> 第1章 架构与运行时；第2章 DataStream；第3章 时间与窗口；第4章 状态与容错；第5章 SQL/CDC。
> 不确定的参数名、默认值一律标「（待确认）」，面试时可以说「我记得是……，具体以官方文档为准」。

除 6.17 面试题汇总外，每个知识点按统一结构组织：

1. 是什么 / 现象
2. 原理
3. 怎么做 / 关键参数
4. 常见坑
5. 结合项目（blockquote）
6. 面试怎么问

先给一张「线上出问题时从哪看起」的总地图：

```text
                       ┌──────────────────────────┐
                       │  告警 / 用户反馈 数据延迟   │
                       └────────────┬─────────────┘
                                    ▼
        ┌──────────── 作业还在 RUNNING 吗？（YARN / Flink REST）────────────┐
        │ 否                                                               │ 是
        ▼                                                                  ▼
  看异常历史 + TM/JM 日志                                   lag 在涨吗？吞吐掉了吗？
  ├─ 容器被杀 -104/137 → 6.3 内存                             ├─ 有反压 → 6.5 反压 → 6.6 倾斜
  ├─ OOM / GC            → 6.1 / 6.9                          ├─ checkpoint 慢/失败 → 6.7 / 6.8
  ├─ 心跳超时 / 连接丢失  → 6.13                               ├─ 外部系统慢 → 6.10
  ├─ checkpoint 连续失败 → 6.7                                 └─ Kafka 端问题 → 6.11
  └─ 资源不足 NoResource → 6.4
        │
        ▼
  从最新 checkpoint / savepoint 恢复 → 6.14 运维
```

---

## 6.1 TaskManager 内存模型

### 6.1.1 是什么

- Flink 1.10 起统一了 TaskManager 的内存模型（FLIP-49），1.11 统一了 JobManager 的内存模型（FLIP-116）。
- 核心思想：**用户只配一个总量，Flink 按规则把它切成若干块**，并据此生成 JVM 参数（`-Xmx`、`-Xms`、`-XX:MaxDirectMemorySize`、`-XX:MaxMetaspaceSize`）。
- 好处：内存用途清晰；容器（YARN / K8s）大小与 JVM 参数自动对齐，不容易超用被杀。

### 6.1.2 原理：内存组成

**树状结构：**

```text
Total Process Memory                      taskmanager.memory.process.size   ← 容器大小（YARN/K8s 推荐配这个）
├── Total Flink Memory                    taskmanager.memory.flink.size     ← Standalone 推荐配这个
│   ├── JVM Heap（-Xmx = -Xms = 两者之和）
│   │   ├── Framework Heap                taskmanager.memory.framework.heap.size     默认 128m
│   │   └── Task Heap                     taskmanager.memory.task.heap.size          默认 = 剩余部分
│   └── Off-Heap
│       ├── Managed Memory（本地内存）     taskmanager.memory.managed.fraction        默认 0.4 × Total Flink
│       │                                 taskmanager.memory.managed.size            显式指定时覆盖 fraction
│       └── Direct Memory（-XX:MaxDirectMemorySize = 下面三者之和）
│           ├── Framework Off-Heap        taskmanager.memory.framework.off-heap.size 默认 128m
│           ├── Task Off-Heap             taskmanager.memory.task.off-heap.size      默认 0
│           └── Network                   taskmanager.memory.network.fraction        默认 0.1 × Total Flink
│                                         taskmanager.memory.network.min / max       min 默认 64m
├── JVM Metaspace                         taskmanager.memory.jvm-metaspace.size      默认 256m（-XX:MaxMetaspaceSize）
└── JVM Overhead                          taskmanager.memory.jvm-overhead.fraction   默认 0.1 × Total Process
                                          taskmanager.memory.jvm-overhead.min / max  默认 192m / 1g
```

**横向条形图（按 3G 容器、默认参数）：**

```text
|<------------------------------------ Total Process 3072m ------------------------------------>|
|<-------------------------------- Total Flink 2508.8m -------------------------->|  Meta | Ovh  |
| FwHeap | Task Heap 998.4m      | Managed 1003.5m          | FwOff | Network      | 256m  |307.2m|
| 128m   |                       | (RocksDB / 批算子)        | 128m  | 250.9m       |       |      |
|<-- JVM Heap 1126.4m (-Xmx) --->|                          |<- Direct 378.9m ---->|       |      |
```

**每块内存的用途：**

| 内存块 | 在哪 | 谁在用 | 默认 | 关键参数 |
|---|---|---|---|---|
| Framework Heap | JVM 堆 | Flink 框架自身（TaskExecutor、RPC 等） | 128m | `framework.heap.size`，一般不动 |
| Task Heap | JVM 堆 | 用户代码、HashMapStateBackend 的状态、算子对象 | 剩余全部 | `task.heap.size` |
| Managed Memory | 本地内存（非 Direct） | RocksDB（block cache + memtable）、批处理排序/哈希、Python UDF | 0.4 × Total Flink | `managed.fraction` / `managed.size` |
| Framework Off-Heap | Direct | 框架的堆外开销 | 128m | 一般不动 |
| Task Off-Heap | Direct | 用户代码/连接器申请的 Direct 内存、Native 库 | 0 | 遇到 `Direct buffer memory` OOM 时调大 |
| Network | Direct | 网络栈 Buffer（上下游 ResultPartition / InputGate） | 0.1 × Total Flink | `network.fraction/min/max` |
| JVM Metaspace | 本地内存 | 类元数据 | 256m | `jvm-metaspace.size` |
| JVM Overhead | 本地内存 | 线程栈、Code Cache、GC 自身、glibc 等不可控开销 | 0.1 × Process，[192m, 1g] | `jvm-overhead.*` |

补充几点：

- **Managed Memory 的消费者权重**：`taskmanager.memory.managed.consumer-weights`，1.20 默认 `OPERATOR:70,STATE_BACKEND:70,PYTHON:30`（待确认）。同一个 slot 里有多类消费者时按权重切分。
- **Network 的 max**：早期版本默认 1g，后续版本放开为不设上限（待确认具体版本），以 fraction 为准。
- **Network Buffer**：每个 buffer 大小是 `taskmanager.memory.segment-size`（默认 32kb）；每个 channel 独占 `taskmanager.network.memory.buffers-per-channel`（默认 2）个，每个 gate 额外浮动 `floating-buffers-per-gate`（默认 8）个。原理见第1章「Credit-based 流控」。
- **HashMapStateBackend 下 streaming 作业基本不用 Managed Memory**，此时 40% 的 managed 等于白白浪费，可调成 0 把内存让给 Task Heap。

### 6.1.3 怎么做 / 关键参数

**三种配法，选一种，不要混用：**

| 方式 | 配什么 | 适用 |
|---|---|---|
| 配总进程内存 | `taskmanager.memory.process.size` | YARN / K8s（推荐） |
| 配 Flink 总内存 | `taskmanager.memory.flink.size` | Standalone |
| 配细项 | `task.heap.size` + `managed.size` | 需要精确控制堆和托管内存时 |

**按 3G 容器手算一遍（默认参数）：**

```text
1. Process            = 3072m
2. JVM Overhead       = 3072 × 0.1 = 307.2m      （在 [192m, 1g] 区间内，取 307.2m）
3. Metaspace          = 256m
4. Total Flink        = 3072 - 307.2 - 256 = 2508.8m
5. Network            = 2508.8 × 0.1 = 250.88m   （≥ 64m）
6. Managed            = 2508.8 × 0.4 = 1003.52m
7. Framework Heap/Off = 128m / 128m，Task Off-Heap = 0
8. Task Heap          = 2508.8 - 250.88 - 1003.52 - 128 - 128 = 998.4m
=> -Xmx = -Xms = 128 + 998.4 = 1126.4m
=> -XX:MaxDirectMemorySize = 128 + 0 + 250.88 = 378.88m
=> -XX:MaxMetaspaceSize = 256m
```

**怎么确认实际生效值：**

- TaskManager 启动日志开头会打印一段 `Final TaskExecutor Memory configuration`，列出每块大小。
- Web UI → Task Managers → 某个 TM → Metrics / Memory 页，能看到内存模型和各块使用量。
- REST API：`/taskmanagers/<tmId>` 返回 `memoryConfiguration`，`/taskmanagers/<tmId>/metrics` 返回使用量。

**按问题调哪块：**

| 现象 | 调哪个 |
|---|---|
| `java.lang.OutOfMemoryError: Java heap space` | 调大 `task.heap.size` 或总内存；或调小 managed |
| `OutOfMemoryError: Direct buffer memory` | 调大 `task.off-heap.size` |
| `OutOfMemoryError: Metaspace` | 调大 `jvm-metaspace.size`，排查类加载泄漏 |
| `Insufficient number of network buffers` | 调大 `network.fraction` / `network.min` |
| 容器被 YARN 杀（-104） | 调大 `jvm-overhead`，或总内存；排查 RocksDB / native 超用 |
| RocksDB 读放大、block cache 命中率低 | 调大 managed（fraction 或减少每 TM slot 数） |

### 6.1.4 常见坑

1. **同时配了 `process.size`、`flink.size` 和细项，数加不起来**，启动报 `IllegalConfigurationException`。
2. **在 `env.java.opts` 里手写 `-Xmx`**，与 Flink 计算的值冲突。堆大小只能通过内存参数改。
3. **HashMap 状态后端还保留 40% managed**，堆不够用频繁 GC，托管内存却空着。
4. **slot 越多，每个 slot 分到的 managed 越少**。RocksDB 的 block cache 按 slot 平分，slot 多了反而命中率低。
5. **Metaspace 泄漏**：Session 模式反复提交作业、用户代码里起线程不关、JDBC Driver 注册不注销，都会导致类卸载不掉。
6. **只盯着堆**：容器被杀往往不是堆的问题，而是堆外（RocksDB、Netty、glibc arena）超出了 Overhead 预留。
7. **TM 太小**：Framework Heap、Framework Off-Heap、Metaspace、Overhead 下限这些固定开销加起来接近 700m，1G 的 TM 实际可用很少。

### 6.1.5 结合项目

> 项目 TM 规格为 3G、每个 TM 2 个 slot，状态后端是 RocksDB。按默认比例算：Managed 约 1003m，平均每个 slot 约 500m 给 RocksDB；Task Heap 约 998m；Network 约 251m。
>
> 项目的诊断脚本会通过 Flink REST API 采集 JM/TM 的配置和内存模型，并**多次采样**内存使用，取峰值算使用率：
> - 峰值使用率 ≥ 90%：判为「不足」；≥ 80%：「偏紧」；< 45%：「可缩容」。
> - 推荐值 = 峰值 / 0.65，向上取整到 256MB 的倍数（留约 35% 余量）。
> - 缩容时单次最多缩 25%，避免一步缩过头。
> - Network 的 `RequestedMemoryUsage` ≥ 100% 判为网络内存不足。
>
> 多次采样取峰值，而不是单次取值，是为了避开 GC 前后堆使用率的大幅波动。

### 6.1.6 面试怎么问

- Q：TaskManager 内存由哪些部分组成？
  - 答：从外到内三层：Process = Flink 总内存 + Metaspace + Overhead；Flink 总内存 = 堆（Framework + Task）+ 堆外（Managed + Direct）；Direct = Framework Off-Heap + Task Off-Heap + Network。
- Q：Managed Memory 给谁用？用 HashMap 状态后端还需要吗？
  - 答：给 RocksDB、批处理排序/哈希、Python。流作业用 HashMap 基本不用，可调成 0。
- Q：`-Xmx` 是怎么算出来的？
  - 答：Framework Heap + Task Heap，且 `-Xms` 等于 `-Xmx`。
- Q：Direct OOM 和 Heap OOM 分别怎么处理？
  - 答：见上表。

---

## 6.2 JobManager 内存模型

### 6.2.1 是什么

JobManager 负责调度、checkpoint 协调、维护 ExecutionGraph、提供 REST 和 Web UI（详见第1章）。它不跑用户的数据处理逻辑，所以内存模型比 TM 简单。

### 6.2.2 原理

```text
Total Process Memory                 jobmanager.memory.process.size
├── Total Flink Memory               jobmanager.memory.flink.size
│   ├── JVM Heap                     jobmanager.memory.heap.size          默认 = 剩余部分
│   └── Off-Heap                     jobmanager.memory.off-heap.size      默认 128m
├── JVM Metaspace                    jobmanager.memory.jvm-metaspace.size 默认 256m
└── JVM Overhead                     jobmanager.memory.jvm-overhead.*     默认 0.1，[192m, 1g]
```

JM 堆里主要放：

- ExecutionGraph（并行度越大、算子越多，越大）。
- Checkpoint 统计信息和元数据（含 operator state 的小状态句柄）。
- 异常历史、已完成作业的归档信息。
- 用户 `main()` 中构建 JobGraph 的对象（Application 模式下 main 在 JM 上执行）。

### 6.2.3 怎么做 / 关键参数

**按 1G 容器手算：**

```text
Process      = 1024m
Overhead     = 1024 × 0.1 = 102.4m → 小于下限 192m → 取 192m
Metaspace    = 256m
Total Flink  = 1024 - 192 - 256 = 576m
Off-Heap     = 128m
Heap         = 576 - 128 = 448m   → -Xmx448m
```

其他参数：

- `jobmanager.memory.enable-jvm-direct-memory-limit`：是否给 JM 设置 `-XX:MaxDirectMemorySize`，默认 false。
- `web.exception-history-size`：异常历史保留条数，默认 16。
- `state.checkpoints.num-retained`（1.20 新 key 为 `execution.checkpointing.num-retained`，待确认）：保留的 checkpoint 数量，影响 JM 元数据量。

### 6.2.4 常见坑

1. 1G 的 JM 堆只有约 448m。并行度很高（几百上千）的大作业，ExecutionGraph 很大，JM 会频繁 GC 甚至 OOM，表现为 UI 卡顿、心跳超时。
2. operator state 太大（比如 Kafka 旧 Consumer 的 union state、或用户把大对象放进 ListState）会让 checkpoint 元数据变大，压到 JM 上。
3. Application 模式下 `main()` 在 JM 上执行，如果 main 里预加载大文件，会挤占 JM 堆。

### 6.2.5 结合项目

> 项目每个作业 JM 1G，按上面算堆约 448m。作业并行度不大，JM 只负责一个作业（Application 模式一个作业一个集群），1G 一般够用。诊断脚本的第 3 步会同时采集 JM 的配置和内存模型，可以据此判断 JM 是否偏紧。

### 6.2.6 面试怎么问

- Q：JM 内存由哪些部分组成？JM 内存不够会有什么现象？
  - 答：Heap + Off-Heap + Metaspace + Overhead。不够时 UI 慢、REST 超时、心跳超时，甚至 JM OOM 导致整个作业重启。
- Q：并行度大了 JM 要不要加内存？
  - 答：要。ExecutionGraph 和 checkpoint 统计信息都随并行度线性增长。

---

## 6.3 RocksDB 与 Managed Memory；容器被杀分析

### 6.3.1 是什么 / 现象

- RocksDB 是 C++ 写的嵌入式 KV 库，通过 JNI 调用，**内存在 JVM 堆外，不受 `-Xmx` 管**（状态后端原理见第4章）。
- Flink 1.10 起默认把 RocksDB 的内存纳入 Managed Memory 管控（`state.backend.rocksdb.memory.managed: true`）。
- 但 RocksDB 的内存控制不是硬上限，加上 glibc 内存碎片，**进程 RSS 仍可能超过容器大小**，于是：
  - YARN 报 `Container ... is running beyond physical memory limits ... Killing container`，退出码 **-104**。
  - 或 Linux / cgroup 的 OOM Killer 发 SIGKILL，退出码 **137**（128 + 9）。

### 6.3.2 原理

**RocksDB 内存组成：**

```text
RocksDB 进程内内存（native）
├── Block Cache        读缓存：数据块 + index/filter 块（开启 managed 后放进共享 cache）
├── MemTable           写缓存（write buffer），写满后 flush 成 SST
├── Index / Filter     SST 的索引和布隆过滤器（managed 模式下计入 block cache）
├── Iterator 固定块     迭代器 pin 住的块（不受控）
└── Compaction 缓冲     压缩时的读写缓冲（不受控）
```

**Managed Memory 与 RocksDB 的关系：**

```text
TaskManager（3G，2 slot）
┌──────────────────────── Managed Memory ≈ 1003m ────────────────────────┐
│  Slot 1 ≈ 501m                          │  Slot 2 ≈ 501m                │
│  ┌──────── 共享 Cache + WriteBufferManager ┐│  ┌──── 共享 Cache + WBM ────┐ │
│  │  write buffer 占比 write-buffer-ratio=0.5││  │                          │ │
│  │  high-prio(index/filter) 占比 0.1        ││  │                          │ │
│  │  ┌────────┐ ┌────────┐ ┌────────┐       ││  │  ┌────────┐ ┌────────┐   │ │
│  │  │RocksDB │ │RocksDB │ │RocksDB │       ││  │  │RocksDB │ │RocksDB │   │ │
│  │  │算子A    │ │算子B    │ │算子C    │       ││  │  │算子A    │ │算子B    │   │ │
│  │  └────────┘ └────────┘ └────────┘       ││  │  └────────┘ └────────┘   │ │
│  └──────────────────────────────────────────┘│  └──────────────────────────┘ │
└──────────────────────────────────────────────────────────────────────────────┘
同一 slot 内所有有状态算子的 RocksDB 实例共享一个 Cache 和 WriteBufferManager。
```

关键点：

- 托管内存按 slot 切分，同一 slot 里的多个 RocksDB 实例**共享**一份 cache。
- 开启 managed 后，用户配的 `state.backend.rocksdb.block.cache-size` 等单实例 cache 参数不再生效。
- Block Cache 默认不是 strict limit（strict_capacity_limit=false），可以短时超用。

**容器被杀的退出码：**

| 退出码 | 含义 | 谁杀的 | 典型原因 |
|---|---|---|---|
| -104 | 物理内存超限 | YARN NodeManager | 进程 RSS > 容器内存：RocksDB、Direct、Netty、glibc 碎片 |
| -103 | 虚拟内存超限 | YARN NodeManager | 开了 vmem 检查（一般建议关闭 `yarn.nodemanager.vmem-check-enabled`） |
| 137 | 收到 SIGKILL | OOM Killer / cgroup / 人工 kill -9 / K8s OOMKilled | 节点内存紧张、容器超 limit |
| 143 | 收到 SIGTERM | YARN / K8s 正常停止 | 被主动停（如 AM 释放容器、抢占、人工 kill） |
| 1 | 进程异常退出 | JVM 自身 | 堆 OOM 后退出（视 `-XX:+ExitOnOutOfMemoryError` 等配置） |

**排查思路：**

```text
容器被杀
 ├─ 退出码 -104 / 137？
 │    ├─ 是：堆外超用（堆 OOM 是 JVM 抛异常，不会被外部杀）
 │    │     ├─ 用 RocksDB？ → 看 block-cache-usage / cur-size-all-mem-tables 指标
 │    │     ├─ 用了 native 库 / Direct？ → 看 Direct 使用量
 │    │     └─ glibc arena 碎片 → 设置 MALLOC_ARENA_MAX 或换 jemalloc
 │    └─ 137 还要看节点是否整体内存紧张（dmesg 里的 oom-killer 记录）
 └─ 143：先确认是不是被正常停止或被抢占，而不是故障
```

### 6.3.3 怎么做 / 关键参数

| 参数 | 默认 | 说明 |
|---|---|---|
| `state.backend.rocksdb.memory.managed` | true | RocksDB 使用托管内存 |
| `state.backend.rocksdb.memory.write-buffer-ratio` | 0.5 | 共享内存中写缓存占比 |
| `state.backend.rocksdb.memory.high-prio-pool-ratio` | 0.1 | index/filter 等高优先级块占比 |
| `state.backend.rocksdb.memory.fixed-per-slot` | 无 | 每个 slot 固定给 RocksDB 多少内存，覆盖 managed |
| `taskmanager.memory.jvm-overhead.fraction/min/max` | 0.1 / 192m / 1g | 加大 Overhead 给不可控堆外留余量 |
| `containerized.taskmanager.env.MALLOC_ARENA_MAX` | 无 | 限制 glibc arena 数量，缓解碎片（待确认是否适用你的环境） |

止血三板斧：

1. **加大 JVM Overhead**（如 fraction 0.15～0.2），给不可控部分留缓冲。
2. **减少每个 TM 的 slot 数**或加大 TM 内存，让每个 slot 的 RocksDB 有足够空间。
3. **开启 RocksDB native 指标**，确认是 memtable 还是 block cache 超用：
   - `state.backend.rocksdb.metrics.block-cache-usage: true`
   - `state.backend.rocksdb.metrics.cur-size-all-mem-tables: true`
   - `state.backend.rocksdb.metrics.estimate-live-data-size: true`
   - 开启 native 指标有性能开销，排查完可关闭。

### 6.3.4 常见坑

1. 误以为「被 YARN 杀了就是堆不够」，盲目加 `task.heap`，结果容器更容易超限。
2. 自己设了 `block.cache-size`，以为生效，实际在 managed 模式下被忽略。
3. 关闭了 `memory.managed`，每个 RocksDB 实例按自己的参数无限申请，算子一多内存就爆。
4. 一个 slot 里有很多有状态算子（slot sharing 默认把整条链放一个 slot），共享一份 cache，单算子可用的更少。
5. 用 `yarn.nodemanager.pmem-check-enabled=false` 关掉物理内存检查来「解决」-104，治标不治本，最后会被系统 OOM Killer 杀（137）。

### 6.3.5 结合项目

> 项目诊断脚本用关键字规则给重启原因归类，其中三条与本节相关：「容器超内存被 YARN 杀（-104）」「SIGKILL（137）」「SIGTERM（143）」。这样能区分「被 YARN 按内存杀」「被系统强杀」「被正常停止」三种情况，避免把 143 也当成内存故障。
>
> 项目 TM 3G、2 slot，每个 slot 给 RocksDB 约 500m。如果诊断报告里出现 -104，优先考虑加大 Overhead 或 TM 内存，而不是加堆。

### 6.3.6 面试怎么问

- Q：作业被 YARN 杀，日志里 exit code -104，怎么分析？
  - 答：-104 是物理内存超限，说明进程 RSS 超过容器大小。堆有 `-Xmx` 封顶，所以一般是堆外：RocksDB、Direct、Netty、glibc 碎片。先看 RocksDB native 指标，再加 Overhead 或总内存，减少 slot 数。
- Q：RocksDB 的内存受 Flink 管吗？
  - 答：默认纳入 Managed Memory，同一 slot 内所有实例共享一个 Cache 和 WriteBufferManager。但不是硬限制，iterator、compaction 等仍可能超用。
- Q：137 和 143 有什么区别？
  - 答：137 是 SIGKILL，强杀，常见于 OOM Killer；143 是 SIGTERM，正常停止信号。

---

## 6.4 资源配置：并行度、Slot、TM 规格、YARN 换算

### 6.4.1 是什么

资源配置要回答四个问题：

1. 每个算子开多少并行度？
2. 每个 TM 几个 slot？
3. 每个 TM 多大内存、几个 CPU？
4. 向 YARN 申请多少资源？

slot、并行度、slot sharing 的概念见第1章。

### 6.4.2 原理

```text
作业并行度 = 4，每 TM 2 slot，开启 slot sharing（默认）
                   TM-1 (3G, 2 vcore)                 TM-2 (3G, 2 vcore)
             ┌─────────────┬─────────────┐     ┌─────────────┬─────────────┐
             │   Slot 1    │   Slot 2    │     │   Slot 3    │   Slot 4    │
             │ Source[0]   │ Source[1]   │     │ Source[2]   │ Source[3]   │
             │ Map[0]      │ Map[1]      │     │ Map[2]      │ Map[3]      │
             │ Window[0]   │ Window[1]   │     │ Window[2]   │ Window[3]   │
             │ Sink[0]     │ Sink[1]     │     │ Sink[2]     │ Sink[3]     │
             └─────────────┴─────────────┘     └─────────────┴─────────────┘
需要的 slot 数 = 各 slot sharing group 中最大并行度之和（只有 default 组时 = 最大并行度）
TM 数      = ceil(slot 数 / 每 TM slot 数) = ceil(4 / 2) = 2
```

- 同一 TM 内的 slot **只隔离托管内存，不隔离 CPU 和堆**。
- slot 多：同 TM 内的任务可共享连接、广播数据，减少网络传输；但一个 TM 挂掉影响面大，GC 互相干扰。
- slot 少（如 1 个）：隔离好，但 JVM 固定开销摊不开。

### 6.4.3 怎么做 / 关键参数

**并行度估算：**

```text
并行度 ≈ 峰值 QPS / 单并行度处理能力 × 冗余系数(1.2～1.5)
```

- 单并行度处理能力靠压测：先用较小并行度跑满（出现反压），记录 `numRecordsInPerSecond`。
- **Source 并行度**：Kafka 的并行度不要超过分区数，否则多余的 subtask 空跑。最好是分区数的约数（如 12 分区配 3/4/6/12），保证分配均匀。
- **重算子**（窗口、join、外部查询）可单独设高并行度：`.setParallelism(n)`。
- **Sink 并行度**：受外部系统写入能力约束，不一定越大越好（如数据库连接数）。

**最大并行度（max parallelism）：**

- 决定 key group 数量，是状态扩缩容的上限（原理见第4章）。
- 默认：`并行度 × 1.5` 向上取 2 的幂，最小 128，最大 32768。
- 上线前就要固定（`pipeline.max-parallelism`），**改了就无法从旧状态恢复**。

**TM 规格经验：**

| 场景 | 建议 |
|---|---|
| 无状态或小状态 ETL | 每 TM 2～4 slot，每 slot 1～2G |
| RocksDB 大状态 | 每 TM 1～2 slot，加大 managed，TM 4～8G |
| 外部 IO 密集 | slot 可以多一些，CPU 不是瓶颈 |

**YARN 资源换算：**

```text
TM 容器内存    = taskmanager.memory.process.size（YARN 会向上取整到 yarn.scheduler.minimum-allocation-mb 的整数倍）
TM 容器 vcore = yarn.containers.vcores（默认 = taskmanager.numberOfTaskSlots）
JM 容器内存    = jobmanager.memory.process.size
JM 容器 vcore = yarn.appmaster.vcores（默认 1）

单作业总内存 = JM + TM 数 × TM 内存
单作业总 vcore = 1 + TM 数 × 每 TM vcore
```

示例（以并行度 4 为例，JM 1G、TM 3G、每 TM 2 slot）：

```text
TM 数    = 4 / 2 = 2
总内存   = 1G + 2 × 3G = 7G
总 vcore = 1 + 2 × 2 = 5
```

提交示例（Application 模式）：

```bash
flink run-application -t yarn-application \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=3072m \
  -Dtaskmanager.numberOfTaskSlots=2 \
  -Dparallelism.default=4 \
  -Dyarn.application.queue=<队列名> \
  ./job.jar
```

### 6.4.4 常见坑

1. **Source 并行度 > Kafka 分区数**：多余 subtask 没有分区，可能拖住 watermark（见 6.11）。
2. **slot 数和 vcore 不匹配**：一个 TM 4 slot 却只有 1 个 vcore，CPU 被抢。
3. **YARN 最小分配单位**：如 minimum-allocation-mb = 2048，申请 3G 实际给 4G，造成浪费。
4. **队列资源不够**：作业卡在 ACCEPTED，或者报 `NoResourceAvailableException`。
5. **并行度随意改**：没设 max parallelism 时，默认值依赖并行度，后续扩容可能超出上限。
6. **只看平均吞吐**：要按峰值（大促、早高峰）估算，并留冗余。

### 6.4.5 结合项目

> 项目 20 多个作业，统一 Application 模式提交，资源示例为 JM 1G、TM 3G、每 TM 2 slot。每个作业独占一个 YARN Application，互不影响；代价是每个作业都有一个 JM 的固定开销（20 多个作业就是 20 多 G 只用于 JM）。

### 6.4.6 面试怎么问

- Q：并行度怎么设？
  - 答：先压测单并行度能力，按峰值 QPS 除以单并行度能力，再乘 1.2～1.5 冗余。Source 不超过 Kafka 分区数，最好是约数。Sink 受外部系统约束。
- Q：slot 和并行度什么关系？
  - 答：slot 是资源单位，并行度是任务数。开启 slot sharing 时，所需 slot 数等于最大并行度。
- Q：一个 TM 配几个 slot 好？
  - 答：看状态和隔离需求。大状态 RocksDB 少 slot，让每个 slot 托管内存充足；轻量 ETL 可多 slot 摊薄 JVM 开销。
- Q：max parallelism 有什么用？能改吗？
  - 答：决定 key group 数，是扩容上限。改了会导致状态无法恢复，所以上线前要定好。

---

## 6.5 反压排查

### 6.5.1 是什么 / 现象

- 反压（Backpressure）：下游处理不过来，上游被迫降速。
- Flink 基于 Credit 的流控天然支持反压，不会丢数据，也不会撑爆内存（原理见第1章）。
- 现象：
  - Web UI 上算子显示 HIGH（红色）。
  - Kafka lag 持续上涨，数据延迟变大。
  - checkpoint 变慢、对齐时间长，甚至超时失败（barrier 被堵在 buffer 后面）。
  - 吞吐上不去，CPU 却不高（说明不是算力不够，而是在等）。

### 6.5.2 原理

**反压的传播方向与源头：**

```text
数据流向 ───────────────────────────────────────────────────────▶
 Source  ──▶  Map  ──▶  KeyBy/Window  ──▶  AsyncLookup  ──▶  Sink
 backPressured backPressured backPressured    busy 100%        idle
 (HIGH)       (HIGH)        (HIGH)           ← 反压源头       (下游不忙)
反压传播方向 ◀───────────────────────────────────────────────────
规则：从 Source 往下游找，第一个「自己不被反压、但很忙（busy 高）」的算子就是瓶颈。
      它的上游都是被反压（backPressured 高），它的下游是空闲（idle 高）。
```

**三个时间指标（1.13 起，每秒毫秒数，三者之和约 1000）：**

| 指标 | 含义 |
|---|---|
| `busyTimeMsPerSecond` | 真正在处理数据的时间 |
| `backPressuredTimeMsPerSecond` | 因下游没有可用 buffer 而等待的时间 |
| `idleTimeMsPerSecond` | 没有输入数据、空等的时间 |

**Web UI 反压等级**（按 backPressured 比例）：OK ≤ 10%，LOW 10%～50%，HIGH > 50%。

**辅助指标：**

- `outPoolUsage` 高：本算子的输出 buffer 满，说明下游慢（本算子被反压）。
- `inPoolUsage` 高：本算子输入 buffer 满，说明本算子处理慢（可能是瓶颈）。

### 6.5.3 怎么做

**定位步骤：**

1. **Web UI → Job → 算子图**：看哪些算子是 HIGH，颜色从红到蓝表示 busy 程度。
2. **找第一个「busy 高、不被反压」的算子**，它就是瓶颈。
3. **算子链干扰**：多个算子 chain 在一起时 UI 上只显示一个节点，无法区分是谁慢。临时关闭 chain 定位：`pipeline.operator-chaining.enabled: false`（老 key 为 `pipeline.operator-chaining`，待确认），或在代码里 `disableChaining()` / `startNewChain()`。注意：关 chain 会改变拓扑，生产环境慎用。
4. **看 subtask 粒度**：如果只有个别 subtask busy 100%，其他很闲，是**数据倾斜**（见 6.6）。
5. **火焰图**：`rest.flamegraph.enabled: true`（默认 false，1.13 起支持），Web UI 上看瓶颈算子的 On-CPU / Off-CPU 调用栈。
   - On-CPU 热点集中在用户函数：计算慢，优化逻辑。
   - Off-CPU 大量时间在等 Socket / 锁：外部 IO 慢。
   - 大量时间在 RocksDB JNI：状态访问慢（见 6.8）。
6. **看 GC**：瓶颈算子所在 TM 的 GC 时间是否异常（见 6.9）。
7. **看外部系统**：数据库、Redis、StarRocks 的响应时间和负载。

**常见原因与解决：**

| 原因 | 判断依据 | 解决思路 |
|---|---|---|
| Sink 写入慢 | Sink busy 高，外部库负载高 | 攒批、增大批次、提高 sink 并行度、外部扩容 |
| 外部查询慢（维表） | 同步查询算子 busy 高、Off-CPU 在等 IO | Async I/O、本地缓存、预加载、批量查询 |
| 数据倾斜 | 个别 subtask busy 100% | 加盐、两阶段聚合（见 6.6） |
| GC 频繁 | GC 时间占比高、堆使用高 | 调大堆、减少对象创建、换 RocksDB |
| 状态太大 / RocksDB 慢 | 火焰图在 RocksDB get/put | 调 RocksDB 参数、TTL、减少状态访问 |
| 计算逻辑重 | On-CPU 在用户函数 | 优化算法、提高并行度 |
| 资源不足 | CPU 打满 | 加并行度、加 vcore |

**缓解 checkpoint 受反压的影响**（不解决根因，只是让 checkpoint 能完成）：

- 开启 **Buffer Debloating**（1.14+）：`taskmanager.network.memory.buffer-debloat.enabled: true`，自动缩小 in-flight 数据量，让 barrier 更快到达。
- 开启 **Unaligned Checkpoint**（见 6.7）。

### 6.5.4 常见坑

1. **把被反压的算子当成瓶颈**。被反压的是受害者，瓶颈在它的下游。
2. **算子链导致看不清**：整条链一个颜色，需要拆开看。
3. **只加并行度**：如果瓶颈是外部系统，加并行度只会把外部系统压垮。
4. **只看平均值**：要看每个 subtask，倾斜在平均值里看不出来。
5. **Source 显示 busy 高** 不一定是问题：Source 在拉取和反序列化，忙是正常的；关键看它是否被反压。
6. 旧版本（1.13 前）的反压检测靠线程栈采样，结果不准；1.13 起基于时间指标。

### 6.5.5 结合项目

> 项目中有一个「参与率」作业，在维表关联时使用**同步 JDBC 查询**。初始化阶段全量数据灌入时，大量记录同时触发数据库查询，算子处理不过来，可能形成背压。背压导致 barrier 在 buffer 中排队，checkpoint 在 180 秒内完成不了就超时；由于可容忍失败次数配置为 0，一次超时就会触发作业重启（这是推断，尚未用指标严格验证）。
>
> 改进思路：
> - 把同步 JDBC 改成 Async I/O（项目里 201 作业已经用 `unorderedWait`、capacity 8 的方案）。
> - 加大 LRU 缓存命中率，或对维表预加载。
> - 把可容忍 checkpoint 失败次数调到 2～3，避免一次超时就重启。
> - 视情况开启 unaligned checkpoint 或 buffer debloating。
>
> 项目诊断脚本的第 6 步会采集各算子的输入输出量和反压级别，可以直接定位哪个算子是 HIGH。

### 6.5.6 面试怎么问

- Q：怎么定位反压源头？
  - 答：Web UI 看反压等级，从 Source 往下找，第一个 busy 高但自身不被反压的算子就是瓶颈。算子链影响判断时拆链。再用火焰图看瓶颈算子在干什么。
- Q：反压会导致什么问题？
  - 答：延迟升高、lag 增长；barrier 被阻塞导致 checkpoint 慢或超时；严重时 checkpoint 连续失败引发重启。
- Q：怎么解决反压？
  - 答：先找根因：sink 慢就攒批，外部查询慢就异步+缓存，倾斜就打散，GC 就调内存。checkpoint 层面可开 unaligned 和 buffer debloating 兜底。

---

## 6.6 数据倾斜

### 6.6.1 是什么 / 现象

- 数据倾斜：数据在各 subtask 之间分布不均，少数 subtask 处理大部分数据。
- 现象：
  - Web UI 中某算子各 subtask 的 `Records Received` 差距很大。
  - 个别 subtask busy 100%，其他 idle 高。
  - 个别 subtask 的 checkpoint 状态大小、同步/异步时长明显偏大。
  - 整体反压，lag 上涨；个别 TM GC 频繁或被杀。

### 6.6.2 原理

**keyBy 前 vs keyBy 后：**

```text
keyBy 前的倾斜（Source 端不均）
  Kafka P0: ████████████  Kafka P1: ██  Kafka P2: ██
  原因：生产者按某个热点字段写分区；分区数与并行度不整除。
  解决：rebalance / rescale 打散，或修复上游分区策略。

keyBy 后的倾斜（热点 key）
  key=北京 ████████████████   subtask-0（hash(北京) 落在这）
  key=上海 ███                 subtask-1
  key=其他 ██                  subtask-2
  原因：key 分布本身不均，同一个 key 必然进同一个 subtask。
  解决：rebalance 无效！必须改 key（加盐）或做预聚合。
```

**加盐两阶段聚合：**

```text
                 第一阶段（打散）                          第二阶段（合并）
原始 key ──▶ key + "_" + random(0..N-1) ──▶ 局部聚合 ──▶ 去掉盐 ──▶ 按原始 key 汇总
 北京         北京_0 / 北京_1 / ... / 北京_7      8 个 subtask 分担      北京       一个 subtask，但数据量已缩小 N 倍
```

**Local-Global（预聚合）：**

```text
上游每个 subtask 先在本地攒一批（按 key 合并） ──▶ 只把局部结果发给下游 ──▶ 下游全局合并
效果：下游收到的记录数从「原始条数」降为「上游并行度 × key 数」
```

### 6.6.3 怎么做

**定位：**

1. Web UI → 算子 → SubTasks 页签：比较各 subtask 的 Records Received / Bytes Received。
2. Checkpoint 详情：比较各 subtask 的 Checkpointed Data Size。
3. 抽样统计 key 分布：临时加一个旁路，统计 Top key。

**解决方案：**

| 方案 | 适用场景 | 说明 |
|---|---|---|
| rebalance / rescale | keyBy 前的倾斜 | 轮询打散，只对无 key 的算子有效 |
| 加盐两阶段聚合 | keyBy 后聚合（sum、count、max） | 第一阶段 key 加随机后缀，第二阶段去盐汇总 |
| Local-Global | SQL 聚合 | 开 MiniBatch 后优化器自动拆两阶段 |
| Split Distinct | SQL 的 COUNT DISTINCT 倾斜 | 按 distinct key 哈希分桶，再汇总 |
| 过滤 / 单独处理热点 key | 有明确的异常热点（如空值、默认值、测试账号） | 过滤掉或旁路单独处理 |
| 调整 key | key 粒度太粗 | 换更细的 key，如「城市」→「城市+门店」 |
| 提高并行度 | 轻度倾斜 | 热点 key 仍在一个 subtask，效果有限 |

**SQL 侧参数：**

```yaml
table.exec.mini-batch.enabled: true
table.exec.mini-batch.allow-latency: 2s
table.exec.mini-batch.size: 5000
table.optimizer.agg-phase-strategy: TWO_PHASE            # 默认 AUTO
table.optimizer.distinct-agg.split.enabled: true         # 拆分 COUNT DISTINCT
table.optimizer.distinct-agg.split.bucket-num: 1024
```

**DataStream 加盐示意：**

```java
// 第一阶段：加盐，局部窗口聚合
stream
  .map(e -> Tuple2.of(e.key + "_" + ThreadLocalRandom.current().nextInt(8), e.value))
  .keyBy(t -> t.f0)
  .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
  .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1))
  // 第二阶段：去盐，按原始 key + 窗口汇总
  .map(t -> Tuple2.of(t.f0.substring(0, t.f0.lastIndexOf('_')), t.f1))
  .keyBy(t -> t.f0)
  .window(TumblingEventTimeWindows.of(Duration.ofMinutes(1)))
  .reduce((a, b) -> Tuple2.of(a.f0, a.f1 + b.f1));
```

### 6.6.4 常见坑

1. **对 keyBy 后的倾斜用 rebalance**：无效，keyBy 会重新按 key 哈希。
2. **加盐后做 COUNT DISTINCT / TopN**：不能简单相加。去重要按「去重字段」打散，而不是随机盐；TopN 要两阶段各取 TopN。
3. **两阶段窗口的时间语义**：第二阶段窗口要能接住第一阶段窗口输出的时间戳（窗口输出的时间戳是窗口结束时间 - 1ms），否则结果错位。
4. **MiniBatch 增加延迟**：`allow-latency` 是攒批的最大等待时间，对延迟敏感的场景要权衡。
5. **Kafka 分区不均**：生产者用固定 key 写入，导致源头就倾斜。
6. **空值 key**：大量 null、空串、默认值打到一个 key，最常见也最容易忽略。

### 6.6.5 结合项目

> 本项目未涉及（项目资料中没有数据倾斜处理的明确案例）。项目诊断脚本采集的「各算子输入输出」可作为发现倾斜的入口：若同一算子各 subtask 的输入量差距很大，即可判断存在倾斜。

### 6.6.6 面试怎么问

- Q：数据倾斜怎么发现？怎么解决？
  - 答：UI 看各 subtask 的接收量、busy、状态大小。keyBy 前倾斜用 rebalance；keyBy 后倾斜用加盐两阶段聚合、Local-Global、过滤热点 key、换更细的 key。
- Q：为什么 keyBy 后 rebalance 没用？
  - 答：同一个 key 一定被哈希到同一个 subtask，rebalance 之后再 keyBy 又回到原样。必须改变 key 本身。
- Q：COUNT DISTINCT 倾斜怎么办？
  - 答：SQL 开 `distinct-agg.split.enabled`，按去重字段哈希分桶，第一层在桶内去重计数，第二层求和。

---

## 6.7 Checkpoint 调优

### 6.7.1 是什么 / 现象

Checkpoint 原理（barrier、对齐、异步快照）见第4章。本节只讲调优。常见问题：

- checkpoint 耗时越来越长，接近或超过超时时间。
- checkpoint 失败：`Checkpoint expired before completing`。
- 连续失败超过阈值：`Exceeded checkpoint tolerable failure threshold`，作业重启。
- checkpoint 太频繁，影响吞吐。

### 6.7.2 原理：一次 checkpoint 的时间拆解

```text
JM 触发 ──▶ barrier 从 Source 注入 ──▶ 到达算子 ──▶ 对齐 ──▶ 同步快照 ──▶ 异步上传 ──▶ ACK ──▶ JM 完成
           |<----- Start Delay ----->|<- Alignment ->|<- Sync ->|<--- Async --->|
           |<------------------------------ End to End Duration ------------------------------>|
```

Web UI → Checkpoints → 某次 → 展开算子 → 展开 subtask，能看到每段耗时：

| 字段 | 偏大说明什么 | 方向 |
|---|---|---|
| Start Delay（barrier 到达延迟） | barrier 在路上被堵：反压 | 解决反压；unaligned；buffer debloating |
| Alignment Duration | 多输入算子各通道 barrier 到达不齐：反压或倾斜 | 同上 |
| Sync Duration | 同步阶段慢：RocksDB flush memtable、算子 `snapshotState` 里做了重活 | 别在 snapshotState 里做慢 IO；控制 memtable |
| Async Duration | 上传慢：状态大、对象存储慢、文件多 | 增量 checkpoint；TTL 瘦身；文件合并 |
| Checkpointed Data Size | 本次增量大小 | 关注增长趋势 |
| Full Checkpoint Data Size | 全量状态大小 | 是否无限增长（缺 TTL） |
| Processed / Persisted In-flight Data | unaligned 时持久化的 buffer 数据量 | 越大恢复越慢 |

**Aligned vs Unaligned：**

```text
Aligned（默认）：先到的通道暂停消费，等所有通道 barrier 到齐再快照
  ch1: ─ d d d |B| ......(阻塞等待)......
  ch2: ─ d d d d d d d d d d d |B|
  反压时 ch2 的 barrier 很久才到 → 对齐时间长

Unaligned（1.11+）：barrier 一到就越过 buffer 中的数据，把这些 in-flight 数据一起存进 checkpoint
  ch2: ─ d d d d d |B| ← barrier 直接插队到输出端
  代价：checkpoint 变大（多了 in-flight 数据），恢复时要重放这些数据
```

### 6.7.3 怎么做 / 关键参数

**核心参数（1.20 配置 key，DataStream API 有对应方法）：**

| 参数 | 默认 | 建议 |
|---|---|---|
| `execution.checkpointing.interval` | 无（不开启） | 1～5 分钟常见；按恢复时间和 EOS 可见延迟权衡 |
| `execution.checkpointing.timeout` | 10min | 大于正常耗时的 2～3 倍 |
| `execution.checkpointing.min-pause` | 0 | 保证两次之间至少处理一段时间，防止 checkpoint 首尾相连 |
| `execution.checkpointing.max-concurrent-checkpoints` | 1 | 一般保持 1 |
| `execution.checkpointing.tolerable-failed-checkpoints` | 0（待确认） | 建议 2～3，偶发超时不至于重启 |
| `execution.checkpointing.mode` | EXACTLY_ONCE | AT_LEAST_ONCE 不对齐，延迟更低 |
| `execution.checkpointing.unaligned.enabled` | false | 反压严重时开启（老 key `execution.checkpointing.unaligned`） |
| `execution.checkpointing.aligned-checkpoint-timeout` | 0 | 先对齐，超时再切 unaligned，推荐与 unaligned 一起用 |
| `state.backend.incremental` | false | RocksDB 大状态必开（1.20 新 key `execution.checkpointing.incremental`，待确认） |
| `execution.checkpointing.externalized-checkpoint-retention` | 见文档 | 生产建议 RETAIN_ON_CANCELLATION |
| `state.checkpoints.num-retained` | 1 | 保留 2～3 个，最新的坏了还能回退 |
| `execution.checkpointing.file-merging.enabled` | false | 1.20 新增，合并小文件（待确认是否成熟） |

**DataStream 写法示意（1.20）：**

```java
env.enableCheckpointing(3 * 60 * 1000L);                       // 间隔
CheckpointConfig cc = env.getCheckpointConfig();
cc.setCheckpointTimeout(180_000L);                              // 超时
cc.setMinPauseBetweenCheckpoints(30_000L);                      // 最小间隔
cc.setTolerableCheckpointFailureNumber(2);                      // 可容忍失败次数
cc.setMaxConcurrentCheckpoints(1);
cc.enableUnalignedCheckpoints();                                // 按需
cc.setAlignedCheckpointTimeout(Duration.ofSeconds(30));         // 按需
```

**排查清单：**

```text
checkpoint 慢 / 失败
├─ Start Delay / Alignment 大？ → 有反压 → 先按 6.5 解决；兜底开 unaligned + debloating
├─ Sync 大？                     → 算子 snapshotState 做了慢操作？sink 在 checkpoint 时 flush 太慢？
├─ Async 大？                    → 状态大 / 上传慢 → 增量、TTL、检查 S3/HDFS 带宽
├─ 只有个别 subtask 慢？          → 数据倾斜（6.6）或该节点磁盘/网络差
├─ 状态持续增长？                 → 缺 TTL、key 无限增长（6.8）
└─ 失败原因是异常而非超时？        → 看 JM 日志：权限、存储不可用、序列化失败
```

**间隔怎么定：**

- **太频繁的代价**：每次都有 barrier 对齐、RocksDB flush、上传文件；产生大量小文件和对象存储请求；EOS sink 频繁提交事务。
- **太稀疏的代价**：故障后要重放的数据多，恢复慢；EOS sink（如 Kafka 事务）的数据可见延迟 = checkpoint 间隔。
- 经验：间隔 1～5 分钟；超时取「正常耗时的 2～3 倍」；min-pause 取间隔的 10%～50%。

### 6.7.4 常见坑

1. **可容忍失败次数为 0**：一次超时就 failover，重启后状态恢复又要时间，形成「超时 → 重启 → 追数据反压 → 再超时」的循环。
2. **unaligned 的限制**：只支持 EXACTLY_ONCE；savepoint 永远是对齐的；in-flight 数据多时 checkpoint 很大，恢复慢。
3. **`snapshotState` 里做同步刷写**：自定义 sink 在 checkpoint 时 flush 外部系统，外部慢就拖慢同步阶段，也会阻塞数据处理。
4. **恢复后的第一次 checkpoint 更大更慢**：默认 NO_CLAIM 恢复模式下，新作业第一次 checkpoint 不能复用旧作业的文件，会做一次全量（见 6.14）。超时设置太紧可能失败。
5. **手动删 `shared/` 目录**：增量 checkpoint 的 `chk-N` 依赖 `shared/` 里的文件，误删会导致无法恢复。
6. **超时 ≥ 间隔时 min-pause 很关键**：否则一次 checkpoint 刚结束下一次立刻开始，作业一直在做 checkpoint。

### 6.7.5 结合项目

> 项目 checkpoint 配置：RocksDB 增量 checkpoint 存 S3，间隔 3 分钟，超时 180 秒，minPause 30 秒，可容忍失败次数 0，保留策略 RETAIN_ON_CANCELLATION，num-retained = 3；重启策略为 fixedDelayRestart(6, 30s)。
>
> 分析：
> - 超时 = 间隔 = 3 分钟，加上 minPause 30 秒，不会出现 checkpoint 首尾相连。
> - 可容忍失败次数为 0 偏严：一次超时就重启。参与率作业在初始化灌数时可能因背压导致 checkpoint 超时并重启（推断）。
> - fixedDelay 的重启次数是**作业生命周期内累计**的，不会因为恢复正常而重置（Flink 实现中 fixed-delay 不重置计数，failure-rate 按时间窗口计数）。长期运行的作业累计失败 6 次就会进入 FAILED，YARN 应用结束，此时依赖外部自愈脚本拉起。
> - 改进：可容忍失败次数调为 2～3；重启策略改为 failure-rate 或 exponential-delay；参与率作业改 Async I/O。
> - num-retained = 3 加上 RETAIN_ON_CANCELLATION，让「找最新可用 checkpoint」的脚本有回退余地。

### 6.7.6 面试怎么问

- Q：checkpoint 慢怎么排查？
  - 答：Web UI 看各阶段耗时。Start Delay 和对齐时间长是反压；Sync 长是快照同步阶段做了重活；Async 长是状态大或存储慢；个别 subtask 慢是倾斜。对症处理。
- Q：什么是 unaligned checkpoint？有什么代价？
  - 答：barrier 越过缓冲中的数据直接往下传，把 in-flight 数据一起存入 checkpoint，避免反压时对齐等待。代价是 checkpoint 变大、恢复变慢，只支持 exactly-once。
- Q：checkpoint 间隔怎么设？
  - 答：权衡恢复时间、EOS 可见延迟和运行开销。常见 1～5 分钟，超时为正常耗时 2～3 倍，配 min-pause。

---

## 6.8 大状态调优（RocksDB）

### 6.8.1 是什么 / 现象

- 大状态：单作业状态几十 GB 到 TB 级，常见于去重、长窗口、双流 join、无 TTL 的 keyed state。
- 现象：checkpoint 越来越慢、恢复时间长、RocksDB 读写慢导致反压、磁盘打满、容器内存超限。

### 6.8.2 原理

```text
RocksDB LSM 结构（每个状态一个 Column Family）
写：put ──▶ MemTable（内存）──写满──▶ Immutable MemTable ──flush──▶ L0 SST
                                                                  │ compaction
                                                                  ▼
                                                    L1 ──▶ L2 ──▶ ... ──▶ Ln（磁盘）
读：get ──▶ MemTable ──▶ Block Cache ──▶ L0 ... Ln（布隆过滤器帮助跳过不相关 SST）

增量 checkpoint：只上传上次之后新生成的 SST 文件；旧文件在 shared/ 目录被多次 checkpoint 共享引用。
```

性能关键：

- **读放大**：key 不在缓存时要逐层查 SST，block cache 越大越好。
- **写放大**：compaction 反复重写数据，占用磁盘 IO 和 CPU。
- **序列化**：RocksDB 每次读写都要序列化/反序列化，比 HashMap 慢一个量级。
- **MapState 优于 ValueState<Map>**：前者每个 entry 独立读写，后者每次读写整个 Map。

### 6.8.3 怎么做 / 关键参数

**1）先瘦身，再调参：**

- **TTL**：给所有业务上有生命周期的状态设 TTL（原理见第4章）。

```java
StateTtlConfig ttl = StateTtlConfig
    .newBuilder(Duration.ofDays(1))                         // 1.20 推荐 Duration 版本
    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
    .cleanupInRocksdbCompactFilter(1000)                    // RocksDB 在 compaction 时清理过期数据
    .build();
descriptor.enableTimeToLive(ttl);
```

- SQL 作业：`table.exec.state.ttl`（全局）；1.19 起可用 `STATE_TTL` hint 给 join / 聚合单独设置（待确认具体语法）。
- **状态内容瘦身**：只存需要的字段；用 ID 代替完整对象；用 BloomFilter / Bitmap 替代 Set 去重。
- **选择合适结构**：大集合用 MapState，不用 ValueState<List/Map>。

**2）RocksDB 参数：**

| 参数 | 默认 | 说明 |
|---|---|---|
| `state.backend.type` | hashmap | 设为 `rocksdb` |
| `state.backend.incremental` | false | 开启增量 checkpoint |
| `state.backend.rocksdb.predefined-options` | DEFAULT | 可选 `SPINNING_DISK_OPTIMIZED`、`SPINNING_DISK_OPTIMIZED_HIGH_MEM`、`FLASH_SSD_OPTIMIZED` |
| `state.backend.rocksdb.localdir` | TM 临时目录 | 指向 SSD，多块盘用逗号分隔 |
| `state.backend.rocksdb.thread.num` | 见文档（待确认） | 后台 flush/compaction 线程数，可调到 4 |
| `state.backend.rocksdb.writebuffer.size` | 64mb | 单个 memtable 大小 |
| `state.backend.rocksdb.writebuffer.count` | 2 | memtable 个数 |
| `state.backend.rocksdb.block.blocksize` | 4kb | 数据块大小，调大可减少 index 内存 |
| `state.backend.rocksdb.block.cache-size` | 8mb | managed 模式下不生效 |
| `state.backend.rocksdb.timer-service.factory` | ROCKSDB | 定时器多时可考虑 HEAP（定时器放堆里，更快但占堆） |
| `state.backend.rocksdb.memory.managed` | true | 见 6.3 |

预定义选项说明：

- `DEFAULT`：通用。
- `SPINNING_DISK_OPTIMIZED`：机械盘，加大 compaction 相关参数。
- `SPINNING_DISK_OPTIMIZED_HIGH_MEM`：机械盘 + 内存充足，更大的 block 和 memtable，注意内存占用。
- `FLASH_SSD_OPTIMIZED`：SSD 优化。
- 还可以通过实现 `RocksDBOptionsFactory` 自定义选项（如开启分区索引、调整 compaction）。

**3）加快恢复：**

- **本地恢复**（Local Recovery）：TM 在本地磁盘保留一份状态副本，task 在原 TM 上重启时直接读本地，无需从远程下载。参数 `state.backend.local-recovery: true`（1.20 新 key 待确认），配合 `taskmanager.state.local.root-dirs`。注意：TM 整体丢失时无效。
- **Changelog 状态后端**（1.15+，FLIP-158）：`state.backend.changelog.enabled: true`，持续上传状态变更日志，checkpoint 更快、更稳，代价是额外存储和恢复时回放。
- **增量 + 合理的 num-retained**：减少每次上传量。

### 6.8.4 常见坑

1. **过期不等于立刻删除**：读到过期数据时会清理；后台清理（HashMap 增量清理、RocksDB compaction filter）新版本默认开启，但 compaction filter 只在 compaction 发生时生效，冷数据所在的层长期不 compaction，过期数据就一直占空间。不要指望 TTL 一到磁盘就降。
2. **TTL 基于处理时间**：Flink 状态 TTL 只支持处理时间，不支持事件时间。
3. **改 TTL 配置后恢复**：从「未开 TTL」到「开 TTL」会导致状态不兼容，需要注意（待确认各版本行为）。
4. **localdir 在小盘上**：RocksDB 本地文件 + compaction 临时空间把磁盘打满。
5. **ValueState<List>** 每次追加都读写整个列表，大状态下极慢；改用 ListState / MapState。
6. **HIGH_MEM 选项**在 managed 模式下与内存预算冲突，可能导致超用。

### 6.8.5 结合项目

> 项目所有作业使用 RocksDB 增量 checkpoint，状态存 S3。项目资料没有提到 TTL、RocksDB 预定义选项、本地恢复的具体配置，这部分本项目未涉及。
>
> 结合增量 checkpoint 的原理：S3 上的 checkpoint 目录中，`chk-N/_metadata` 是元数据入口，真实数据文件在 `shared/` 下被多个 checkpoint 引用。项目的「找 checkpoint」脚本以「有 `_metadata` 的 chk-N」作为可恢复的判断依据，正是因为没有 `_metadata` 的目录说明该次 checkpoint 没有完成。

### 6.8.6 面试怎么问

- Q：大状态作业怎么调优？
  - 答：先瘦身：TTL、只存必要字段、合适的状态结构。再选 RocksDB + 增量 checkpoint，localdir 放 SSD，给足 managed memory，按磁盘选预定义选项。恢复慢用本地恢复或 changelog。
- Q：RocksDB 和 HashMap 状态后端怎么选？
  - 答：状态小、追求性能用 HashMap；状态大、需要增量 checkpoint 用 RocksDB。RocksDB 每次访问都要序列化，比堆内慢，但不受堆大小限制。
- Q：状态 TTL 过期数据什么时候清理？
  - 答：读到时清理；可配全量快照时过滤；后台清理新版本默认开启：HashMap 是增量清理，RocksDB 是 compaction filter 在合并时清理。所以过期数据不是到点立即删除。

---

## 6.9 GC 调优

### 6.9.1 是什么 / 现象

- GC 停顿会让 task 停止处理，表现为吞吐抖动、延迟毛刺、反压。
- Full GC 时间过长会导致心跳超时，TM 被认为丢失，作业重启。
- 常见于：HashMap 状态后端大状态、窗口缓存大量数据、用户代码创建大量临时对象。

### 6.9.2 原理

```text
G1 GC（JDK 11/17 默认）
堆被切成大小相同的 Region：Eden / Survivor / Old / Humongous
 ├─ Young GC：回收 Eden + Survivor，STW，通常几十毫秒
 ├─ Mixed GC：回收年轻代 + 部分老年代 Region
 └─ Full GC：整堆回收，STW 时间长（秒级），应尽量避免
Humongous 对象：超过 Region 一半大小的对象，直接进老年代，频繁分配会触发 GC
```

- Flink 1.20 支持 Java 11 和 Java 17，Java 8 已标记废弃；2.0 不再支持 Java 8（见 6.16）。
- RocksDB 状态在堆外，堆压力小；HashMap 状态全在堆内，状态越大 GC 越重。

### 6.9.3 怎么做 / 关键参数

**JVM 参数通过 Flink 配置传入：**

```yaml
env.java.opts.taskmanager: >-
  -XX:+UseG1GC
  -XX:MaxGCPauseMillis=200
  -XX:+HeapDumpOnOutOfMemoryError
  -XX:HeapDumpPath=/tmp/tm_heapdump.hprof
  -Xlog:gc*:file=<日志目录>/gc.log:time,uptime:filecount=5,filesize=20m
env.java.opts.jobmanager: -XX:+UseG1GC
```

（`-Xlog` 是 JDK 9+ 的统一日志写法；JDK 8 用 `-XX:+PrintGCDetails`。）

**GC 监控指标：**

- `Status.JVM.GarbageCollector.G1_Young_Generation.Count / Time`
- `Status.JVM.GarbageCollector.G1_Old_Generation.Count / Time`
- `Status.JVM.Memory.Heap.Used / Committed / Max`

**Full GC 排查步骤：**

1. 看 GC 日志：Full GC 频率、每次回收前后堆大小。回收后仍很高说明有大量存活对象（状态大或泄漏）。
2. Heap Dump：`jmap -dump:live,format=b,file=heap.hprof <pid>` 或 OOM 自动 dump，用 MAT 分析大对象。
3. 常见元凶：HashMap 状态、窗口里缓存全量元素（用 `apply`/`process` 而不是增量 `reduce`/`aggregate`）、本地缓存无上限、集合类不断增长。
4. 对策：
   - 大状态换 RocksDB。
   - 窗口用增量聚合。
   - 本地缓存设上限和过期（如 Guava/Caffeine 的 maximumSize + expireAfterWrite）。
   - 调大 Task Heap（同时可调小 managed，如果不用 RocksDB）。

### 6.9.4 常见坑

1. **在 `env.java.opts` 里设 `-Xmx`**：与 Flink 内存模型冲突。
2. **HashMap 后端 + 默认 managed 40%**：堆被压缩，GC 频繁，托管内存闲置。
3. **只调 GC 参数不查根因**：Full GC 大多是内存不够或对象泄漏，换 GC 参数治不了。
4. **Full GC 引起心跳超时**：表现为「TM 丢失」，容易误判为网络问题。
5. **用 CMS**：JDK 14 已移除 CMS，新版本用 G1 即可。

### 6.9.5 结合项目

> 项目诊断脚本的第 4 步专门采集 GC 指标（各 TM 的 GC 次数和耗时），第 5 步多次采样内存压力。重启原因归类规则中有「Heap OOM」「Metaspace」「心跳超时」三类，可以把 GC 问题和由 GC 引起的心跳超时区分开。项目使用 RocksDB，状态在堆外，堆压力主要来自用户逻辑和本地缓存（如维表 LRU 缓存）。

### 6.9.6 面试怎么问

- Q：Flink 作业 Full GC 频繁怎么排查？
  - 答：看 GC 日志和堆使用；dump 堆分析大对象；常见是 HashMap 大状态、窗口缓存全量数据、本地缓存无上限。对策：换 RocksDB、增量聚合、缓存加上限、调大堆。
- Q：为什么 Full GC 会导致作业重启？
  - 答：长时间 STW 导致 TM 心跳超时，JM 判定 TM 丢失，触发 failover。

---

## 6.10 外部系统交互调优

### 6.10.1 是什么 / 现象

- Flink 作业的瓶颈往往不在 Flink，而在外部系统：数据库查询、Redis、HTTP 接口、OLAP 写入。
- 现象：查询/写入算子 busy 高、反压；外部系统连接数打满、CPU 飙高；写入报超时或限流错误。

### 6.10.2 原理

**同步 vs 异步查询：**

```text
同步（MapFunction 里直接查）：一条一条串行，吞吐 ≈ 1 / RT
 t ─▶ [req1──wait──resp1][req2──wait──resp2][req3──wait──resp3]
 RT=10ms → 单并行度上限约 100 条/秒

异步（Async I/O）：同时发出多个请求，capacity 控制在途请求上限
 t ─▶ [req1──wait──resp1]
       [req2──wait──resp2]
        [req3──wait──resp3]
 capacity=8，RT=10ms → 单并行度理论上限约 800 条/秒
```

**Async I/O 两种输出模式：**

| 模式 | 输出顺序 | 延迟 | 适用 |
|---|---|---|---|
| `orderedWait` | 与输入一致 | 高（慢请求阻塞后面） | 需要严格顺序 |
| `unorderedWait` | 先完成先输出（但不跨越 watermark） | 低 | 大多数维表查询 |

Async I/O 的在途请求会存入 checkpoint，恢复后重新发出，因此能保证 exactly-once 语义下不丢数据（原理见第2章）。

**写入攒批：**

```text
逐条写：每条一次网络往返 + 一次事务 → 外部系统压力大
攒批写：缓冲到 N 条或 T 秒或 B 字节 → 一次批量写入
       ┌── 条数阈值 ──┐
buffer ─┼── 时间阈值 ──┼─▶ flush ──▶ 外部系统
       └── 字节阈值 ──┘
checkpoint 时也要 flush，保证 checkpoint 完成前数据已写出（at-least-once）
```

### 6.10.3 怎么做

**查询侧（维表关联）：**

| 手段 | 说明 |
|---|---|
| Async I/O | `AsyncDataStream.unorderedWait(stream, fn, timeout, unit, capacity)`；客户端必须是真异步（或用线程池包装） |
| 本地缓存 | LRU + TTL，命中率高时大幅降低外部压力；注意数据新鲜度 |
| 预加载 / 广播 | 维表小（万～百万级）时，全量加载到内存或用广播流推送变更 |
| 批量查询 | 攒一批 key 一次 `IN` 查询 |
| 连接池 | 每个 subtask 一个连接池，在 `open()` 中创建、`close()` 中释放；池大小 × 并行度 ≤ 数据库最大连接数 |
| SQL Lookup Join | `lookup.cache` 相关参数（1.16+ 统一了 lookup cache 选项，待确认具体 key）；支持异步和重试 |

**写入侧：**

| 手段 | 说明 |
|---|---|
| 攒批 | 条数 + 时间 + 字节三个阈值，满足任一即 flush |
| 幂等写入 | 主键 upsert、写入 label 去重，配合 at-least-once 达到效果上的 exactly-once |
| 限流 | Guava RateLimiter 或令牌桶，保护外部系统；也可以降低 sink 并行度 |
| 重试 + 退避 | 指数退避，区分可重试（超时、限流）与不可重试（数据格式错误） |
| 负载均衡 | 多个写入节点轮询，避免单点 |
| 脏数据处理 | 侧输出或死信队列，避免一条坏数据让作业反复重启 |

**Async I/O 示意：**

```java
DataStream<Out> result = AsyncDataStream.unorderedWait(
    input,
    new MyAsyncLookup(),          // 实现 RichAsyncFunction，open() 中建异步客户端和缓存
    3, TimeUnit.SECONDS,          // 单个请求超时
    8);                           // capacity：最大在途请求数
```

### 6.10.4 常见坑

1. **在 `asyncInvoke` 里调同步客户端**：看似异步，实际串行，还可能阻塞 mailbox 线程。没有异步客户端时，用独立线程池包装。
2. **capacity 太大**：外部系统被打爆；太小：吞吐上不去。
3. **超时没处理**：默认超时会抛异常让作业失败，需要重写 `timeout()` 方法给出降级结果。
4. **缓存没 TTL**：维表更新后长期读到旧值。
5. **攒批只按条数**：低峰期数据迟迟凑不够，延迟变大，必须有时间阈值。
6. **checkpoint 时 flush 很慢**：拖慢 checkpoint 同步阶段（见 6.7）。
7. **连接在构造函数里创建**：函数对象会被序列化分发，连接必须在 `open()` 里创建。
8. **同步查询 + 全量初始化**：首次启动大批数据涌入，同步查询扛不住，形成背压。

### 6.10.5 结合项目

> 项目的外部系统交互方式：
> - **StarRocks 写入**：自定义 Stream Load sink，攒批写入；用 label 保证幂等（同一个 label 重复提交不会重复导入）；多个 BE 节点轮询，分散写入压力。
> - **201 作业**：用 Async I/O 查询外部数据，模式 `unorderedWait`，capacity 为 8。
> - **维表关联**：两种方案并存：广播 + 本地缓存；同步 JDBC + LRU 缓存（TTL 5 分钟）。
> - **已知风险**：参与率作业的同步 JDBC 查询在初始化全量灌入时可能形成背压，checkpoint 一超时作业就会重启（推断）。改进方向是改用 Async I/O，或预热缓存、调高可容忍失败次数。
>
> 重启原因归类规则里有一条是「StarRocks / JDBC 写入异常」，用于快速识别由外部系统导致的失败。

### 6.10.6 面试怎么问

- Q：维表关联怎么做？各方案怎么选？
  - 答：维表小且变化少：预加载或广播；维表大、查询频繁：Async I/O + LRU 缓存；维表在 Kafka/CDC 里：用广播流或 temporal join。权衡数据新鲜度、内存、外部压力。
- Q：Async I/O 的原理？ordered 和 unordered 区别？
  - 答：一个 subtask 内同时维持多个在途请求，capacity 控制上限；ordered 按输入顺序输出，unordered 先完成先输出，但不跨 watermark 乱序。在途请求会进 checkpoint。
- Q：写外部系统怎么优化？
  - 答：攒批（条数+时间+字节）、幂等写、限流、指数退避重试、多节点负载均衡、脏数据旁路。

---

## 6.11 Kafka 相关调优

### 6.11.1 是什么 / 现象

- Kafka 是 Flink 最常见的 Source 和 Sink。
- 常见问题：消费 lag 持续增长；部分分区不消费；watermark 不推进；offset 提交异常；EOS 写 Kafka 报事务超时。

### 6.11.2 原理

**KafkaSource（FLIP-27 新 Source）分区分配：**

```text
JobManager                                TaskManager
┌─────────────────────────┐       ┌────────────────────────────────┐
│ KafkaSourceEnumerator   │       │ SourceReader[0]  ← P0, P3       │
│  - 周期发现新分区         │──分配──▶│ SourceReader[1]  ← P1, P4       │
│  - 把分区(split)分给 reader│       │ SourceReader[2]  ← P2, P5       │
└─────────────────────────┘       └────────────────────────────────┘
offset 存在 Flink 状态里（split 状态），不依赖 Kafka 的 consumer group 协调
```

要点：

- KafkaSource 用 `assign` 方式分配分区，**不走 Kafka consumer group 的 rebalance**，所以不会有「消费者组再平衡风暴」。
- **offset 以 Flink checkpoint 为准**。提交回 Kafka（`commit.offsets.on.checkpoint`，默认 true）只是为了让外部能看到消费进度，不用于容错。
- 恢复时：从 checkpoint/savepoint 恢复则用状态里的 offset；全新启动才用 `OffsetsInitializer`（earliest / latest / committedOffsets / timestamp）。

**EOS 写 Kafka（两阶段提交，原理见第4章）：**

```text
checkpoint n 期间：数据写入事务 T(n)（未提交，read_committed 消费者看不到）
barrier 到达    ：preCommit，flush 事务
checkpoint n 完成：commit T(n)，数据对下游可见
=> 下游可见延迟 ≈ checkpoint 间隔
```

### 6.11.3 怎么做 / 关键参数

**消费侧：**

| 参数 | 说明 |
|---|---|
| `setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))` | 有提交位点从位点开始，没有则从最早 |
| `commit.offsets.on.checkpoint` | 默认 true，checkpoint 完成后提交 offset |
| `partition.discovery.interval.ms` | 分区发现间隔；新版 connector 默认开启，约 5 分钟（待确认） |
| `max.poll.records`、`fetch.max.bytes`、`max.partition.fetch.bytes` | 单次拉取量，影响吞吐 |
| `WatermarkStrategy.withIdleness(Duration)` | 分区无数据时标记 idle，避免拖住 watermark |
| watermark 对齐（1.15+） | `withWatermarkAlignment(group, maxDrift)`，防止快分区跑太远导致状态膨胀 |

**生产侧（KafkaSink）：**

| 参数 | 说明 |
|---|---|
| `setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)` | 开启事务 |
| `setTransactionalIdPrefix("<唯一前缀>")` | EOS 必填，不同作业必须不同 |
| `transaction.timeout.ms` | 必须 ≤ broker 的 `transaction.max.timeout.ms`（broker 默认 15 分钟），且要大于 checkpoint 间隔 + 最大恢复时间 |
| 下游 `isolation.level=read_committed` | 否则会读到未提交和已回滚的数据 |
| `linger.ms`、`batch.size`、`compression.type` | 攒批和压缩，提升吞吐 |

**Lag 监控：**

- Flink 侧指标：
  - `KafkaSourceReader.KafkaConsumer.records-lag-max`（Kafka 客户端指标透传）。
  - `pendingRecords`（FLIP-33 标准指标，待确认 KafkaSource 是否在所有版本都上报）。
  - `currentFetchEventTimeLag` / `currentEmitEventTimeLag`：事件时间维度的延迟。
- Kafka 侧：`kafka-consumer-groups.sh --describe --group <group>`，或 Kafka Exporter / Burrow 等工具。

**分区数与并行度：**

```text
分区数 12，并行度 4  → 每个 reader 3 个分区，均匀 ✓
分区数 12，并行度 5  → 3/3/2/2/2，不均 △
分区数 12，并行度 16 → 4 个 reader 空闲 ✗
```

### 6.11.4 常见坑

1. **外部看 lag 呈锯齿状**：offset 只在 checkpoint 完成时提交，间隔 3 分钟时外部 lag 会每 3 分钟掉一次。告警阈值要考虑这一点，或者直接用 Flink 内部指标。
2. **没开 checkpoint 也没开 auto commit**：外部完全看不到消费进度。
3. **改了 group.id 不会重置 offset**：从 checkpoint 恢复时用的是状态里的 offset，与 group.id 无关。想重新消费要不带状态启动，或用 savepoint + `allowNonRestoredState` 去掉 source 状态（需配合 uid 处理）。
4. **EOS 事务超时**：作业停太久，事务被 broker 中止，恢复时报错或丢数据。
5. **transactional id 前缀重复**：两个作业互相 fence，报 `ProducerFencedException`。
6. **空闲分区拖住 watermark**：某些分区长期没数据，窗口永远不触发（原理见第3章）。
7. **旧的 FlinkKafkaConsumer / FlinkKafkaProducer**：已废弃，新作业用 KafkaSource / KafkaSink；Flink 2.0 不再提供（随 SourceFunction 移除）。
8. **Kafka 扩分区**：新分区要靠分区发现才能被消费；分区不能缩。

### 6.11.5 结合项目

> 本项目资料中没有 Kafka 参数和 lag 监控的具体配置。可结合的事实：项目 checkpoint 间隔 3 分钟，若使用 KafkaSource 默认的 `commit.offsets.on.checkpoint`，外部看到的消费位点会以 3 分钟为步长前进。诊断脚本的重启原因归类中有「Kafka 异常」一类。现有自愈脚本只看 YARN 状态，看不到 lag 上涨，这是改进方向之一（见 6.12）。

### 6.11.6 面试怎么问

- Q：Flink 消费 Kafka 的 offset 存在哪？提交到 Kafka 有什么用？
  - 答：存在 Flink checkpoint 的 source 状态里，恢复以状态为准。提交到 Kafka 只是为了监控消费进度，不参与容错。
- Q：并行度和分区数什么关系？
  - 答：并行度不应超过分区数，最好是约数。超过的 reader 空闲，可能拖住 watermark。
- Q：Kafka lag 上涨怎么排查？
  - 答：先看是否反压（下游慢）；无反压看 source 是否吞吐受限（并行度、拉取参数、反序列化慢）；再看是否有分区倾斜或新分区未被发现。
- Q：Flink 写 Kafka 怎么保证 exactly-once？
  - 答：KafkaSink 设 EXACTLY_ONCE，配 transactional id 前缀和合适的事务超时，基于两阶段提交；下游 read_committed。

---

## 6.12 监控指标体系

### 6.12.1 是什么

- 目标：在用户发现之前发现问题。覆盖「作业活着吗」「数据在流吗」「延迟大吗」「容错正常吗」「资源够吗」五个维度。
- Flink 指标体系：Counter、Gauge、Meter、Histogram；按 JM / TM / Job / Task / Operator 多级作用域组织。

### 6.12.2 原理：监控架构

```text
 ┌────────────┐   Metrics Reporter    ┌──────────────┐   PromQL   ┌──────────┐
 │ JM / TM    │ ───── 暴露/推送 ─────▶ │ Prometheus   │ ─────────▶ │ Grafana  │ 看板
 │ (各级指标)  │   pull: :9249         │ (采集+存储)   │            └──────────┘
 └────────────┘   push: PushGateway   │              │  告警规则   ┌──────────────┐
                                      │              │ ─────────▶ │ Alertmanager │ ─▶ 钉钉/邮件/电话
                                      └──────────────┘            └──────────────┘
 YARN 上容器端口不固定、作业会迁移，常用 PushGateway 推送；K8s 上用 PodMonitor 拉取。
```

### 6.12.3 怎么做：核心指标清单

| 维度 | 指标 | 说明 / 告警思路 |
|---|---|---|
| 存活 | `uptime`、`downtime` | uptime 突然归零 = 发生重启 |
| 存活 | `numRestarts` | 增量 > 0 告警；1.20 中 `fullRestarts` 已废弃 |
| 吞吐 | `numRecordsInPerSecond`、`numRecordsOutPerSecond` | 长时间为 0 或骤降告警 |
| 吞吐 | `numBytesInPerSecond`、`numBytesOutPerSecond` | 配合看数据量变化 |
| 延迟 | Kafka `records-lag-max` / `pendingRecords` | lag 持续上涨告警 |
| 延迟 | `currentEmitEventTimeLag` | 事件时间延迟 |
| 延迟 | `currentInputWatermark` / `currentOutputWatermark` | watermark 长时间不动 = 窗口不触发 |
| 延迟 | latency marker（`metrics.latency.interval`，默认 0 关闭） | 仅排查用，开销大，不建议常开 |
| Checkpoint | `lastCheckpointDuration` | 超过间隔的 50% 预警 |
| Checkpoint | `lastCheckpointSize`、`lastCheckpointFullSize` | 持续增长 = 状态膨胀 |
| Checkpoint | `numberOfFailedCheckpoints`、`numberOfCompletedCheckpoints` | 失败数增长告警；N 分钟内完成数无增长告警 |
| 反压 | `backPressuredTimeMsPerSecond`、`busyTimeMsPerSecond` | 持续 > 500 告警 |
| 反压 | `inPoolUsage` / `outPoolUsage` | 辅助判断 |
| 内存 | `Status.JVM.Memory.Heap.Used/Max`、`Status.Flink.Memory.Managed.Used`、Direct | 使用率 > 90% 告警 |
| GC | `Status.JVM.GarbageCollector.<GC名>.Time/Count` | GC 时间占比过高告警 |
| 网络内存 | `Status.Shuffle.Netty.UsedMemory / TotalMemory / RequestedMemoryUsage`（待确认 key） | ≥ 100% 说明不足 |
| RocksDB | `block-cache-usage`、`estimate-live-data-size`、`num-running-compactions` | 需单独开启 |

**Prometheus Reporter 配置：**

```yaml
# 拉模式
metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory
metrics.reporter.prom.port: 9249-9260

# 推模式（YARN 常用）
metrics.reporter.promgateway.factory.class: org.apache.flink.metrics.prometheus.PrometheusPushGatewayReporterFactory
metrics.reporter.promgateway.hostUrl: http://<pushgateway地址>:9091
metrics.reporter.promgateway.jobName: <作业名>
metrics.reporter.promgateway.randomJobNameSuffix: true
metrics.reporter.promgateway.deleteOnShutdown: false
metrics.reporter.promgateway.interval: 30 SECONDS
```

**告警规则示例（PromQL 思路，指标名以实际导出为准）：**

```text
作业重启       increase(flink_jobmanager_job_numRestarts[5m]) > 0
checkpoint 停滞 increase(flink_jobmanager_job_numberOfCompletedCheckpoints[15m]) == 0
checkpoint 失败 increase(flink_jobmanager_job_numberOfFailedCheckpoints[10m]) > 0
lag 上涨       max by(job_name)(flink_taskmanager_job_task_operator_KafkaSourceReader_KafkaConsumer_records_lag_max) > 阈值，持续 10m
反压           avg by(job_name, task_name)(flink_taskmanager_job_task_backPressuredTimeMsPerSecond) > 500，持续 5m
作业消失       absent(flink_jobmanager_job_uptime{job_name="xxx"})
```

### 6.12.4 常见坑

1. **指标爆炸**：operator 级指标 × 并行度 × 作业数，Prometheus 压力大。用 `metrics.scope.*` 精简作用域，或在 Prometheus 侧过滤。
2. **PushGateway 不自动清理**：作业停了指标还在，`deleteOnShutdown` 要按需配置；作业异常退出时可能清不掉，告警要结合 `time()` 判断陈旧。
3. **latency marker 常开**：每个 source 周期发 marker，有性能开销，而且不经过窗口等算子的真实等待，不能代表端到端延迟。
4. **只监控 YARN 状态**：作业在 Flink 内部不断 RESTARTING 时，YARN 仍显示 RUNNING。
5. **告警太多**：没有分级和抑制，值班人员疲劳，真正的问题被淹没。

### 6.12.5 结合项目

> 项目目前的监控方式是**自愈脚本 + 诊断脚本**：
> - 自愈脚本每 10 分钟查一次 YARN 应用列表，核心作业不在 RUNNING 就发钉钉告警并自动拉起。
> - 诊断脚本按需调用 Flink REST API，覆盖吞吐、反压、延迟、checkpoint（含 p95 耗时是否超过间隔）、重启次数、异常历史、内存与 GC，生成 Markdown 报告。
>
> 已知不足：自愈脚本只看 YARN 状态，看不到 Flink 内部的 RESTARTING、checkpoint 失败和 lag 上涨；诊断脚本是事后手动执行，不是持续监控。
>
> 改进方向（规划中）：接入 Prometheus + Grafana + Alertmanager，把 numRestarts、checkpoint 完成数/失败数、lag、反压、内存做成持续采集和分级告警；或迁移到 Flink Kubernetes Operator，由 Operator 负责状态感知和恢复。

### 6.12.6 面试怎么问

- Q：Flink 作业你们监控哪些指标？
  - 答：五类：存活（uptime、numRestarts）、吞吐（numRecordsIn/OutPerSecond）、延迟（Kafka lag、watermark、事件时间延迟）、容错（checkpoint 时长、大小、失败数）、资源（反压、堆/托管内存、GC）。
- Q：怎么接 Prometheus？YARN 上有什么问题？
  - 答：配 PrometheusReporter 拉取或 PushGateway 推送。YARN 上容器地址和端口不固定，通常用 PushGateway，要注意作业停止后陈旧指标的清理。
- Q：latency marker 能代表端到端延迟吗？
  - 答：不能。它不进窗口、不参与用户逻辑的等待，只反映链路传输延迟，而且有开销。端到端延迟用事件时间 lag 衡量更准。

---

## 6.13 日志与问题排查

### 6.13.1 是什么

- 作业失败后，要回答三个问题：**什么时候、在哪个 TM / 算子、因为什么**。
- 信息来源：Flink Web UI 的异常历史、JM/TM 日志、YARN 容器日志、GC 日志、外部系统日志。

### 6.13.2 原理：日志在哪

```text
运行中：
  Flink Web UI → Job → Exceptions（异常历史，默认保留 16 条：web.exception-history-size）
  Flink Web UI → Job Manager / Task Managers → Logs、Stdout
  REST：GET /jobs/<jobId>/exceptions
  YARN NodeManager 本地目录：yarn.nodemanager.log-dirs/<appId>/<containerId>/

结束后（开启了 YARN 日志聚合 yarn.log-aggregation-enable）：
  yarn logs -applicationId <appId>                              全部容器日志
  yarn logs -applicationId <appId> -containerId <cid>           单个容器
  yarn logs -applicationId <appId> -log_files taskmanager.log   只看 TM 日志
  yarn logs -applicationId <appId> -am ALL                      AM（即 JM）日志
  Flink History Server：jobmanager.archive.fs.dir + historyserver.archive.fs.dir
```

**排查顺序：**

```text
1. 异常历史：找第一条（根因）异常，而不是最后一条（后续连锁失败）
2. 定位 TM：异常里的 location / taskmanager 地址 → 对应容器
3. 看该 TM 日志：异常前后的 WARN/ERROR、GC 记录
4. 看 YARN：容器退出码（-104 / 137 / 143）、attempt 次数
5. 看外部系统：同一时间点的数据库/Kafka/存储是否异常
```

### 6.13.3 怎么做：常见报错与原因

| 报错关键字 | 常见原因 | 处理 |
|---|---|---|
| `Heartbeat of TaskManager with id ... timed out` | TM 长时间 Full GC；TM 进程被杀；网络抖动 | 查 GC 和容器退出码；`heartbeat.timeout`（默认 50s）可适当调大，但先治根因 |
| `Connection unexpectedly closed by remote task manager` / `Lost connection to task manager` | 对端 TM 挂了（被杀、OOM） | 这是结果，去看对端 TM 的日志 |
| `NoResourceAvailableException` / `Could not acquire the minimum required resources` | 队列资源不足；slot 不够；TM 起不来 | 查 YARN 队列；减少并行度或加资源；`slot.request.timeout` 默认 5 分钟 |
| `OutOfMemoryError: Java heap space` | 堆不够、大状态在堆、缓存无上限 | 见 6.1 / 6.9 |
| `OutOfMemoryError: Direct buffer memory` | Direct 不够 | 调 `task.off-heap.size` |
| `OutOfMemoryError: Metaspace` | 类加载泄漏、依赖太多 | 调 metaspace；排查泄漏 |
| `Container ... running beyond physical memory limits` | 堆外超用，YARN 杀（-104） | 见 6.3 |
| `Checkpoint expired before completing` | checkpoint 超时 | 见 6.7 |
| `Exceeded checkpoint tolerable failure threshold` | 连续失败超过可容忍次数 | 见 6.7 |
| `Insufficient number of network buffers` | 网络内存不足，并行度大时常见 | 调 network fraction/min |
| `KryoException`、`Could not forward element to next operator`、`InvalidClassException` | 序列化失败；类不兼容；类型退化到 Kryo | 检查 POJO 规则；`pipeline.generic-types: false` 提前暴露 Kryo 回退 |
| `StateMigrationException`、`The new state serializer cannot be incompatible` | 改了状态类型 | 状态兼容处理、State Processor API |
| Kafka `TimeoutException`、`Timeout expired while fetching topic metadata` | Kafka 不可达、认证失败、topic 不存在 | 检查网络、ACL、bootstrap 地址 |
| `ProducerFencedException` | 事务 id 冲突或事务超时 | 唯一前缀、调事务超时 |
| `ClassNotFoundException`、`NoSuchMethodError` | 依赖冲突、没打进包 | shade 打包、`classloader.resolve-order`（默认 child-first） |
| `pekko.ask.timeout` / `AskTimeoutException` | JM 繁忙、RPC 超时（1.18 起 Akka 换成 Pekko） | 查 JM GC 和负载 |

### 6.13.4 常见坑

1. **只看最后一条异常**：最后一条往往是连锁反应（如「连接丢失」），根因在更早的异常或对端 TM 日志里。
2. **YARN 日志聚合有延迟**：作业还在运行时 `yarn logs` 可能拿不到 TM 日志，要去 Web UI 或 NodeManager 本地目录看。
3. **日志被滚动覆盖**：log4j 滚动策略太小，出问题的时间段已被覆盖。
4. **异常历史只保留 16 条**：频繁重启时早期根因会被挤掉。
5. **脏数据导致无限重启**：一条坏数据触发异常 → 重启 → 从 checkpoint 重放 → 又遇到同一条 → 再次失败，直到重启次数耗尽。应在代码里 try-catch + 侧输出。

### 6.13.5 结合项目

> 项目诊断脚本的流程：通过 YARN 找到作业的 Tracking URL，调用 Flink REST API 分 12 步采集（集群概览、作业详情、JM/TM 配置与内存模型、GC、多次采样内存压力、各算子输入输出与反压级别、延迟、checkpoint 统计、重启次数与异常历史、YARN attempt 等），最后生成 Markdown 报告。
>
> 其中「重启原因归类」用 13 条关键字规则匹配异常历史：
> Heap OOM、Direct 内存不足、Metaspace、容器超内存被 YARN 杀（-104）、SIGKILL（137）、SIGTERM（143）、心跳超时、TM 连接丢失、checkpoint 连续失败、slot 不足、Kafka 异常、序列化 / 脏数据、StarRocks / JDBC 写入异常。
>
> 这张规则表与上面的「常见报错」基本一一对应，作用是把异常文本自动翻译成可行动的结论，减少人工翻日志的时间。

### 6.13.6 面试怎么问

- Q：作业挂了你怎么排查？
  - 答：先看 Web UI 异常历史，找最早的根因异常；定位到具体 TM，看 TM 日志和 GC；看 YARN 容器退出码判断是不是内存被杀；最后核对外部系统同时间段的状态。
- Q：心跳超时一般是什么原因？
  - 答：最常见是 TM 长时间 Full GC 或进程被杀，其次是网络问题和 JM 繁忙。调大超时只是缓解，要查 GC 和内存。
- Q：遇到脏数据导致作业反复重启怎么办？
  - 答：解析和转换处 try-catch，脏数据走侧输出或死信 topic，记录指标和告警，不让异常抛出导致作业失败。

---

## 6.14 作业运维：发布、升级、扩缩容、自动恢复

### 6.14.1 是什么

- 运维的核心：**带着状态变更**。改代码、改并行度、升级 Flink 版本，都要保证状态能接上、数据不丢不重。
- 工具：savepoint、retained checkpoint、`stop-with-savepoint`、uid、State Processor API。

### 6.14.2 原理

**Checkpoint vs Savepoint（详见第4章）：**

| 对比 | Checkpoint | Savepoint |
|---|---|---|
| 触发 | Flink 自动周期触发 | 用户手动触发 |
| 用途 | 故障自动恢复 | 计划内停机：发布、升级、扩缩容 |
| 格式 | 状态后端原生格式，可增量 | 默认标准格式（canonical），1.15 起可选 native 格式 |
| 生命周期 | Flink 管理，按 num-retained 清理 | 用户管理，不会被自动删 |
| 能否用于恢复 | 能（retained checkpoint） | 能 |

**恢复模式（1.15+，`-restoreMode` / `execution.state-recovery.claim-mode`，待确认 1.20 key）：**

| 模式 | 含义 |
|---|---|
| NO_CLAIM（默认） | 新作业不接管旧快照文件；第一次 checkpoint 为全量，之后才增量 |
| CLAIM | 新作业接管旧快照，可以复用和删除旧文件；旧快照不能再给别的作业用 |
| LEGACY | 旧行为，1.20 已废弃，2.0 移除（待确认） |

**发布流程：**

```text
① 准备：新 jar 测试通过；确认所有有状态算子都设了 uid；状态结构兼容
② 停止：flink stop --savepointPath <路径> <jobId>   （stop-with-savepoint，原子地做 savepoint 并停止）
③ 记录：保存 savepoint 路径
④ 启动：flink run-application -t yarn-application -s <savepoint路径> [-n] new.jar
          -n / --allowNonRestoredState：允许丢弃新作业里不存在的算子状态
⑤ 验证：作业 RUNNING；第一次 checkpoint 成功；lag 回落；输出数据正确
⑥ 回滚：新版本有问题 → 用旧 jar + 同一个 savepoint 启动
```

`stop` 与 `cancel` 的区别：

- `flink stop`：先让 source 停止发数据，做 savepoint，再停止；sink 能完成最后一次提交（对 EOS sink 很重要）。
- `flink stop --drain`（`-d`）：停止前把 watermark 推到最大，触发所有窗口和定时器。**只用于永久下线**，发布升级不要用，否则窗口提前输出，恢复后数据会错。
- `flink cancel`：直接取消，不保证最后一次提交。`cancel -s`（cancel with savepoint）已废弃。

### 6.14.3 怎么做

**1）代码变更的状态兼容性：**

| 变更 | 能否从 savepoint 恢复 |
|---|---|
| 新增无状态算子 | 能 |
| 新增有状态算子 | 能（新算子从空状态开始） |
| 删除有状态算子 | 需要 `-n` |
| 修改算子 uid | 不能匹配旧状态（相当于删 + 增） |
| 改变 keyBy 的 key 类型 | 不能 |
| POJO 增删字段 | 能（POJO / Avro 支持 schema evolution） |
| 改状态类型（ValueState → MapState） | 不能，需 State Processor API 迁移 |
| 改 max parallelism | 不能 |
| 改并行度（≤ max parallelism） | 能 |
| 改 SQL 语句 | 多数情况不能（算子拓扑和 uid 由优化器生成），1.15 起可借助 Compiled Plan 有限升级 |

**2）扩缩容：**

```text
方式 A（通用）：stop-with-savepoint → 改并行度 → 从 savepoint 启动
               keyed state 按 key group 重新分配；operator state（如 Kafka 分区）按规则重分
方式 B（1.18+）：Adaptive Scheduler + REST API 声明新并行度，作业内部重启生效（FLIP-291，待确认 YARN 上的支持程度）
方式 C（K8s）：Flink Kubernetes Operator 的 Autoscaler 按指标自动调整（FLIP-271）
Reactive Mode（1.13+）：Standalone 下按 TM 数量自动调整并行度
```

**3）Flink 版本升级：**

1. 查官方兼容性表，确认 savepoint 能跨版本恢复。
2. 旧版本做 savepoint（建议 canonical 格式）。
3. 升级依赖（connector 已独立发版，版本号要配套）、修复废弃 API。
4. 新版本 `-s` 恢复，验证。
5. 1.x → 2.0 风险更高：API 移除、配置文件改为 `config.yaml`、Kryo 升级可能影响依赖 Kryo 序列化的状态（待确认）。

**4）自动恢复的层次：**

```text
第 1 层  Flink 内部重启策略    task 失败 → 按 restart-strategy 重启（默认 region failover）
            │ 重启次数耗尽 / JM 挂了
            ▼
第 2 层  JM 高可用              ZooKeeper / K8s HA + yarn.application-attempts > 1，JM 挂了自动拉起并从最新 checkpoint 恢复
            │ 应用整体失败
            ▼
第 3 层  外部守护（脚本/平台）   检测应用不在运行 → 找最新 checkpoint → 重新提交
            ▼
第 4 层  K8s Operator           持续 reconcile 期望状态，自动恢复、savepoint 升级
```

**重启策略（1.20 配置方式）：**

```yaml
restart-strategy.type: fixed-delay          # 或 failure-rate / exponential-delay / none
restart-strategy.fixed-delay.attempts: 6
restart-strategy.fixed-delay.delay: 30 s

# failure-rate：一段时间内失败次数超过上限才放弃，更适合长期运行
restart-strategy.failure-rate.max-failures-per-interval: 3
restart-strategy.failure-rate.failure-rate-interval: 5 min
restart-strategy.failure-rate.delay: 30 s
```

- 1.19 起开启 checkpoint 且未配置重启策略时，默认是 exponential-delay（FLIP-364，待确认）。
- `RestartStrategies.fixedDelayRestart(...)` 这类代码 API 在 1.20 已标记废弃，推荐用配置。

### 6.14.4 常见坑

1. **算子没设 uid**：改一下代码，自动生成的 uid 变了，状态全部对不上。**所有有状态算子都要显式 `uid()`**。
2. **用 `--drain` 做升级**：窗口被提前触发，数据错误。
3. **savepoint 放在会被清理的目录**：路径要放持久化存储，不要放临时目录。
4. **从 retained checkpoint 恢复后又手动删了旧目录**：NO_CLAIM 模式下新作业在第一次全量 checkpoint 完成前仍依赖旧文件。
5. **fixed-delay 次数不会重置**：长期运行的作业累计失败到上限就彻底失败。
6. **自动拉起没有熔断**：根因不解决（如脏数据），拉起 → 失败 → 拉起，形成死循环，还会刷屏告警。
7. **`-n` 滥用**：会悄悄丢掉状态，比如误改 uid 后用 `-n` 启动，状态等于清空。

### 6.14.5 结合项目

> **自愈脚本（脚本 1）**：Python 脚本每 10 分钟执行一次 `yarn application -list`，核心作业不在 RUNNING（或在列表里找不到）就发钉钉告警，然后执行「启动脚本 restore」自动拉起；90 秒后再查一次 YARN 验证，再发一条结果通知。YARN 列表取不到时只告警、不重启（防止 YARN 抖动时误拉起导致重复作业）。
>
> **找 checkpoint 脚本（脚本 2）**：一次 S3 `list-objects-v2` 列出目录；按 LastModified 找最新的 job id；在其中找编号最大且存在 `_metadata` 的 `chk-N`；找不到就回退到上一个 job id（新作业刚启动、还没完成 checkpoint 时会出现这种情况）。退出码严格区分：S3 访问失败为 3/4，「没有 checkpoint」为 2；restore 模式找不到 checkpoint 直接报错，**绝不全新启动**，避免丢状态或重复消费。
>
> 项目的恢复链路是：Flink 内部 fixedDelayRestart(6, 30s) → 次数耗尽作业 FAILED → RETAIN_ON_CANCELLATION 保留的 checkpoint 仍在 S3 → 自愈脚本发现应用不在运行 → 找最新 checkpoint → 从 checkpoint 拉起。
>
> 自愈脚本的已知不足与改进：
> - ACCEPTED 状态也被当成异常：应把 ACCEPTED / SUBMITTED 视为过渡状态，连续多次才算异常。
> - 没有熔断：应限制单作业单位时间内的拉起次数（如 1 小时 3 次），超过只告警不拉起。
> - 没有防并发的锁：两次执行重叠时可能重复提交，应加文件锁或分布式锁。
> - 只看 YARN 状态：看不到 Flink 内部的 RESTARTING、checkpoint 失败、lag 上涨，应补充 Flink REST 或 Prometheus 指标判断。

### 6.14.6 面试怎么问

- Q：线上作业怎么发布新版本？
  - 答：stop-with-savepoint 停作业，新 jar 用 `-s` 从 savepoint 启动，必要时 `-n`；验证 checkpoint 和 lag；有问题用旧 jar + 同一 savepoint 回滚。前提是所有有状态算子设了 uid。
- Q：stop 和 cancel 区别？drain 什么时候用？
  - 答：stop 做 savepoint 并让 sink 完成最后提交；cancel 直接取消。drain 会推进 watermark 到最大触发所有窗口，只在永久下线时用。
- Q：作业怎么扩容？
  - 答：savepoint 停止，改并行度后恢复，keyed state 按 key group 重新分配，前提是新并行度 ≤ max parallelism。新版本可用 adaptive scheduler 或 K8s autoscaler。
- Q：作业挂了怎么自动恢复？
  - 答：分层：Flink 重启策略 → JM HA → 外部守护脚本从最新 retained checkpoint 拉起 → K8s Operator。外部守护要有熔断、防并发和状态判断。

---

## 6.15 Flink on YARN 与 Kubernetes Operator 运维对比

### 6.15.1 是什么

- **Flink on YARN**：资源由 YARN 管理，Application 模式下每个作业一个 YARN 应用（部署模式见第1章）。
- **Flink Kubernetes Operator**：以 CRD（`FlinkDeployment`、`FlinkSessionJob`）声明作业，Operator 持续把实际状态调和（reconcile）成期望状态。

### 6.15.2 原理

```text
YARN：命令式
  运维脚本 ──flink run-application──▶ YARN RM ──▶ AM(JM) ──▶ 申请 TM 容器
  状态感知、savepoint、恢复：靠人或自研脚本

K8s Operator：声明式
  YAML(FlinkDeployment) ──kubectl apply──▶ K8s API ──▶ Operator ──reconcile──▶ JM/TM Pod
                                                     │
                                                     ├─ 改 spec → 自动 savepoint + 升级
                                                     ├─ 作业异常 → 按 upgradeMode 恢复
                                                     └─ Autoscaler → 按指标调并行度
```

### 6.15.3 怎么做：对比

| 维度 | Flink on YARN | K8s Operator |
|---|---|---|
| 提交方式 | `flink run-application -t yarn-application` | `kubectl apply -f flinkdeployment.yaml` |
| 状态感知 | YARN 状态 + 自研脚本调 REST | Operator 内置，CR 的 status 字段可查 |
| 升级 | 手工 stop-with-savepoint + 重新提交 | 改 spec，按 `upgradeMode`（stateless / savepoint / last-state）自动完成 |
| 自动恢复 | 重启策略 + yarn attempts + 外部脚本 | Operator 自动恢复（含 JM 部署丢失恢复，待确认配置项） |
| 定期 savepoint | 自研 | 内置周期 savepoint 配置 |
| 自动扩缩容 | 无（需自研） | Autoscaler |
| 高可用 | ZooKeeper | Kubernetes HA（ConfigMap） |
| 日志 | `yarn logs`，聚合有延迟 | `kubectl logs`，通常接 ELK / Loki |
| 监控 | PushGateway 为主 | PodMonitor 直接拉取 |
| 资源隔离 | YARN 队列 + 容器内存检查 | Namespace + ResourceQuota + cgroup |
| 适合 | 已有 Hadoop 集群 | 云原生、容器化平台 |

### 6.15.4 常见坑

1. **YARN**：队列资源满时作业卡在 ACCEPTED；日志聚合延迟；容器端口不固定导致监控难。
2. **K8s**：容器内存 limit 超出直接 OOMKilled（137）；JM 挂了需要 HA 才能恢复状态；`last-state` 模式依赖 HA 元数据。
3. **迁移**：checkpoint 存储要两边都能访问（如都用 S3）；配置项按 K8s 改写（如 `kubernetes.*`）；网络和镜像要提前准备。

### 6.15.5 结合项目

> 项目当前跑在 YARN Application 模式，作业的状态感知、自动恢复、checkpoint 查找都靠三个自研脚本实现。迁移到 Flink Kubernetes Operator 是改进方向之一：Operator 自带状态感知、自动恢复、savepoint 升级和 autoscaler，可以替代自愈脚本中「检测 + 拉起」的大部分逻辑。项目 checkpoint 已经存在 S3，对迁移比较友好。

### 6.15.6 面试怎么问

- Q：Flink on YARN 和 on K8s 怎么选？
  - 答：已有 Hadoop 集群且作业规模稳定，YARN 成本低；追求自动化运维、弹性伸缩、云原生统一，选 K8s Operator。
- Q：K8s Operator 的 upgradeMode 有哪几种？
  - 答：stateless 不带状态重启；savepoint 先做 savepoint 再升级；last-state 用最新 checkpoint（依赖 HA 元数据），作业不健康时也能升级。

---

## 6.16 版本演进要点

### 6.16.1 是什么

面试常问「你用的版本有什么新特性」「为什么升级」。下表按版本列出与调优运维相关的重点。版本细节以官方 Release Notes 为准。

### 6.16.2 1.13 ～ 1.20 要点

| 版本 | 重点特性 |
|---|---|
| 1.13（2021） | 反压指标改为 busy / backPressured / idle 时间；火焰图；Reactive Mode；状态后端重命名为 HashMapStateBackend / EmbeddedRocksDBStateBackend（与 checkpoint 存储解耦）；SQL Window TVF |
| 1.14（2021） | Buffer Debloating；任务结束后仍可 checkpoint（FLIP-147）；Hybrid Source；aligned checkpoint timeout；移除 legacy planner |
| 1.15（2022） | Changelog 状态后端；savepoint native 格式与 claim / no-claim 恢复模式；SQL Compiled Plan 支持升级；Watermark 对齐；Table API 去 Scala 依赖（Scala-free）；Java 8 废弃（待确认） |
| 1.16（2022） | SQL Gateway；Lookup Join 缓存和异步重试增强；Hybrid Shuffle（批）；RocksDB 扩缩容恢复优化 |
| 1.17（2023） | 批处理推测执行增强；Watermark 对齐支持 split 级；SQL Gateway 增强；connector 逐步外置独立发版 |
| 1.18（2023） | 支持 Java 17；Akka 替换为 Pekko；REST API 动态调整并行度（FLIP-291）；Flink SQL JDBC Driver |
| 1.19（2024） | 新配置文件 `config.yaml`（标准 YAML）；SQL source 并行度可配置；SQL 算子级状态 TTL（STATE_TTL hint）；regular join 支持 MiniBatch；默认重启策略改为 exponential-delay（待确认）；大量 API 标记废弃，为 2.0 做准备 |
| 1.20（2024，1.x 最后一个大版本） | Materialized Table（FLIP-435）；checkpoint 文件合并（FLIP-306）；配置 key 重整（大量 `state.*` 迁到 `execution.checkpointing.*` 等，待确认清单）；DataStream 支持非 keyed 全分区处理（FLIP-380）；更多 2.0 的废弃标记 |

### 6.16.3 2.0 主要变化（2025 年 3 月发布）

| 类别 | 变化 |
|---|---|
| API 移除 | DataSet API 移除，批处理统一用 DataStream / Table API |
| API 移除 | `SourceFunction` / `SinkFunction` 等旧 Source/Sink 接口移除，统一 FLIP-27 Source 和 Sink V2 |
| API 移除 | Scala DataStream / DataSet API 移除（Scala 用户可用 Java API 或社区方案） |
| API 移除 | 旧 TableSource / TableSink 接口、Queryable State 等移除（待确认完整清单） |
| 部署 | YARN Per-Job 模式移除，用 Application 模式 |
| 配置 | 只支持 `config.yaml`，不再读取旧的 `flink-conf.yaml`；部分废弃配置 key 被移除 |
| Java | 不再支持 Java 8，最低 Java 11，推荐 Java 17（待确认） |
| 存算分离 | Disaggregated State Management：ForSt 状态后端，状态主存放在远端 DFS/对象存储，本地作缓存；配套异步状态 API（State V2），解决大状态本地盘和恢复慢的问题 |
| SQL | Materialized Table 增强、批流一体继续推进 |
| 序列化 | Kryo 升级到新大版本，依赖 Kryo 的状态可能需要迁移（待确认） |
| 兼容性 | 1.x 到 2.0 的状态兼容不能完全保证，升级前要验证（待确认具体范围） |

2.0 之后（2.1、2.2）继续在 AI 模型推理、Materialized Table、存算分离方面演进（待确认具体内容）。

### 6.16.4 常见坑

1. **1.20 上写的代码在 2.0 编译不过**：SourceFunction、`RestartStrategies`、`Time` 类等废弃 API 要提前替换。
2. **connector 版本**：1.17 起 connector 外置独立发版，版本号形如 `3.x-1.20`，要和 Flink 版本配套。
3. **配置 key 改名**：1.20 中老 key 仍兼容但会打 WARN，2.0 部分移除。

### 6.16.5 结合项目

> 项目使用 Flink 1.20 + DataStream API + YARN Application 模式。Application 模式在 2.0 中继续保留（被移除的是 Per-Job 模式）。项目的重启策略是 fixedDelayRestart(6, 30s)；如果是通过 `RestartStrategies` 代码 API 设置的，该写法在 1.20 已标记废弃，升级 2.0 前建议改为 `restart-strategy.*` 配置。项目资料未说明是否使用 SourceFunction 等旧接口，升级前需逐个作业检查。

### 6.16.6 面试怎么问

- Q：Flink 2.0 有哪些重大变化？
  - 答：移除 DataSet、SourceFunction/SinkFunction、Scala API 和 Per-Job 模式；只支持 config.yaml；不支持 Java 8；引入存算分离（ForSt + 异步状态 API）解决大状态问题。
- Q：你们为什么用 1.20？
  - 答：1.20 是 1.x 最后一个大版本，社区定位为长期支持版本（LTS，待确认维护周期），API 稳定；同时已标记好 2.0 的废弃项，便于后续平滑迁移。

---

## 6.17 高频面试题汇总

> 使用方法：每题答案控制在 3～8 行，可直接口述。先说结论，再说原理，最后补一句实践经验。
> 详细原理见对应章节；结合项目的题目只使用项目中真实存在的做法。

### 6.17.1 架构与运行时（第1章）

**Q1. Flink 有哪些核心组件？各自职责是什么？**
- Client：解析用户程序，生成 JobGraph 并提交（Application 模式下这一步在 JM 上执行）。
- JobManager：包含 Dispatcher（接收作业、起 Web UI）、ResourceManager（管理 slot、对接 YARN/K8s）、JobMaster（每个作业一个，负责调度和 checkpoint 协调）。
- TaskManager：真正执行任务的进程，提供 slot，负责数据交换和状态存储。

**Q2. Flink 的执行图有几层？**
- 四层：StreamGraph（用户代码直接生成的拓扑）→ JobGraph（算子链合并后的图，提交给 JM）→ ExecutionGraph（JM 按并行度展开的并行版本）→ 物理执行图（实际部署在 TM 上的 task）。
- 算子链在 StreamGraph → JobGraph 这一步完成。

**Q3. 什么是算子链（Operator Chain）？什么条件下能 chain？**
- 把多个算子合并到一个 task 中，在同一线程内直接方法调用，省掉序列化、网络传输和线程切换。
- 条件：上下游并行度相同；分区方式是 forward；在同一个 slot sharing group；chain 策略允许；没有被 `disableChaining` / `startNewChain` 打断。
- 排查反压时可以临时关闭 chain 来定位瓶颈。

**Q4. Slot 和并行度是什么关系？什么是 slot sharing？**
- slot 是 TM 的资源单位，只隔离托管内存，不隔离 CPU；并行度是一个算子的 subtask 数。
- slot sharing：同一作业不同算子的 subtask 可以放在同一个 slot 里，一个 slot 可以跑完整的一条管道。
- 默认情况下，所需 slot 数 = 作业的最大并行度。

**Q5. Flink 有哪几种部署模式？区别是什么？**
- Session 模式：集群预先启动，多个作业共享，资源复用但互相影响。
- Per-Job 模式：每个作业一个集群，隔离好；1.15 起废弃，2.0 移除。
- Application 模式：每个应用一个集群，且 `main()` 在 JM 上执行，减轻客户端压力，是目前生产推荐。

**Q6. Flink 的反压机制是怎么实现的？**
- 基于 Credit 的流控：下游 InputChannel 把自己可用的 buffer 数（credit）告诉上游，上游只在有 credit 时才发送数据。
- 下游处理慢 → credit 耗尽 → 上游输出 buffer 堆满 → 上游 task 被阻塞，逐级向上传导到 source。
- 好处：不会因为一个通道阻塞而影响同一 TCP 连接上的其他通道。

**Q7. Flink 和 Spark Streaming 有什么区别？**
- 模型：Flink 是真正的逐条流处理；Spark Streaming 是微批（Structured Streaming 也以微批为主）。
- 延迟：Flink 毫秒级；Spark 秒级。
- 状态与时间：Flink 原生支持丰富的状态、事件时间、watermark 和灵活窗口。
- 容错：Flink 基于分布式快照（Chandy-Lamport 变体）；Spark 基于 RDD 血缘和微批重算。

**Q8. 提交一个 YARN Application 模式作业的完整流程？**
- 客户端把 jar 和配置上传到 HDFS，向 YARN RM 申请启动 AM 容器。
- AM 容器里启动 JobManager，在 JM 上执行用户 `main()` 生成 JobGraph。
- JobMaster 向 Flink ResourceManager 申请 slot，ResourceManager 向 YARN 申请 TM 容器。
- TM 启动后向 ResourceManager 注册 slot，JobMaster 把 task 部署到 slot 上运行。

### 6.17.2 DataStream 与算子（第2章）

**Q9. Flink 有哪些物理分区策略？**
- forward（一对一，可 chain）、rebalance（轮询）、rescale（局部轮询）、shuffle（随机）、broadcast（广播到所有下游）、keyBy（按 key 哈希到 key group）、global（全部发给第一个）、自定义 partitionCustom。
- 解决 keyBy 前的倾斜用 rebalance；keyBy 后的倾斜必须改 key。

**Q10. keyBy 的原理是什么？**
- 对 key 计算哈希，再做 murmurHash，对 max parallelism 取模得到 key group；再按 key group 范围映射到具体的 subtask。
- key group 是状态重分配的最小单位，所以 max parallelism 决定了扩容上限，且不能随意修改。

**Q11. ProcessFunction 能做什么？**
- 最底层的 API：可以访问每条数据、时间戳和 watermark，可以使用 keyed state，可以注册事件时间/处理时间定时器，可以输出侧输出流。
- 适合实现窗口做不到的复杂逻辑，如超时检测、自定义 TopN、状态机。

**Q12. 侧输出（Side Output）有什么用？**
- 一个算子输出多个不同类型的流，替代 split。
- 常见用途：迟到数据旁路、脏数据旁路、按类型分流。
- 用法：定义 `OutputTag`，在 ProcessFunction 里 `ctx.output(tag, value)`，下游 `getSideOutput(tag)` 获取。

**Q13. union 和 connect 的区别？**
- union：合并多个**同类型**的流，可以合并多个。
- connect：连接**两个**流，类型可以不同，用 CoMap / CoProcessFunction 分别处理，可以共享状态。
- 广播状态（维表、规则下发）就是 connect 一个广播流。

**Q14. Rich Function 和普通 Function 的区别？**
- Rich Function 多了生命周期方法 `open()` / `close()` 和 `getRuntimeContext()`。
- 在 `open()` 里初始化连接、缓存、状态描述符；`close()` 里释放资源。
- 能拿到 subtask 编号、并行度、状态、累加器等运行时信息。

**Q15. Async I/O 的原理是什么？为什么能提高吞吐？**
- 一个 subtask 同时发出多个异步请求，用队列维护在途请求，capacity 限制上限。
- 同步模式吞吐约等于 1/RT，异步模式约为 capacity/RT。
- ordered 按输入顺序输出，unordered 先完成先输出（不跨 watermark）；在途请求会进 checkpoint，故障后重发。

### 6.17.3 时间与窗口（第3章）

**Q16. Flink 有哪几种时间语义？**
- 事件时间：数据产生的时间，结果确定，可处理乱序，需要 watermark。
- 处理时间：算子处理数据的机器时间，延迟最低，结果不确定。
- 摄入时间：数据进入 Flink 的时间，新版本已不单独作为一种语义推荐使用。

**Q17. 什么是 Watermark？怎么生成和传递？**
- watermark 是一个时间戳，表示「小于它的数据都到齐了」，用来驱动事件时间窗口触发和定时器。
- 常用生成方式：`forBoundedOutOfOrderness(最大乱序时间)`，即 当前最大事件时间 - 乱序时间。
- 多输入算子取所有输入通道 watermark 的**最小值**，向下游广播。

**Q18. Watermark 不推进有哪些原因？怎么解决？**
- 某些分区或 subtask 长期没数据（最小值卡住）→ `withIdleness`。
- 并行度大于 Kafka 分区数，有 subtask 空跑 → 调整并行度。
- 数据时间戳异常（未来时间、0 值）→ 清洗或过滤。
- 某些分区消费太慢 → 解决反压，或开启 watermark 对齐。

**Q19. 迟到数据怎么处理？**
- 三层防线：① watermark 设置合理的乱序容忍；② `allowedLateness` 让窗口关闭后保留一段时间，迟到数据会触发窗口再次输出；③ `sideOutputLateData` 把超过允许迟到时间的数据放到侧输出，单独补偿处理（如写入离线表做修正）。

**Q20. 窗口有哪些类型？**
- 时间窗口：滚动（Tumbling）、滑动（Sliding）、会话（Session）。
- 计数窗口：按条数。
- 全局窗口：需要自定义 trigger。
- SQL 中推荐使用 Window TVF：TUMBLE、HOP、CUMULATE（累计窗口，适合「当天累计到当前」的指标）、SESSION（较新版本支持）。

**Q21. 窗口什么时候触发计算？什么时候清除？**
- 事件时间窗口：watermark ≥ 窗口结束时间 - 1ms 时触发。
- 清除：watermark ≥ 窗口结束时间 + allowedLateness 时清除窗口状态。
- 可以自定义 Trigger 实现提前触发（如每 10 秒输出一次中间结果）。

**Q22. ReduceFunction / AggregateFunction 和 ProcessWindowFunction 有什么区别？**
- 前两者是增量聚合，每来一条就算一次，窗口里只存一个累加值，省内存。
- ProcessWindowFunction 是全量，窗口触发时拿到所有元素，可以访问窗口元信息，但占用状态大。
- 最佳实践：`aggregate(增量函数, ProcessWindowFunction)` 组合使用，既省状态又能拿窗口信息。

### 6.17.4 状态与容错（第4章）

**Q23. Flink 有哪些状态类型？**
- Keyed State：ValueState、ListState、MapState、ReducingState、AggregatingState，按 key 隔离，只能在 keyBy 之后用。
- Operator State：ListState、UnionListState、BroadcastState，按算子实例划分，如 Kafka Source 的 offset。
- 扩缩容时：keyed state 按 key group 重分配；operator state 按均分或全量广播（union）重分配。

**Q24. 状态后端有哪些？怎么选？**
- HashMapStateBackend：状态存在 TM 堆里，读写快，受堆大小限制，只支持全量 checkpoint。
- EmbeddedRocksDBStateBackend：状态存在本地 RocksDB（磁盘 + 托管内存），支持超大状态和增量 checkpoint，读写需要序列化，较慢。
- checkpoint 存储（JobManager / 文件系统）和状态后端是两个独立的配置。

**Q25. Checkpoint 的原理是什么？**
- 基于 Chandy-Lamport 分布式快照的变体。
- JM 定期向 source 注入 barrier；barrier 随数据流动，把流切成「本次 checkpoint 之前」和「之后」两部分。
- 算子收到 barrier 后快照自己的状态（同步阶段 + 异步上传），然后把 barrier 发往下游。
- 所有 sink 都确认后，JM 写入 `_metadata`，checkpoint 完成。

**Q26. 什么是 barrier 对齐？Unaligned Checkpoint 解决了什么？**
- 多输入算子要等所有输入的 barrier 都到齐才能做快照，先到的通道暂停消费，这就是对齐。
- 反压时 barrier 被堵在 buffer 后面，对齐时间很长，checkpoint 超时。
- Unaligned 让 barrier 越过缓冲区中的数据，把这些 in-flight 数据一起存进 checkpoint，不用等待。代价是 checkpoint 变大、恢复慢，只支持 exactly-once。

**Q27. Checkpoint 和 Savepoint 的区别？**
- checkpoint：自动、周期性，用于故障恢复，由 Flink 管理生命周期，可以增量。
- savepoint：手动触发，用于计划内的发布、升级、扩缩容，由用户管理，默认标准格式，可跨版本。
- 两者都能用来恢复作业；生产中开启 RETAIN_ON_CANCELLATION 后 checkpoint 也能像 savepoint 一样用来手动恢复。

**Q28. 增量 checkpoint 的原理？**
- RocksDB 是 LSM 结构，SST 文件生成后不可变。
- 增量 checkpoint 只上传上次 checkpoint 之后新生成的 SST 文件，旧文件在 `shared/` 目录中被多个 checkpoint 共享引用，通过引用计数管理删除。
- 优点：上传量小、速度快；缺点：恢复时可能要下载多个文件，不能手动删除 `shared/`。

**Q29. Flink 有哪些重启策略？怎么选？**
- fixed-delay：固定次数 + 固定间隔，次数是累计的，不会重置。
- failure-rate：一段时间内失败超过 N 次才放弃，更适合长期运行的作业。
- exponential-delay：间隔指数增长，有上限，可在稳定运行一段时间后重置（1.19 起开启 checkpoint 时的默认策略，待确认）。
- none：不重启。
- 故障范围：默认 region failover，只重启受影响的 pipeline region。

**Q30. 状态 TTL 怎么用？有什么注意事项？**
- `StateTtlConfig` 设置过期时间、更新类型（创建和写入时 / 读写时）、可见性（是否返回过期数据）。
- 只支持处理时间。
- 清理方式：读时清理、全量快照过滤、HashMap 增量清理、RocksDB compaction filter 清理；过期数据不是到点立刻删除。
- 状态从未开 TTL 改为开 TTL 不兼容，要上线前规划好。

**Q31. 修改并行度后状态怎么恢复？**
- keyed state 以 key group 为单位，新并行度下每个 subtask 负责新的 key group 范围，从快照里读取对应部分。
- operator state 的 ListState 均分重分配，UnionListState 每个实例拿到全量。
- 前提：新并行度不超过 max parallelism，且算子 uid 不变。

### 6.17.5 一致性语义

**Q32. Flink 如何保证端到端 exactly-once？**
- 三个环节都要满足：
  - Source 可重放：如 Kafka，offset 存在 checkpoint 里，恢复后从对应位置重读。
  - 内部：checkpoint 保证状态的 exactly-once。
  - Sink：事务写入（两阶段提交，如 KafkaSink EXACTLY_ONCE）或幂等写入（主键 upsert、label 去重）。
- 任何一环做不到，整体就退化为 at-least-once。

**Q33. 两阶段提交（TwoPhaseCommit）Sink 的流程？**
- 每个 checkpoint 周期开启一个事务，数据写入事务。
- 收到 barrier 时 preCommit（flush，事务进入待提交状态），并把事务信息存入状态。
- JM 通知 checkpoint 完成后 commit 事务。
- 故障恢复时：已 preCommit 但未 commit 的事务重新提交；未 preCommit 的事务回滚。
- 要求外部系统支持事务，且事务超时 > checkpoint 间隔 + 恢复时间。

**Q34. exactly-once 和 at-least-once 在 checkpoint 上有什么区别？**
- exactly-once 模式需要 barrier 对齐（或 unaligned），保证快照时每个通道都在同一个切面上。
- at-least-once 不对齐，先到 barrier 的通道继续处理，恢复时这部分数据会被重放，可能重复。
- at-least-once 延迟更低，配合幂等 sink 也能达到结果上的一致。

**Q35. 幂等写入和事务写入怎么选？**
- 幂等写入：目标有主键或去重标识（如 MySQL 主键 upsert、StarRocks 主键模型、Stream Load label），实现简单，数据实时可见。
- 事务写入：目标不支持幂等（如 Kafka 追加写），通过两阶段提交，数据在 checkpoint 完成后才可见，有延迟。
- 一般优先幂等，做不到再用事务。

**Q36. 为什么 Kafka 下游要设置 read_committed？**
- Flink EXACTLY_ONCE 写 Kafka 时，未提交和已回滚事务的数据其实已经写到 topic 里。
- 默认 `read_uncommitted` 的消费者会读到它们，导致重复或脏数据。
- 设置 `read_committed` 后只读已提交的数据，但可见延迟约等于上游 checkpoint 间隔。

### 6.17.6 SQL 与 CDC（第5章）

**Q37. 什么是动态表？什么是 changelog 流？**
- 动态表是随时间变化的表，流和动态表可以互相转换。
- 持续查询作用于动态表，结果也是动态表；结果变更以 changelog 形式输出。
- changelog 的行类型：+I（插入）、-U（更新前）、+U（更新后）、-D（删除）。

**Q38. Append、Retract、Upsert 流的区别？**
- Append：只有插入，如简单过滤、投影、窗口聚合（窗口结束后结果不变）。
- Retract：更新拆成撤回旧值（-U）+ 插入新值（+U），下游不需要主键。
- Upsert：按主键直接覆盖（+U），删除用 -D，下游需要主键，数据量更小。

**Q39. Flink SQL 有哪些 join？各自状态特点？**
- Regular Join：两边数据都永久保存在状态里，必须配 TTL。
- Interval Join：只保留时间区间内的数据，状态自动清理，适合订单和支付这类有时间关联的场景。
- Temporal Join：按事件时间关联版本表的历史版本，适合汇率、价格这类有版本的维表。
- Lookup Join：每条数据实时查外部维表，不存全量状态，可配缓存和异步。

**Q40. Flink CDC 的原理？增量快照是怎么回事？**
- 基于数据库日志（如 MySQL binlog）捕获变更，转换为 changelog 流。
- Flink CDC 1.x 的全量阶段需要加全局读锁；Flink CDC 2.0 起（指 CDC 项目版本，不是 Flink 版本）使用增量快照算法：按主键把表切成多个 chunk 并行读取，每个 chunk 读前后记录 binlog 位点并修正，实现无锁、可并行、可断点续传的全量读取，然后无缝切到 binlog 增量。
- 全量阶段 chunk 粒度的进度存在 checkpoint 中。

**Q41. MiniBatch 和 Local-Global 是怎么优化聚合的？**
- MiniBatch：攒一批数据再一起访问状态，减少状态读写次数，用少量延迟换吞吐。
- Local-Global：在 MiniBatch 基础上，把聚合拆成本地预聚合和全局聚合两阶段，减少 shuffle 数据量，解决热点 key 倾斜。
- Split Distinct：COUNT DISTINCT 按去重字段分桶，两层聚合打散热点。

**Q42. 为什么 Flink SQL 作业改了 SQL 后不能从 savepoint 恢复？**
- 算子拓扑和 uid 由优化器生成，SQL 稍有改动，执行计划可能变化，状态无法匹配。
- 1.15 起可以用 Compiled Plan（JSON 执行计划）固定计划，用于版本升级场景。
- 实践中常见做法：新逻辑起新作业，从指定位点重新消费，双跑校验后切换。

### 6.17.7 调优与运维

**Q43. 如何定位反压源头？**
- Web UI 看各算子的反压等级和 busy 比例。
- 从 source 往下找，第一个自身不被反压但 busy 很高的算子就是瓶颈。
- 算子链合并时临时拆链；再看 subtask 粒度判断是否倾斜；用火焰图看瓶颈在计算、IO 还是 RocksDB。

**Q44. 数据倾斜怎么解决？**
- 先区分 keyBy 前还是后。keyBy 前：rebalance 打散。
- keyBy 后：加盐两阶段聚合、Local-Global 预聚合、热点 key 过滤或单独处理、换更细粒度的 key。
- SQL 中：开 MiniBatch + TWO_PHASE，COUNT DISTINCT 开 split。

**Q45. Checkpoint 经常超时怎么办？**
- 先看是哪一段慢：Start Delay / 对齐慢是反压，Sync 慢是快照同步阶段重，Async 慢是状态大或存储慢。
- 对症：解决反压；开 unaligned 和 buffer debloating；开增量 checkpoint、加 TTL；检查 sink 在 checkpoint 时的 flush。
- 配置上：超时为正常耗时 2～3 倍，配 min-pause，可容忍失败次数设 2～3。

**Q46. TaskManager 内存模型说一下？**
- Process = Flink 总内存 + Metaspace（默认 256m）+ Overhead（默认 10%，192m～1g）。
- Flink 总内存 = 堆（Framework 128m + Task Heap）+ Managed（默认 40%）+ Direct（Framework Off-Heap 128m + Task Off-Heap 0 + Network 10%）。
- 容器部署配 `process.size`，`-Xmx` = Framework Heap + Task Heap。

**Q47. 作业被 YARN 杀掉（-104）怎么处理？**
- -104 是容器物理内存超限，堆有 `-Xmx` 封顶，所以基本是堆外超用：RocksDB、Direct、Netty、glibc 碎片。
- 处理：开 RocksDB native 指标确认；加大 JVM Overhead 或总内存；减少每 TM 的 slot 数；限制 glibc arena 或换 jemalloc。
- 不要盲目加堆，更不要关掉 YARN 物理内存检查。

**Q48. RocksDB 怎么调优？**
- 内存：保证 managed memory 充足（少 slot 或加内存），managed 模式下 block cache 和 write buffer 由 Flink 统一分配。
- 磁盘：localdir 放 SSD，选对 predefined options。
- 线程：适当增加 flush/compaction 线程。
- 状态：加 TTL、用 MapState 代替大 Value、开增量 checkpoint。

**Q49. Kafka lag 持续上涨怎么排查？**
- 有反压：瓶颈在下游，按反压流程排查。
- 无反压：source 自身吞吐不够，检查并行度与分区数、拉取参数、反序列化开销。
- 分区不均：部分分区 lag 大，检查生产端分区策略。
- 新分区：确认分区发现是否开启。
- 注意外部看到的 lag 受 checkpoint 提交 offset 节奏影响，会呈锯齿状。

**Q50. 你们监控 Flink 作业哪些指标？怎么告警？**
- 存活：uptime、numRestarts。吞吐：numRecordsIn/OutPerSecond。
- 延迟：Kafka lag、watermark、事件时间延迟。容错：checkpoint 时长、大小、失败数、完成数是否增长。
- 资源：反压时间、堆和托管内存、GC。
- 通过 Prometheus Reporter（YARN 上用 PushGateway）采集，Grafana 看板，Alertmanager 分级告警。

**Q51. 如何上线一个新版本作业而不丢状态？**
- 所有有状态算子设置 uid。
- `flink stop --savepointPath` 停作业并生成 savepoint。
- 新 jar 用 `-s` 从 savepoint 启动，删除了算子要加 `-n`。
- 验证第一次 checkpoint 成功、lag 回落、数据正确；有问题用旧 jar + 同一 savepoint 回滚。

**Q52. Flink 作业 Full GC 频繁怎么办？**
- 看 GC 日志和堆使用，dump 堆找大对象。
- 常见原因：HashMap 状态太大、窗口缓存全量数据、本地缓存没上限。
- 对策：换 RocksDB、窗口用增量聚合、缓存加上限和过期、调大 Task Heap（不用 RocksDB 时可调小 managed 让给堆）。

**Q53. 心跳超时导致作业重启，怎么分析？**
- 心跳超时（默认 50 秒）通常是结果不是原因。
- 先看对应 TM 的 GC 日志：是否有长时间 Full GC。
- 再看 YARN 容器退出码：是否被 -104 / 137 杀掉。
- 最后看网络和 JM 负载。调大超时只能缓解。

### 6.17.8 场景设计题

**Q54. 实时 Top-N 怎么做？（如每 5 分钟热门商品 Top 10）**
- 第一步：按商品 keyBy，开 5 分钟滚动窗口，用增量聚合 + ProcessWindowFunction 输出（商品, 窗口结束时间, 次数）。
- 第二步：按窗口结束时间 keyBy，在 KeyedProcessFunction 中把同一窗口的结果存入 ListState/MapState，注册「窗口结束时间 + 1ms」的定时器，触发时排序取前 10 并清状态。
- SQL：Window TVF 聚合 + `ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY cnt DESC)` 且 `rn <= 10`。
- 热点商品倾斜时，第一步加盐两阶段聚合。

**Q55. 实时去重统计 UV 怎么做？**
- 小规模：keyBy 维度，MapState 存已见过的用户 ID，配 TTL（如按天）。
- 大规模：用 Bitmap（如 RoaringBitmap，用户 ID 需为整数或先做映射）或 BloomFilter（有误判）存状态，大幅减少状态。
- 允许误差：HyperLogLog 近似计数，状态极小。
- SQL：`COUNT(DISTINCT user_id)` 配 CUMULATE 窗口算当天累计，开 split distinct 防倾斜。
- 另一种思路：明细写入 OLAP（如 StarRocks 的 Bitmap 列），由 OLAP 侧去重。

**Q56. 订单流和支付流双流 join 怎么做？**
- 订单和支付都有时间关联（如下单后 15 分钟内支付）：用 Interval Join，下界 0、上界 15 分钟（`between(...)`），状态按时间自动清理。
- 需要输出「超时未支付」：用 connect + KeyedProcessFunction，按订单号 keyBy，订单到达时存状态并注册 15 分钟定时器；支付到达则输出匹配结果并清状态；定时器触发仍未支付则输出到侧输出流。
- SQL 中 Regular Join 必须配状态 TTL，否则状态无限增长。

**Q57. 维表关联有哪些方案？怎么选？**
- 预加载：`open()` 中全量加载到内存，定时刷新。适合小且变化少的维表。
- 广播流：维表变更通过 Kafka/CDC 广播到所有 subtask，存入 BroadcastState。适合中小维表、需要实时更新。
- 实时查询 + 缓存：同步或 Async I/O 查外部库，配 LRU 缓存和 TTL。适合大维表。
- Temporal Join：维表本身是 changelog 流，按事件时间关联历史版本，结果可回溯。
- 选择依据：维表大小、更新频率、对新鲜度的要求、外部系统承压能力。

**Q58. 迟到数据怎么处理？**
- 先评估乱序程度，设置合理的 watermark 乱序容忍（如 5 秒）。
- 窗口设置 `allowedLateness`（如 1 分钟），迟到数据到达时窗口再次触发，下游需要支持更新（upsert）。
- 超过允许迟到的数据进侧输出，写入单独的表，由离线任务或补偿任务修正。
- 监控迟到数据量（Flink 有 `numLateRecordsDropped` 指标），异常增多说明上游有问题。

**Q59. 如何保证端到端 exactly-once？（结合场景说）**
- Source：Kafka，offset 随 checkpoint 保存，故障后从 checkpoint 位置重放。
- 中间：开启 EXACTLY_ONCE checkpoint，状态一致。
- Sink：写 Kafka 用两阶段提交事务，下游 read_committed；写数据库或 OLAP 用幂等（主键 upsert 或导入 label 去重）。
- 运维：用 savepoint 发布；恢复必须从 checkpoint/savepoint 恢复，不能全新启动，否则 offset 和状态对不上。

**Q60. 作业挂了如何快速恢复？**
- 预防：开启 checkpoint 并设 RETAIN_ON_CANCELLATION、保留多个 checkpoint；合理的重启策略；JM 高可用。
- 自动恢复：Flink 内部重启 → JM HA → 外部守护程序检测到作业不在运行，自动找最新完成的 checkpoint（有 `_metadata`）拉起。
- 加快恢复：增量 checkpoint、本地恢复、控制状态大小。
- 兜底：找不到 checkpoint 时宁可报错人工介入，也不要无状态全新启动。
- 恢复后：先确认根因（如脏数据、外部系统故障），否则会反复重启。

**Q61. 如何做实时数仓分层？**
- ODS：原始数据入 Kafka（业务库通过 CDC 采集），保持原样。
- DWD：清洗、过滤、补全维度（维表关联），按业务主题拆分成明细宽表，写回 Kafka。
- DWS：按维度和时间窗口做轻度聚合，写入 Kafka 或 OLAP。
- ADS：面向应用的指标，写入 OLAP（如 StarRocks）、Redis 或 MySQL 供接口查询。
- 维度数据放在 HBase / MySQL / Redis 等支持点查的存储中，或用 CDC 广播。
- 要点：每层数据可复用、可回溯；用统一的 Schema 管理；监控每层延迟。

**Q62. 大促流量突增 10 倍，作业要怎么准备？**
- 提前压测，确认单并行度能力和瓶颈算子。
- 扩容：提前 savepoint 后加大并行度（不超过 max parallelism 和 Kafka 分区数），外部系统同步扩容。
- 降级预案：非核心作业暂停、维表查询加大缓存、sink 加大攒批。
- 监控：lag、反压、checkpoint 时长重点盯；准备好回滚 savepoint。

### 6.17.9 结合项目的追问

**Q63. 你们的作业挂了是怎么自动恢复的？有什么不足？**
- 第一层是 Flink 内部 `fixedDelayRestart(6, 30s)`。
- 次数耗尽作业失败后，checkpoint 因 RETAIN_ON_CANCELLATION 保留在 S3。
- 自研 Python 守护脚本每 10 分钟检查 YARN，核心作业不在 RUNNING 就钉钉告警，再找到最新有 `_metadata` 的 chk-N 拉起，90 秒后复查并通知结果。YARN 列表取不到时只告警不重启。
- 不足：ACCEPTED 被误判、没有熔断、没有防并发锁、看不到 Flink 内部的 RESTARTING 和 checkpoint 失败。改进方向是接 Prometheus 告警或迁移到 K8s Operator。

**Q64. 你们 checkpoint 怎么配置的？为什么这么配？**
- RocksDB 增量 checkpoint 存 S3，间隔 3 分钟，超时 180 秒，minPause 30 秒，保留 3 个，取消时保留。
- 3 分钟间隔在恢复重放量和运行开销之间折中；保留 3 个是为了最新的不可用时可以回退。
- 可容忍失败次数为 0 偏严，一次超时就重启，后续计划调到 2～3。

**Q65. 你们怎么找最新可用的 checkpoint？**
- 一次 S3 `list-objects-v2` 列目录，按 LastModified 找最新的 job id，在里面找编号最大且有 `_metadata` 的 chk-N。
- 最新 job id 下没有完整 checkpoint（比如刚启动还没做完），就回退到上一个 job id。
- 严格区分「S3 访问失败」和「确实没有 checkpoint」两种情况，用不同退出码；restore 模式找不到就报错，不会全新启动。

**Q66. 你们写 StarRocks 怎么保证不重不丢？**
- 自定义 Stream Load sink：攒批后批量导入；每批使用唯一 label，同一个 label 重复提交不会重复导入，实现幂等。
- 多个 BE 节点轮询写入，分散压力。
- 配合 checkpoint 的重放机制，at-least-once + 幂等 = 结果上的 exactly-once。

**Q67. 你们做过哪些性能诊断？**
- 写了一个诊断脚本：通过 YARN 拿到 Tracking URL，调 Flink REST API 分 12 步采集集群、作业、内存模型、GC、内存压力、各算子反压、延迟、checkpoint（看 p95 是否超过间隔）、重启和异常历史、YARN attempt，生成 Markdown 报告。
- 内存建议：峰值 ≥ 90% 不足、≥ 80% 偏紧、< 45% 可缩；推荐值 = 峰值 / 0.65 向上取整到 256MB，单次最多缩 25%。
- 用 13 条关键字规则自动归类重启原因，如 -104 容器超内存、137、心跳超时、checkpoint 连续失败、Kafka 异常、StarRocks/JDBC 写入异常等。
