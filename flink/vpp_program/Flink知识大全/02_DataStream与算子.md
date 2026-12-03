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
