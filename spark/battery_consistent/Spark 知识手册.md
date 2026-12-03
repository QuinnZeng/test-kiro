# Spark 知识手册

Dec 3, 2026 · @Quinn Zeng

本手册按 Spark 3.5 整理（3.0 之后的 AQE、DPP 等都按默认开启说明），覆盖架构、RDD、调度、Shuffle、内存、Spark SQL、存储、调优、倾斜、容错、流处理和面试速答。前十二章讲原理，最后两章做速查。

使用建议：

- 面试前通读第三到第九章，这几章最常被追问到源码层面。
- 每章的「面试怎么答」是压缩过的口述版本，先背结论，再用正文细节支撑。
- 参数名以官方文档为准，默认值标注的是 3.5 的值；老版本差异会单独说明。

| 章节 | 内容 | 面试频率 |
| --- | --- | --- |
| 一 | 概述与架构 | 高 |
| 二 | RDD 核心 | 高 |
| 三 | 作业执行流程 | 很高 |
| 四 | Shuffle | 很高 |
| 五 | 内存管理 | 高 |
| 六 | Spark SQL | 很高 |
| 七 | 数据源与存储 | 中 |
| 八 | 性能调优 | 很高 |
| 九 | 数据倾斜 | 很高 |
| 十 | 容错与稳定性 | 高 |
| 十一 | Structured Streaming | 中 |
| 十二 | SQL 函数与写法 | 中 |
| 十三 | 高频面试题速答 | — |
| 十四 | 参数速查表 | — |

## 一、Spark 概述与架构

Spark 是基于内存的分布式计算引擎：一个 Driver 负责规划和调度，多个 Executor 负责执行，资源由 Cluster Manager（YARN、K8s、Standalone）分配。它比 MapReduce 快，核心原因是 DAG 调度减少落盘、中间结果可缓存、Executor 进程复用。

### 1.1 组件栈

| 组件 | 作用 |
| --- | --- |
| Spark Core | RDD、任务调度、内存管理、Shuffle、容错，其它组件都建在它上面 |
| Spark SQL | DataFrame/Dataset、SQL、Catalyst 优化器、数据源 API |
| Structured Streaming | 基于 Spark SQL 引擎的流处理（旧的 DStream 已不再演进） |
| MLlib | 机器学习库（新 API 基于 DataFrame） |
| GraphX | 图计算（基本不再演进） |
| Spark Connect（3.4+） | 客户端/服务端分离，客户端通过 gRPC 发送逻辑计划 |

### 1.2 核心角色

| 角色 | 职责 |
| --- | --- |
| Driver | 运行 main 函数，创建 SparkContext/SparkSession；把代码转成 DAG，划分 Stage，生成 Task 并调度；跟踪 Executor 和 Task 状态；collect 等结果会拉回 Driver |
| Executor | Worker 节点上的 JVM 进程；用线程池执行 Task；通过 BlockManager 管理缓存数据和 Shuffle 文件；向 Driver 汇报状态 |
| Cluster Manager | 分配资源：YARN 的 ResourceManager、K8s 的 API Server、Standalone 的 Master |
| Worker / NodeManager | 节点上管理容器、启动 Executor 的进程 |
| SparkContext | Core 的入口：连接集群、创建 RDD、广播变量、累加器 |
| SparkSession（2.0+） | 统一入口，内含 SparkContext，额外提供 SQL、Catalog、配置 |

一个 Executor 内的并行 Task 数 = `spark.executor.cores / spark.task.cpus`，默认 task.cpus=1。

### 1.3 部署模式

| 模式 | Driver 在哪 | 适用场景 |
| --- | --- | --- |
| local\[N\] | 本机单 JVM，N 个线程 | 开发调试、单元测试 |
| Standalone | Spark 自带 Master/Worker | 不依赖外部资源管理的小集群 |
| YARN client | 提交机（spark-submit 所在进程） | 交互式、调试，日志直接打在终端；提交机断开作业即失败 |
| YARN cluster | YARN 的 ApplicationMaster 容器里 | 生产，提交机可退出；日志需要 `yarn logs -applicationId` 获取 |
| Kubernetes | Driver Pod | 云原生、存算分离 |

client 与 cluster 的关键区别：client 模式下 AM 只负责申请资源，Driver 在本地，Driver 与 Executor 之间有大量网络通信，如果提交机离集群远会变慢；cluster 模式下 Driver 跑在 AM 里，靠近 Executor。另一个常见坑是 cluster 模式下本地文件不在 Driver 机器上，要用 `--files` 上传，程序按文件名读取。

### 1.4 Spark 与 MapReduce 对比

| 维度 | MapReduce | Spark |
| --- | --- | --- |
| 计算模型 | 只有 Map 和 Reduce 两阶段，复杂逻辑要串多个作业 | DAG，一个作业内任意多个 Stage |
| 中间结果 | 每个作业结果写 HDFS | Stage 之间只有 Shuffle 落本地盘，可缓存到内存 |
| 进程模型 | 每个 Task 一个 JVM 进程，启动开销大 | Executor 进程复用，Task 是线程 |
| 迭代计算 | 每轮都读写 HDFS | 数据可缓存，适合机器学习迭代 |
| API | 只有 map/reduce | 丰富的算子 + SQL |
| Shuffle | 必须排序 | 可按需排序（Sort Shuffle 只在必要时排序记录） |

注意："Spark 基于内存所以快"只说对一半。Shuffle 依然落盘，真正的差异在于 DAG 合并多步计算、进程复用和缓存。

### 1.5 面试怎么答

- **问：Spark 为什么比 MR 快？** 答：三点。DAG 调度把多个算子合并成流水线，不需要像 MR 那样每步写 HDFS；Executor 进程复用，Task 以线程运行，启动成本低；可以把中间结果缓存在内存，适合迭代。Shuffle 仍然落盘，所以不是"纯内存"。
- **问：client 和 cluster 模式怎么选？** 答：生产用 cluster，Driver 在集群内、提交机可退出；调试用 client，日志直接看。

## 二、RDD 核心

RDD（弹性分布式数据集）是不可变、分区、可并行计算的数据集合，靠血缘（lineage）而不是数据副本实现容错。DataFrame 最终也编译成 RDD 执行，所以 RDD 的分区、依赖、持久化概念是理解一切调优的基础。

### 2.1 五大特性

1. 一组分区（partitions）：并行度的基本单位，一个分区对应一个 Task。
2. 每个分区上的计算函数（compute）：RDD 的计算以分区为单位。
3. 对父 RDD 的依赖列表（dependencies）：构成血缘，丢失分区时据此重算。
4. 可选的分区器（partitioner）：只有 KV 型 RDD 才有，HashPartitioner 或 RangePartitioner。
5. 可选的首选位置（preferredLocations）：如 HDFS 块所在节点，用于数据本地性调度。

“弹性”体现在：存储弹性（内存不够可落磁盘）、容错弹性（血缘重算）、计算弹性（Task 失败重试、Stage 重算）、分区弹性（可 repartition）。

### 2.2 宽依赖与窄依赖

| 类型 | 定义 | 典型算子 | 影响 |
| --- | --- | --- | --- |
| 窄依赖 | 父 RDD 每个分区最多被子 RDD 的一个分区使用 | map、filter、flatMap、mapPartitions、union、协同分区的 join | 可在一个 Stage 内流水线执行；失败只需重算对应父分区 |
| 宽依赖（Shuffle 依赖） | 父 RDD 一个分区被子 RDD 多个分区使用 | groupByKey、reduceByKey、distinct、repartition、非协同分区的 join、sortByKey | 划分 Stage 边界，需要 Shuffle；失败可能需要重算多个父分区 |

coalesce(n) 默认（shuffle=false）是窄依赖，只能减少分区；repartition(n) 等于 coalesce(n, shuffle=true)，是宽依赖。

### 2.3 分区器

- **HashPartitioner**：`key.hashCode % numPartitions`（取非负），多数 Shuffle 默认使用；key 分布不均会造成倾斜。
- **RangePartitioner**：先对 key 抽样（水塘抽样）确定边界，按范围分区，sortByKey 使用；分区内数据较均匀，且分区之间有序。
- **自定义分区器**：继承 Partitioner，实现 numPartitions 和 getPartition。

### 2.4 Transformation 与 Action

Transformation 是惰性的，只记录血缘、返回新 RDD；Action 触发 Job 提交，结果返回 Driver 或写到外部存储。

| 分类 | 常用算子 |
| --- | --- |
| 单值转换 | map、flatMap、filter、mapPartitions、mapPartitionsWithIndex、distinct、sample、glom |
| 分区调整 | coalesce、repartition、repartitionAndSortWithinPartitions |
| KV 聚合 | reduceByKey、groupByKey、aggregateByKey、combineByKey、foldByKey、countByKey（Action） |
| KV 关联 | join、leftOuterJoin、cogroup、cartesian |
| 排序 | sortBy、sortByKey |
| Action | collect、count、first、take、reduce、foreach、foreachPartition、saveAsTextFile、countByValue |

### 2.5 高频对比

| 对比 | 区别 |
| --- | --- |
| groupByKey vs reduceByKey | reduceByKey 在 map 端先做预聚合（combiner），Shuffle 数据量小；groupByKey 把所有 value 原样拉到 reduce 端，容易 OOM。只要能用聚合表达就选 reduceByKey/aggregateByKey |
| reduceByKey vs aggregateByKey vs combineByKey | 底层都是 combineByKeyWithClassTag。reduceByKey 分区内和分区间逻辑相同；aggregateByKey 有初始值，分区内/分区间可不同；combineByKey 最通用，第一个值通过 createCombiner 转换 |
| map vs mapPartitions | mapPartitions 每个分区调用一次函数，适合建连接、初始化重对象；但若把整个迭代器转成集合会占大量内存 |
| foreach vs foreachPartition | 写外部库用 foreachPartition，一个分区一个连接 |
| coalesce vs repartition | 减少分区优先 coalesce（无 Shuffle）；但如果合并后分区太少会让上游计算的并行度也一起降低，这时宁可 repartition |
| cache vs persist | cache() = persist(MEMORY\_ONLY)（RDD）；Dataset.cache() 默认 MEMORY\_AND\_DISK |
| collect vs take | collect 全量拉回 Driver，容易 Driver OOM；take(n) 只扫描需要的分区 |

### 2.6 持久化级别

| 级别 | 说明 |
| --- | --- |
| MEMORY\_ONLY | 反序列化对象存内存，放不下的分区下次重算（RDD 的 cache 默认） |
| MEMORY\_AND\_DISK | 放不下的落磁盘（Dataset/DataFrame 的 cache 默认） |
| MEMORY\_ONLY\_SER / MEMORY\_AND\_DISK\_SER | 序列化存储，省空间、费 CPU（Scala/Java API） |
| DISK\_ONLY | 只存磁盘 |
| 带 \_2 后缀 | 两副本，用于快速容错 |
| OFF\_HEAP | 堆外存储，需开启堆外内存 |

缓存是惰性的：第一次 Action 才真正写入。用完要 unpersist 释放。只有被多次使用的数据才值得缓存。

### 2.7 checkpoint 与 cache

| 维度 | cache/persist | checkpoint |
| --- | --- | --- |
| 存储位置 | Executor 内存/本地磁盘 | 可靠存储（HDFS/S3） |
| 血缘 | 保留 | 截断 |
| 生命周期 | 应用结束即释放 | 应用结束后仍在，需手动清理 |
| 触发 | 第一次 Action | Action 之后再单独跑一个 Job 计算并写出，所以建议先 cache 再 checkpoint，避免重算两次 |
| 场景 | 多次复用 | 血缘很长（迭代算法）、流处理状态 |

DataFrame 也有 `checkpoint()` 和 `localCheckpoint()`，常用于截断超长的逻辑计划，避免 Catalyst 优化时间过长。

### 2.8 广播变量与累加器

- **广播变量**：只读，每个 Executor 存一份（而不是每个 Task 一份），通过类 BitTorrent 方式分发。适合把小表、字典、规则发到所有节点。用完可 `unpersist`/`destroy`。
- **累加器**：Executor 只能 add，Driver 读结果。注意：在 Transformation 里更新的累加器可能因 Task 重试或重算被重复计数，只有在 Action（如 foreach）里更新才保证每个 Task 只计一次。
- **闭包**：算子里引用的外部变量会随 Task 序列化发送，每个 Task 一份；对象不可序列化会报 `Task not serializable`，常见原因是引用了外部类的成员（隐式捕获 this）。

### 2.9 面试怎么答

- **问：RDD 为什么是不可变的？** 答：不可变才能用血缘安全重算，也避免并发修改；每次转换生成新 RDD，代价由惰性求值和流水线执行抵消。
- **问：什么情况会产生 Shuffle？** 答：数据要按 key 重新分布时，例如 ByKey 聚合、join（双方分区器不一致）、distinct、repartition、排序。父子分区器相同的 join 不会 Shuffle。

## 三、作业执行流程

一个 Action 触发一个 Job，Job 按 Shuffle 边界切成多个 Stage，每个 Stage 按分区数生成同样多的 Task。DAGScheduler 负责切 Stage，TaskScheduler 负责把 Task 发到 Executor。

### 3.1 层级关系

| 层级 | 产生方式 | 数量关系 |
| --- | --- | --- |
| Application | 一次 spark-submit，一个 SparkContext | 1 |
| Job | 每个 Action 一个（Spark SQL 中一条查询可能产生多个 Job，如广播、AQE 各阶段、写出） | 1 个 Application 含 N 个 Job |
| Stage | 按宽依赖切分；分 ShuffleMapStage（输出 Shuffle 文件）和 ResultStage（最后一个，执行 Action） | 1 个 Job 含 Shuffle 次数 + 1 个 Stage |
| Task | 一个分区一个；分 ShuffleMapTask 和 ResultTask | Stage 的 Task 数 = 该 Stage 最后一个 RDD 的分区数 |

### 3.2 Stage 划分算法

DAGScheduler 从最后一个 RDD（ResultStage）开始向前回溯：

1. 遇到窄依赖，把父 RDD 并入当前 Stage，继续回溯。
2. 遇到宽依赖（ShuffleDependency），断开，父 RDD 作为新 ShuffleMapStage 的终点，递归处理。
3. 回溯完成后，从没有父 Stage 的 Stage 开始，按依赖顺序提交；父 Stage 全部完成后才提交子 Stage。

同一 Stage 内的多个窄依赖算子被流水线（pipeline）执行：一条记录依次经过 map → filter → map，不会为中间 RDD 物化数据。

### 3.3 Task 调度

- DAGScheduler 把每个 Stage 封装成 TaskSet 交给 TaskScheduler。
- TaskScheduler 用调度池（FIFO 默认，或 FAIR）决定 TaskSet 之间的顺序，再结合数据本地性分配到 Executor。
- SchedulerBackend 负责和 Cluster Manager 通信、管理 Executor 资源。
- 数据本地性级别，从高到低：PROCESS\_LOCAL（数据在同一 Executor 内存）→ NODE\_LOCAL（同节点）→ NO\_PREF → RACK\_LOCAL（同机架）→ ANY。
- 延迟调度：Task 在高本地性级别等待 `spark.locality.wait`（默认 3s）仍无资源时降级。数据读自 S3 等远端存储时本地性没有意义，可调成 0 减少等待。

### 3.4 YARN cluster 模式提交全流程

1. spark-submit 向 ResourceManager 提交应用，上传 jar、`--files`、配置到 HDFS staging 目录。
2. RM 选一个 NodeManager 启动 ApplicationMaster 容器，Driver 在 AM 里启动并初始化 SparkContext。
3. AM 向 RM 申请 Executor 容器（数量、内存、核数来自参数，开启动态分配时按需申请）。
4. NodeManager 启动 Executor（CoarseGrainedExecutorBackend），Executor 反向注册到 Driver。
5. Driver 执行用户代码，遇到 Action 构建 DAG，DAGScheduler 切 Stage，TaskScheduler 把 Task 序列化后发给 Executor。
6. Executor 在线程池中运行 Task，ShuffleMapTask 写 Shuffle 文件，ResultTask 把结果返回 Driver 或写外部存储；状态通过心跳汇报。
7. 所有 Job 完成后，Driver 调 SparkContext.stop()，AM 向 RM 注销，释放容器。

client 模式的差别只在第 2 步：Driver 在提交机启动，AM 只是代理申请资源的 ExecutorLauncher。

### 3.5 Spark UI 怎么看

| 页签 | 看什么 |
| --- | --- |
| Jobs | 每个 Job 耗时、失败的 Job |
| Stages | 每个 Stage 的 Task 数、Shuffle 读写量、溢写（Spill）量；Summary Metrics 里 Max 远大于 Median 就是倾斜 |
| Storage | 缓存了哪些 RDD/DataFrame，占多少内存和磁盘 |
| Executors | GC 时间、失败 Task、各 Executor 内存使用 |
| SQL / DataFrame | 物理计划图，每个算子的输出行数、耗时；AQE 改写后的最终计划 |
| Environment | 实际生效的参数 |

作业结束后 UI 消失，要看历史需要 History Server（`spark.eventLog.enabled=true`）。

### 3.6 面试怎么答

- **问：Stage 是怎么划分的？** 答：DAGScheduler 从最后的 RDD 往前回溯，遇到宽依赖就切一刀，窄依赖归到同一个 Stage，一个 Stage 内的算子流水线执行，Stage 之间通过 Shuffle 交换数据。
- **问：Task 数由什么决定？** 答：每个 Stage 的 Task 数等于它最后一个 RDD 的分区数。读文件时由文件切分（`spark.sql.files.maxPartitionBytes`，默认 128MB）决定，Shuffle 之后由 `spark.sql.shuffle.partitions`（默认 200）或 AQE 合并后的数量决定。
- **问：一条 SQL 为什么会出现多个 Job？** 答：广播小表要先跑一个 Job 收集数据；AQE 会把查询按 Shuffle 切成多个查询阶段分别提交；排序时 RangePartitioner 要先跑采样 Job；写出也可能单独一个 Job。

## 四、Shuffle

Shuffle 是把数据按 key 跨节点重新分布的过程，分为上游 Map 端写（Shuffle Write）和下游 Reduce 端读（Shuffle Read）。它涉及磁盘 IO、序列化和网络传输，是 Spark 作业最主要的性能瓶颈。Spark 2.0 起只保留 Sort-based Shuffle，内部按条件走三种写实现。

### 4.1 演进

| 阶段 | 机制 | 问题 |
| --- | --- | --- |
| Hash Shuffle（1.x 早期） | 每个 Map Task 为每个 Reduce 分区写一个文件，文件数 = M × R | 小文件爆炸，大量随机 IO 和文件句柄 |
| Consolidated Hash Shuffle | 同一 Executor 核上的 Task 复用文件组，文件数 = C × R | 仍随 R 线性增长 |
| Sort Shuffle（1.2 默认，2.0 后唯一） | 每个 Map Task 只写一个数据文件 + 一个索引文件，按分区 ID 排序 | 文件数 = 2 × M；默认需要排序 |
| Tungsten-Sort（Unsafe） | 在序列化后的二进制数据上排序，只比较分区 ID 指针 | 有使用条件 |

### 4.2 三种 ShuffleWriter

| Writer | 触发条件 | 做法 |
| --- | --- | --- |
| BypassMergeSortShuffleWriter | 不需要 map 端预聚合，且 Reduce 分区数 ≤ `spark.shuffle.sort.bypassMergeThreshold`（默认 200） | 每个分区先写一个临时文件，最后拼接成一个文件 + 索引，不排序；分区多时打开文件太多，因此有阈值 |
| UnsafeShuffleWriter（Tungsten-Sort） | 序列化器支持重定位（Kryo、Spark SQL 的 UnsafeRow 序列化器）、不需要 map 端聚合、分区数 ≤ 16777216 | 记录序列化后放进堆外/堆内页，只对“分区 ID + 指针”组成的 long 数组排序，节省内存与 GC |
| SortShuffleWriter | 其余情况，特别是需要 map 端预聚合（reduceByKey） | 写入 PartitionedAppendOnlyMap（聚合）或 PartitionedPairBuffer（不聚合），内存不足时排序后溢写（spill），最后归并成一个文件 + 索引 |

Spark SQL 的 Exchange 在大多数情况下走 Unsafe 路径或 Bypass 路径，因为 SQL 的聚合在 Exchange 之前已由 HashAggregate 的 partial 阶段完成。

### 4.3 Shuffle Read

1. Reduce Task 从 Driver 的 MapOutputTracker 获取每个上游 Map 输出的位置和各分区大小。
2. ShuffleBlockFetcherIterator 从本地直接读、从远程并发拉取数据块；同时在途的数据量受 `spark.reducer.maxSizeInFlight`（默认 48MB）限制。
3. 需要聚合时用 ExternalAppendOnlyMap，需要排序时用 ExternalSorter，内存不足会溢写磁盘。
4. 拉取失败重试 `spark.shuffle.io.maxRetries`（默认 3）次，间隔 `spark.shuffle.io.retryWait`（默认 5s），仍失败抛 FetchFailedException，触发上游 Stage 重算。

### 4.4 External Shuffle Service 与 push-based shuffle

- **External Shuffle Service（ESS）**：在 NodeManager 上运行的独立服务，代替 Executor 对外提供 Shuffle 文件。Executor 被回收后 Shuffle 文件仍然可读，是开启动态资源分配的前提（3.0+ 也可用 `spark.dynamicAllocation.shuffleTracking.enabled` 代替）。
- **Push-based shuffle（3.2+，仅 YARN）**：Map 端把数据块主动推到远端合并服务，按 Reduce 分区合并成大文件，减少 Reduce 端的随机小块读取。用 `spark.shuffle.push.enabled` 开启，需 ESS 配合。
- **Remote Shuffle Service**：如 Apache Celeborn、Uniffle，把 Shuffle 数据放到独立集群，适合存算分离和 K8s。

### 4.5 优化手段

- 减少 Shuffle：用 map 端预聚合的算子；小表广播 join；预先按 key 分桶。
- 合适的分区数：`spark.sql.shuffle.partitions` 不宜过大（小任务调度开销）或过小（单 Task 数据多、溢写）；3.x 用 AQE 自动合并。
- 调大缓冲：`spark.shuffle.file.buffer`（默认 32k，Map 端写缓冲）、`spark.reducer.maxSizeInFlight`。
- 开启压缩（默认开启）：`spark.shuffle.compress`、`spark.io.compression.codec`（默认 lz4，可换 zstd 用 CPU 换网络）。
- 网络不稳定时调大重试次数和等待时间。

### 4.6 面试怎么答

- **问：Sort Shuffle 的过程是什么？** 答：Map Task 把记录写入内存结构，需要聚合就边写边聚合；内存不足时按分区 ID（必要时再按 key）排序后溢写到磁盘；最后把内存数据和所有溢写文件归并成一个数据文件，再写一个索引文件记录每个分区的偏移。Reduce Task 根据 MapOutputTracker 提供的位置去各节点拉自己分区的那一段。
- **问：什么时候走 bypass？** 答：不需要 map 端聚合，且下游分区数不超过 200 时，直接按分区写临时文件再拼接，省去排序。
- **问：Shuffle 文件存在哪，什么时候删除？** 答：存在 Executor 本地磁盘 `spark.local.dir`（YARN 下是 NodeManager 的本地目录）；对应 RDD 被 GC 清理或应用结束后由 ContextCleaner 删除。

## 五、内存管理

Spark 1.6 起使用统一内存管理（UnifiedMemoryManager）：Executor 堆内存扣除 300MB 保留内存后，60% 是 Storage 与 Execution 共享的统一区域，40% 是用户内存。两者可以互相借用，但 Execution 可以强制收回借给 Storage 的部分，反过来不行。

### 5.1 堆内内存划分

| 区域 | 大小 | 用途 |
| --- | --- | --- |
| Reserved Memory | 固定 300MB | Spark 内部对象；堆小于 1.5 × 300MB 时启动报错 |
| User Memory | (堆 − 300MB) × (1 − `spark.memory.fraction`)，默认 40% | 用户代码中的数据结构、UDF 对象、RDD 依赖等元数据 |
| Unified Memory | (堆 − 300MB) × `spark.memory.fraction`（默认 0.6） | Storage + Execution 共享 |
| └ Storage | 初始占统一区域 `spark.memory.storageFraction`（默认 0.5） | 缓存的 RDD/DataFrame、广播变量、展开（unroll）数据 |
| └ Execution | 初始占另外 50% | Shuffle、Join、排序、聚合的中间缓冲 |

### 5.2 借用规则

1. 双方都有空闲时，任何一方可以占用对方的空闲空间。
2. Execution 不够时，可以要求 Storage 把借来的空间还回来：缓存块被淘汰（落盘或丢弃），直到 Storage 回到初始边界（storageFraction 那部分是受保护的）。
3. Storage 不够时，不能强制收回 Execution 占用的空间，只能等 Execution 释放，或者淘汰自己的旧缓存块（LRU）。

设计理由：Execution 的数据是计算必须的，强行驱逐会导致任务失败；缓存数据丢了还可以按血缘重算。

### 5.3 堆外内存

| 类型 | 参数 | 说明 |
| --- | --- | --- |
| Spark 管理的堆外（Tungsten） | `spark.memory.offHeap.enabled`、`spark.memory.offHeap.size` | 也分 Storage/Execution，直接操作二进制数据，没有 GC；3.0+ 起计入 YARN 容器大小 |
| memoryOverhead | `spark.executor.memoryOverhead`，默认 max(384MB, 0.1 × executor-memory) | JVM 本身（线程栈、元空间、直接内存）、Netty 网络缓冲、Python 进程等的开销 |
| PySpark 内存 | `spark.executor.pyspark.memory` | Python worker 进程内存上限 |

### 5.4 YARN 容器大小怎么算

容器内存 = `spark.executor.memory` + memoryOverhead + offHeap.size + pyspark.memory，再向上取整到 YARN 最小分配单位（`yarn.scheduler.minimum-allocation-mb`）的整数倍。

例：`--executor-memory 8g`，其它默认，YARN 最小单位 1024MB：

- overhead = max(384, 0.1 × 8192) = 819MB，容器 = 8192 + 819 = 9011MB → 取整为 9216MB。
- 可用 = 8192 − 300 = 7892MB；统一区域 = 7892 × 0.6 ≈ 4735MB；其中 Storage 初始 ≈ 2367MB，Execution 初始 ≈ 2367MB；用户内存 ≈ 3157MB。
- 每个 Task 能拿到的 Execution 内存在 1/(2N) 到 1/N 之间（N = 当前活跃 Task 数），所以 executor-cores 越大，单 Task 越容易溢写。

### 5.5 Driver 内存

- Driver 的主要压力来自 collect、toPandas、广播变量构建（数据先拉回 Driver 再分发）、大量分区/文件的元数据、太多 Task 的状态跟踪。
- `spark.driver.maxResultSize`（默认 1g）限制所有分区序列化结果的总大小，超过则作业失败，防止 Driver OOM。
- 广播表上限 8GB（硬限制），实际建议远小于此。

### 5.6 面试怎么答

- **问：统一内存管理和静态内存管理有什么区别？** 答：1.6 前是静态划分，Storage 和 Execution 各自固定比例，一边紧一边闲时无法互借；统一内存管理让两者共享一块区域、动态借用，Execution 优先级更高，可以驱逐 Storage 借用的部分。静态管理在 3.0 已移除。
- **问：Container killed by YARN for exceeding memory limits 怎么办？** 答：这是堆外超限，不是堆内 OOM。先调大 `spark.executor.memoryOverhead`；如果用了 PySpark 或大量 Netty 直接内存，也要考虑减少 executor-cores 或检查数据倾斜。

## 六、Spark SQL

Spark SQL 把 SQL 和 DataFrame 代码统一转成逻辑计划，经 Catalyst 优化成物理计划，再由 Tungsten 生成紧凑的二进制内存布局和 Java 代码执行。它比手写 RDD 快，原因是优化器能看懂计划（谓词下推、列裁剪、Join 选择），而 RDD 里的函数对 Spark 来说是黑盒。

### 6.1 RDD、DataFrame、Dataset 对比

| 维度 | RDD | DataFrame | Dataset |
| --- | --- | --- | --- |
| 本质 | 分布式 Java/Scala 对象集合 | Dataset\[Row\]，带 schema 的表 | 强类型的分布式对象集合 |
| 类型检查 | 编译期 | 运行期（列名写错运行时才报） | 编译期 |
| 优化 | 无 Catalyst 优化 | Catalyst + Tungsten | Catalyst + Tungsten（lambda 部分是黑盒） |
| 序列化 | Java/Kryo 序列化整个对象 | UnsafeRow 二进制格式，可按列直接读 | Encoder 在对象与 UnsafeRow 之间转换 |
| 语言 | 全部 | 全部 | 仅 Scala/Java |
| 适用 | 非结构化数据、需要精确控制分区和物理执行 | 结构化数据处理首选 | 需要类型安全的业务对象处理 |

在 Dataset 上使用 `map(x => ...)` 这类 lambda 时，Catalyst 无法看懂函数内部，会产生反序列化/序列化开销（计划中的 DeserializeToObject/SerializeFromObject），所以性能敏感时优先用内置列函数。

### 6.2 Catalyst 优化器的四个阶段

1. **解析（Analysis）**：SQL Parser 生成未解析的逻辑计划（Unresolved Logical Plan），Analyzer 结合 Catalog 解析表名、列名、函数和类型，得到 Analyzed Logical Plan。列名不存在就在这里报 AnalysisException。
2. **逻辑优化（Logical Optimization）**：基于规则（RBO）反复应用优化规则直到不变，例如谓词下推、列裁剪、常量折叠、布尔表达式简化、投影合并、子查询改写为 Join、外连接消除。
3. **物理计划（Physical Planning）**：用策略（Strategies）把逻辑算子转成物理算子，例如为 Join 选择 BroadcastHashJoin 或 SortMergeJoin，可生成多个候选，再按代价选择；之后插入 Exchange（Shuffle）和 Sort 满足分布与排序要求。
4. **代码生成（Code Generation）**：全阶段代码生成把一个 Stage 中可融合的算子编译成一个 Java 函数，用 Janino 在运行时编译。

### 6.3 Tungsten 与全阶段代码生成

- **内存管理与二进制格式**：UnsafeRow 把一行数据存成连续字节（null 位图 + 定长区 + 变长区），可以不反序列化直接比较、哈希，减少对象和 GC。
- **缓存友好的计算**：排序时只排 key 前缀 + 指针，提升 CPU 缓存命中。
- **全阶段代码生成（WholeStageCodegen）**：把 Scan → Filter → Project → 部分聚合 融合成一个紧凑的循环，消除火山模型（Volcano，每行调一次 next() 虚函数）的开销。执行计划中带 `*(n)` 前缀的算子就是在第 n 个代码生成阶段里。
- 一些情况下会退回非代码生成：生成的方法超过 64KB 或字段过多（`spark.sql.codegen.maxFields`，默认 100）、某些不支持的表达式或 UDF。

### 6.4 执行计划怎么看

`df.explain("formatted")` 或 `EXPLAIN FORMATTED <sql>` 查看物理计划，`explain("extended")` 依次给出解析、分析、优化后的逻辑计划和物理计划，`explain("cost")` 带统计信息。

| 关键字 | 含义 |
| --- | --- |
| `Exchange hashpartitioning(key, 200)` | 一次 Shuffle，200 个分区 |
| `Exchange SinglePartition` | 数据全部收集到一个分区（全局排序、limit、无分组聚合时可能出现），要警惕 |
| `BroadcastExchange` + `BroadcastHashJoin` | 广播 Join |
| `SortMergeJoin` 前带 `Sort` | 排序合并 Join |
| `HashAggregate(partial_...)` → Exchange → `HashAggregate(...)` | 两阶段聚合，先局部聚合再 Shuffle |
| `PushedFilters: [...]` | 下推到数据源的过滤条件；为空说明没下推 |
| `PartitionFilters: [...]` | 分区裁剪条件 |
| `ReadSchema` | 实际读取的列，用来确认列裁剪 |
| `AdaptiveSparkPlan isFinalPlan=true` | AQE 执行后的最终计划（要在执行后查看，或看 Spark UI） |

### 6.5 Join 的五种物理策略

| 策略 | 原理 | 条件 | 特点 |
| --- | --- | --- | --- |
| Broadcast Hash Join（BHJ） | 小表收集到 Driver 后广播到每个 Executor 建哈希表，大表逐行探测 | 等值 Join；一侧估计大小 ≤ `spark.sql.autoBroadcastJoinThreshold`（默认 10MB）或有 BROADCAST hint；被广播侧不能是外连接的保留侧（如 left join 不能广播左表） | 无 Shuffle，最快；小表太大会让 Driver/Executor OOM |
| Shuffle Hash Join（SHJ） | 两侧按 key Shuffle，每个分区用较小一侧建哈希表 | 等值 Join；`spark.sql.join.preferSortMergeJoin=false` 且一侧单分区足够小，或有 SHUFFLE\_HASH hint；AQE 也可能自动转换 | 免排序；单分区建表侧太大会 OOM |
| Sort Merge Join（SMJ） | 两侧按 key Shuffle 并排序，再双指针归并 | 等值 Join，key 可排序 | 默认的大表 Join 方式，最稳定，可溢写 |
| Broadcast Nested Loop Join（BNLJ） | 广播一侧，嵌套循环逐行比对 | 非等值 Join，一侧可广播 | 比较次数 M × N，慢 |
| Cartesian Product Join | 笛卡尔积 | 非等值的内连接，两侧都不可广播 | 最慢，一般要避免 |

选择顺序：先看 hint（BROADCAST > MERGE > SHUFFLE\_HASH > SHUFFLE\_REPLICATE\_NL）；没有 hint 时，等值 Join 按 BHJ → SHJ → SMJ 顺序判断；非等值 Join 按 BNLJ → Cartesian → BNLJ（兜底）。

### 6.6 AQE（自适应查询执行）

AQE 在 3.0 引入、3.2 默认开启（`spark.sql.adaptive.enabled=true`）。它在每个 Shuffle 阶段跑完后，用真实的分区大小重新优化后续计划，解决静态统计信息不准的问题。

| 功能 | 做法 | 关键参数 |
| --- | --- | --- |
| 动态合并 Shuffle 分区 | 把相邻的小分区合并到目标大小，避免大量小 Task | `spark.sql.adaptive.coalescePartitions.enabled`、`spark.sql.adaptive.advisoryPartitionSizeInBytes`（默认 64MB） |
| 动态切换 Join 策略 | 运行时发现一侧实际很小，把 SMJ 改成 BHJ；或在分区都较小时改为 SHJ | `spark.sql.adaptive.autoBroadcastJoinThreshold`、`spark.sql.adaptive.maxShuffledHashJoinLocalMapThreshold` |
| 动态优化倾斜 Join | 把倾斜分区切成多个子分区，另一侧对应分区复制多份 | `spark.sql.adaptive.skewJoin.enabled`、`skewedPartitionFactor`（默认 5）、`skewedPartitionThresholdInBytes`（默认 256MB） |
| 本地 Shuffle 读 | 改成 BHJ 后，直接在本地读 Shuffle 输出，减少网络 | `spark.sql.adaptive.localShuffleReader.enabled` |

倾斜分区的判定：分区大小 > 中位数 × skewedPartitionFactor，且 > skewedPartitionThresholdInBytes。AQE 不处理的情况：没有 Shuffle 的查询、聚合（groupBy）倾斜（只处理 Join 倾斜）、单个 key 本身极大且无法切分的场景仍可能慢。

### 6.7 DPP（动态分区裁剪）

3.0 引入，默认开启（`spark.sql.optimizer.dynamicPartitionPruning.enabled`）。场景是事实表按分区列与维度表 Join，且维度表上有过滤条件：Spark 先执行维度表过滤，得到满足条件的分区键集合，再作为过滤条件下推到事实表扫描，只读需要的分区。通常和 BHJ 配合，复用广播结果。

### 6.8 CBO（基于代价的优化）

- 默认关闭（`spark.sql.cbo.enabled=false`），需要先用 `ANALYZE TABLE t COMPUTE STATISTICS [FOR COLUMNS ...]` 收集表和列统计（行数、大小、distinct 数、最大最小值、直方图）。
- 作用：更准确的基数估算、多表 Join 重排（`spark.sql.cbo.joinReorder.enabled`）、更准确的广播判断。
- 实践中统计信息难以维护，3.x 更多依赖 AQE 的运行时统计。

### 6.9 面试怎么答

- **问：一条 SQL 在 Spark 里怎么执行？** 答：解析成未解析逻辑计划 → Analyzer 结合 Catalog 解析 → Optimizer 按规则优化（谓词下推、列裁剪、常量折叠）→ Planner 生成物理计划并选 Join 策略、插入 Exchange → 全阶段代码生成 → 转成 RDD 按 Stage 执行；开启 AQE 时，每个 Shuffle 阶段完成后再根据真实统计重新优化。
- **问：大表 Join 小表怎么优化？** 答：小表在阈值以下会自动广播；统计不准时用 `/*+ BROADCAST(t) */` hint 或 `broadcast(df)` 强制，并注意 left join 只能广播右表。
- **问：AQE 解决了什么？** 答：静态估计不准的问题。三大功能：合并小分区、运行时切换为广播 Join、拆分倾斜分区。

## 七、数据源与存储

读得少是最有效的优化：列存格式配合列裁剪、谓词下推和分区裁剪，能让 Spark 只读需要的列、行组和目录。写出时要控制文件数量和大小，避免小文件。

### 7.1 Parquet 与 ORC

| 维度 | Parquet | ORC |
| --- | --- | --- |
| 结构 | 文件 → Row Group（默认 128MB）→ Column Chunk → Page；Footer 存 schema 和统计 | 文件 → Stripe（默认 64MB）→ 列 Stream；带行索引（每 1 万行一组统计） |
| 统计信息 | Row Group / Page 级 min/max、null 数；可选布隆过滤器 | 文件、Stripe、行组三级 min/max；可选布隆过滤器 |
| 嵌套类型 | Dremel 编码，嵌套支持好 | 支持 |
| 生态 | Spark 默认格式，Iceberg/Delta/Hudi 主力格式 | Hive 生态常用，ACID 表依赖它 |
| 压缩 | snappy（Spark 默认）、zstd、gzip | zlib、snappy、zstd |

列存的优势：只读需要的列；同列数据类型一致，字典编码、RLE 等压缩效果好；统计信息可以跳过不满足条件的块。

### 7.2 三种裁剪

| 优化 | 含义 | 怎么确认 |
| --- | --- | --- |
| 列裁剪（Column Pruning） | 只读 SQL 用到的列 | 执行计划的 `ReadSchema` |
| 谓词下推（Predicate Pushdown） | 把过滤条件交给数据源，利用 Row Group 统计跳过数据；JDBC 源则把 WHERE 拼进 SQL | `PushedFilters` |
| 分区裁剪（Partition Pruning） | 按分区目录（或 Iceberg 的隐藏分区）跳过不需要的分区 | `PartitionFilters`；Iceberg 看扫描的文件数 |

下推失效的常见原因：

- 过滤列上套了函数或类型隐式转换，例如时间戳列与字符串比较，Spark 会把列 cast 成字符串，导致无法下推。正确做法是把字面量 cast 成列的类型。
- 使用了 UDF 过滤。
- 条件写在 Join 之后且无法推过 Join（例如外连接保留侧的条件）。
- 数据源本身不支持该类谓词（如部分 JDBC 方言不支持 LIKE 下推）。

### 7.3 分区与分桶

| 维度 | 分区（partitionBy） | 分桶（bucketBy） |
| --- | --- | --- |
| 物理形式 | 按列值建目录 | 按 hash(key) % N 写到固定 N 个文件 |
| 适合的列 | 基数低、常作过滤条件（日期、地区） | 基数高、常作 Join/聚合 key（用户 ID） |
| 作用 | 分区裁剪 | 两表同 key 同桶数时 Join 可以免 Shuffle；聚合免 Shuffle |
| 风险 | 分区列基数高会产生海量目录和小文件 | 只对 saveAsTable 生效；桶数改了要重写；每个 Task 可能为每个桶写一个文件 |

Iceberg 的隐藏分区：分区由列的转换函数定义（如 `day(ts)`、`bucket(16, id)`），查询只需写 `ts >= ...` 就能自动裁剪，不必再额外写分区列条件。

### 7.4 JDBC 读写

- 默认单分区读取，大表要设 `partitionColumn`、`lowerBound`、`upperBound`、`numPartitions` 并行读；上下界只用来切分区间，不是过滤条件。
- 也可以用 `predicates` 数组自定义每个分区的 WHERE 条件。
- `fetchsize` 控制每次往返取多少行；写入用 `batchsize`，并发写的连接数等于 DataFrame 分区数，要控制在数据库能承受的范围内。
- 写入模式：append、overwrite（默认会 drop 再建表，可用 `truncate=true` 保留表结构）、ignore、errorifexists。
- 写 StarRocks、Doris 这类 MPP 库，更推荐用官方 Spark Connector 走 Stream Load 批量导入，吞吐远高于逐行 INSERT。

### 7.5 数据湖表格式要点

| 维度 | Iceberg | Delta Lake | Hudi |
| --- | --- | --- | --- |
| 元数据 | metadata.json → manifest list → manifest → 数据文件，快照树 | \_delta\_log 下的 JSON 事务日志 + 定期 checkpoint parquet | 时间线（timeline）+ 文件组 |
| 事务 | 乐观并发，原子替换元数据指针 | 乐观并发，按日志序号提交 | MVCC + 时间线 |
| 更新方式 | Copy-on-Write 或 Merge-on-Read（删除文件） | CoW，3.x 起支持删除向量 | CoW 与 MoR 两种表类型，擅长 upsert |
| 特色 | 隐藏分区、分区演进、schema 演进、引擎中立 | 与 Spark/Databricks 集成最深 | 增量拉取、主键索引 |

共性能力：ACID、时间旅行（按快照或时间戳查询）、schema 演进、小文件合并（Iceberg 的 `rewrite_data_files`）、过期快照清理（`expire_snapshots`）。

### 7.6 写出与小文件

- 每个写出 Task 至少产生一个文件；若按分区写，一个 Task 可能为它遇到的每个分区各写一个文件，文件数最多为 Task 数 × 分区数。
- 控制手段：写前 `repartition(分区列)` 让同一分区的数据集中到少数 Task；或用 `coalesce(n)` 减少文件数；`spark.sql.files.maxRecordsPerFile` 控制单文件行数；AQE 的分区合并（advisoryPartitionSizeInBytes）也能减少小文件；SQL 中可用 `/*+ REPARTITION(n) */` 或 `/*+ REBALANCE */`（3.2+，配合 AQE 拆分倾斜、合并小分区）。
- 动态分区覆盖：`spark.sql.sources.partitionOverwriteMode=dynamic` 只覆盖本次写到的分区；默认 static 会清空整个表（或匹配的静态分区）。
- 读小文件的应对：`spark.sql.files.maxPartitionBytes`（默认 128MB）和 `spark.sql.files.openCostInBytes`（默认 4MB）控制多个小文件合并成一个读分区。

### 7.7 面试怎么答

- **问：为什么说列存适合 OLAP？** 答：分析查询通常只用少数列、扫大量行。列存只读需要的列，同列数据压缩率高，加上块级统计可以跳过大量数据。
- **问：小文件有什么危害，怎么处理？** 答：NameNode / 对象存储元数据压力大，读时打开文件和调度 Task 开销大。写出时用 repartition / coalesce / REBALANCE 控制文件数，湖表定期做文件合并。

## 八、性能调优

调优的顺序是：先看 Spark UI 找到慢的 Stage 和原因，再对症处理；不要一上来就加资源。常见瓶颈依次是数据倾斜、Shuffle 过多或分区不合理、读了不必要的数据、内存不足导致溢写和 GC、资源配置不当。

### 8.1 资源配置

| 参数 | 建议 |
| --- | --- |
| `--executor-cores` | 3～5 个。太多会让单个 Task 分到的内存变少、HDFS 客户端并发受限；太少（1 个）则无法在 Executor 内共享广播变量和缓存 |
| `--executor-memory` | 每核 2～4GB 起步；单个 Executor 不宜超过 32GB 左右（堆太大 GC 停顿长，且超过 32GB 会失去压缩指针） |
| `--num-executors` | 总核数 = 数量 × 每个核数，不超过队列可用资源；或开启动态分配 |
| `spark.executor.memoryOverhead` | 默认 10%；PySpark、大量 Netty 直接内存、堆外操作多时调大 |
| `--driver-memory` | 有 collect、大广播、大量文件/分区元数据时调大，配合 `spark.driver.maxResultSize` |
| 动态分配 | `spark.dynamicAllocation.enabled=true`，设置 min/max/initialExecutors，需要 ESS 或 shuffleTracking |

经验估算：例如 10 个节点，每节点 16 核 64GB，每节点留 1 核和约 8GB 给系统与 NodeManager，可用 15 核 56GB；每个 Executor 5 核，则每节点 3 个 Executor，每个约 56/3 ≈ 18GB，扣除 10% overhead 后 executor-memory ≈ 16GB。

### 8.2 并行度

- 总 Task 数建议是总核数的 2～3 倍，保证慢 Task 不会让其余核空闲。
- 读文件的并行度由文件切分决定（`spark.sql.files.maxPartitionBytes`）；Shuffle 后由 `spark.sql.shuffle.partitions` 决定，开启 AQE 时可以设得偏大，交给 AQE 合并。
- 单个 Task 处理的数据量参考 100～200MB；太大容易溢写和 OOM，太小调度开销占比高。
- RDD API 的默认并行度由 `spark.default.parallelism` 决定，对 DataFrame 无效。

### 8.3 序列化

- Spark 有两处序列化：Task 闭包（总是 Java 序列化）、数据（Shuffle、缓存、广播）。
- 数据序列化默认 Java，换成 Kryo（`spark.serializer=org.apache.spark.serializer.KryoSerializer`）通常快 10 倍、体积更小；自定义类需要注册（`spark.kryo.registrator` 或 `registerKryoClasses`），未注册的类会把完整类名写进每条记录。
- DataFrame/Dataset 内部使用 Tungsten 的 UnsafeRow 和 Encoder，不受这个参数影响；它主要影响 RDD 操作。
- 报 `Kryo serialization failed: Buffer overflow` 时调大 `spark.kryoserializer.buffer.max`（默认 64m）。

### 8.4 缓存策略

- 只缓存被多次使用的数据，并在 cache 前先把列和行过滤到最小。
- DataFrame 缓存使用列式压缩格式（`spark.sql.inMemoryColumnarStorage.compressed`）。
- 数据比内存大时用 MEMORY\_AND\_DISK，避免 MEMORY\_ONLY 被淘汰后反复重算。
- 用完立即 unpersist；在 Storage 页确认缓存比例，Fraction Cached 小于 100% 说明有分区没缓存下来。
- cache 本身也是一次完整计算，只用一次的数据缓存反而更慢。

### 8.5 广播

- 小表 Join 首选广播：`broadcast(df)` 或 `/*+ BROADCAST(t) */`；阈值 `spark.sql.autoBroadcastJoinThreshold` 可以调到几十到几百 MB，但要考虑 Driver 和每个 Executor 都要存一份。
- 广播超时 `spark.sql.broadcastTimeout`（默认 300 秒），小表计算本身很慢时可能超时。
- 设为 -1 关闭自动广播。
- 在 RDD 代码中，算子里引用的大对象（字典、规则表）用 `sc.broadcast` 包装，避免每个 Task 序列化一份。

### 8.6 算子与代码层面

| 做法 | 原因 |
| --- | --- |
| 用 reduceByKey/aggregateByKey 代替 groupByKey | map 端预聚合，Shuffle 量小 |
| 用 mapPartitions/foreachPartition 处理连接、批量写 | 每个分区只建一次连接 |
| 先 filter、select 再 join/聚合 | 减少 Shuffle 数据量 |
| 优先用内置函数，避免 UDF | UDF 是黑盒：无法下推、无法参与代码生成、需要内外部格式转换；Python UDF 还要跨进程序列化（必须用时选 Pandas UDF/Arrow） |
| 多个窗口函数共用相同的 partitionBy/orderBy | 只做一次 Shuffle 和排序 |
| 多个统计指标在一次聚合中完成 | 例如 `sum(when(cond, 1))`，避免对同一数据多次扫描 |
| 避免 collect 大结果 | 改用 take、写出到存储，或用 toLocalIterator 分批拉取 |
| 避免在循环里反复 union、withColumn | 逻辑计划膨胀，Catalyst 分析时间成倍增加；用 select 一次加多列，或用 checkpoint 截断 |
| count distinct 量大时用 approx\_count\_distinct | HyperLogLog，误差可控，省去去重 Shuffle |

### 8.7 GC 调优

- 在 Executors 页看 GC Time，超过 Task 时间的 10% 就值得处理。
- 堆较大时用 G1GC（Java 9+ 默认）：`-XX:+UseG1GC`，可配合 `-XX:InitiatingHeapOccupancyPercent=35`；Java 17 也可以评估 ZGC。
- 减少对象创建：用 DataFrame 而不是 RDD 对象；缓存用序列化级别；减少每个 Executor 的核数以降低并发内存压力。
- 加 `-verbose:gc` 等参数到 `spark.executor.extraJavaOptions` 查看 GC 日志。

### 8.8 调优检查清单

1. 读：是否只读了需要的分区和列？`PushedFilters` 是否生效？
2. Shuffle：有没有可以消除的 Shuffle（广播、预聚合、合并窗口）？分区数是否合理？
3. 倾斜：Stage 中 Task 耗时的 Max 是否远大于 Median？（见第九章）
4. 内存：是否有大量 Spill、GC 时间长、Executor 丢失？
5. 复用：被多次使用的中间结果是否已缓存，用完是否释放？
6. 写：输出文件数量和大小是否合理？
7. 资源：Executor 是否空闲（并行度不够）或排队（资源不够）？

## 九、数据倾斜专题

数据倾斜是指 Shuffle 后少数分区的数据量远大于其它分区，导致少数 Task 拖慢整个 Stage，甚至 OOM。处理思路只有两类：让热点 key 的数据少走 Shuffle（广播、预聚合、过滤），或者把热点 key 打散到多个 Task（加盐、拆分、AQE 自动拆分）。

### 9.1 现象与定位

- 现象：Stage 进度卡在最后几个 Task；某个 Task 的耗时、Shuffle Read 量是中位数的几十倍；个别 Task 反复 OOM 或 Executor lost。
- 定位 Stage：Spark UI 的 Stages 页，看 Summary Metrics 中 Duration、Shuffle Read Size 的 Max 与 Median 的比值；再按 Task 排序找到大 Task。
- 定位代码：通过 Stage 的 DAG 和 SQL 页的物理计划，确认是哪个 Join 或聚合产生的 Exchange。
- 定位 key：对相关字段做抽样统计。

```sql
SELECT key, count(*) AS cnt
FROM t TABLESAMPLE (10 PERCENT)
GROUP BY key
ORDER BY cnt DESC
LIMIT 20;
```

### 9.2 常见成因

| 成因 | 例子 |
| --- | --- |
| 业务热点 | 头部用户、头部商品、某个大客户的设备占了大部分数据 |
| 空值或默认值 | 大量 NULL、空字符串、0、-1 在 Join 或分组时都落到同一个分区 |
| 关联键类型不一致 | string 与 bigint 关联，隐式转换后大量值变成 NULL 聚到一起 |
| 分区不合理 | 数据源本身文件大小不均，或 repartition 用了低基数列 |
| 一对多膨胀 | Join 键在两侧都有大量重复，结果行数爆炸 |

### 9.3 处理手段

| # | 手段 | 适用场景 | 做法与注意点 |
| --- | --- | --- | --- |
| 1 | 过滤异常 key | 倾斜来自 NULL、默认值等无意义数据 | Join 前过滤，或把 NULL 替换成随机值（如 `concat('null_', rand())`）让它分散且不会关联上 |
| 2 | 提高 Shuffle 并行度 | 多个 key 都较大、但没有单个超级 key | 调大 shuffle.partitions；对单个超级 key 无效 |
| 3 | 广播 Join | 一侧是小表 | 小表广播，彻底消除 Shuffle，倾斜也随之消失 |
| 4 | 两阶段聚合（加盐局部聚合） | groupBy 聚合倾斜，且聚合可拆分（sum、count、max） | 第一阶段 key 加随机前缀 0～N−1 局部聚合；第二阶段去掉前缀做全局聚合。count distinct 不能直接这样拆 |
| 5 | 拆分倾斜 key 单独处理 | Join 倾斜，热点 key 少而明确 | 把热点 key 的数据单独拿出来：大表一侧加随机前缀，小表一侧把这些 key 扩容 N 份，Join 后与非热点部分 union |
| 6 | 加盐 + 扩容 | Join 倾斜且热点 key 很多 | 大表全部 key 加随机前缀 0～N−1，另一侧整体扩容 N 倍；代价是另一侧数据量变成 N 倍，所以只适合另一侧不大的情况 |
| 7 | AQE 倾斜 Join 优化 | Spark 3.x 的 SMJ / SHJ 倾斜 | 默认开启，自动把倾斜分区按 advisory 大小切分；只管 Join，不管聚合 |
| 8 | 上游预处理 | 倾斜稳定存在、作业频繁运行 | 在 ETL 中提前聚合或拆分热点数据，用存储换计算 |

### 9.4 两阶段聚合示例

```scala
import org.apache.spark.sql.functions._

val N = 10
// 第一阶段：加盐局部聚合
val stage1 = df
  .withColumn("salt", (rand() * N).cast("int"))
  .groupBy(col("key"), col("salt"))
  .agg(sum("amount").as("part_sum"))
// 第二阶段：去盐全局聚合
val result = stage1
  .groupBy("key")
  .agg(sum("part_sum").as("total"))
```

### 9.5 加盐 Join 示例

```scala
val N = 10
// 大表：每行随机加一个 0～N-1 的盐
val bigSalted = big.withColumn("salt", (rand() * N).cast("int"))
// 小表：每行复制 N 份，盐分别为 0～N-1
val smallExpanded = small.withColumn("salt", explode(array((0 until N).map(lit): _*)))
val joined = bigSalted.join(smallExpanded, Seq("key", "salt")).drop("salt")
```

### 9.6 面试怎么答

- **问：遇到数据倾斜你怎么处理？** 答：先定位，在 Spark UI 找到 Task 耗时 Max 远大于 Median 的 Stage，通过执行计划确认是哪个 Join 或聚合，再抽样统计热点 key。然后按成因处理：空值等无效 key 直接过滤或打散；有小表就广播；聚合倾斜用两阶段聚合；Join 倾斜少量热点 key 就单独拆出来加盐处理，Spark 3 先确认 AQE 的 skew join 是否已经生效。最后对比优化前后的 Task 分布验证效果。
- **问：AQE 能解决所有倾斜吗？** 答：不能。它只处理 Join 的倾斜，而且依赖 Shuffle 统计；聚合倾斜、单 key 不能切分的场景（如窗口函数按该 key 分区）、没有 Shuffle 的倾斜都需要手工处理。

## 十、容错与稳定性

Spark 的容错分三层：Task 失败就在别的 Executor 上重试，Shuffle 数据丢失就回溯血缘重算上游 Stage，Driver 失败则整个应用失败（YARN 下可以重启 AM）。大多数线上故障都可以归到内存、Shuffle 拉取和资源这三类。

### 10.1 容错机制

| 机制 | 说明 | 参数 |
| --- | --- | --- |
| Task 重试 | 同一个 Task 失败后重新调度，可能换 Executor | `spark.task.maxFailures`（默认 4，含第一次） |
| Stage 重算 | Reduce 端拉取失败（FetchFailed）时，标记上游 Map 输出丢失，重算上游 Stage 中丢失的分区 | `spark.stage.maxConsecutiveAttempts`（默认 4） |
| 血缘重算 | 缓存分区丢失时按血缘重新计算 | — |
| checkpoint | 把 RDD 写到可靠存储并截断血缘，避免长血缘重算 | `sc.setCheckpointDir` |
| 推测执行 | 发现明显慢的 Task 时，在别的节点启动副本，谁先完成用谁 | `spark.speculation`（默认 false）、`spark.speculation.multiplier`（默认 1.5）、`spark.speculation.quantile`（默认 0.75） |
| 黑名单（排除） | 多次失败的 Executor/节点不再调度 Task | `spark.excludeOnFailure.enabled` |
| AM 重试 | YARN 下 Driver 所在 AM 失败后重启整个应用 | `spark.yarn.maxAppAttempts` |

推测执行的注意点：Task 的输出必须是幂等的。写外部数据库等非幂等操作开推测执行可能导致重复写；数据倾斜导致的慢 Task 开推测也没用，副本同样慢。

### 10.2 常见报错与排查

| 报错 | 原因 | 处理 |
| --- | --- | --- |
| `java.lang.OutOfMemoryError: Java heap space`（Executor） | 单 Task 数据太多（倾斜、分区太少）、groupByKey 收集大列表、大对象 | 先查倾斜；增大分区数；换成预聚合算子；增大 executor-memory 或减少 executor-cores |
| `OutOfMemoryError`（Driver） | collect / toPandas 大结果、广播表太大、Task/分区元数据过多 | 避免 collect；降低广播阈值；增大 driver-memory |
| `Container killed by YARN for exceeding memory limits` | 容器总内存超限，通常是堆外（Netty、PySpark、直接内存） | 增大 `spark.executor.memoryOverhead` |
| `FetchFailedException` / `MetadataFetchFailedException` | 上游 Executor 挂了（常见是 OOM 或被 YARN 杀）、Shuffle 文件丢失、网络超时 | 查上游 Executor 为什么挂；开 ESS；增大 `spark.shuffle.io.maxRetries`、`retryWait`；减少单分区数据量 |
| `ExecutorLostFailure` / `Executor heartbeat timed out` | Executor 进程退出、长时间 Full GC | 看对应 Executor 的日志和 GC；`spark.network.timeout`（默认 120s）适当调大 |
| `Total size of serialized results ... is bigger than spark.driver.maxResultSize` | 返回 Driver 的结果太大 | 不要 collect 大结果；必要时调大 maxResultSize |
| `Kryo serialization failed: Buffer overflow` | 单个对象超过 Kryo 缓冲上限 | 调大 `spark.kryoserializer.buffer.max` |
| `Task not serializable` | 闭包引用了不可序列化的对象 | 把对象放到 mapPartitions 内部创建；把字段设成 @transient lazy val；对象实现 Serializable |
| `Could not execute broadcast in 300 secs` | 广播表构建太慢 | 调大 `spark.sql.broadcastTimeout`，或关闭该表的广播 |
| `No space left on device` | 本地磁盘被 Shuffle / Spill 写满 | 清理或扩容 `spark.local.dir` 所在磁盘；减少 Shuffle 数据量 |
| `UnsupportedClassVersionError` | 编译的 Java 版本高于运行环境 | 编译 target 与集群 JDK 保持一致，或指定 JAVA\_HOME |
| `ClassNotFoundException` / `NoSuchMethodError` | 依赖缺失或版本冲突 | 检查 `--jars`、打包方式；用 shade 重命名冲突包；`spark.executor.userClassPathFirst` 谨慎使用 |

### 10.3 排查思路

1. 在 YARN / Spark UI 找到失败的 Stage 和 Task，看报错的第一现场（最早的异常，而不是最后的汇总异常）。
2. 用 `yarn logs -applicationId <ID>` 拉取 Driver 和 Executor 日志，搜索 `Exception`、`ERROR`、`killed`。
3. FetchFailed 往往是表象，要找上游那个 Executor 为什么丢了（OOM、被 YARN 杀、节点下线）。
4. 看对应 Stage 的 Task 分布：Max 远大于 Median 先处理倾斜；所有 Task 都大则增加并行度或资源。
5. 修改后对比 Spill、GC、Shuffle 量等指标，确认问题解决而不是被掩盖。

### 10.4 面试怎么答

- **问：Spark 怎么保证容错？** 答：RDD 不可变且记录血缘，丢失分区可以按血缘重算；Task 失败自动重试；Shuffle 数据丢失会重算上游 Stage；长血缘用 checkpoint 截断；慢节点可用推测执行。
- **问：FetchFailedException 怎么排查？** 答：先看上游 Executor 是否因为 OOM 或超内存被杀；是的话从内存和倾斜入手；如果是节点和网络问题，开 ESS、增加重试次数和超时时间。

## 十一、Structured Streaming

Structured Streaming 把数据流看成一张不断追加行的无界表，用和批处理相同的 DataFrame/SQL API 表达查询，引擎每个触发周期增量执行一次。它默认是微批模型，延迟在百毫秒到秒级；端到端 exactly-once 依赖可重放的 Source、checkpoint 和幂等或事务性的 Sink。

### 11.1 执行模型

| 模式 | 说明 | 延迟 |
| --- | --- | --- |
| 微批（默认） | 每个触发周期把新数据作为一个小批处理；偏移量先写 WAL 再执行 | 约 100ms 以上 |
| Continuous Processing（实验性） | 长期运行的 Task 逐条处理，只支持 map 类操作，at-least-once | 约 1ms |

触发器：默认（上一批处理完立即下一批）、`Trigger.ProcessingTime("1 minute")`、`Trigger.AvailableNow()`（3.3+，处理完当前所有数据后停止，适合把流作业当增量批作业跑；替代旧的 Once）。

### 11.2 Source 与 Sink

| Source | 可重放 | 说明 |
| --- | --- | --- |
| Kafka | 是 | 最常用；按 offset 重放 |
| 文件 | 是 | 监控目录新增文件 |
| Rate / Socket | 否 / 否 | 测试用 |
| 湖表（Delta、Iceberg） | 是 | 读取表的增量快照 |

| Sink | 容错语义 | 说明 |
| --- | --- | --- |
| 文件 / 湖表 | exactly-once | 通过元数据日志记录已提交批次 |
| Kafka | at-least-once | 可能重复，下游需去重 |
| foreachBatch | 取决于实现 | 拿到每批的 DataFrame 和 batchId，可复用批处理写法；用 batchId 实现幂等写入 |
| foreach | 取决于实现 | 逐行处理 |
| Console / Memory | — | 调试用 |

### 11.3 输出模式

| 模式 | 含义 | 适用 |
| --- | --- | --- |
| Append（默认） | 只输出新增且以后不会再变的行 | 无聚合查询；带 Watermark 的聚合（窗口关闭后才输出） |
| Update | 只输出本批有变化的行 | 聚合结果实时更新到支持 upsert 的存储 |
| Complete | 每批输出整张结果表 | 聚合结果较小的场景 |

### 11.4 事件时间与 Watermark

- 事件时间窗口：`groupBy(window(col("event_time"), "10 minutes", "5 minutes"), col("key"))`，分别是滚动和滑动窗口；3.2+ 还有会话窗口 `session_window`。
- Watermark：`withWatermark("event_time", "10 minutes")`，水位线 = 已见最大事件时间 − 允许延迟。早于水位线的迟到数据被丢弃，对应窗口的状态被清理。
- 作用：一是界定迟到数据的处理范围，二是让状态可以清理，避免状态无限增长。
- 多个输入流时，全局水位线默认取最小值（`spark.sql.streaming.multipleWatermarkPolicy=min`）。

### 11.5 状态管理

- 有状态算子：流式聚合、流流 Join、dropDuplicates、`mapGroupsWithState` / `flatMapGroupsWithState`（3.x），以及 4.0 的 `transformWithState`。
- 状态存储：默认 HDFSBackedStateStore（状态在 Executor 内存，变化写入 checkpoint 目录）；状态大时使用 RocksDB 状态存储（`spark.sql.streaming.stateStore.providerClass` 设为 RocksDBStateStoreProvider），状态放在本地磁盘，减轻 JVM 内存与 GC 压力。
- 去重：`dropDuplicatesWithinWatermark`（3.5+）只在水位线范围内去重，状态可清理。
- 流流 Join：两边都要设 Watermark 和时间范围条件，否则状态会无限增长。

### 11.6 Exactly-once 的实现

1. Source 可重放：Kafka 按 offset 重读。
2. checkpoint：每批开始前把要处理的 offset 范围写入 offsets 日志，完成后写 commits 日志；状态也写到 checkpoint 目录。失败重启时，从最后一个未提交的批次按原 offset 重新执行。
3. Sink 幂等或事务：文件 Sink 用元数据日志只认已提交的批次；foreachBatch 中用 batchId 做幂等（如按 batchId 覆盖写，或在目标端记录已处理的 batchId）。

checkpoint 目录与查询绑定：改变有状态算子、分区数等会导致 checkpoint 不兼容，需要新目录重放。

### 11.7 与 Flink 对比

| 维度 | Structured Streaming | Flink |
| --- | --- | --- |
| 模型 | 微批为主 | 原生逐条流处理 |
| 延迟 | 百毫秒到秒级 | 毫秒级 |
| 状态 | HDFS / RocksDB 状态存储，随批次 checkpoint | 丰富的状态类型，RocksDB 增量 checkpoint，状态 TTL |
| 一致性 | 基于 offset 重放 + 幂等 Sink | Chandy-Lamport 异步屏障快照 + 两阶段提交 Sink |
| 时间语义 | 事件时间、Watermark | 事件时间、Watermark、更灵活的定时器 |
| 批流统一 | 同一套 DataFrame API，批处理能力强 | Table API/SQL 统一，批处理能力较弱 |
| 适用 | 已有 Spark 体系、秒级延迟可接受、增量 ETL | 低延迟、复杂状态和事件驱动 |

### 11.8 面试怎么答

- **问：Watermark 有什么用？** 答：定义可以容忍的最大乱序时间。水位线之前的窗口视为已完成，可以输出（Append 模式）并清理状态；之后到达的过期数据被丢弃。
- **问：Structured Streaming 怎么保证 exactly-once？** 答：可重放的 Source + checkpoint 中的 offset 和状态 + 幂等或事务性的 Sink，三者缺一不可。

## 十二、Spark SQL 函数与写法

能用内置函数和窗口函数表达的逻辑，就不要写 UDF：内置函数参与代码生成和优化，UDF 是黑盒。这一章整理面试手写 SQL 时最常考的窗口函数、连续区间（gaps-and-islands）和常用技巧。

### 12.1 窗口函数

| 类别 | 函数 | 说明 |
| --- | --- | --- |
| 排名 | `row_number()` | 连续不重复：1,2,3,4 |
| 排名 | `rank()` | 并列跳号：1,2,2,4 |
| 排名 | `dense_rank()` | 并列不跳号：1,2,2,3 |
| 排名 | `percent_rank()`、`cume_dist()`、`ntile(n)` | 百分位排名、累计分布、分桶 |
| 偏移 | `lag(col, n, default)`、`lead(col, n, default)` | 取前/后第 n 行 |
| 取值 | `first_value`、`last_value`、`nth_value` | 注意 last\_value 默认框架只到当前行 |
| 聚合 | `sum`、`avg`、`count`、`max`、`min` + over | 累计值、移动平均 |

窗口框架（frame）：

- 有 ORDER BY 时默认框架是 `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`，所以 `sum() over (order by ...)` 是累计和；排序值相同的行会被一起算进去。
- 要按物理行数计算用 `ROWS BETWEEN 2 PRECEDING AND CURRENT ROW`（近 3 行移动平均）。
- 取分区最后一个值：`last_value(x) over (partition by k order by t rows between unbounded preceding and unbounded following)`，或用 `max_by`。

执行层面：窗口函数会按 partitionBy 做 Shuffle，再按 orderBy 在分区内排序。多个窗口的 partitionBy、orderBy 完全一致时可以共用一次 Shuffle 和排序。没有 partitionBy 的窗口会把全部数据拉到一个分区，非常危险。

### 12.2 去重取最新一条

```sql
SELECT *
FROM (
  SELECT *, row_number() OVER (PARTITION BY id ORDER BY update_time DESC) AS rn
  FROM t
) x
WHERE rn = 1;
```

只需要个别字段时，用聚合更省：`SELECT id, max_by(status, update_time) FROM t GROUP BY id`（3.0+ 提供 `max_by`/`min_by`）。

### 12.3 连续区间（gaps-and-islands）

典型题：求每个用户最长连续登录天数；或把状态连续相同的记录切成一段。

方法一，日期减行号：连续日期减去组内行号得到相同的值，按这个值分组即可。

```sql
SELECT user_id, grp, count(*) AS days, min(dt) AS start_dt, max(dt) AS end_dt
FROM (
  SELECT user_id, dt,
         date_sub(dt, row_number() OVER (PARTITION BY user_id ORDER BY dt)) AS grp
  FROM (SELECT DISTINCT user_id, dt FROM login) a
) b
GROUP BY user_id, grp;
```

方法二，lag 标记 + 累计求和：状态或间隔发生变化时标 1，再做累计和得到段号。适合“状态切换”或“间隔超过阈值即断开”的场景。

```sql
SELECT *, sum(is_new) OVER (PARTITION BY dev ORDER BY ts
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS seg_id
FROM (
  SELECT *,
         CASE WHEN lag(state) OVER (PARTITION BY dev ORDER BY ts) = state
               AND ts - lag(ts) OVER (PARTITION BY dev ORDER BY ts) <= 1200
              THEN 0 ELSE 1 END AS is_new
  FROM events
) t;
```

示例中 ts 是秒级 Unix 时间戳，1200 即 20 分钟。之后按 (dev, seg\_id) 聚合，就能得到每段的开始、结束、帧数等。

### 12.4 常用函数与技巧

| 需求 | 写法 |
| --- | --- |
| 条件计数，一次聚合出多个指标 | `sum(CASE WHEN cond THEN 1 ELSE 0 END)`、`count_if(cond)`（3.0+） |
| 取最大/最小时间对应的其它列 | `max_by(col, ts)`、`min_by(col, ts)` |
| 行转列 | `PIVOT (sum(v) FOR k IN ('a','b'))`，或 `sum(CASE WHEN k='a' THEN v END)` |
| 列转行 | `explode`、`posexplode`、`LATERAL VIEW explode(...)`、`stack(n, ...)` |
| 多维汇总 | `GROUP BY GROUPING SETS / CUBE / ROLLUP`，配合 `grouping_id()` |
| 近似统计 | `approx_count_distinct`、`percentile_approx` |
| 集合聚合 | `collect_list`（保留重复）、`collect_set`（去重），注意大组可能 OOM |
| 高阶函数（2.4+） | `transform(arr, x -> x * 2)`、`filter(arr, x -> x > 0)`、`aggregate(arr, 0, (acc, x) -> acc + x)`、`exists` |
| 时间处理 | `date_trunc`、`from_unixtime`、`to_timestamp`、`unix_timestamp`；时间相关结果受 `spark.sql.session.timeZone` 影响 |
| 半连接 | `LEFT SEMI JOIN`（只要左表存在匹配的行）、`LEFT ANTI JOIN`（不存在匹配的行），比 `IN` / `NOT IN` 子查询更清晰，`NOT IN` 遇 NULL 结果为空 |
| 空值安全比较 | `a <=> b`，NULL 与 NULL 视为相等 |

### 12.5 UDF 的代价

| 类型 | 代价 |
| --- | --- |
| Scala/Java UDF | 需要在 UnsafeRow 与 JVM 对象之间转换；无法下推、无法常量折叠；参与代码生成但函数体是黑盒；默认被视为确定性的，非确定性函数要声明 `asNondeterministic()` |
| Python UDF | 每行在 JVM 与 Python 进程之间序列化，最慢 |
| Pandas UDF（向量化） | 用 Arrow 批量传输，比 Python UDF 快一个数量级 |
| UDAF | 3.0+ 推荐用 `Aggregator` 注册为 UDAF，旧的 UserDefinedAggregateFunction 已废弃 |

### 12.6 面试怎么答

- **问：row\_number、rank、dense\_rank 的区别？** 答：遇到并列时，row\_number 仍连续编号，rank 并列后跳号，dense\_rank 并列后不跳号。
- **问：为什么不建议用 UDF？** 答：Catalyst 看不懂 UDF 内部，导致谓词下推、常量折叠等优化失效；还要在内部二进制格式与对象之间转换；Python UDF 还有跨进程序列化。能用内置函数和高阶函数实现就不写 UDF。

## 十三、高频面试题速答

每题先给一句话结论，展开内容见对应章节。

| # | 问题 | 速答 | 章节 |
| --- | --- | --- | --- |
| 1 | Spark 为什么比 MapReduce 快？ | DAG 合并多步计算、减少落盘；Executor 进程复用、Task 是线程；中间结果可缓存。Shuffle 仍落盘 | 1.4 |
| 2 | Driver 和 Executor 分别做什么？ | Driver 构建 DAG、划分 Stage、调度 Task；Executor 执行 Task、存缓存与 Shuffle 数据 | 1.2 |
| 3 | client 与 cluster 模式区别？ | Driver 分别在提交机和 AM 容器里；生产用 cluster | 1.3 |
| 4 | RDD 五大特性？ | 分区列表、分区计算函数、依赖、可选分区器、可选首选位置 | 2.1 |
| 5 | 宽窄依赖区别？ | 父分区是否被多个子分区使用；宽依赖产生 Shuffle、划分 Stage | 2.2 |
| 6 | groupByKey 和 reduceByKey 区别？ | reduceByKey 有 map 端预聚合，Shuffle 少 | 2.5 |
| 7 | cache 和 checkpoint 区别？ | cache 保留血缘、存 Executor；checkpoint 截断血缘、存可靠存储 | 2.7 |
| 8 | coalesce 和 repartition 区别？ | coalesce 默认无 Shuffle 只能减分区；repartition 有 Shuffle | 2.2 |
| 9 | 累加器在 Transformation 里用有什么问题？ | Task 重试或重算会重复累加，只在 Action 中可靠 | 2.8 |
| 10 | Job、Stage、Task 怎么划分？ | Action 一个 Job；宽依赖切 Stage；一个分区一个 Task | 3.1 |
| 11 | Stage 划分算法？ | 从最后 RDD 反向回溯，遇宽依赖断开 | 3.2 |
| 12 | 数据本地性有哪些级别？ | PROCESS\_LOCAL、NODE\_LOCAL、NO\_PREF、RACK\_LOCAL、ANY，等待 locality.wait 后降级 | 3.3 |
| 13 | Sort Shuffle 流程？ | 写内存结构 → 溢写排序 → 归并成一个数据文件 + 索引文件 | 4.6 |
| 14 | bypass 机制触发条件？ | 无 map 端聚合且分区数 ≤ 200 | 4.2 |
| 15 | External Shuffle Service 有什么用？ | Executor 回收后 Shuffle 文件仍可读，动态分配的前提 | 4.4 |
| 16 | 统一内存管理怎么划分？ | 300MB 保留；剩余 60% 统一（Storage/Execution 各半可互借），40% 用户 | 5.1 |
| 17 | Storage 和 Execution 谁优先？ | Execution 可驱逐 Storage 借用部分，反之不行 | 5.2 |
| 18 | 容器被 YARN 杀掉怎么办？ | 堆外超限，调大 memoryOverhead | 5.6 |
| 19 | DataFrame 和 RDD 区别？ | DataFrame 有 schema，走 Catalyst 和 Tungsten 优化 | 6.1 |
| 20 | Catalyst 有哪几个阶段？ | 解析、逻辑优化、物理计划、代码生成 | 6.2 |
| 21 | 全阶段代码生成解决什么问题？ | 消除火山模型逐行虚函数调用，把多个算子融合成一个循环 | 6.3 |
| 22 | Spark 有几种 Join？ | BHJ、SHJ、SMJ、BNLJ、笛卡尔积 | 6.5 |
| 23 | 广播 Join 的限制？ | 小表要放得进内存；外连接保留侧不能广播；上限 8GB | 6.5 |
| 24 | AQE 做了什么？ | 合并小分区、运行时转广播 Join、拆分倾斜分区 | 6.6 |
| 25 | 什么是 DPP？ | 维表过滤结果作为分区过滤下推到事实表扫描 | 6.7 |
| 26 | 谓词下推为什么会失效？ | 列上套函数或隐式类型转换、UDF、外连接保留侧条件 | 7.2 |
| 27 | 分区和分桶区别？ | 分区按值分目录用于裁剪；分桶按哈希分文件用于免 Shuffle Join | 7.3 |
| 28 | 小文件怎么处理？ | 写前 repartition/coalesce/REBALANCE，AQE 合并，湖表定期合并 | 7.6 |
| 29 | executor-cores 设多少？ | 一般 3～5；太大单 Task 内存少，太小无法共享广播 | 8.1 |
| 30 | 为什么用 Kryo？ | 比 Java 序列化快、体积小；主要影响 RDD | 8.3 |
| 31 | 数据倾斜怎么定位？ | Stage 中 Task 耗时 Max 远大于 Median，再抽样统计 key | 9.1 |
| 32 | 数据倾斜怎么处理？ | 过滤无效 key、广播、两阶段聚合、拆分热点 key 加盐、AQE skew join | 9.3 |
| 33 | 推测执行有什么风险？ | 非幂等写可能重复；对倾斜无效 | 10.1 |
| 34 | FetchFailedException 原因？ | 上游 Executor 丢失（OOM、被杀）、网络问题 | 10.2 |
| 35 | Task not serializable 怎么解决？ | 对象放到 mapPartitions 内创建，或 @transient lazy val | 10.2 |
| 36 | Structured Streaming 怎么保证 exactly-once？ | 可重放 Source + checkpoint + 幂等 Sink | 11.6 |
| 37 | Watermark 的作用？ | 界定迟到数据、清理状态 | 11.4 |
| 38 | Spark Streaming 和 Flink 怎么选？ | 秒级延迟、已有 Spark 生态选 Spark；毫秒级、复杂状态选 Flink | 11.7 |
| 39 | row\_number、rank、dense\_rank 区别？ | 并列时：连续编号 / 跳号 / 不跳号 | 12.1 |
| 40 | 连续登录问题怎么写？ | 日期减组内行号分组；或 lag 标记 + 累计和 | 12.3 |

### 场景题答题框架

遇到“某个作业很慢 / 失败了，你怎么处理”这类开放题，按这个顺序答：

1. 看现象：Spark UI 找到最慢或失败的 Stage，看 Task 分布、Shuffle 量、Spill、GC。
2. 找原因：分成读数据多、Shuffle 多、倾斜、内存不足、资源不足、外部系统慢几类。
3. 对症处理：分别对应裁剪与下推、广播与预聚合、倾斜处理、调内存和分区、调资源、批量写和限流。
4. 验证效果：对比优化前后的耗时和指标，并说清楚取舍（例如加盐带来的数据膨胀）。

## 十四、参数速查表

默认值按 Spark 3.5；标“—”的表示没有固定默认值或由集群决定。

| 类别 | 参数 | 默认值 | 说明 |
| --- | --- | --- | --- |
| 资源 | `spark.executor.memory` | 1g | Executor 堆内存 |
| 资源 | `spark.executor.cores` | YARN 下 1 | 每个 Executor 的核数 |
| 资源 | `spark.executor.instances` | 2 | Executor 数量（未开动态分配时） |
| 资源 | `spark.executor.memoryOverhead` | max(384MB, 10%) | 堆外开销 |
| 资源 | `spark.driver.memory` | 1g | Driver 堆内存 |
| 资源 | `spark.driver.maxResultSize` | 1g | 返回 Driver 的结果上限 |
| 资源 | `spark.dynamicAllocation.enabled` | false | 动态分配 Executor |
| 内存 | `spark.memory.fraction` | 0.6 | 统一内存占（堆 − 300MB）的比例 |
| 内存 | `spark.memory.storageFraction` | 0.5 | Storage 受保护部分的比例 |
| 内存 | `spark.memory.offHeap.enabled` / `.size` | false / 0 | Tungsten 堆外内存 |
| 并行度 | `spark.sql.shuffle.partitions` | 200 | SQL Shuffle 后分区数 |
| 并行度 | `spark.default.parallelism` | 总核数 | RDD 默认并行度 |
| 并行度 | `spark.sql.files.maxPartitionBytes` | 128MB | 读文件每个分区最大字节 |
| 并行度 | `spark.sql.files.openCostInBytes` | 4MB | 打开文件的估算成本，用于合并小文件 |
| Shuffle | `spark.shuffle.file.buffer` | 32k | Map 端写缓冲 |
| Shuffle | `spark.reducer.maxSizeInFlight` | 48m | Reduce 端同时拉取的数据量 |
| Shuffle | `spark.shuffle.sort.bypassMergeThreshold` | 200 | bypass 机制阈值 |
| Shuffle | `spark.shuffle.io.maxRetries` / `retryWait` | 3 / 5s | 拉取失败重试 |
| Shuffle | `spark.shuffle.service.enabled` | false | 外部 Shuffle 服务 |
| Join | `spark.sql.autoBroadcastJoinThreshold` | 10MB | 自动广播阈值，-1 关闭 |
| Join | `spark.sql.broadcastTimeout` | 300s | 广播超时 |
| Join | `spark.sql.join.preferSortMergeJoin` | true | 优先 SMJ |
| AQE | `spark.sql.adaptive.enabled` | true | 自适应执行总开关 |
| AQE | `spark.sql.adaptive.coalescePartitions.enabled` | true | 合并小分区 |
| AQE | `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 64MB | 目标分区大小 |
| AQE | `spark.sql.adaptive.skewJoin.enabled` | true | 倾斜 Join 优化 |
| AQE | `spark.sql.adaptive.skewJoin.skewedPartitionFactor` | 5 | 倾斜倍数阈值 |
| AQE | `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256MB | 倾斜大小阈值 |
| 优化器 | `spark.sql.optimizer.dynamicPartitionPruning.enabled` | true | DPP |
| 优化器 | `spark.sql.cbo.enabled` | false | 基于代价优化 |
| 序列化 | `spark.serializer` | JavaSerializer | 建议 KryoSerializer |
| 序列化 | `spark.kryoserializer.buffer.max` | 64m | Kryo 缓冲上限 |
| 压缩 | `spark.io.compression.codec` | lz4 | Shuffle/广播压缩算法 |
| 压缩 | `spark.sql.parquet.compression.codec` | snappy | Parquet 写出压缩 |
| 写出 | `spark.sql.sources.partitionOverwriteMode` | static | 改为 dynamic 只覆盖写到的分区 |
| 写出 | `spark.sql.files.maxRecordsPerFile` | 0（不限） | 单文件最大行数 |
| 容错 | `spark.task.maxFailures` | 4 | Task 最大失败次数 |
| 容错 | `spark.speculation` | false | 推测执行 |
| 容错 | `spark.network.timeout` | 120s | 网络超时总默认值 |
| 调度 | `spark.locality.wait` | 3s | 本地性等待时间 |
| 调度 | `spark.scheduler.mode` | FIFO | 或 FAIR |
| 时区 | `spark.sql.session.timeZone` | JVM 时区 | 时间函数与时间戳解析使用的时区 |
| 日志 | `spark.eventLog.enabled` | false | 打开后供 History Server 查看 |
| YARN | `spark.yarn.maxAppAttempts` | 跟随 YARN 设置 | AM 重试次数 |

常用提交模板（YARN cluster）：

```bash
spark-submit \
  --master yarn --deploy-mode cluster \
  --name my-job \
  --class com.example.Main \
  --driver-memory 4g --driver-cores 1 \
  --executor-memory 8g --executor-cores 4 --num-executors 10 \
  --conf spark.executor.memoryOverhead=2g \
  --conf spark.sql.shuffle.partitions=400 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --jars dep1.jar,dep2.jar \
  --files app.conf \
  app.jar --arg1 v1
```
