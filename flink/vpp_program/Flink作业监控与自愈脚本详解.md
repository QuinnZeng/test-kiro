# Flink 作业监控与自愈脚本详解

Nov 30, 2026 · @Quinn Zeng

## 一、背景与整体架构

一句话：线上 20 多个 Flink 实时作业跑在 YARN 上，作业挂了要人工发现、人工找 checkpoint、人工重启。所以我做了一套「巡检 → 告警 → 从最新 checkpoint 自动恢复 → 验证 → 通知」的闭环，另外配了一个出问题时一键生成诊断报告的工具。

**为什么要做**

- Flink 自带的重启策略 fixedDelayRestart(6, 30s) 只管 YARN Application 还活着时的 Task 级故障。重试 6 次还失败，或者 JobManager 整个挂掉，Application 就结束了，Flink 自己救不回来。
- 人工恢复容易出错：要去 S3 上翻出最新 job id 下编号最大、并且 `_metadata` 完整的 chk-N 目录，再拼进 `-s` 参数。半夜出故障时，从发现到恢复往往要几十分钟。
- 出了问题也缺少统一的排查入口，内存、GC、反压、checkpoint、异常栈要在 Flink UI 上一页页点开看。

**由四个脚本组成**

| 脚本 | 角色 | 什么时候运行 |
| --- | --- | --- |
| `rt_ods_*.sh` 等作业启动脚本（每个作业一份） | 启动作业，统一模板 | 首次上线、人工重启、被监控脚本调用 |
| `common/find_latest_checkpoint.sh` | 在 S3 上找最新的完整 checkpoint | 每次启动作业时由启动脚本调用 |
| `flink_monitor.py` | 巡检、钉钉告警、自动重启、验证 | 定时任务，每 10 分钟一次 |
| `flink_yarn_diagnose_v7.py`（入口 `flink_job_diagnose.sh`） | 生成作业诊断报告（Markdown） | 告警后人工排查、日常巡检资源 |

调用关系：`flink_monitor.py` 发现异常后执行 `xxx.sh restore`；启动脚本先调用 `find_latest_checkpoint.sh` 拿到 `-s <checkpoint路径>`，再执行 `flink run-application`。下面的流程图画出了完整闭环。

![巡检自愈闭环流程图](images/监控自愈闭环流程图.png)

正常时全程静默。只有作业异常才会发两条钉钉：第一条报异常，第二条报重启结果。列表取不到或者没有完整 checkpoint 时都不会提交作业。

## 二、第一步：统一的作业启动脚本模板

结论：每个作业一份启动脚本，全部套同一个模板。作业之间只有「各自的 checkpoint 目录」和「flink run 参数」不同。下面以 `rt_ods_mysql_cdc_initial_inc_si.sh` 为例。

**脚本只有一个参数：启动模式**

| 模式 | 含义 | 用在哪里 |
| --- | --- | --- |
| `restore` | 必须从 checkpoint 恢复，找不到就报错退出，**绝不全新启动** | 监控脚本自动重启、日常人工重启 |
| `auto`（不传参数时的默认值） | 有 checkpoint 就恢复，没有就全新启动 | 作业第一次上线 |
| `fresh` | 强制全新启动，不查 checkpoint | 改了拓扑、状态不兼容、需要重新初始化 |

为什么监控脚本只用 `restore`：CDC 作业如果全新启动，会重新走 initial 全量快照；Kafka 作业会按 startup 配置从头或从最新位点消费，结果是丢数或重复。自动化流程宁可启动失败、发告警等人处理，也不能悄悄全新启动。

**执行步骤**

1. 定义两个变量：公共脚本路径 `FIND_CHECKPOINT_SCRIPT`（所有作业共用），和本作业的 `CHECKPOINT_ROOT`（如 `s3://fwh-bigdata-prod/flink-checkpoints/rt_ods_mysql_cdc_si`）。**每个作业的目录必须不同**，否则会拿到别的作业的 checkpoint。
2. 执行 `find_latest_checkpoint.sh <CHECKPOINT_ROOT> <模式>`，把标准输出存入 `RESTORE_RESULT`，退出码存入 `RC`。
3. `RC` 不为 0 就打印错误并原样 `exit ${RC}`，这样调用方能拿到具体原因（没有 checkpoint、没有权限、S3 异常）。
4. 输出是 `NO_RESTORE` 就不加 `-s` 参数，打印 `Start Type: FRESH`。否则把 `-s s3://.../chk-N` 放进 `RESTORE_ARGS` 数组，打印 `Start Type: RESTORE`。
5. 以 hadoop 用户执行 `flink run-application -t yarn-application`，把 `RESTORE_ARGS` 拼进命令。

**关键启动参数**

| 参数 | 作用 |
| --- | --- |
| `-t yarn-application` | Application 模式：每个作业一个独立的 YARN Application，main 方法在 JobManager 上运行，作业之间互不影响 |
| `-Dyarn.application.name=<作业名>` | **监控脚本靠这个名字识别作业**，必须和监控配置里的 key 一致 |
| `-Dexecution.checkpointing.num-retained=3` | 保留最近 3 个 checkpoint。最新一个如果损坏，还能人工回退到前一个 |
| `--allowNonRestoredState` | 新版本删掉了某个算子时，允许跳过它的旧状态继续启动。前提是代码里每个算子都设了 uid |
| `-Djobmanager/taskmanager.memory.process.size`、`numberOfTaskSlots` | 资源规格，示例是 JM 1G、TM 3G、2 slot。数值来自第五步诊断报告的建议 |
| `-Denv.java.opts*=-Dfile.encoding=UTF-8` | 统一编码，避免中文乱码 |
| `-c <主类> <jar> --param_file xxx_prod.conf` | 主类、jar 包、环境配置文件 |

> checkpoint 路径从哪里来：代码中 checkpoint 存储配置为 `CHECKPOINT_ROOT`，Flink 会按 `<根目录>/<jobId>/chk-<编号>/_metadata` 的结构写入。配合 RETAIN\_ON\_CANCELLATION，作业被 cancel 或失败后 checkpoint 仍保留在 S3 上，这是能自动恢复的前提。

## 三、第二步：find\_latest\_checkpoint.sh 找最新的完整 checkpoint

结论：只调用一次 S3 列目录接口，先按「最后写入时间」排 job id，再在 job id 里按「编号」排 chk-N。只认带 `_metadata` 文件的 checkpoint。查询失败和「没有 checkpoint」严格区分开。

**S3 上的目录结构**

```
s3://fwh-bigdata-prod/flink-checkpoints/rt_ods_mysql_cdc_si/   ← CHECKPOINT_ROOT
├── <jobId-A>/            ← 上一次启动产生的 job id
│   ├── chk-1520/_metadata
│   └── shared/ taskowned/   ← RocksDB 增量文件
└── <jobId-B>/            ← 最近一次启动产生的 job id
    ├── chk-8/_metadata
    ├── chk-9/_metadata
    ├── chk-10/            ← 没有 _metadata：正在写或写失败，不能用
    └── shared/ taskowned/
```

作业每重新提交一次，通常会生成新的 job id 目录（同一 job id 时也能正确处理），所以根目录下会积累多个 job id。这步要解决的是两个问题：哪个 job id 最新？它下面哪个 chk 是完整的？

**执行步骤**

1. **参数校验**：根目录不能为空，必须以 `s3://` 开头，去掉末尾的 `/`。模式只接受 auto / fresh / restore。`fresh` 直接输出 `NO_RESTORE` 并退出 0，不访问 S3。
2. **拆分 bucket 和 prefix**：`fwh-bigdata-prod` 和 `flink-checkpoints/rt_ods_mysql_cdc_si`，任一为空就报错。
3. **一次性列出所有对象**：`aws s3api list-objects-v2 --bucket ... --prefix .../ --query 'Contents[].[LastModified,Key]' --output text`，每行是「修改时间 + key」。stderr 写入临时文件，用来判断错误类型。
4. **查询失败 ≠ 没有 checkpoint**：命令失败时用 grep 匹配 stderr。出现 AccessDenied / Forbidden / InvalidAccessKeyId / SignatureDoesNotMatch 等关键字就退出 3（权限问题），其他错误退出 4。**这是整个脚本最重要的一点**：如果把网络抖动当成「没有 checkpoint」，auto 模式就会全新启动，状态全部丢失。
5. **目录为空**：restore 模式退出 2；auto 模式输出 `NO_RESTORE`。
6. **判断 job id 的新旧**：用 awk 去掉 prefix，取第一级目录作为 job id，记录每个 job id 下**最新对象的 LastModified**，再 `sort -r` 倒序。job id 是随机的十六进制串，没有大小含义，只能按时间判断。LastModified 是 ISO 格式，字符串排序就是时间排序。
7. **从最新的 job id 开始逐个检查**：用正则 `^chk-[0-9]+/_metadata$` 筛出该 job id 下所有完整的 checkpoint。`_metadata` 是 JobManager 在所有算子确认后最后写入的文件，有它才算完整。
8. **取编号最大的 chk**：`sort -t'-' -k2,2nr` 按编号**数值**倒序。如果按字符串排序，chk-9 会排在 chk-10 前面。
9. **自动回退**：最新的 job id 下一个完整 checkpoint 都没有时（例如刚启动就挂了，第一个 checkpoint 还没写完），`continue` 到上一个 job id。找到就输出 `-s s3://.../<jobId>/chk-N` 并退出 0。
10. **所有 job id 都没有完整 checkpoint**：restore 模式退出 2，auto 模式输出 `NO_RESTORE`。

**输出约定**

| 退出码 | 标准输出 | 含义 |
| --- | --- | --- |
| 0 | `-s s3://.../chk-N` | 找到可恢复的 checkpoint |
| 0 | `NO_RESTORE` | fresh 模式，或 auto 模式下确实没有 checkpoint |
| 1 | （空） | 参数错误 |
| 2 | （空） | restore 模式下找不到完整的 checkpoint |
| 3 | （空） | 没有权限访问 S3（认证或授权问题） |
| 4 | （空） | 其他 S3 / AWS CLI 错误 |

设计原则：标准输出只放结果，错误信息全部写 stderr。调用方用 `$(...)` 拿到的就是干净的参数，可以直接拼进 flink run。

## 四、第三步：flink\_monitor.py 定时巡检

结论：每 10 分钟执行一次 `yarn application -list`，解析出「作业名 → 状态」。只要被监控的作业不是 RUNNING，或者在列表里找不到，就进入告警和重启流程。

**配置区（脚本顶部）**

| 配置项 | 内容 |
| --- | --- |
| `MONITOR_JOBS` | 要巡检的作业名列表，目前是核心的 `rt_ods_mysql_cdc_initial_inc_si`（MySQL CDC）和 `rt_ods_dwd_common_device_201_si`（201 设备数据）。这两个在链路最上游，它们停了下游全部断流 |
| `JOB_START_COMMANDS` | 作业名 → 启动命令的映射，已配置约 20 个作业（VPP Dashboard、TOU、设备日志等），全部是 `sh .../xxx.sh restore` |
| `YARN_CMD` | `/usr/bin/yarn application -list` |
| `DINGTALK_WEBHOOK` | 钉钉机器人地址（关键字安全模式，消息里必须包含 `bigdata`） |
| `RESTART_WAIT_SECONDS` | 重启后等待 90 秒再验证 |
| `TEST_MODE` | True 时不执行真实命令，用于调试 |

把「监控哪些」和「怎么启动」拆成两个配置，是为了灰度接入：启动命令先全部配好，巡检范围从最关键的作业开始，跑稳定了再把作业名加进 `MONITOR_JOBS`。

**执行步骤**

1. **取 YARN 列表**：`get_yarn_output()` 设置 `HADOOP_CONF_DIR=/etc/hadoop/conf`（定时任务里没有登录 shell 的环境变量，必须显式指定），用 subprocess 执行命令，超时 30 秒，返回 stdout + stderr。
2. **取不到就告警并结束**：命令超时、异常或输出为空时，发钉钉「无法获取 YARN 任务列表，请检查集群状态」并直接 return。**这种情况不重启**：可能是 ResourceManager 自己出了问题，而作业其实还在跑，这时重启会提交出重复的作业。
3. **解析输出**：`parse_yarn_output()` 逐行处理。
   - 跳过空行、以 `2` 开头且包含 `INFO` 的日志行（如 `2026-... INFO client.RMProxy...`）、`Total number of applications` 统计行、`Application-Id` 表头。
   - 剩下的行按 Tab 切分，字段少于 6 个或第一列不是 `application_` 开头的丢弃。
   - 第 2 列是 Application-Name（即启动参数里的 `yarn.application.name`）。
   - 状态不按固定列取，而是在各列里找第一个属于 RUNNING / SUBMITTED / ACCEPTED / FAILED / KILLED / FINISHED 的值，兼容不同 Hadoop 版本的列顺序差异。
   - 结果存成 `{app_name: state}` 字典。
4. **逐个判定巡检作业**：遍历 `MONITOR_JOBS`。
   - 不在字典里 → 记为「未找到该任务（可能已停止）」，加入重启列表。
   - 在字典里但不是 RUNNING → 记录当前状态，加入重启列表。
   - 全部是 RUNNING → 打印「所有监控 Flink 任务状态正常」并结束，**正常时不发消息**，避免刷屏。

> 为什么「找不到」也要重启：`yarn application -list` 不加 `-appStates` 时，默认只列出 SUBMITTED / ACCEPTED / RUNNING 的应用。作业一旦 FAILED 或 KILLED，就会从列表里消失。所以实际上「挂掉」最常见的表现是「找不到」，而不是看到 FAILED。

## 五、第四步：告警、自动重启、验证、结果通知

结论：发现异常后先发一条「异常 + 正在重启」的告警，再逐个执行 `xxx.sh restore`。等 90 秒后重新查一次 YARN 确认结果，第二条消息告诉值班的人「已自愈」还是「需人工介入」。

**执行步骤**

1. **第一条钉钉：异常告警**。标题「🚨 bigdata Flink任务异常告警」，内容包括检查时间和每个异常作业的状态（未找到 / ACCEPTED / FAILED …），并注明「正在尝试自动重启」。先告警再重启，即使重启卡住，人也已经知道了。
2. **逐个重启**：`restart_job()` 从 `JOB_START_COMMANDS` 取启动命令。
   - 没配置命令 → 打印「跳过」并返回 False，只告警不重启。
   - 有命令 → subprocess 执行，超时 120 秒，打印 stdout；退出码非 0 时额外打印 stderr。这里会看到启动脚本输出的 `Start Type: RESTORE` 和 `Checkpoint: s3://...`。
   - 命令超时也返回 True：`flink run-application` 提交到 YARN 可能较慢，客户端超时不代表作业没起来，交给后面的验证步骤判断。
   - 启动脚本内部已经处理了 checkpoint：restore 模式下找不到 checkpoint 会非 0 退出、不提交作业，最终在验证步骤表现为「重启失败（未找到）」。
3. **等待 90 秒**：YARN 分配容器 → JobManager 启动 → Application 变为 RUNNING，经验上需要几十秒。
4. **验证**：`verify_restart()` 再执行一次 `yarn application -list` 并解析，只看刚重启的作业。RUNNING 算成功；其他状态、未找到、无法获取状态都算失败。
5. **第二条钉钉：重启结果**。
   - 全部成功 →「✅ bigdata Flink任务重启成功」。
   - 有失败 →「⚠️ bigdata Flink任务重启结果」，分两组列出重启成功和重启失败，失败组标注「需人工介入」。
   - 没有拿到结果 →「未获取到重启结果，请人工确认」。
6. **人工介入时**：用第五步的诊断脚本，或者 `yarn logs -applicationId <id>` 看失败原因。修复后手工执行 `sh xxx.sh restore`。

**钉钉发送细节**

- 消息类型用 markdown，标题写「bigdata-py Flink任务告警」。机器人开启了关键字安全设置，消息里不含 `bigdata` 会被拒收。
- `requests.post` 设置 timeout=10，发送失败只打印日志不抛异常。告警通道出问题不能影响重启主流程。

**一次完整自愈的时间线（以 CDC 作业为例）**

| 时间 | 发生什么 |
| --- | --- |
| T0 | CDC 作业挂掉，Flink 内部重试 6 次后 Application 变为 FAILED，从默认列表中消失 |
| ≤ T0 + 10 分钟 | 巡检发现「未找到」，发出第一条告警 |
| 紧接着 | 执行 `rt_ods_mysql_cdc_initial_inc_si.sh restore` → 找到 `-s .../chk-N` → 提交到 YARN |
| + 90 秒 | 再次查 YARN，状态为 RUNNING，发出「重启成功」 |
| 之后 | 作业从 chk-N 记录的 binlog 位点继续读，数据不丢。下游 StarRocks 是主键模型，重放的那段数据按主键覆盖，结果不重复 |

故障到恢复的时间从以前「取决于人什么时候发现」，缩短到最多约 10 分钟巡检间隔加 1\~2 分钟启动时间。

## 六、第五步：flink\_yarn\_diagnose\_v7.py 一键诊断

结论：输入一个作业名，脚本通过 YARN 找到它的 Flink Web 地址，调用 Flink REST API 分 12 步采集数据，生成一份 Markdown 诊断报告。报告里有内存扩缩容建议和重启原因归类。脚本只依赖 Python 3 标准库，可以直接拷到任意节点运行。

**用法**

```bash
sh flink_job_diagnose.sh rt_ods_mysql_cdc_initial_inc_si
# 等价于 python3 -u flink_yarn_diagnose_v7.py rt_ods_mysql_cdc_initial_inc_si
# 常用可选参数：
#   --memory-samples 60 --memory-sample-interval 5   业务高峰时加大采样
#   --application-id application_xxx                  直接指定应用，跳过按名字匹配
#   --tracking-url http://...                         直接指定 Flink 地址，完全跳过 YARN
#   -o report.md --raw-json raw.json                  自定义输出，同时保存原始 JSON
```

默认输出 `flink_diagnose_<application_id>.md`。退出码：0 成功，2 诊断错误（如找不到作业），3 未预期异常，130 手动中断。

**12 个采集步骤**

1. **定位 YARN Application，拿到 Tracking URL**。只执行一次 `yarn application -list`，按作业名做包含匹配。
   - 只命中一条且有 Tracking URL → 直接使用。
   - 命中多条 → 只对候选执行 `yarn application -status` 精确确认，优先完全同名。多个同名时取 application id 最大的，也就是最新的。
   - v4 之前会对所有 RUNNING 应用逐个执行 status，应用多时很慢，这是后来做的优化。
2. **Cluster Overview**：Flink 版本、TM 数、slot 总数与空闲数。
3. **定位 Flink Job 并取详情**：启动时间、运行时长、状态、拓扑。
4. **Flink 配置和 JobManager JVM 环境**：解析 `jobmanager.memory.*` 等配置和 `-Xmx` 等 JVM 参数。
5. **TaskManager、slot 和内存模型**：每个 TM 的 Heap / Managed / Network / Metaspace 各分配了多少。
6. **GC 指标**：JM 和每个 TM 的 Young / Old GC 次数与耗时。
7. **实时内存压力采样**（核心）：默认采 5 次、每次间隔 3 秒。每次读取 JM 和所有 TM 的 Heap Used/Max、Metaspace、Direct、Managed、Netty Network（包括 RequestedMemoryUsage）等指标，取峰值和均值。
8. **各算子的输入输出和反压**：每个 JobVertex 的读写记录数、字节数，以及反压级别 OK / LOW / HIGH。
9. **延迟与时效**：EventTimeLag、Watermark、latency marker。本项目的 source 都是 noWatermarks，这里通常显示「尚无 watermark」，属于正常现象。
10. **Checkpoint 配置和统计**：间隔、超时、成功和失败次数、end-to-end 耗时分位数，最近 10 次历史。
11. **重启信息**：numRestarts、uptime/downtime、`/jobs/<id>/exceptions` 异常历史（默认最近 10 条）、`yarn applicationattempt -list`。
12. **生成 Markdown 报告**，可选同时保存原始 JSON。

每一步都会打印「开始 / 完成 / 耗时」。单个 REST 请求失败只记 WARN，该项显示为无数据，不会让整份报告失败。

**内存容量判断（峰值使用率 = 采样峰值 / 上限）**

| 峰值使用率 | 判定 | 建议 |
| --- | --- | --- |
| ≥ 90% | 不足 | 扩容：取 峰值/0.65 和 当前×1.1 中的较大值 |
| 80% \~ 90% | 偏紧 | 同上 |
| 45% \~ 80% | 合理 | 保持当前配置 |
| < 45% | 偏多候选 | 缩容：取 峰值/0.65 和 当前×0.75 中的较大值，**单次最多缩 25%** |

- 目标是让 Heap 峰值落在约 65%，结果向上取整到 256MB。Metaspace 和 Direct 保留 25%\~35% 余量。
- Network 的 RequestedMemoryUsage ≥ 100% 是 Flink 官方定义的网络内存不足信号，直接判为不足。
- 采样可信度：采样 ≥ 30 次且时长 ≥ 300 秒为「中」，否则为「低」。缩容前要在业务高峰时加大采样再跑一次，防止按低峰数据缩过头。
- 这是容量规划的经验算法，不是 Flink 官方阈值，报告里也注明了这一点。

**重启原因自动归类**：把异常名和堆栈转成小写，按顺序匹配 13 条关键字规则，第一条命中的就是结论，并附上处理建议。

| 原因 | 匹配关键字（节选） | 建议 |
| --- | --- | --- |
| 堆内存不足 | java heap space、gc overhead limit exceeded | 加大 TM Heap，查状态/缓存是否无界增长 |
| Direct / 堆外不足 | direct buffer memory | 加大 off-heap 或 network 内存 |
| Metaspace 不足 | metaspace | 加大 jvm-metaspace，查类加载泄漏 |
| 容器内存超限被 YARN 杀 | exceeding memory limits、exit status -104 | 加大 process.size 或 jvm-overhead，查 RocksDB native 内存 |
| SIGKILL（系统 OOM Killer） | exit status 137 | 查节点内存和 dmesg |
| SIGTERM（抢占/手工 kill/节点下线） | exit status 143、preempted | 查队列抢占和节点退役 |
| TM 心跳超时 | heartbeat timeout | 结合 GC 和网络排查 |
| TM 连接丢失 | lost connection to task manager | 看该 TM 的容器日志 |
| Checkpoint 连续失败 | tolerable failure threshold、checkpoint expired | 查反压、状态大小、存储速度 |
| Slot / 资源不足 | could not allocate the required slot | 查 YARN 队列资源 |
| Kafka / 外部系统异常 | kafkaexception、unknowntopicorpartition | 查 Kafka 集群、Topic、认证 |
| 序列化 / 脏数据 | jsonparse、nullpointerexception、classcastexception | 定位算子和数据，加容错或侧输出 |
| StarRocks / JDBC 写入异常 | starrocks、stream load、sqlexception | 查目标库状态、导入限流 |

都没命中时输出「未识别」，提示去看 `yarn logs` 里的完整堆栈。

**自动结论（报告开头的 Findings）**：

- JM/TM 内存判定，以及当前配置和建议配置。
- 是否存在 HIGH / LOW 反压的算子。
- checkpoint 累计失败次数，以及最近一次失败的原因。
- checkpoint 耗时 p95 是否超过了配置的间隔。超过意味着 checkpoint 会一个接一个地做，很容易超时。
- slot 是否已全部占满。
- Old GC 累计耗时。

## 七、部署与日常运维

结论：脚本都放在提交节点的 `/home/ubuntu/bigdata-platform/` 下，监控脚本由定时任务每 10 分钟拉起一次。新作业接入只需要「复制启动脚本模板 + 在监控里加两行配置」。

**目录布局**

```
/home/ubuntu/bigdata-platform/
├── common/find_latest_checkpoint.sh           ← 公共脚本，所有作业共用
└── dolphinscheduler/
    ├── common/      rt_ods_mysql_cdc_initial_inc_si.sh、rt_ods_dwd_common_device_201_si.sh …
    ├── vpp-dashboard/  rt_ods_dwd_vpp_*.sh、rt_dwd_dwm_vpp_*.sh …
    └── tou-new/     rt_dwd_device_hour_electric_si.sh …
```

**定时调度（示例）**

仓库里没有保存调度配置。下面是 crontab 写法示例，实际用的是 crontab 还是 DolphinScheduler 定时任务，以线上为准：

```bash
*/10 * * * * /usr/bin/python3 /home/ubuntu/bigdata-platform/flink_monitor.py >> /var/log/flink_monitor.log 2>&1
```

注意：定时任务里没有登录环境。脚本已在内部指定 `HADOOP_CONF_DIR`，`yarn` 也用了绝对路径。启动脚本通过 `sudo -u hadoop` 提交，执行监控的用户需要免密 sudo 权限。节点要有 S3 读权限（IAM Role 或 AK），否则 find\_latest\_checkpoint 会以退出码 3 退出。

**新作业接入监控，分 4 步**

1. 复制一份启动脚本模板，改三处：`CHECKPOINT_ROOT`（不能与别的作业重复）、`-Dyarn.application.name`、主类 / jar / 配置文件和资源参数。代码里的 checkpoint 存储目录要和 `CHECKPOINT_ROOT` 一致。
2. 第一次上线用 `sh xxx.sh auto` 或 `fresh`，等第一个 checkpoint 成功（S3 上出现 `chk-N/_metadata`）。
3. 手工演练一次：`yarn application -kill <id>`，再执行 `sh xxx.sh restore`，确认日志里的 `Start Type: RESTORE`，并且数据没有断档。
4. 在 `flink_monitor.py` 的 `JOB_START_COMMANDS` 加上「作业名 → `sh .../xxx.sh restore`」，在 `MONITOR_JOBS` 加上作业名。作业名必须和 `yarn.application.name` 完全一致。

**常见运维场景**

| 场景 | 做法 |
| --- | --- |
| 发版升级（代码有改动） | 停作业 → 替换 jar → `sh xxx.sh restore`。算子 uid 不变就能恢复状态；删掉的算子由 `--allowNonRestoredState` 跳过 |
| 状态不兼容，需要重新初始化 | `sh xxx.sh fresh`。先确认下游表能接受重算或重放 |
| 计划停机维护 | 先把作业名从 `MONITOR_JOBS` 注释掉，否则会被自动拉起 |
| 自动重启后仍失败 | 跑诊断脚本看重启原因归类，或者用 `yarn logs -applicationId <id>` 看堆栈 |
| 最新 checkpoint 损坏导致恢复失败 | 因为 num-retained=3，可以人工在启动命令里用 `-s` 指定前一个 chk |
| 资源调优 | 在业务高峰时跑诊断脚本（加大 `--memory-samples`），按建议修改启动脚本里的 memory.process.size |

## 八、面试怎么讲

**一分钟版本（面试官问“你们作业怎么保障稳定性 / 怎么做监控”时）**

> 我们线上有 20 多个 Flink 作业，都跑在 YARN Application 模式下。Flink 自己的重启策略只能处理 Task 级故障，重试耗尽或者 JM 挂掉后 Application 就结束了，以前只能人工去 S3 找 checkpoint 再重启。我做了三件事：第一，把所有作业的启动脚本统一成模板，支持 restore / auto / fresh 三种模式。第二，写了一个公共脚本，用一次 S3 list 找到最新 job id 下编号最大、并且有 `_metadata` 的 checkpoint，最新的不完整就自动回退到上一个。S3 查询失败和没有 checkpoint 用不同的退出码区分，绝不会因为网络问题而全新启动。第三，用 Python 写了巡检脚本，每 10 分钟查一次 YARN，发现关键作业不在 RUNNING 就发钉钉，然后用 restore 模式自动拉起，90 秒后验证，再发一条结果通知。配套还有一个诊断脚本，通过 Flink REST API 采集内存、GC、反压、checkpoint 和异常历史，生成 Markdown 报告，给出内存扩缩容建议和重启原因归类。效果是故障恢复时间从取决于人什么时候发现，缩短到 10 分钟内自动恢复，而且数据不丢。

**常见追问**

**Q1：为什么不直接用 Flink 的重启策略？**

两者分工不同。fixedDelayRestart(6, 30s) 在 Application 还活着时生效，处理 TM 挂掉、算子抛异常这类问题。重试耗尽、JM 挂掉、被人误 kill 之后 Application 就结束了，只能靠外部重新提交。我的脚本就是这一层。另外也可以开 YARN 的 JM 重试（`yarn.application-attempts`）加 ZooKeeper HA，但重试也有上限，外部兜底仍然需要。

**Q2：怎么保证自动重启不丢数据、不重复？**

不丢：只用 restore 模式，从最新的完整 checkpoint 恢复，CDC 的 binlog 位点和 Kafka offset 都在 checkpoint 里；找不到 checkpoint 就报错，不会全新启动。不重复：从 checkpoint 恢复会重放上次 checkpoint 之后的数据，这部分靠 sink 端幂等。StarRocks 用主键模型按主键覆盖，Stream Load 的 label 也做了幂等。

**Q3：怎么判断 checkpoint 是完整的？**

看 `chk-N/_metadata` 是否存在。Flink 的 checkpoint 是两阶段的：各算子先上传状态，JobManager 收到所有确认后才写 `_metadata`。只有目录、没有 `_metadata` 的是正在写或写失败的。编号按数值排序，避免 chk-9 排在 chk-10 前面。

**Q4：为什么要区分那么多退出码？**

最危险的是把「S3 访问失败」误判为「没有 checkpoint」。auto 模式下这会触发全新启动：CDC 重新跑全量快照，状态全部丢失。所以权限问题返回 3，其他 S3 错误返回 4，确实没有 checkpoint 返回 2。启动脚本原样传递退出码，排查时一眼就能看出原因。

**Q5：为什么按 LastModified 判断 job id 新旧？**

job id 是随机的十六进制串，没有顺序含义。取每个 job id 目录下最新对象的修改时间，最近还在写的就是最新的一次运行。

**Q6：监控脚本自己挂了怎么办？会不会重复提交？**

脚本不常驻，每次由定时任务拉起、跑完就退出，没有「进程挂掉」的问题。重复提交方面：YARN 列表取不到时只告警不重启，避免 RM 故障时误拉。当前的不足是：作业处于 ACCEPTED（排队等资源）时也会被当成异常去重启，也没有连续失败的熔断。这是我下一步要改的（见第九节）。

**Q7：为什么只监控了 2 个作业？**

灰度接入。这两个是链路最上游（MySQL CDC 和 201 设备数据），它们停了下游全部断流，收益最大。启动命令已经为约 20 个作业配好，每个作业做过一次 kill + restore 演练后就加入巡检。

**Q8：诊断脚本的内存建议是怎么算的？为什么缩容最多 25%？**

多次采样取峰值，目标是让峰值落在约 65%，建议值 = 峰值 / 0.65，向上取整到 256MB。峰值使用率 ≥ 80% 就扩容，至少加 10%；低于 45% 才建议缩容。一次诊断可能恰好赶上低峰，如果一步缩到位，高峰时可能 OOM，所以每次最多缩 25%，并标注采样可信度。

**Q9：线上遇到过什么问题？（结合重启原因规则来答）**

可以按规则表举例：容器内存超限被 YARN 杀掉（-104）。RocksDB 用的是 native 内存，不在 JVM 堆里，所以要加 process.size 或 managed 内存，而不是加 heap。另一个是 checkpoint 超时触发重启：我们 tolerable failures 设为 0，反压一严重就会重启，要先解决反压。（具体案例请按自己的真实经历替换。）

## 九、已知不足与改进方向

结论：这套脚本解决了「挂了能自动带状态拉起来」，但只看「活没活」，不看「跑得好不好」，重启也缺少保护。面试时主动说出这些不足和改进思路，比只讲优点更加分。

| 不足 | 影响 | 改进思路 |
| --- | --- | --- |
| ACCEPTED 也判为异常 | 队列资源紧张、作业还在排队时，下一轮巡检可能重复提交，出现两个同名作业 | ACCEPTED / SUBMITTED 视为启动中；重启前按名字检查是否已有存活实例 |
| 没有熔断 | 代码或数据问题导致一启就挂时，每 10 分钟重启一次、发两条告警，刷屏 | 用本地文件记录每个作业的重启次数和时间，1 小时内超过 3 次就停止自动重启，只发一条「需人工介入」 |
| 没有并发保护 | 重启 + 等待耗时过长时，下一轮定时任务可能和上一轮重叠 | 脚本入口加文件锁（`flock`） |
| 只看 YARN 状态 | Application 是 RUNNING，但 Flink Job 一直在 RESTARTING、checkpoint 连续失败、Kafka lag 持续上涨，都发现不了 | 复用诊断脚本的 REST 采集能力，增加 job 状态、最近一次成功 checkpoint 的时间、numRestarts 增量、消费 lag 的阈值告警 |
| 不分析失败原因就重启 | 数据导致的异常重启也没用，反而延误时间 | 重启前通过 JobHistory 或 yarn logs 取上次的异常，用诊断脚本的 13 条规则归类，结果写进告警 |
| 配置写死在脚本里 | Webhook token 明文写在代码里；加一个作业要改两处 | token 改为环境变量或配置中心；作业配置收拢为一个 YAML（名字、启动命令、是否巡检、负责人） |
| `-s` 与路径作为一个参数传入 | `RESTORE_ARGS=("-s s3://...")` 是单个元素，依赖 CLI 对「-s + 空格 + 路径」的容错解析 | 改为 `RESTORE_ARGS=(-s "${path}")` 两个元素，或者让公共脚本只输出路径 |
| 大目录 list 成本 | 增量 checkpoint 的 shared 文件很多时，list-objects-v2 要分页拉取很多对象 | 先用 `--delimiter /` 只列 job id 一级，再只列候选 job id 下的 `chk-*` |
| 单点 | 监控和提交都在一台节点上，这台机器挂了监控就失效 | 迁到 DolphinScheduler 等调度平台，利用它的 HA；或增加「监控心跳」，长时间没有巡检记录就告警 |

长期方向：接入 Prometheus（Flink PrometheusReporter）+ Grafana + Alertmanager，把「活没活」升级为指标告警。或者迁移到 Flink Kubernetes Operator，它内置了 savepoint 管理和自动恢复。当前脚本方案的优势是零依赖、上线快，适合 YARN 现状。
