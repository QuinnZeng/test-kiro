# VPP Dashboard 项目面试题与参考答案

Nov 30, 2026 · @Quinn Zeng

## 一、项目概述与开场介绍

面试官第一个问题几乎一定是「介绍一下这个项目」。回答控制在 1.5～2 分钟，按「背景 → 目标 → 架构 → 我的职责 → 成果」五步说完，留下钩子让面试官追问难点。本文内容基于 bigdata-realtime-warehouse-service（实时数仓）与 VPP-Portal-Manager（Dashboard 后端）两个仓库整理；个人职责与数字请按你的真实情况替换。

**Q1：请介绍一下 VPP Dashboard 项目。**

参考回答（口语化）：

> 公司做户用储能（网关 + aPower 电池），这些设备会被聚合进各地电网公司的 VPP（虚拟电厂）项目，比如 Virtual Peaker、WattSmart、Evergen、EHB 这几类合作方。电网高峰时下发放电事件，设备响应后按表现结算补贴。
>
> 业务方需要一个统一的 Dashboard，实时看到：多少设备注册了、处于哪个审核状态；每个事件有多少设备参与、放了多少电、有没有异常和表现不达标的设备；以及风暴预警（Storm）期间的设备行为。
>
> 我负责的是实时数仓这一侧，加上 Dashboard 后端的部分查询接口。数据链路是：业务库 MySQL 通过 Flink CDC 进 ODS，设备 MQTT 上报的 201/238 遥测数据走 Kafka；Flink 按 ODS → DWD → DWM → DWS 分层加工，结果双写 StarRocks 和 Kafka；后端 Spring Boot 服务直接查 StarRocks，给前端提供总览、设备、事件、项目四大模块约 80 个接口。
>
> 项目里我重点解决过几类问题：注册状态统计偏差（CDC 更新/删除下的 Top1 取数和分组迁移）、201 电量出现负值、维表转 JSON 导致的 OOM，以及 raw log 作业的 Kafka 消费堆积。

**可准备的关键事实（被追问时用）**

| 项 | 内容 |
| --- | --- |
| 业务对象 | 网关 gateway\_id、电池 battery\_sn、用户 user\_id、项目 program、事件 event、合作方 partner、电力公司 utility |
| 数据源 | MySQL 业务库（项目、设备注册、事件表，CDC 同步）；Kafka 设备遥测（201 运行数据、238 等）；SQS API 日志 |
| 计算引擎 | Flink DataStream 为主，少量 Flink SQL（SqlFileJob） |
| 存储 / 查询 | StarRocks（主键模型 + 物化视图），Kafka 作为层间消息总线 |
| 服务端 | Spring Boot + MyBatis-Plus，MySQL 与 StarRocks 双数据源，XXL-Job 调度，EasyExcel 导出 |
| 规模参考 | 注册设备表约 5000 行级别、status=2（已接受）约 4300+ 台；实时遥测数据量远大于此，按你掌握的数字补充 |

**答题技巧**：说到「我重点解决过」时停下来，让面试官挑一个追问，后面第六节的 STAR 案例就是为此准备的。

## 二、整体架构

架构题考的是你能否说清「数据从哪来、经过哪些层、每层为什么存在、最后怎么被查询」，以及每个选型背后的取舍。下文末尾有一张链路图，面试时可以在白板上照着画。

**Q2：画一下数据链路，每一层做什么？**

| 层 | 代表作业 / 表 | 职责 |
| --- | --- | --- |
| ODS | OdsMysqlCdcJob、OdsVppKafkaRawJob；ods\_hes\_rds\_program\_device\_unify\_si、ods\_hes\_kafka\_device\_data\_201\_si | 原样接入：MySQL binlog 经 Flink CDC、设备报文经 Kafka；同时写 StarRocks（可查、可对账）和 Kafka（供下游消费） |
| DWD | DwdVppProgramDeviceJob、DwdVppProgramEventDetailJob、DwdVppStormInEventDetailJob、DwdCommonDevice201Job | 清洗 + 维度退化成宽表：每台网关取最新注册记录（Top1）、事件明细关联项目/合作方、201 电量修复 |
| DWM | DwmVppEventEveryAnalysisJob | 事件 × 设备粒度的中间结果：关联风暴事件、用 201 算事件窗口内的充放电量和平均功率 |
| DWS | DwsVppEnrollAnalysisJob、DwsVppEventAnalysisJob | 按业务维度汇总：注册分析（15 个维度分组的 distinct 设备/电池/用户数）、事件分析 |
| ADS / 服务 | ads\_vpp\_enroll\_and\_event\_analysis 等；VPP-Portal-Manager | 面向报表的结果；Spring Boot 直查 StarRocks 提供 Dashboard 接口 |

**Q3：为什么层与层之间既写 StarRocks 又写 Kafka（双写）？**

- Kafka 是层间的流式总线：下游 Flink 作业消费增量，延迟低，各层作业独立重启、独立扩容。
- StarRocks 是每层的可查快照：用于对账（定时校正就是拿 ODS 和 DWD 做 SQL 比对）、冷启动播种、维表查询和报表。
- 代价是两份数据可能不一致，所以补了定时比对校正（见第四节）。

**Q4：为什么用 Flink DataStream，而不是 Flink SQL 或直接用 StarRocks 物化视图？**

- 最早版本是 StarRocks 异步物化视图（表名里的 `_view_hi`，小时级刷新）。问题是刷新延迟大、多表 JOIN 全量重算成本高。
- 后来把物化视图的 SQL 翻译成 Flink 实时作业（`_si` 表），并逐字段对齐口径。比如午夜时间归一化 `MidnightNormalizer` 就是从原 SQL 的 CASE WHEN 搬过来的。
- 选 DataStream 是因为逻辑里有大量「状态机」：Top1 重算、设备在分组间迁移、广播维表的原子替换、冷启动播种。用 SQL 写要么写不出来，要么产生大量 retract，状态不可控。简单的汇总仍用 SqlFileJob（Flink SQL）。

**Q5：维表关联有哪几种方式？你们各自用在什么场景？**

| 方式 | 项目中的实现 | 适用场景 |
| --- | --- | --- |
| 广播状态 | DimBroadcastSource / ShardedDimBroadcastSource 定时（如 2 分钟）全量查维表广播；DynamicDimBroadcastFunction 用 CDC 增量广播 | 维表小（万到十万级行）、可接受分钟级延迟 |
| 异步查询 | DimAsyncFunction + LruCache | 维表大、只需热点数据 |
| 同步 JDBC 查询 | JdbcUtil 查 StarRocks | 低 QPS，如事件到达时查一次设备维度 |
| 双流 connect | 主流 connect 风暴流 / 201 流 | 「维表」本身是实时流 |

答法要点：先说选型依据（维表大小、更新频率、时效要求），再举例。

**Q6：Dashboard 后端是怎么设计的？**

- Spring Boot + MyBatis-Plus，配两个数据源（MysqlDataSourceConfig、StarRocksDataSourceConfig），按 mapper 包（`mapper/mysql`、`mapper/dashboard`）分开。
- 报表类查询全部走 StarRocks，业务库只承担事务写入，避免分析查询拖垮 OLTP。
- 接口按模块划分：`/api-dashboard/overview`（总览）、`/device`（注册、参与率、设备详情）、`/event`（事件、异常、表现不达标）、`/program`、`/common`（下拉选项、级联）。列表类接口均配套 `/export`，用 EasyExcel 流式导出。
- 统一用 POST + DashboardQueryDTO 传筛选条件（时间范围、合作方、项目、电力公司、地区），因为筛选项多且有数组。
- 项目合作方的数据结构各不相同（Virtual Peaker / WattSmart / Evergen / EHB），后端用策略模式（TableXxxProcessorComponent）把各家数据同步进统一的 `*_unify` 表，数仓只面对统一模型。

## 三、实时数仓与 Flink

这部分是大数据岗位的必问区。答法：先讲通用原理一句话，再落到项目里的具体做法，体现「不是背八股，是真用过」。

**Q7：你们的 checkpoint 和状态后端怎么配的？为什么？**

项目里所有作业继承 BaseFlinkApp，统一配置：

- 状态后端 RocksDB + 增量 checkpoint：Top1、distinct 集合等状态按网关长期保留（TTL 90 天），堆内存放不下。
- checkpoint 默认间隔 3 分钟、超时 180 秒，两次间隔至少 30 秒（setMinPauseBetweenCheckpoints）；容忍失败次数默认 0（一次失败就 failover），个别大作业配到 10 次，避免偶发超时把作业打挂。
- RETAIN\_ON\_CANCELLATION：取消作业保留 checkpoint，配合脚本 `find_latest_checkpoint.sh` 从最近一次 checkpoint 恢复。
- 语义按作业配置：VPP 作业用默认的 EXACTLY\_ONCE；201、设备日志、FleetView、ChatBI 这类大流量作业配 AT\_LEAST\_ONCE（prod 配置中 74 处对 22 处），因为下游 StarRocks 主键表 upsert 天然幂等，重复写入不影响结果，还能省掉 Barrier 对齐的等待。
- 每个算子设 `uid()`：曾经没加，改一下拓扑 checkpoint 就全部失效，后来统一补上。这是很好的踩坑点。

**Q8：端到端一致性怎么保证？**

标准答案是「可重放的 Source + checkpoint + 幂等或事务型 Sink」。项目里选的是幂等：

1. Source：Kafka offset 随 checkpoint 提交，CDC 的 binlog 位点存在状态里，故障后可重放。
2. Sink：StarRocks 主键模型，写入带 `__op` 列（0=upsert，1=delete），同一主键重复写入结果不变。
3. 聚合结果存的是「重算后的全量值」而不是增量：distinct 集合在状态里，每次下发集合大小，所以重放不会重复累加。
4. 兼底：定时比对校正（Resync Source）兼底上游丢消息。

**Q9：Kafka 上下游的消息顺序怎么保证？**

- Kafka 只保证分区内有序。项目里曾经的 Sink 没设 key，同一网关的前后两条消息落到不同分区，下游消费顺序不可控。
- 修法：封装 `getIamKafkaSinkKeyedBy(...)`，用 gateway\_id 作消息 key；下游再按 gateway\_id keyBy，分区内有序就等于单设备有序。
- 顺序有了保障后，就删掉了原来「时间只增不减」的版本过滤器。那个过滤器会把合法的修正消息（时间变小）当乱序丢掉，是统计偏差的根因之一。

**Q10：广播状态用过哪些？有什么坑？**

- 场景：风暴事件（key = gateway\_id|program\_unify\_id|partner\_event\_id）和 201 增量聚合（key = gateway\_id|yyyy-MM-dd）广播给主流。
- 坑 1：广播流如果本身是多并行度，每个上游子任务都会广播一份，`processBroadcastElement` 重复触发。处理：广播前先把并行度收敛为 1。
- 坑 2：广播状态没有 TTL，必须自己按时间清理，否则无限增长。
- 坑 3：维表整表序列化成一条巨型 JSON 广播会 OOM，见第六节案例 3。
- 坑 4：广播流和主流到达顺序不确定。维表类用冷启动加载（DimColdStartLoader）保证启动时缓存非空，重试后仍空则拒绝启动，避免产出大量 NULL。

**Q11：State 太大怎么办？你们做过什么优化？**

- 只存必要字段：Top1 算子的 MapState 只存 `id → enroll_commit_time` 排序键，而不是整行（整行会使状态膨胀几十倍）；Top1 换人时再回查 StarRocks 取整行。
- 分组迁移算子的 lastDataState 只留组成 groupKey 的维度字段（buildMinimalData）。
- 配 TTL：Keyed State 设 StateTtlConfig（事件类 1 天，注册类 90 天）。
- RocksDB + 增量 checkpoint。

**Q12：乱序和迟到数据怎么处理？**

这个项目没有用窗口 + Watermark，而是用「状态重算」来抵抗乱序，这一点要主动说清楚原因：

- 注册链路：MapState 保存该网关全部行，每来一条消息就重算 Top1。结果只取决于「当前集合」，与到达顺序无关，天然幂等。
- 事件电量：201 是累计值，按天维护 max/min，电量 = Σ(max − min)。max/min 对顺序不敏感，迟到数据到了结果自动修正。
- 事件时间窗口前后各放宽 1 分钟（EventTimeWindowMatcher），容忍设备时钟偏差。
- 201 修复中，先处理了大点位、后到小点位的情况，会回头修复比当前点位大的数据。

**Q13：作业重启后状态为空（fresh 启动），数据会不会错？**

会，这是项目里专门处理过的问题。比如聚合算子 fresh 重启后，某分组来第一条消息，device\_num 就被覆写成 1。两层解法：

1. 播种（seed）：`open()` 里从 StarRocks 结果表读快照，分组首次被触达时补齐集合，用完从快照里移除，防止二次播种把已删除的行复活。
2. 引导（bootstrap）：播种只决定「被触达时写什么」，决定不了「会不会被触达」。所以加了一个并行度 1 的有界 Source，启动时把 DWD 表分页（每页 1000 行）灌一遍。消息带 `bootstrap=true` 标记，若该设备已有实时状态就丢弃，只补空缺不覆盖。这个规则同时让「从 checkpoint 恢复」的场景免疫。

## 四、核心指标与业务口径

面试官会用指标口径判断你是否真的懂业务。每个指标都要能说出「分子、分母、来源表、边界情况」。

**Q14：设备注册状态有哪些？注册分析表的口径是什么？**

| program\_attending\_status | 含义 | 归入哪天（date 字段取值） |
| --- | --- | --- |
| 1 | 审核中 | enroll\_commit\_time |
| 2 | 已接受 | enroll\_approved\_time |
| 3 | 已拒绝 | rejected\_time |
| 4 | 重新提交 | re\_submit\_time |
| 5 | 注销 | un\_enroll\_completed\_time |

- DWD 层 `dwd_vpp_program_device_detail_si`：主键 gateway\_id，每台网关取 enroll\_commit\_time 最大的一行，并列时按 id DESC 决胜（保证结果确定、可重放）。
- DWS 层 `dws_vpp_enroll_analysis_si`：按 15 个维度（合作方、项目、州、电力公司、状态、邮编、硬件版本、日期等）分组，主键 id = MD5(groupKey)；指标 device\_num / apower\_num / user\_num 分别是组内 distinct gateway\_id / battery\_sn（JSON 数组展开）/ user\_id。
- 必须满足的不变量：一台网关任意时刻只属于一个分组，各状态 SUM(device\_num) = DWD 表总行数。这是验收的对账公式，面试时说出来很加分。

**Q15：VPP 参与率怎么算？**

> 参与率 = 已注册 VPP 设备数（符合项目区域条件且 status=2）÷ 活跃设备数，均按 gateway\_id 去重，分母为 0 时用 NULLIF 避免除零。

- 「是否在项目覆盖范围内」有两类匹配规则：按邮编（condition\_type=1）和按州（condition\_type=2）。作业里分两个分支输出，表主键是 (gateway\_id, program\_unify\_id, condition\_type, program\_attending\_status)。
- 一条源记录会展开成多行（一台设备 × 多个可参与项目），所以源表 delete 不能直接映射成结果表 delete，需要重算。
- 维表（项目、网关、设备关联）变更通过 MySQL CDC 转成「触发消息」重算受影响的设备；启动时用全量初始化 Source 扫一遍活跃设备，保证表完整。
- 踩过的坑：美国和澳洲邮编可能相同，只用邮编匹配会串台，必须加上 country\_id；province 取值也修正过一次。这是很好的「细节型」案例。

**Q16：事件充放电量和平均功率怎么算？**

201 报文里的 kwh\_fhp\_di（放电）/ kwh\_fhp\_chg（充电）是当天累计值。事件可能跨天，所以：

```latex
\text{total\_kwh\_fhp\_di} = \sum_{d \in \text{事件日期}} \left( \max_d - \min_d \right), \quad \text{avg\_power} = \frac{\text{total\_kwh\_fhp\_di}}{\text{duration(s)}} \times 3600
```

- 只统计落在事件窗口 \[开始 − 1 分钟, 结束 + 1 分钟\] 内的 201 数据。
- 午夜归一化：00:00:00～00:01:00 的数据归到前一天 23:59:59，00:01:00～00:07:00 归到当天 00:00:01，电量都置零。原因是设备在零点重置累计值，边界报文归属不清。
- duration 为空或 ≤ 0 时平均功率记 0。
- 特点：结果随 201 数据持续到达逐步逼近准确（最终一致），写入用 StarRocks Partial Update 只更新电量列。

**Q17：异常事件和「表现不达标」怎么定义？**

| 指标 | 判定条件（dwm\_vpp\_event\_every\_analysis\_si） |
| --- | --- |
| 异常事件 | 风暴期间的事件（is\_storm\_event=1），或非正常结束（event\_end\_by 非空且≠ 0：1=VPP 取消、2=用户手动取消等） |
| 表现不达标 | 已结束（event\_status=2）、非风暴，且 实际电量 与 理想电量 的偏差占理想电量的比例 > 5%；放电事件比放电量，充电事件比充电量 |

要点：ideal\_\*\_kwh 单位是 Wh，对比前要 /1000；风暴事件从不达标里排除，因为风暴时设备会优先保电、不响应放电，算不达标不公平。

**Q18：风暴事件（Storm）是什么？怎么关联到 VPP 事件？**

- 气象预警推送到设备后，设备进入「风暴保电」模式，可能与 VPP 放电事件时间重叠。
- DWD 层把风暴预警、天气推送记录关联成 `dwd_vpp_storm_in_event_detail_si`；DWM 层以广播流形式下发，主流事件到达时按 gateway\_id + program\_unify\_id + partner\_event\_id 匹配，打上 is\_storm\_event 标记。

**Q19：一台设备参加多个项目时，状态取哪个？**

这是实际碰到的问题。对比两张 DWD 表发现 23 台设备状态不一致，大部分是同一网关参与两个项目、enroll\_commit\_time 完全相同，两张表取了不同项目的状态。解法是统一排序规则（时间 DESC，id DESC 决胜），让任何一张表、任何一次重放都选同一行。答题时强调：「口径必须是确定性的」。

## 五、StarRocks、写入与查询性能

这部分考 OLAP 选型和写入链路的工程细节。项目自研了一套 Stream Load 写入器，是很好的亮点。

**Q20：为什么选 StarRocks？表模型怎么选？**

- 选型理由：支持实时 upsert/delete（主键模型）、多表 JOIN 性能好、MySQL 协议兼容（后端直接用 JDBC/MyBatis）、自带异步物化视图。对比 ClickHouse，更新和 JOIN 更友好；对比 Hive，是实时的。
- 本项目各层结果表全是 PRIMARY KEY 模型，按主键 HASH 分桶，开启 `enable_persistent_index`（主键索引落盘，省内存），副本数 2。
- 主键模型的价值：写入幂等；通过 `__op` 列实现删除；支持 Partial Update（只更新部分列，如事件电量列）。
- 明细流水类（如日志）则适合 Duplicate 模型 + 按日期分区，可以顺带说一下区别。

**Q21：你们为什么自己写 Stream Load，而不是用官方 flink-connector-starrocks？怎么实现的？**

场景是一个作业要动态写多张表（如 CDC 一个作业同步很多张业务表），还要在 ProcessFunction 里做 Partial Update。写入器分层设计：

| 组件 | 作用 |
| --- | --- |
| TableWriterManager / TableWriter | 按表各自缓冲，行数或字节数达到阈值（batchSize / maxBatchBytes）就触发 flush；单行超限直接报错 |
| AsyncStreamLoader | 异步提交，不阻塞算子主线程 |
| BeNodeProvider | 定时刷新 BE 节点列表，轮询直连 BE，绕开 FE 的 307 转发；刷新失败保留旧列表 |
| StarRocksStreamLoader + RetryPolicy | 生成 label 后重试；重试时复用同一个 label，返回 "Label Already Exists" 视为成功，保证重试不重复写入 |
| StarRocksStreamLoadBuffer | ProcessFunction 内的微批缓冲，按行数或时间间隔 flush，成功后再发 Kafka 通知 |

面试时可以重点讲 label 幂等和「先写成功再通知下游」这两点。

**Q22：Stream Load 频繁小批写入有什么问题？怎么调？**

- 问题：每次导入生成一个版本，版本过多会触发 `too many versions`，Compaction 压力大，查询变慢。
- 做法：按行数 + 字节数 + 时间间隔三重阈值攒批；raw log 作业把 sink 批量调到 10000 行，并把 checkpoint 间隔从 3 分钟调到 10 分钟（见第六节案例 4）。
- 取舍：批越大延迟越高，报表类需求可接受秒级到分钟级。

**Q23：Dashboard 查询慢怎么优化？**

按「模型 → SQL → 接口」三层来答：

1. 模型层：把多表 JOIN 前移到 Flink，打成宽表（如 dwm\_vpp\_event\_every\_analysis\_si、dwd\_vpp\_program\_participation\_rate\_si），接口几乎都是单表聚合；高频汇总用 DWS 预聚合表。
2. SQL 层：筛选条件用上分桶键/分区字段做裁剪；用 `COUNT(DISTINCT CASE WHEN ...)` 一次扫描出多个指标；`NOT IN` 子查询改 `LEFT JOIN ... IS NULL` 或 `NOT EXISTS`；分页列表配套 count 查询。
3. 接口层：一个页面拆成多个小接口并行加载（stats、distribution、trend、list 各自独立）；导出走单独接口，避免大分页。
4. 可以补充的改进方向：目前后端没有结果缓存，下拉选项、全局统计这类变化慢的接口可以加 Caffeine/Redis 短 TTL 缓存。主动说出「现状 + 不足 + 方案」很加分。

**Q24：StarRocks 物化视图和 Flink 实时计算怎么取舍？**

| 维度 | 异步物化视图（\_view\_hi） | Flink 实时（\_si） |
| --- | --- | --- |
| 时效 | 取决于刷新周期（小时级） | 秒到分钟级 |
| 开发成本 | 写 SQL 即可 | 高，要处理状态、乱序、冷启动 |
| 资源 | 刷新时全量重算，占 BE 资源 | 增量计算，占 Flink 集群资源 |
| 适用 | 口径验证、低频报表 | 实时大屏、下游还要继续流式加工 |

项目实际做法：先用物化视图快速上线、定口径，再把它的 SQL 翻译成 Flink 作业，并拿物化视图的结果做对账基准。

## 六、难点与线上问题（STAR 案例）

「项目里最难的问题是什么」「遇到过什么线上问题」是必问题。准备 4 个案例，每个按 情境（S）→ 任务（T）→ 行动（A）→ 结果（R）讲，2～3 分钟。案例 1 最完整，建议作为主打。

### 案例 1：注册状态统计偏差（主打）

- **S**：业务反馈 Dashboard 上各注册状态的设备数和业务库对不上。对比发现两张 DWD 表中 status=2 分别是 4345 和 4339，共 23 台设备状态不一致。
- **T**：找到根因，让 DWD 和 DWS 两层数据在任何 CDC 操作（增删改、乱序、丢消息、重启）下都能自愈。
- **A**：先按现象分类诊断——各状态此消彼长、总和大致正确，是设备卡在旧分组；总和偏大，是删除没生效；普遍偏小，是重启后状态丢失。对应定位到四个根因并修复：
  1. 原来用 `ValueState<max(enroll_commit_time)>` 做单调过滤，max 是不可撤销聚合，最大行被删后次优行无法顶上、时间被改小后设备永久卡死。改成 MapState 保存该网关所有行的排序键，每条消息重算 Top1，幂等。
  2. DWS 也有一套「时间只增」过滤，把 DWD 合法下发的更早时间的修正消息吃掉了。把 Kafka Sink 改为按 gateway\_id 作 key，分区内有序后删除这套过滤。
  3. 删除消息只带 gateway\_id，下游算出全空 groupKey 被丢弃，device\_num 只增不减。分组追踪算子改为用 lastDataState 还原旧维度再下发 delete。
  4. distinct 集合只在 Flink state 里，fresh 重启后丢失。加冷启动播种 + 带 bootstrap 标记的引导 Source。
  - 兼底：新增定时校正 Source，每 5 分钟以 ODS 为准用 SQL 比对 DWD，对不一致的网关发 `op=resync` 消息。校正消息与 CDC 消息走同一个 keyBy，连同算子状态一起修正。如果只在 StarRocks 里 UPDATE，下一条 CDC 消息重算时又会把错误值写回去。
- **R**：各状态设备数与源表一致，满足「SUM(device\_num) = DWD 总行数」的对账公式。加了 resyncApplied / top1Changed / gatewayDeleted 三个指标：resyncApplied 长期不归零说明上游在丢消息，一次性修完归零说明是状态漂移已修复。
- **可能的追问**：校正 SQL 为什么用 LEFT JOIN 不用 FULL JOIN？答：只覆盖「ODS 变了、DWD 没跟上」这个方向；ODS 行被全删、DWD 残留的情况概率低，主动取舍。为什么要 `COALESCE(CAST(... AS STRING), '')`？答：两边类型不同（int 对 varchar），且 `NULL <> NULL` 结果是 NULL，会漏掉「有值变 NULL」。

### 案例 2：201 电量出现负值

- **S**：部分设备的 5 分钟电量、当日电量出现负数，影响事件放电量和补贴结算。
- **T**：在实时链路里修复错误点位，且不能引入新的负值。
- **A**：
  1. 原因分析：201 上报的是当日累计值，分时电量 = 当前点位 − 前一个有效点位。负值来自几种情况：零点边界昨天最后一条报文延迟到达（\[00:00:00, 00:02:30\] 内且值大于昨日最后一条的，判为昨天的）、部分固件版本单位是 kW 需要 /1000、设备升级当天累计值异常、乱序导致先算了大点位。
  2. 修复分两类：错误点位按公式修复；累计电量偏差修复。修复受硬件/协议版本限制；当前点位被修改过，才回头修复比它大的点位。
  3. 修复依赖历史数据：先查缓存，没有就补查 CDC，过期数据改查归档表。
  4. 发现「当天已修复过」的场景按偏差修复时仍会出负值，修正了这个分支。另写了一个诊断作业（DwdCommonDevice201DiagnoseJob），可以重放某台设备在某时间段的修复过程，逐点核对。
- **R**：负值问题收敛；以后类似问题用诊断作业定位，不用在生产作业里加临时日志。
- **亮点提炼**：「把一次性排查沉淀成可复用的诊断工具」。

### 案例 3：维表广播导致 TaskManager OOM

- **S**：事件明细和风暴事件两个 DWD 作业反复 OOM 重启，TaskManager 堆 4096m 也能复现。
- **T**：在不加内存的前提下消除 OOM。
- **A**：
  1. 定位：公共的 DimBroadcastSource 把多张维表（10 万+ 行）一次性 `JSON.toJSONString` 成一条巨型字符串。fastjson 的 SerializeWriter 扩容会把 char\[\] 反复翻倍，内存峰值接近 JSON 体积的 3 倍。
  2. 改为 ShardedDimBroadcastSource：逐表游标流式读取，每 2000 行分片序列化发射，把几十 MB 的大字符串拆成几百 KB 的小字符串。
  3. 消息信封带 epoch（刷新轮次）和 done 标记，下游 ShardedDimCacheMerger 收齐一轮后再原子替换缓存，避免读到半张表。
  4. 抽出 DimColdStartLoader：冷启动时全量加载并重试，重试后仍为空就拒绝启动。
- **R**：OOM 消除，组件与业务无关，其他作业传入 DimTableConfig 即可复用。
- **可能的追问**：怎么定位到是序列化问题？可答：看 OOM 时的堆栈和 heap dump，大对象是 char\[\]，引用链指向 SerializeWriter（按你实际的排查过程讲）。

### 案例 4：raw log 作业 Kafka 消费堆积

- **S**：设备原始日志入湖作业（OdsRawLogLakeInJob）Kafka lag 持续上涨。
- **A**：分两轮调优。第一轮：读/写并行度 4/3 调到 6/5；checkpoint 间隔 3 分钟调到 10 分钟，减少对齐和刷盘开销；在算子 open() 里关掉 StarRocks 写入的逐批日志。第二轮：并行度再调到 8/7；StarRocks sink 批量调到 10000 行。
- **R**：lag 回落。可补充的方法论：先看 Flink Web UI 的反压和 busy 指标，定位瓶颈算子，再决定加并行度还是改写入批量；并行度不要超过 Kafka 分区数。具体 lag 数字请按实际情况补充。

## 七、运维监控、数据质量与历史回刷

面试官想知道：作业挂了你能不能第一时间知道？数据错了能不能发现？口径变了历史数据怎么办？

**Q25：Flink 作业怎么监控和告警？**

- 作业存活：`flink_monitor.py` 定时检查 YARN 上的作业状态，配置了「作业名 → 启动命令」映射，发现异常可自动从最近 checkpoint 拉起（`find_latest_checkpoint.sh`）。
- 故障诊断：`flink_yarn_diagnose_v7.py` / `flink_job_diagnose.sh` 汇总作业异常、checkpoint 失败、反压等信息。
- 业务指标：CloudWatchMetricsReporter 把自定义指标推到 AWS CloudWatch（内存缓冲 + 批量发送；client 用 transient 修饰，反序列化后懒加载，适配 Flink 算子序列化）。例如 201 状态过期数、校正次数、Top1 换人次数。
- 告警维度：作业重启次数、checkpoint 连续失败、Kafka lag、自定义指标异常（如 resyncApplied 长期非零）。

这几个脚本的完整实现、流程图和追问见第十节。

**Q26：数据质量怎么保证？怎么发现数据不对？**

| 手段 | 项目中的做法 |
| --- | --- |
| 定时对账 | Resync Source 每 5 分钟用 SQL 比对 ODS 与 DWD，发现即修 |
| 不变量校验 | 各状态 SUM(device\_num) = DWD 总行数；电量不应为负 |
| 跨表对比 | 两张设备状态表做差异报告，逐台回查 ODS 定位（见 Q19） |
| 与物化视图对齐 | Flink 结果和原物化视图结果逐字段对比 |
| 启动守卫 | 维表冷启动为空就拒绝启动；不完整消息被守卫丢弃并打日志 |
| 诊断工具 | 201 修复诊断作业重放单台设备 |

**Q27：口径变更或新表上线时，历史数据怎么处理？**

- 实时作业只管增量，历史数据用 `historical-data-scripts/*_hi.py` 脚本回刷：在 StarRocks 里执行与实时作业同口径的 `INSERT INTO ... SELECT`，覆盖 DWD/DWM/DWS 各层共 13 张表。
- 主键模型保证回刷与实时写入并存时不会重复，后写覆盖先写。
- 顺序：先上实时作业（从当前位点消费），再回刷历史，避免中间漏数。也可以用 bootstrap Source 在作业启动时自己补齐。
- 风险点：SQL 口径和 Java 逻辑是两份代码，容易不一致。应对是回刷后按不变量对账。

**Q28：作业升级（改代码、改拓扑）怎么不丢状态？**

1. 每个有状态算子设置固定 `uid()`。
2. 用 savepoint 或保留的 checkpoint 停机，新版本从这里恢复；删掉的算子加 `--allowNonRestoredState`。
3. 状态结构变了无法兼容时，fresh 启动，靠冷启动播种 + bootstrap 自动补齐。这也是项目里要做播种的另一个原因。
4. 配置通过 `--param_file=xxx.conf` 加载，test/prod 各一份，启动命令统一放在 `job-startup-commands`。

## 八、开放题、行为题与反问

开放题没有标准答案，考的是反思和判断力。答法：承认不足 + 给出具体方案 + 说清取舍。

**Q29：如果重做这个项目，你会怎么改？**

- 口径先行：一开始就定义清楚排序规则、决胜键、删除语义，而不是上线后再修。本项目最大的返工来自「max 单调过滤」这类不可撤销的设计。
- 对账内建：每个核心表上线时就配套不变量校验和定时比对，而不是等业务反馈。
- 少写重复逻辑：历史回刷 SQL 和实时 Java 是两份口径。可以考虑让实时作业自带有界回刷模式（类似 bootstrap Source），一份代码两种用法。
- 测试：给状态机类算子写属性测试（项目里已有 Direct201EventMapStatePropertyTest 等），随机生成增删改序列，验证「任意顺序结果一致」。
- 后端加缓存和查询超时保护。

**Q30：这个项目里你最有成就感的一件事？**

建议选案例 1。话术核心：「把一个反复出现、每次手工修数的问题，变成了系统自愈的问题。并且留下了指标，以后能一眼分辨是上游丢数还是自己的 bug。」

**Q31：和业务方 / 后端 / 算法同事有分歧时怎么办？**

用数据说话。例如设备状态差异：先出差异报告，逐台列出 ODS 原始记录和两张表的取值，把「一台设备参加两个项目、时间相同时应该取哪个」这个业务问题拿给业务方拍板，而不是数仓自己猜。

**Q32：你如何用 AI 工具提升效率？（可选）**

仓库里有 `.kiro/specs` 的需求、设计、任务文档，可以讲「先写设计文档（含决策理由），再让 AI 辅助生成代码和 StarRocks Bean，最后人工对账验收」的流程。另外 Dashboard 后端还有 AI Chat / ChatBI 模块（AiChatController），如果你参与过可以展开。

**反问面试官（挑 2～3 个）**

- 团队目前实时和离线的比重如何？主要用什么 OLAP 引擎？
- 数据质量和口径管理有没有统一的平台或规范？
- 这个岗位入职后前三个月最重要的交付是什么？

**面试前自查清单**

- [ ] 能在 2 分钟内讲完项目介绍（Q1）
- [ ] 能在白板上画出链路图（见文末）
- [ ] 能说清参与率、不达标、事件电量三个口径的分子分母
- [ ] 案例 1 的四个根因和修法能脱稿讲
- [ ] 把文中「按实际情况补充」的地方替换成自己的真实数字和经历

## 九、Flink 通用面试知识

项目题问完，面试官通常会转向 Flink 原理。本节每道题统一分两部分：先讲「知识点」，再讲「结合项目」，说明这个知识点在 VPP 项目里落在哪个作业、哪段代码、为什么这么选。项目里确实没用到的，标注「本项目未涉及」，只讲知识点，不硬凑。面试时的节奏是：用一两句话把原理讲清楚，然后马上接「我们项目里……」，这比单纯背八股文更有说服力。

项目基本盘（多题会用到）：Flink 1.19+，`flink run-application -t yarn-application` 部署在 YARN，每个作业是独立集群；TaskManager 内存 2～8 GB，每个 TaskManager 2 或 4 个 Slot；所有作业继承 BaseFlinkApp，统一配置 RocksDB、checkpoint 和重启策略。

### 9.1 架构与运行时

**Q33：Flink 的架构由哪些角色组成？**

知识点：

| 角色 | 职责 |
| --- | --- |
| Client | 把用户代码编译成 JobGraph 并提交 |
| JobManager | Dispatcher（接收作业、Web UI）、ResourceManager（管理 Slot，对接 YARN/K8s）、JobMaster（每个作业一个，负责调度和协调 checkpoint） |
| TaskManager | 工作进程，提供 Task Slot 执行子任务，负责数据交换和本地状态 |

> **结合项目**：每个作业以 Application 模式独立运行在 YARN 上，JobManager 内存 1～2 GB，TaskManager 内存 2～8 GB。每个作业的 JobMaster 里的 CheckpointCoordinator 默认每 3 分钟触发一次 checkpoint。好处是作业间互相隔离：201 作业 OOM 不会拖垮 VPP 注册作业。

**Q34：Slot 和并行度是什么关系？**

知识点：

- Slot 是 TaskManager 内资源的固定切分（主要是托管内存），不隔离 CPU。
- 默认开启 Slot 共享，作业需要的 Slot 数 = 最大算子并行度。
- 并行度优先级：算子 setParallelism > env.setParallelism > 提交参数 -p > 配置文件默认值。

> **结合项目**：
>
> - TaskManager 配 2 或 4 个 Slot。读、写并行度分开配置：raw log 作业是 flink.read.parallelism=8、flink.write.parallelism=7。
> - 201 作业里不同算子用不同并行度（sp、sp−1、sp−2），把资源向重的算子倾斜。
> - 维表广播源、定时校正源（Resync）、bootstrap 源这些「全局唯一」的 Source 固定并行度为 1，否则会重复发数据。
> - 201 作业的 209 lookup 算子并行度也是 1，因为待修复设备的流量很小。
> - Kafka Source 并行度不超过 topic 分区数，否则多出的子任务空转。

**Q35：什么是算子链？什么情况下会断链？**

知识点：多个算子合并到同一个 Task 的同一个线程里执行，省掉序列化、网络传输和线程切换。条件是上下游并行度相同、forward 分区、同一个 Slot 共享组、没有显式断链。keyBy、broadcast、并行度变化都会断链。

> **结合项目**：项目里没有显式调用 disableChaining。不过 keyBy(gateway\_id)、broadcast，以及 201 作业里相邻算子并行度不同，本身就会断链。我们给每个算子都设置了 name 和 uid，在 Web UI 上能直接对上代码。排查瓶颈时如果几个算子链在一起看不清，可以临时断链。

**Q36：Flink 的四层执行图是什么？**

知识点：StreamGraph（代码直接生成的拓扑）→ JobGraph（做了算子链优化，在 Client 生成）→ ExecutionGraph（按并行度展开，在 JobManager 生成）→ 物理执行图（部署到 TaskManager）。

> **结合项目**：和执行图直接相关的一个坑是 uid。checkpoint 里的状态按算子 ID 存储，不设 uid 时，ID 由 StreamGraph 的结构自动生成，拓扑一改 ID 就变，旧状态就恢复不了。我们的注册链路作业早期就踩过这个坑，后来给所有算子补上了 uid()。

**Q37：数据在算子间有哪些分区策略？**

知识点：forward（一对一）、keyBy（按 key 哈希到 KeyGroup，KeyGroup 数等于最大并行度）、rebalance（轮询）、rescale（局部轮询）、broadcast（发给全部下游）、shuffle、global、partitionCustom。

> **结合项目**：
>
> - keyBy(gateway\_id)：Top1 取数、分组迁移追踪、201 修复，保证同一台设备的数据由同一个子任务按顺序处理。
> - keyBy(groupKey)：注册分析的 distinct 聚合。
> - broadcast：维表快照、风暴事件、201 增量聚合。
> - 另外还有 Kafka 层面的分区：Sink 用 gateway\_id 作为消息 key，配合下游 keyBy，实现单设备全链路有序。
> - 项目里没有用到 rebalance 和 rescale。

**Q38：部署模式有哪些？**

知识点：Session（共享集群，资源利用率高，但作业之间会互相影响）、Per-Job（新版已废弃）、Application（main 方法在 JobManager 上运行，作业独占集群，生产推荐）。

> **结合项目**：生产用 `flink run-application -t yarn-application`，加上 `--param_file` 区分 test 和 prod 配置，启动命令统一放在 script/job-startup-commands 目录下。

### 9.2 时间语义、Watermark 与窗口

这一组题要主动说明一个事实：项目里所有 Source 都用 `WatermarkStrategy.noWatermarks()`，没有使用事件时间窗口。面试官一定会追问「为什么」，这正好是展示设计取舍的机会。

**Q39：Flink 有哪几种时间语义？你们用的是哪种？**

知识点：事件时间（数据产生的时间，结果确定、可重放，需要 Watermark）、处理时间（算子所在机器的时钟，延迟最低，但重放结果会变）、摄入时间（新版已不单独强调）。

> **结合项目**：我们不用事件时间推进计算，而是把事件时间当作业务字段处理：
>
> - 注册链路按 enroll\_commit\_time 排序取 Top1。
> - 事件分析用设备时间 deviceTime 判断 201 数据是否落在事件窗口内。
>
> 原因是这些指标都是「当前状态」或「累计值」：每来一条数据就用状态重算一次，结果只取决于数据本身，不取决于到达顺序，所以不需要等 Watermark。代价是用不了事件时间窗口和事件时间定时器，项目里的定时器全部是处理时间定时器。

**Q40：Watermark 是什么？怎么生成和传递？**

知识点：

- Watermark(t) 表示「事件时间 ≤ t 的数据应该已经到齐」，是事件时间的进度时钟，用来触发窗口和事件时间定时器。
- 生成：`forBoundedOutOfOrderness(Duration)`，Watermark = 当前最大事件时间 − 乱序容忍度 − 1ms，默认每 200ms 发一次。
- 传递：广播给所有下游；有多个上游时取最小值。
- 坑：某个分区长时间没有数据，Watermark 就不推进，需要用 `withIdleness` 把它标记为 idle。

> **本项目未涉及**（全部是 noWatermarks）。如果被追问，可以补一句：设备上报本来就有延迟、还会补传，设备数又多；如果用事件时间窗口，少数设备的时钟偏差就会把整体 Watermark 拖住或带偏，这是我们不用它的原因之一。

**Q41：迟到和乱序数据怎么处理？**

知识点：常规手段有三层：Watermark 乱序容忍度、窗口 `allowedLateness`（触发后继续保留状态，迟到数据到了再触发一次）、`sideOutputLateData` 把彻底迟到的数据输出到侧流。

> **结合项目**：我们不靠 Watermark，而是在业务逻辑里让结果对顺序不敏感：
>
> - 注册链路：MapState 存下该网关的所有行，每条消息都重算 Top1，先到后到结果一样。
> - 事件电量：按天维护 max/min，电量 = Σ(max − min)；max/min 与顺序无关，迟到数据到了会直接修正结果。
> - 事件窗口前后各放宽 1 分钟，容忍设备时钟偏差。
> - 零点边界：\[00:00:00, 00:02:30\] 内、且数值大于昨天最后一条的 201 报文，判定为昨天的迟到数据。
> - 201 修复时，如果大点位先到、小点位后到，处理小点位时会回头修复已处理的大点位。
> - 下游是主键表，结果被修正后直接 upsert 覆盖，效果等同于 allowedLateness 无限长。

**Q42：窗口有哪些类型？**

知识点：

| 类型 | 特点 | 典型场景 |
| --- | --- | --- |
| 滚动窗口 Tumbling | 固定大小，不重叠 | 每 5 分钟、每小时统计 |
| 滑动窗口 Sliding | 固定大小、按步长滑动，会重叠 | 最近 1 小时，每 5 分钟更新一次 |
| 会话窗口 Session | 按无数据的间隔 gap 切分 | 用户会话 |
| 全局窗口 Global | 需要自定义 Trigger | 计数窗口 |

Flink SQL 还有窗口 TVF（TUMBLE / HOP / CUMULATE），CUMULATE 适合「当天累计、每 5 分钟输出一次」。

> **结合项目**：小时电量作业 DwdDeviceHourElectricSiJob 最初用的是 1 分钟处理时间滚动窗口加 reduce 取最新值，后来改成了 KeyedProcessFunction 加定时器（窗口代码还以注释形式保留着）。可以讲的取舍：窗口要等到窗口结束才输出；用 ProcessFunction 自己管理状态和定时器，输出时机和状态清理都更可控。具体的改动原因请按你了解的实际情况补充。

**Q43：ReduceFunction / AggregateFunction / ProcessWindowFunction 有什么区别？**

知识点：Reduce 和 Aggregate 是增量聚合，每来一条就更新累加器，状态小；ProcessWindowFunction 会缓存窗口内的全部数据，触发时一次性计算，可以拿到窗口元信息。最佳实践是 `aggregate(aggFunc, processWindowFunc)` 组合使用。

> **本项目基本未涉及**：只在上题那段已注释的窗口代码里用过 ReduceFunction，直接讲知识点即可。

**Q44：定时器（Timer）怎么用？**

知识点：在 KeyedProcessFunction 里用 `ctx.timerService().registerProcessingTimeTimer / registerEventTimeTimer` 注册，到时间后回调 onTimer。定时器按 key + 时间戳去重，存在状态里，会随 checkpoint 持久化。

> **结合项目**：项目里用的全是处理时间定时器，有三种用法：
>
> - 防抖输出：ADS 层的聚合算子（如 OrderStatAggProcessFunction）状态变化时不立即写入，而是注册「上次输出时间 + 5 秒」的定时器，到点再输出，避免频繁写 StarRocks。
> - 周期性触发：201 修复算子定时把待处理数据分发到侧流。
> - 状态清理：小时电量作业定时清理过期状态。
>
> 一个实用技巧：用一个 ValueState（如 dispatcherTimerState）记录「是否已经注册了下一个定时器」，避免每来一条数据就注册一个，把定时器队列撑大。

### 9.3 状态、Checkpoint 与 Exactly-Once

**Q45：Flink 的状态有哪些分类？**

知识点：Keyed State（keyBy 之后使用，按 key 隔离：ValueState、ListState、MapState、ReducingState、AggregatingState）；Operator State（按算子实例：ListState、UnionListState、BroadcastState）。扩缩容时，Keyed State 按 KeyGroup 重新分配，Operator State 按均分或广播的方式重新分配。

> **结合项目**：可以拿注册链路来讲，各种状态都用到了：
>
> - Top1 算子：`MapState<id, enroll_commit_time>` 存该网关所有行的排序键；`ValueState` 存上次下发的 Top1 id；另一个 `ValueState<Boolean>` 记录是否已经播种。
> - 分组追踪算子：`ValueState` 存设备上次所属的 groupKey 和维度快照。
> - 聚合算子：`MapState<field, HashSet>`，存 distinct 集合。
> - 风暴事件和 201 增量聚合：BroadcastState。
> - Kafka Source 的 offset：Operator State。
>
> 追问「MapState 和 ValueState\<Map> 有什么区别」时可以这样答：在 RocksDB 下，MapState 的每个 entry 单独序列化，只读写用到的那一条；ValueState\<Map> 每次都要序列化整个 Map。还可以顺带提一个自己发现的改进点：聚合算子里每个 field 对应的 HashSet 是整体序列化的，分组很大时可以改成 `MapState<gateway_id, Boolean>`，把集合拆开存。

**Q46：状态后端怎么选？**

知识点：

| 后端 | 工作状态存在哪里 | 特点 |
| --- | --- | --- |
| HashMapStateBackend | TaskManager 堆内存 | 快；受堆大小限制，GC 压力大 |
| EmbeddedRocksDBStateBackend | 本地磁盘 + 堆外内存 | 支持超大状态和增量 checkpoint；读写都要序列化，比堆内慢 |

> **结合项目**：BaseFlinkApp 统一配置 RocksDB 加增量 checkpoint，checkpoint 目录由配置文件指定。选 RocksDB 的理由是状态要按设备长期保留（注册链路 TTL 90 天），201 作业还要缓存每台设备当天的 5 分钟电量，而 TaskManager 只有 2～8 GB，放在堆内放不下。

**Q47：Checkpoint 的原理是什么？**

知识点：基于 Chandy-Lamport 分布式快照算法的变体。

1. JobMaster 的 CheckpointCoordinator 向所有 Source 注入带编号的 Barrier。
2. Source 保存自己的状态（如 Kafka offset），然后把 Barrier 向下游传。
3. 算子收齐所有输入通道的同编号 Barrier 后，异步快照自己的状态，再把 Barrier 传给下游。
4. 所有算子都确认后，这次 checkpoint 完成，并回调 notifyCheckpointComplete。

> **结合项目**：默认配置是间隔 3 分钟、超时 180 秒、两次之间至少间隔 30 秒。间隔不是越短越好：raw log 作业把间隔从 3 分钟调到 10 分钟，是解决消费堆积的措施之一（第六节案例 4）。checkpoint 越频繁，快照和对齐的开销越大；但间隔越长，故障后要重放的数据也越多。

**Q48：Barrier 对齐和非对齐 Checkpoint 有什么区别？**

知识点：

- 对齐（EXACTLY\_ONCE 默认）：先收到 Barrier 的通道先暂停处理，等所有通道到齐。反压严重时对齐时间会很长。
- AT\_LEAST\_ONCE：不等待，恢复时可能重复处理。
- 非对齐（Unaligned）：Barrier 可以越过缓冲区里的数据，把这些在途数据一起存进快照。反压下也能快速完成，代价是快照变大。

> **结合项目**：两种语义都在用，可以直接讲选型依据。VPP 作业采用默认的 EXACTLY\_ONCE（对齐），流量小，对齐代价可以忽略。201、设备日志、FleetView、ChatBI 这类大流量作业配 AT\_LEAST\_ONCE（prod 配置里 74 处对 22 处），因为下游是幂等的主键表，重复写入不影响结果，没必要为对齐付出延迟。非对齐 checkpoint 目前没有开启，反压严重导致 checkpoint 超时的作业可以考虑。

**Q49：Checkpoint 和 Savepoint 有什么区别？**

知识点：

| 项 | Checkpoint | Savepoint |
| --- | --- | --- |
| 触发 | Flink 自动周期触发 | 用户手动触发 |
| 目的 | 故障自动恢复 | 升级、扩缩容、迁移 |
| 格式 | 可增量，偏向速度 | 标准格式，可移植 |
| 生命周期 | Flink 管理，取消时可配置保留 | 用户管理 |

> **结合项目**：我们配了 RETAIN\_ON\_CANCELLATION，作业取消后 checkpoint 仍然保留。用 `find_latest_checkpoint.sh` 找到最近一次 checkpoint，就能当作 savepoint 用来重启，平时发版就是这么做的。前提是算子都设了 uid（见 Q36）。状态结构变了、无法恢复时就 fresh 启动，靠冷启动播种和 bootstrap 自动补齐状态。

**Q50：端到端 Exactly-Once 怎么实现？两阶段提交是怎么回事？**

知识点：端到端 = 可重放的 Source + Flink 内部 checkpoint + 幂等或事务型的 Sink。事务型 Sink 用两阶段提交：

1. 每个 checkpoint 周期开一个外部事务，写进去的数据先不可见。
2. 收到 Barrier 时 flush 并预提交，把事务句柄存进状态。
3. 收到 checkpoint 完成通知后正式提交；故障恢复时用状态里的句柄重新提交或回滚。

Kafka Sink 开 EXACTLY\_ONCE 时，`transaction.timeout.ms` 要大于 checkpoint 间隔加恢复时间，并且不能超过 broker 上的上限（默认 15 分钟）；下游要设置 `isolation.level=read_committed`。

> **结合项目**：我们没有用两阶段提交，而是用「至少一次 + 幂等」达到等效的精确一次。这里要说清楚一个容易混淆的点：checkpoint 设成 EXACTLY\_ONCE 只保证 Flink 内部状态一致；自研的 Stream Load Sink 不是事务型的，故障恢复后仍然可能重复写入。端到端正确靠的是：
>
> - StarRocks 主键模型的 upsert，配合 `__op` 删除。
> - Stream Load 重试时复用同一个 label，返回 "Label Already Exists" 就当作成功。
> - 聚合结果输出的是重算后的全量值（集合大小），而不是增量。
> - 201 事件电量用 Partial Update，写入成功后才发 Kafka 通知。
>
> 这套方案不需要事务，结果是秒级可见的；两阶段提交的数据要等到 checkpoint 完成才可见，延迟至少是一个 checkpoint 间隔。

**Q51：状态 TTL 怎么配？过期数据什么时候被真正删掉？**

知识点：通过 `StateTtlConfig` 设置过期时间、更新类型（OnCreateAndWrite / OnReadAndWrite）和可见性（NeverReturnExpired）。清理时机有几种：读到时惰性删除、全量快照时过滤、Heap 后端增量清理、RocksDB 在 Compaction 时过滤。TTL 只支持处理时间；广播状态不支持 TTL。

> **结合项目**：
>
> - FlinkUtils.buildTtlConfig(hours) 统一构造 TTL 配置，用的是 OnCreateAndWrite + NeverReturnExpired。
> - Top1 算子的三个状态都配了 90 天 TTL。
> - Flink SQL 作业（DwsVppEventAnalysisSqlJob）用 setIdleStateRetention 设了 7 天。
> - 广播状态不支持 TTL，所以 DWM 作业里 201 的广播状态是自己按时间清理的，并把清理数量上报为指标（Device201StateExpiredCount）。
> - 用 OnCreateAndWrite 的注意点：只读不写的数据不会续期，所以 TTL 要长于业务上数据可能「沉睡」的时间。

**Q52：重启策略和故障恢复策略有哪些？**

知识点：重启策略有固定延迟（fixed-delay）、失败率（failure-rate）、指数退避（exponential-delay）、不重启。故障恢复范围有 full（重启全部 Task）和 region（只重启受影响的 pipelined region）。

> **结合项目**：BaseFlinkApp 配的是 `fixedDelayRestart(6, 30s)`，最多重启 6 次、每次间隔 30 秒；checkpoint 容忍失败次数默认是 0。超过重启次数后作业进入 FAILED，由 `flink_monitor.py` 发现后从最近的 checkpoint 拉起。这样就是两层自愈：Flink 内部先重试，不行再由外部监控重新提交。可以补充的改进：用 failure-rate 策略替代固定次数，避免长期运行的作业把 6 次配额慢慢用完。

### 9.4 反压、数据倾斜与性能调优

**Q53：什么是反压？Flink 怎么实现反压？**

知识点：下游处理速度跟不上上游时，压力逐级向上传导，最终让 Source 降速，在 Kafka 上表现为 lag 上涨。1.5 之后的实现是基于 Credit 的流控：下游告诉上游自己还有多少空闲 Buffer，上游只发这么多，这样一个慢通道不会堵住整条 TCP 连接。反压还会拖慢 Barrier 的流动，导致 checkpoint 超时。

> **结合项目**：
>
> - raw log 入湖作业的 Kafka lag 持续上涨，就是典型的反压传导到 Source（第六节案例 4）。
> - Async I/O 也会产生反压。201 作业里异步算子的 capacity 设为 8，代码注释里写的是「每个子任务最多 8 个在途请求，超过就会反压」。capacity 太小吞吐上不去，太大则会压垮外部存储。

**Q54：怎么定位反压的根源算子？**

知识点：

1. 在 Web UI 上看各算子的 BackPressure 和 busyTimeMsPerSecond。第一个「自己不反压、但 busy 接近 100%」的算子就是瓶颈，它上游的算子都会显示反压。
2. 几个算子链在一起看不清时，临时断链。
3. 看各子任务的 Records Received 是否均匀，判断是不是数据倾斜。
4. 用火焰图或 jstack 看线程卡在哪里。常见原因：同步查外部系统、RocksDB 读写、序列化、GC。

> **结合项目**：每个算子都设了可读的 name 和 uid（例如 "209-lookup-join"、"async-lookup-cdc"），Web UI 上可以直接对应到代码。另外写了 `flink_yarn_diagnose_v7.py` 和 `flink_job_diagnose.sh` 两个脚本，把 YARN 上的作业状态、异常和 checkpoint 信息汇总出来，不用一个个作业点 UI。具体的定位过程请按你实际排查 raw log 作业时的经过来讲。

**Q55：数据倾斜怎么处理？**

知识点：

| 场景 | 解法 |
| --- | --- |
| keyBy 后有热点 key | 两阶段聚合：给 key 加随机前缀做局部聚合，再去掉前缀做全局聚合 |
| keyBy 前可以预聚合 | 在上游算子里先做本地微批聚合，类似 MapReduce 的 Combiner |
| Flink SQL 聚合 | 开 MiniBatch 和 LocalGlobal；COUNT DISTINCT 开 Split Distinct |
| Source 分区不均 | 紧跟一个 rebalance，或者从 Kafka 分区 key 入手 |

> **结合项目**：
>
> - 按 gateway\_id keyBy 的作业基本没有倾斜，因为每台设备的上报频率差不多。
> - 倾斜风险在注册分析按 groupKey 的聚合：热门项目、热门州对应的分组设备多、消息多。但总数据量小（大约 5000 台注册设备），实际没有成为瓶颈。
> - Flink SQL 作业 DwsVppEventAnalysisSqlJob 开了 MiniBatch（allow-latency 5 秒、size 1000），作用是攒批后再访问状态、减少输出，代码注释里说的是「类似原方案的 5 秒防抖」。
> - 如果被问「distinct 聚合怎么做两阶段」：第一阶段按 (groupKey, hash(gateway\_id) % N) 分桶去重计数，第二阶段按 groupKey 求和。这就是 Flink SQL Split Distinct 的思路。

**Q56：维表关联慢怎么优化？**

知识点：

- Async I/O：unorderedWait（不保序，吞吐高）或 orderedWait（保序），需要配置超时和 capacity；新版还支持重试策略（AsyncRetryStrategy）。
- 本地缓存（LRU + TTL）。
- 维表小的话全量加载到内存并广播。
- 先 keyBy 再查，让同一个 key 落在同一个子任务上，提高缓存命中率。

> **结合项目**：这是项目里很有话说的一题，三种方案都用过，而且有演进过程：
>
> 1. **从 Async 改为广播**：VPP 事件明细、风暴事件作业原来用 `AsyncDataStream.unorderedWait`（超时 60 秒、capacity 20）查 StarRocks 维表。后来改成 ShardedDimBroadcastSource：每 2 分钟全量刷新一次并广播，按 2000 行一片发送。原因是维表小（十万行级）、能接受分钟级延迟，而逐条查询会把压力压到 StarRocks 上。旧的 Async 代码注释保留着，用于回滚。
> 2. **保留 Async，不用状态 Join**：201 作业里，待修复设备的 209 数据要关联调度日志，用的是 unorderedWait、capacity 8、并行度 1。代码注释里写了理由：这部分流量很小；如果用状态 Join，至少要在状态里存 30 天的调度日志，很占空间。
> 3. **保序 + 重试**：用 CDC 日志补查 before 镜像时，用的是 `orderedWaitWithRetry` 加固定延迟重试策略，结果不满足或者抛异常时重试。这里必须用 ordered，因为同一个设备的变更有先后顺序。
>
> 小结一句：维表小、可以容忍延迟就用广播；流量小、但要关联的数据量大就用 Async Lookup；对顺序有要求就用 ordered。另外项目里也有公共的 DimAsyncFunction + LruCache 组件。

**Q57：TaskManager 内存模型是怎样的？**

知识点：Total Process Memory = Total Flink Memory + JVM Metaspace + JVM Overhead。其中 Total Flink Memory 包括：

| 区域 | 说明 |
| --- | --- |
| Framework Heap / Task Heap | 框架和用户代码的堆内存，HashMap 状态后端也在这里 |
| Managed Memory | 堆外，给 RocksDB 和批处理排序用，默认占 Flink 内存的 0.4 |
| Network Memory | 堆外，算子之间数据交换的 Buffer |
| Framework / Task Off-Heap | 堆外的直接内存 |

报「Java heap space」属于堆内 OOM，重点查用户代码；容器被 YARN 杀掉多半是堆外超用。

> **结合项目**：
>
> - TaskManager 的 process.size 按作业配 2～8 GB。用了 RocksDB，所以 Managed Memory 不能压得太小。
> - 维表广播 OOM（第六节案例 3）属于 Task Heap 爆了：fastjson 把整张表序列化成一个巨型字符串，char\[\] 反复扩容。加内存解决不了根本问题，最后是通过分片发送解决的。
> - 广播流里传的是 JSON 字符串，而不是 JSONObject。JSONObject 会退化到 Kryo 序列化，体积比字符串大很多（代码注释：“避免 Kryo 序列化 JSONObject 的膨胀问题”）。

**Q58：生产上常见的调优手段有哪些？**

知识点：资源（并行度、Slot、内存）、checkpoint（间隔、超时、增量、非对齐）、RocksDB（block cache、write buffer、预定义配置）、序列化（用 POJO，避免退化到 Kryo）、Sink 批量，以及少在热路径上打日志。

> **结合项目**：对照项目里实际调过的参数来讲：
>
> - 并行度：raw log 作业的读/写并行度先从 4/3 调到 6/5，又调到 8/7。
> - checkpoint：raw log 作业间隔从 3 分钟调到 10 分钟；大流量作业用 AT\_LEAST\_ONCE；个别作业超时调到 10 分钟、容忍失败次数调到 10 次。
> - Sink：StarRocks 批量调到 10000 行；自研的写入器按行数、字节数、时间三个阈值攒批。
> - 序列化：主流从 JSONObject 改成强类型 POJO；广播流传 String。
> - 状态：只存排序键、只存最小维度快照。
> - 日志：在 raw log 作业的 open() 里关掉 StarRocks 写入的逐批日志。

### 9.5 Flink SQL、Join、CDC 与框架对比

**Q59：Flink 双流 Join 有哪些方式？**

知识点：

| 方式 | 原理 | 状态 / 适用场景 |
| --- | --- | --- |
| Regular Join | 两侧数据全部存在状态里，任一侧更新都重新输出 | 状态会无限增长，必须配 TTL；会产生回撤流 |
| Interval Join | 只关联对方在时间区间 \[a, b\] 内的数据 | 状态按时间自动清理 |
| Window Join | 同一个窗口内的数据关联 | 窗口结束就清理 |
| Temporal Join | 关联版本表在事件发生时刻的版本 | 带版本的维度，如汇率 |
| Lookup Join | 每条数据到达时查一次外部表 | 维表关联 |
| connect / Broadcast | 自己管理状态 | 最灵活 |

> **结合项目**：项目里的关联大多是 DataStream 自己实现的，与上表的对应关系如下：
>
> - 事件明细关联项目、网关等维表：广播。
> - DWM 主流关联风暴事件、201 数据：connect + BroadcastProcessFunction。
> - 209 数据关联调度日志：Async Lookup（理由见 Q56）。
> - 事件关联设备维度：同步 JDBC 查询，因为 QPS 低。
>
> 没有用 Interval Join 和 Window Join，因为没有用 Watermark（见 Q39）。风暴和 VPP 事件是「时间重叠」的关系，语义上很像 Interval Join，但我们用广播状态加业务时间字段匹配来实现，这样不依赖 Watermark，迟到的风暴数据也能匹配上。

**Q60：Flink SQL 的回撤流（Changelog）是什么？**

知识点：动态表的变更用 RowKind 表示：+I（插入）、-U（更新前）、+U（更新后）、-D（删除）。聚合、Regular Join、去重等算子都会产生更新消息，下游 Sink 必须支持 upsert。

> **结合项目**：
>
> - DwsVppEventAnalysisSqlJob 是用 Flink SQL 写的聚合，输出就是 changelog，写入 StarRocks 主键表做 upsert。
> - DataStream 作业里我们自己定义了一套等价的 changelog：消息带 op=c/u/d，Sink 映射成 StarRocks 的 `__op`（0 是 upsert，1 是 delete）。分组迁移时「先从旧分组发 delete，再向新分组发数据」，其实就是手工实现了 -U / +U。
> - 为什么不全部用 SQL：多级聚合和 Join 串联时，回撤消息会逐级放大；Top1 重算、分组迁移、冷启动播种这类逻辑，用 DataStream 能精确控制什么时候输出、输出什么。

**Q61：Flink SQL 里怎么做 Top-N 和去重？**

知识点：用 ROW\_NUMBER() OVER (PARTITION BY … ORDER BY …) 再过滤 rn。如果 rn = 1 且按时间属性字段排序，优化器会识别成 Deduplicate 算子，只保留第一条或最后一条；按普通字段排序则是 Rank 算子，上游是更新流时会用 RetractRank，状态里存整组数据。

```sql
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY gateway_id ORDER BY enroll_commit_time DESC, id DESC) AS rn
  FROM ods_hes_rds_program_device_unify_si
) WHERE rn = 1
```

> **结合项目**：上面这段就是 DWD 注册表的口径 SQL。我们没用 Flink SQL 执行它，而是用 DataStream 自己实现了 DwdProgramDeviceTop1Filter。源表是 CDC 更新流，用 SQL 会走 RetractRank，状态里要存整行；我们只存排序键，只有 Top1 换人时才回查整行，状态小很多。另外代码里的 id 是 bigint，用 Long.compare 比较，避免字符串比较时 "9" > "10" 的陷阱。

**Q62：Flink CDC 的原理？全量和增量怎么无缝切换？**

知识点：

- 增量部分基于 Debezium，伪装成 MySQL 从库读 binlog（要求 ROW 格式），读到的位点存在 Flink 状态里。
- 全量部分用增量快照算法：按主键把表切成多个 chunk 并行读，不加全局锁。每个 chunk 读之前记录低水位，读完记录高水位，把期间的 binlog 变更合并进来，得到一致的快照。
- 所有 chunk 读完后，从最小的低水位开始读 binlog，已经合并过的变更按位点跳过。全量阶段也支持 checkpoint。
- 启动模式有 initial、latest-offset、earliest-offset、timestamp、specific-offset。

> **结合项目**：
>
> - FlinkMysqlCdcConnectorUtils 里 initial 和 latest 两种模式都有。initial（全量加增量）用在首次部署或删表重建，对应启动脚本 rt\_ods\_mysql\_cdc\_initial\_inc\_si；latest 用在只需要增量的场景。
> - 实际踩过的坑：增量快照算法依赖主键切 chunk，没有主键的表会报 chunk splitting 错误，所以 initial 模式里把无主键的表排除了。
> - 一个 CDC 作业同步多张业务表，减少 binlog 连接数，结果同时写 StarRocks 的 ODS 表和 Kafka。
> - 注册链路的定时校正（第六节案例 1），就是为了兆底 CDC 到 Kafka 这一段可能出现的丢消息。
> - 被问到生产注意事项可以补充这几点知识：多个 CDC 作业要配不同的 server-id 范围；binlog 保留时间要覆盖作业可能停机的最长时间。

**Q63：Flink 和 Spark Streaming 有什么区别？**

知识点：

| 维度 | Flink | Spark Streaming / Structured Streaming |
| --- | --- | --- |
| 模型 | 逐条的流处理，批是流的特例 | 微批 |
| 延迟 | 毫秒级 | 秒级 |
| 状态 | 原生丰富的状态 API，支持 RocksDB | 相对较弱 |
| 时间与窗口 | 事件时间、Watermark、定时器都很灵活 | 支持，但灵活度不如 Flink |
| 容错 | 异步分布式快照 | RDD 血缘 + WAL / checkpoint |
| 优势场景 | 实时数仓、CDC | 离线批处理、机器学习 |

> **结合项目**：选 Flink 的直接原因可以归结为两点：一是业务里大量「按设备长期维护状态、逐条重算」的逻辑，这是 Flink 状态 API 的优势；二是数据源以 MySQL CDC 为主，Flink CDC 生态更成熟。对比表本身是纯知识点。

**Q64：实时数仓层与层之间为什么用 Kafka？有没有别的选择？**

知识点：Kafka 延迟低、可重放、能解耦各层；缺点是中间结果不能直接查询。另一种选择是湖仓（Paimon / Iceberg / Hudi），层间数据既能流式读，也能批量查询，延迟一般是分钟级。

> **结合项目**：Kafka 不能直接查询的问题，我们通过每层双写 StarRocks 解决，代价是两份数据可能不一致，所以又加了定时校正。项目里已经有 Iceberg（S3TablesCatalogFactory）和 raw log 入湖作业，可以作为演进方向提一下：对延迟不敏感的层可以改用湖表，少维护一份双写。

**Q65：高频快问快答**

- **最大并行度（maxParallelism）为什么不能随便改？** 它决定了 KeyGroup 的数量，改了之后已有的 Keyed State 无法恢复。结合项目：我们没有显式设置，用的是根据并行度推导的默认值（至少 128）。并行度加到很大时需要留意；更稳妥的做法是提前固定一个值。
- **Rich 函数有什么用？** 提供 open / close 生命周期和 RuntimeContext。结合项目：冷启动播种、维表冷加载、关闭 StarRocks 日志，都是在 open() 里做的。
- **侧输出用来做什么？** 分流、输出迟到数据、隔离脏数据。结合项目：ChatBI 的 ADS 作业用多个 OutputTag，把一次聚合的结果分发到多张表（总览宽表、分布、健康告警）；201 诊断作业用侧流把「可能需要修复」的数据单独分出来。
- **Kafka Source 的 offset 存在哪里？** 主要存在 checkpoint 状态里；提交到 Kafka 的 offset 只用于监控 lag。结合项目：所以从保留的 checkpoint 恢复时，会接着 checkpoint 里的 offset 继续消费，而不是消费组里提交的位置。
- **作业一直在重启怎么查？** 先看 JobManager 日志里第一个异常（root cause），再看 TaskManager 日志和 GC。常见原因是脏数据没有 catch、外部系统不可用、OOM。结合项目：解析 JSON 的算子都用 try-catch 加过滤掉空值，脏数据只打日志、不抛异常；维表广播 OOM 就是「一直重启」这类问题的实例。

## 十、作业监控、自动拉起与诊断脚本

这一节讲的是一项运维工作：用三个脚本组成一套 Flink 作业的自愈体系，做到作业挂了 10 分钟内发现、自动从最近的 checkpoint 拉起、铉钉通知结果；作业跑得慢或反复重启时，一条命令就能生成诊断报告。面试官问「作业挂了怎么办」「做过哪些稳定性工作」「怎么排查性能问题」时，都可以拿这部分来讲。

**三个脚本的分工**

| 脚本 | 解决什么问题 | 怎么运行 |
| --- | --- | --- |
| `flink_monitor.py` | 作业是否还活着；挂了就告警、自动重启、验证并通知结果 | 定时任务，每 10 分钟跑一次 |
| `find_latest_checkpoint.sh`（公共脚本） | 重启时从 S3 上找到最近一个完整的 checkpoint，确保状态不丢 | 被每个作业的启动脚本调用 |
| `flink_yarn_diagnose_v7.py`（入口 `flink_job_diagnose.sh`） | 作业活着但有问题（慢、反压、反复重启、内存不合理）时，一键生成 Markdown 诊断报告 | 按需手动执行：`sh flink_job_diagnose.sh <作业名>` |

三者的关系：监控脚本负责「活着」，checkpoint 脚本负责「活过来时数据不错」，诊断脚本负责「活得好不好」。

**Q66：你们的 Flink 作业挂了怎么发现？怎么恢复？**

参考回答（口语化，1 分钟左右）：

> 我们的作业以 Application 模式跑在 YARN 上，恢复分两层。
>
> 第一层是 Flink 自己的重启策略：固定延迟重启，最多 6 次、每次间隔 30 秒，从最近的 checkpoint 恢复，偶发异常一般在这一层就自己好了。
>
> 但重启次数用完、或者 YARN 应用本身没了（比如 JobManager 容器被杀、节点宕机），Flink 就救不了自己了。所以我写了第二层：一个 Python 监控脚本每 10 分钟用 `yarn application -list` 检查关键作业。作业不在或者状态不是 RUNNING，就先发铉钉告警，再自动执行这个作业的启动脚本。
>
> 启动脚本以 restore 模式调用一个公共脚本，到 S3 上找该作业最近一个完整的 checkpoint，带上 `-s` 参数提交；找不到就报错退出，绝不全新启动。提交后等 90 秒再查一次状态，把「重启成功」或「重启失败、需要人工介入」发到铉钉群。
>
> 另外，作业没挂但变慢、反压、反复重启的时候，我用自己写的诊断脚本调 Flink REST API，一次性生成包含内存、GC、反压、Kafka lag、checkpoint 和重启原因的报告。

这段回答里有三个钩子：「为什么 Flink 自己的重启不够」「怎么找 checkpoint」「为什么绝不全新启动」，面试官大概率会挑一个追问，答案见下面。

```mermaid
flowchart TD
    A["定时任务 · 每 10 分钟"] --> B["yarn application -list"]
    B -->|失败| X["告警：取不到列表，不重启"]
    B -->|成功| C{"监控作业都是 RUNNING？"}
    C -->|是| E["本轮结束"]
    C -->|否| D["钉钉告警：列出异常作业"]
    D --> F["执行 xxx.sh restore<br/>调 find_latest_checkpoint.sh"]
    F --> G{"S3 上有完整的 checkpoint？"}
    G -->|有| H["flink run-application<br/>-s 最新的 chk-N（含 _metadata）"]
    G -->|没有| I["退出码非 0，不启动<br/>绝不全新启动"]
    H --> J["等 90 秒，再查 YARN"]
    I --> J
    J --> K{"RUNNING？"}
    K -->|是| L["钉钉：重启成功"]
    K -->|否| M["钉钉：重启失败，需人工介入"]

    classDef good fill:#e5f4e4,stroke:#2e7d32,stroke-width:2px
    classDef bad fill:#fbebeb,stroke:#c62828,stroke-width:2px
    classDef warn fill:#f9eeda,stroke:#ef6c00,stroke-width:2px
    classDef quiet stroke-dasharray:4 3
    class L good
    class M bad
    class I warn
    class X,E quiet
```

两个关键设计都体现在图里：取不到 YARN 列表时只告警、不重启；找不到完整的 checkpoint 时宁可不启动，也不全新启动，最后交给人工处理。

### 10.1 监控脚本与 checkpoint 查找脚本的实现

**Q67：监控脚本具体是怎么实现的？**

`flink_monitor.py` 一次执行的步骤：

1. **配置两张表**：`MONITOR_JOBS` 是要监控的作业名列表，目前是 CDC 作业和 201 作业；`JOB_START_COMMANDS` 是「作业名 → 启动命令」的映射，已经配了约 20 个作业，命令都是 `sh xxx.sh restore`。作业名就是启动时的 `yarn.application.name`，以此串起监控和启动。
2. **取状态**：调用 `yarn application -list`（30 秒超时）。命令本身执行失败时直接告警「无法获取 YARN 任务列表」，不做任何重启，避免集群抖动时误拉起。
3. **解析**：按 Tab 切分每一行，只保留以 `application_` 开头的行，取出应用名和状态（RUNNING / ACCEPTED / FAILED / KILLED 等），得到一个「应用名 → 状态」的字典。
4. **判定**：监控列表中的作业如果不在字典里（已经停了）或者状态不是 RUNNING，就计为异常。
5. **先告警、再重启**：发一条铉钉 Markdown 告警，列出异常作业及其状态；然后逐个执行启动命令（120 秒超时）。没有配启动命令的只告警不重启。
6. **验证**：等 90 秒（给 YARN 分配容器、JobManager 启动留时间），再查一次 YARN 状态。
7. **通知结果**：全部成功发「重启成功」；有失败的发「重启失败（需人工介入）」，并列出失败作业和当前状态。

实现上的几个细节，追问时可以讲：

- 铉钉机器人用关键词安全校验，所以消息里必须包含 bigdata。告警发送失败只打日志，不影响重启流程。
- 执行 yarn 命令时显式设置 `HADOOP_CONF_DIR`，因为定时任务的环境变量和登录 shell 不一样，不设置会找不到集群配置。
- 有一个 TEST\_MODE 开关，用模拟数据调试解析和告警逻辑，不会真的重启作业。
- 只用 Python 标准库加 requests，在调度机上直接就能跑。

**Q68：自动重启时从哪个 checkpoint 恢复？怎么找到它？**

每个作业的启动脚本（例如 `rt_ods_mysql_cdc_initial_inc_si.sh`）都是同一个模板：

1. 配置本作业自己的 checkpoint 根目录（如 `s3://…/flink-checkpoints/rt_ods_mysql_cdc_si`），每个作业单独一个目录。
2. 调用公共脚本 `find_latest_checkpoint.sh <根目录> <模式>`，拿到 `-s <checkpoint 路径>` 或 `NO_RESTORE`。
3. 拼到 `flink run-application -t yarn-application` 命令里。同时带上 `--allowNonRestoredState`（代码里删掉了某个算子也能恢复），并用 `execution.checkpointing.num-retained=3` 保留最近 3 个 checkpoint。

公共脚本查找 checkpoint 的逻辑：

1. 用 `aws s3api list-objects-v2` 列出根目录下的所有对象及其最后修改时间。
2. 根目录下的一级子目录是 Flink Job ID，每提交一次就会生成一个新的。取每个 Job ID 下最新对象的时间，按新到旧排序。
3. 从最新的 Job ID 开始，找符合 `chk-<编号>/_metadata` 的对象。`_metadata` 是 Flink 在 checkpoint 完成时最后写入的文件，有它才说明这是一个完整的 checkpoint。
4. 取编号最大的那个。排序用数字排序（`sort -t'-' -k2,2nr`），避免按字符串排出 chk-9 > chk-10。
5. 如果最新的 Job ID 下没有完整的 checkpoint（例如上次提交后没跑到第一个 checkpoint 就挂了），就自动回退到上一个 Job ID 继续找。

这一点要主动讲：如果只看最新的目录，一次失败的提交就会让下次重启找不到 checkpoint。

**Q69：怎么防止「没找到 checkpoint，结果全新启动」这种事故？**

这是这套脚本设计的重点。全新启动的后果很严重：CDC 作业会重新全量同步、Kafka 作业会从错误的 offset 消费、Top1 和 distinct 集合等状态全部丢失。脚本从三个层面做了防护：

| 启动模式 | 有 checkpoint | 找不到 checkpoint | 用途 |
| --- | --- | --- | --- |
| restore | 恢复 | 报错退出（exit 2），不启动 | 监控自动重启、日常发版 |
| auto | 恢复 | 全新启动 | 明确是第一次启动时才用 |
| fresh | 忽略 | 全新启动 | 人工决定重置状态 |

1. **监控只用 restore**：自动化流程不允许全新启动。找不到 checkpoint 就启动失败，监控在 90 秒后发现作业没起来，发「需要人工介入」。
2. **查询失败 ≠ 没有 checkpoint**：S3 查询报错时，权限问题返回 exit 3，其他错误返回 exit 4，启动脚本拿到非 0 退出码就停止。脚本注释里写的是「查询失败绝不能当成没有 checkpoint」。如果把网络抖动当成「目录为空」，auto 模式下就会悲剧地全新启动。
3. **参数校验**：根目录必须以 `s3://` 开头且能解析出 bucket 和 prefix，模式只接受 auto / fresh / restore，其他一律报错。

退出码约定：0 成功（输出 `-s 路径` 或 `NO_RESTORE`）、1 参数错误、2 restore 模式下找不到完整 checkpoint、3 S3 无权限、4 S3 其他错误。

**Q70：Flink 自己有重启策略，为什么还要写外部监控？**

- Flink 的重启策略只在作业还活着的前提下生效。重启次数用完、作业进入 FAILED，或者 YARN 应用整个没了（JobManager 容器被杀、节点下线、人为误 kill），就没人来拉起了。
- YARN 上可以配 JobManager HA 和 `yarn.application-attempts`，但尝试次数也有上限，而且不负责通知人。
- 外部监控是最后一道兜底，而且每次异常和恢复结果都会通知到铉钉群，人能知道发生了什么。

### 10.2 诊断脚本的实现与用法

**Q71：作业没挂、但是变慢了或者反复重启，你怎么排查？**

> 参考回答：一开始我也是一个个点 Flink Web UI：看反压、看 checkpoint、看 TaskManager 内存、翻异常历史。作业多了之后效率很低，而且容易漏看。所以我把这套排查步骤写成了一个诊断脚本：输入作业名，它自己在 YARN 上找到应用，调 Flink REST API 把该采的指标都采一遍，最后输出一份 Markdown 报告，开头就是「诊断结论」。

**脚本的执行过程**

1. **定位作业**：按名字在 `yarn application -list` 里找到 applicationId 和 Tracking-URL（也就是 Flink Web UI 的地址）。也支持直接传 applicationId 或 URL，跳过这一步。
2. **通过 Flink REST API 采集数据**：

| 采集项 | 调用的接口 | 用来判断什么 |
| --- | --- | --- |
| 作业与配置 | `/jobs/overview`、`/jobs/{id}`、`/jobmanager/config` | 作业状态、启动时长、显式配置 |
| 内存模型与 Slot | `/taskmanagers`（resolved memoryConfiguration） | 各内存区实际分了多少、Slot 是否用满 |
| 内存压力与 GC | `/jobmanager/metrics`、`/taskmanagers/{id}/metrics` | 采样多次（默认 5 次、间隔 3 秒）取峰值，统计 Young/Old GC 次数和耗时 |
| 算子吞吐与反压 | `/jobs/{id}/vertices/{vid}`、`…/backpressure` | 各算子输入输出量、HIGH/LOW 反压 |
| 时效 | 子任务指标 busyTimeMsPerSecond、backPressuredTimeMsPerSecond、records-lag-max、pendingRecords | 哪个算子在忙、Kafka 积压了多少 |
| Checkpoint | checkpoint 配置、统计、最近 10 次历史 | 失败次数、最近失败原因、耗时 |
| 重启 | `/jobs/{id}/metrics`（numRestarts、fullRestarts）、`/jobs/{id}/exceptions` | 重启了几次、每次是什么原因 |

3. **自动得出结论**（报告里的「诊断发现」）：
   - 内存容量：峰值占比 ≥ 90% 判为不足，≥ 80% 偏紧，< 45% 列为可缩容候选。建议值按「峰值 ÷ 0.65」计算，也就是保证使用率在 65% 左右；单次最多建议缩小 25%，防止采样刚好碰上低峰导致缩过头。采样少于 30 次或不到 5 分钟时，置信度标为「低」。
   - 反压：列出处于 HIGH 或 LOW 反压的算子。
   - Checkpoint：累计失败次数、最近一次失败的原因；P95 耗时超过配置的间隔时会单独提示。
   - Slot 全部用满时提示；Old GC 累计耗时也会列出。
4. **重启原因归类**：把异常堆栈按关键词匹配到 13 类原因，每类附带处理建议，例如：

| 堆栈关键词 | 归类 | 建议 |
| --- | --- | --- |
| java heap space | 堆内存不足 | 加堆内存，检查状态或缓存是否无界增长 |
| exceeding memory limits / exit -104 | 容器内存超限被 YARN 杀掉 | 加 process.size 或 jvm-overhead，排查 RocksDB 等 native 内存 |
| exit 137 / exit 143 | 被 SIGKILL / SIGTERM | 查系统 OOM Killer、队列抢占、人为操作 |
| heartbeat timeout | TaskManager 心跳超时 | 结合 GC 和网络排查 |
| tolerable failure threshold | Checkpoint 连续失败触发重启 | 查反压、状态大小、存储速度 |
| jsonparse / NullPointerException | 数据异常 | 定位算子和数据，加容错或侧输出 |
| stream load / jdbc | StarRocks 写入异常 | 查目标库状态和导入限流 |

5. **输出**：Markdown 报告，文件名带作业名、applicationId、jobId 和毫秒时间戳，多次诊断不会互相覆盖；可以同时导出完整的 JSON 原始数据。

**工程上的考虑**（追问时讲）：

- 只依赖 Python 3 标准库，生产机器上不用 pip 装任何包就能跑。
- 每个采集步骤都打进度日志，单次 REST 请求 15 秒超时。某个接口失败只跳过这一项，不会整份报告都出不来。
- 异常历史为空时会在报告里说明原因：可能没发生过 Job 级失败，也可能 JobManager 重启后历史被清空了，避免误判「没有异常」。
- 采样次数和间隔可以调，业务高峰诊断时建议调大。

**Q72：举个例子，诊断脚本帮你解决过什么问题？**

可以串联第六节的案例来讲（该脚本是和 201 负值修复、raw log 调优在同一时期提交的）：

- **raw log 消费堆积**：报告里 Kafka records-lag-max 持续上涨，写 StarRocks 的算子 busy 高、上游显示反压，checkpoint 耗时也偏长。由此得出的措施是：加大写入批量、提高读写并行度、把 checkpoint 间隔从 3 分钟拉长到 10 分钟。
- **内存配置不合理**：报告会给出「当前配置 vs 建议配置」，内存长期用不满的作业可以降配置，省下 YARN 资源。
- **反复重启**：直接看重启原因归类，区分是堆 OOM、容器超限还是 checkpoint 连续失败，处理方向完全不同。

注意：上面报告里的具体现象和数字请按你当时实际看到的内容来讲，这里只给出讲法框架。

### 10.3 不足、改进与完整讲法

**Q73：这套监控有什么不足？你会怎么改进？**

面试官问这个问题不是为了挑刺，而是看你对自己做的东西有没有清醒的认识。下面是对照代码能看出来的问题，按严重程度排列：

| 问题 | 风险 | 改进 |
| --- | --- | --- |
| YARN 显示 RUNNING，不等于 Flink 作业在正常跑 | Application 模式下，Flink 作业可能在 RESTARTING 里反复循环，而 YARN 应用一直是 RUNNING，监控发现不了 | 再调一次 Flink REST `/jobs/overview` 看作业级状态；诊断脚本已经有这套代码，可以复用 |
| ACCEPTED 也被当成异常 | 应用正在排队等 YARN 资源时，如果刚好碰上检查，会触发重启，可能提交出两个同名应用 | ACCEPTED / SUBMITTED 视为「启动中」，只在持续超过一定时间时才告警；重启前先确认没有同名的活动应用 |
| 没有重启次数限制和冷却时间 | 作业因为代码或数据问题每次启动就挂时，每 10 分钟重启一次、告警一次，形成告警风暴 | 记录每个作业的重启历史，连续失败 N 次后停止自动重启，改为升级告警并 @ 负责人 |
| 监控列表只有 2 个作业 | 启动命令已经配了约 20 个，但只有 CDC 和 201 作业在监控里，VPP 各层作业挂了没人知道 | 逐步加入。更好的做法是把两张表合并成一份配置文件，每个作业配一个「是否自动重启」的开关 |
| 监控本身是单点 | 跑监控的调度机挂了，所有告警都会沉默 | 监控每次跑完推一次心跳，心跳中断由另一个系统告警 |
| 只看「活没活」 | 作业活着但 Kafka lag 一直涨、checkpoint 一直失败时不会告警，要等人发现后手动跑诊断 | 把诊断脚本里的关键指标（lag、checkpoint 失败、numRestarts）做成阈值告警 |
| 密钥写在代码里 | 铉钉 webhook token 硬编码在脚本里，提交到仓库就会泄露 | 改从环境变量或配置中心读取 |

**Q74：为什么不直接用 Prometheus + Grafana 或者现成的平台？**

- 当时的目标是尽快补上「作业挂了没人知道」这个缺口。脚本方案零依赖，当天就能上线，而且「告警 + 自动从 checkpoint 恢复」是一个闭环，只做监控的平台并不负责恢复。
- 长期看确实应该演进：Flink 自带 Prometheus Reporter，指标接入 Prometheus，用 Alertmanager 做阈值告警，用 Grafana 看趋势。项目里已有 CloudWatchMetricsReporter 把业务指标推到 AWS CloudWatch，也可以统一到 CloudWatch Alarm。
- 演进后三个脚本的定位也会变：监控脚本只负责「自动恢复」这个动作，告警交给平台，诊断脚本保留为一键深度体检的工具。

**Q75：这项工作用 STAR 法完整讲一遍**

- **S（情境）**：生产上有二十多个 Flink 作业跑在 YARN 上，靠人工巡检 Web UI。作业重启次数用完或者被 YARN 杀掉后，往往要等业务反馈 Dashboard 数据不动了才发现；手工重启还要自己去 S3 上找 checkpoint 路径，容易拿错。
- **T（任务）**：缩短发现和恢复的时间，并保证自动恢复不会丢状态。
- **A（行动）**：
  1. 统一启动脚本模板：每个作业独立的 checkpoint 目录，加上 auto / restore / fresh 三种启动模式。
  2. 写公共脚本 find\_latest\_checkpoint.sh：只认带 `_metadata` 的完整 checkpoint，最新的 Job ID 没有就往回找；把「S3 查询失败」和「确实没有 checkpoint」严格区分，用退出码表达。
  3. 写 flink\_monitor.py：每 10 分钟检查一次。异常时先告警，再以 restore 模式自动拉起，90 秒后验证，把结果推到铉钉。
  4. 写诊断脚本：把手工排查的步骤固化下来，一条命令出报告，并自动归类重启原因、给出内存调整建议。
- **R（结果）**：对纳入监控的作业，发现时间从「等业务反馈」缩短到 10 分钟以内，大部分情况自动恢复、无需人工介入；恢复都是从 checkpoint 接着跑，状态和消费位点不丢。排查一个作业的时间从逐页点 UI 变成跑一条命令。重启次数、平均恢复时间等具体数字，请按铉钉群里的告警记录自己统计后补充。

**这部分的答题要点**

- 主动讲「为什么绝不全新启动」和「查询失败不等于没有 checkpoint」，这两点最能体现对数据正确性的敏感度。
- 把监控和 Flink 原理联系起来：重启策略（Q52）、checkpoint 保留与恢复（Q49）、反压定位（Q54）、内存模型（Q57）。
- 被问到不足时，坦率地说出上表里的 2～3 条并给出改法，比说「没有问题」加分。

## 附：数据链路图

```mermaid
flowchart TD
    SRC["数据源<br/>MySQL 业务库 binlog · 设备 MQTT 报文 201/238 · SQS API 日志"]
    ODS["ODS 原样接入<br/>OdsMysqlCdcJob、OdsVppKafkaRawJob"]
    DWD["DWD 明细宽表<br/>Top1 取数 + 定时校正、事件/风暴明细、201 电量修复"]
    DWM["DWM 事件 × 设备<br/>关联风暴；按天 max − min 算窗口内充放电量与平均功率"]
    DWS["DWS 汇总<br/>注册分析（15 维 distinct）、事件分析；冷启动播种 + bootstrap"]
    SR[("StarRocks<br/>主键模型，__op 删除<br/>各层可查快照：对账 / 播种 / 报表")]
    PORTAL["VPP-Portal-Manager<br/>Spring Boot · 总览 / 设备 / 事件 / 项目 约 80 个接口"]

    SRC -->|"Flink CDC / Kafka"| ODS
    ODS -->|"Kafka（按 gateway_id 分区）"| DWD
    DWD -->|"Kafka + 风暴 / 201 广播流"| DWM
    DWM -->|"Kafka"| DWS
    ODS -.->|双写| SR
    DWD -.->|双写| SR
    DWM -.->|双写| SR
    DWS -.->|双写| SR
    SR -->|"JDBC 查询"| PORTAL

    classDef accent fill:#e7f1fb,stroke:#1565c0,stroke-width:2px
    class DWD accent
```

实线是 Kafka 上的流式链路，虚线是每层双写 StarRocks；后端只查 StarRocks。DWD 层是偏差修复的重点，对应案例 1 和案例 2。
