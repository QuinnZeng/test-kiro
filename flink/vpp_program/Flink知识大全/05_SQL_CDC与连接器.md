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
