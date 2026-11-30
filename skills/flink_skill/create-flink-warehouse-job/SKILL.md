---
name: create-flink-warehouse-job
description: This skill should be used when users need to generate Flink DataStream jobs for real-time data warehouse projects. It supports SQL-to-Flink conversion with Kafka source and StarRocks sink, handles JOIN operations with broadcast streams or dimension table queries, and generates well-structured, production-ready Flink 1.20 code with comprehensive logging and code reusability.
---

# Create Flink Warehouse Job

Generate production-ready Flink DataStream applications for real-time data warehouse projects using **Flink 1.20**, **Kafka**, and **StarRocks 3.5**.

## Table of Contents

- [Purpose](#purpose)
- [When to Use](#when-to-use-this-skill)
- [Workflow](#workflow)
- [Reusable Components](#reusable-components)
- [References](#references)
- [Examples](#examples)
- [Important Notes](#important-notes)

---

## Purpose

Generate Flink DataStream jobs from SQL statements with:
- ✅ Kafka source integration
- ✅ StarRocks sink via Stream Load
- ✅ JOIN operations (broadcast stream or dimension table query)
- ✅ Data warehouse layering (ODS/DWD/DWS/ADS)
- ✅ Comprehensive debugging logs
- ✅ Code reusability and modularity

---

## When to Use This Skill

Use this skill when users:
- Provide SQL statements and request Flink job generation
- Need to convert SQL logic to Flink DataStream API
- Want to build real-time data warehouse pipelines
- Require JOIN optimization with dimension tables
- Need production-ready Flink code with proper logging

---

## Workflow

### Step 1: Parse SQL and Understand Requirements

1. **Read the SQL statement carefully**
2. **Identify**:
   - Source tables and their schemas
   - Target StarRocks table
   - JOIN operations and conditions
   - WHERE clauses and filters
   - Aggregations and transformations
   - Custom functions (if any)

3. **Analyze and ask for JOIN strategy** (if JOIN operations exist):

   **Step 3.1: Parse all JOIN operations**
   - Identify each JOIN clause in the SQL
   - List all tables on the RIGHT side of each JOIN
   - Extract JOIN conditions and keys

   **Step 3.2: Ask user for strategy per table**
   
   For each table on the RIGHT side of JOIN, ask:
   ```
   Table: {table_name}
   Estimated size: {ask user or provide guess}
   
   Choose strategy:
   1. Broadcast Stream - Suitable for small dimension tables (< 10K records)
   2. Dimension Table Query - Suitable for large dimension tables (> 100K records)
   
   Your choice (1 or 2):
   ```

   **Example interaction**:
   ```
   Skill: I detected 3 JOIN operations in your SQL:
   
   1. LEFT JOIN dim_user ON ... (dim_user)
   2. LEFT JOIN dim_product ON ... (dim_product)
   3. LEFT JOIN dim_category ON ... (dim_category)
   
   Let's configure strategy for each table:
   
   Table: dim_user
   Estimated records: ?
   User: About 5,000 records
   
   Skill: Recommended: Broadcast Stream (small table)
   Confirm? (y/n): y
   
   Table: dim_product  
   Estimated records: ?
   User: About 500,000 records
   
   Skill: Recommended: Dimension Table Query (large table)
   Confirm? (y/n): y
   
   Table: dim_category
   Estimated records: ?
   User: About 500 records
   
   Skill: Recommended: Broadcast Stream (small table)
   Confirm? (y/n): y
   
   Final configuration:
   - dim_user: Broadcast Stream
   - dim_product: Dimension Table Query
   - dim_category: Broadcast Stream
   ```

   **Step 3.3: Generate appropriate code**
   - Create broadcast streams for broadcast tables
   - Create dimension query utilities for query tables
   - Handle mixed scenarios properly

   **Step 3.4: Multi-CDC wide table (多张 CDC 表拼宽表)**

   如果 SQL 是 **主表 + 多张属性表按同一个 key（如 `gateway_id`）一对一拼宽表**，且都来自同一个 ODS CDC Topic（Header `source_name` 区分），使用 **Strategy 4：KeyedState JOIN**：
   - 主表/属性表 `keyBy(extractKey)` 后进入有状态算子，每张属性表一个 `MapState`，**查找只查 State**
   - 不带该 key 的维表（公司、国家、型号配置等）**不能放进 keyBy 流**，必须走广播或定时刷新
   - 一对多关系（GROUP_CONCAT / COUNT）按 key 回查重算，不缓存启动快照
   - 冷启动按 Step 3.5 设计

**📖 Reference**: Load `references/join_optimization.md` for detailed strategy selection guidance.

---

### Step 2: Generate Java Bean Class

**📄 Template**: `assets/bean_template.md`

Create a Java Bean class:
1. Match the StarRocks result table schema
2. Include proper serialization support
3. Add JSON conversion methods (`toJson()`, `fromJson()`)
4. Implement comprehensive `toString()` for logging
5. Place under appropriate layer directory (e.g., `app/dwd/result_table_name/`)

**Example placement**:
```
app/dwd/order_detail/DwdOrderDetailBean.java
```

---

### Step 3: Generate Flink Job Main Class

**📄 Template**: `assets/flink_job_template.md`

Create the main Flink job:
1. **Add @FlinkJobName annotation** to define job name (used in Flink UI and execution)
2. **Configure checkpointing** for exactly-once semantics
3. **Set up Kafka source** with proper deserialization
4. **Implement JOIN logic** (based on user choice):
   
   ⚠️ **CRITICAL for Broadcast Stream**: 
   ```java
   // MUST use keyBy + setParallelism(1) before broadcasting
   dimensionStream
       .keyBy(dim -> "broadcast_key")  // Single partition
       .setParallelism(1)               // Single thread
       .broadcast(descriptor);
   ```
   
5. **Configure StarRocks sink** using Stream Load
6. **Add comprehensive logging** at all stages
7. **Place in appropriate layer directory**
8. **⚠️ CRITICAL**: Separate complex transformation logic into dedicated classes

**Code Organization Requirement**:
- ✅ **ProcessFunction** → ALWAYS separate: `{FunctionName}ProcessFunction.java`
- ✅ **AggregateFunction** → ALWAYS separate: `{FunctionName}AggregateFunction.java` in `app/func/`
- ✅ **Complex Map/Filter** → Separate for business logic: `{FunctionName}Mapper.java` or `{FunctionName}Filter.java`
- ✅ **Simple Map/Filter** → OK to inline with lambda for simple transformations (e.g., JSON parsing)
- ✅ Main job class should only contain orchestration logic (200-300 lines max)
- ✅ **@FlinkJobName annotation** must be present on main job class

**Example placement**:
```
app/dwd/order_detail/
├── DwdOrderDetailJob.java                # Main job (clean and readable)
├── DwdOrderDetailBean.java               # Data model
├── OrderJoinProcessFunction.java         # Process function (complex)
├── OrderEnrichMapper.java                # Map function (complex business logic)
└── StarRocksStreamLoadSink.java          # Sink utility

app/func/
└── OrderAmountAggregateFunction.java     # Aggregate function
```

---

### Step 3.5: Design Cold Start (冷启动设计) ⚠️ 必做

**📖 Reference**: `references/cold_start.md`（必须加载）

只要生成的算子带 **State 或本地缓存**，就必须先回答 `cold_start.md` 的 Step 0 清单，再按决策表选方案：

| 需要冷启动的数据 | 方案 |
|---|---|
| 只读查找的维表 | **A**：open() 带重试加载本地缓存 + 定时刷新/广播 |
| 按 key 分区的 State（属性表、Top1 去重、按 key 累积） | **B**：快照懒播种，一次性消费（`seededState` + `initRows.remove(key)`） |
| 一对多聚合 | **C**：按 key 回查重算，不缓存启动快照 |
| 兜底 | **D**：定时 resync 源，连同 State 一起修正 |

必须遵守的规则：
- **R1** 维表 CDC 不能经过 keyBy（否则只更新一个 subtask）
- **R2** 加载失败分级：影响正确性的快照 → 重试后 fail-fast；普通维表 → 重试后空缓存 + ERROR + 指标
- **R3** 所有有状态算子和 Source 设置 `.uid()`
- **R4** keyed 快照按 subtask 过滤，只存需要的字段
- ❌ 禁止“State miss → 回落到启动快照”的查找方式（删除后旧值会复活）

推荐参考实现：`app/vpp_program_device/`（`DwdProgramDeviceTop1Filter` / `ProgramDeviceDimBroadcastSource` / `ProgramDeviceResyncSource`）。
反例：`app/fleetview_dwd_device/func/ChatbiDeviceRouterFunction.java`（问题清单见 `cold_start.md` 反例表）。

---

### Step 4: Generate StarRocks Stream Load Sink

**📄 Template**: `assets/stream_load_sink_template.md`

Create a reusable Stream Load sink:
1. Support both INSERT and UPSERT operations
2. Implement batching (optional)
3. Add retry logic and error handling
4. Include detailed logging for HTTP calls and performance
5. Use label-based deduplication

**Best practice**: Reuse existing sink from common module if available.

---

### Step 5: Handle Dimension Table Queries (If Applicable)

**📖 Reference**: `references/flink_starrocks_integration.md`

When using dimension table query:
1. Use封装好的 StarRocks query utility from common module
2. Implement caching with Guava Cache (recommended TTL: 5-10 minutes)
3. Add logging for query latency and cache hit rate
4. Consider async queries for high QPS scenarios

---

### Step 6: Apply Project Structure

Organize code by data warehouse layers:

```
app/
├── ods/          # Operational Data Store (raw data)
├── dwd/          # Data Warehouse Detail (cleaned data)
├── dws/          # Data Warehouse Summary (aggregated data)
├── ads/          # Application Data Store (business-specific)
└── func/         # Custom UDF/UDAF functions
```

**Naming conventions**:
- Bean: `{TableName}Bean.java`
- Job: `{TableName}Job.java`
- UDF: `{FunctionName}Function.java`

**📖 Reference**: Load `references/data_warehouse_layers.md` for layer definitions.

---

### Step 7: Add Comprehensive Logging

Ensure all generated code includes:

| Log Level | Usage |
|-----------|-------|
| **DEBUG** | Data content, cache operations, HTTP details |
| **INFO** | Business events, performance metrics, state updates |
| **WARN** | Recoverable errors, missing dimension data |
| **ERROR** | Failures with full context and stack trace |

**Required logging**:
- ✅ Data content for each record (DEBUG level)
- ✅ HTTP call details with latency (INFO level)
- ✅ Dimension query latency (INFO level)
- ✅ Error details with context (ERROR level)

**📖 Reference**: Load `references/flink_starrocks_integration.md` for logging best practices.

---

## Reusable Components

### StarRocks Query Utility

**Location**: 
```
D:\code\bigdata-realtime-warehouse-service\bigdata-realtime-warehouse-common\src\main\java\com\fwh\bigdata\realtime\warehouse\common\starrocks
```

⚠️ **Important**: Before generating new queries, **always read this directory** to understand and reuse existing utilities.

### Common Module Integration

When generating jobs:
1. ✅ Import and reuse existing common utilities
2. ✅ Follow existing code patterns
3. ✅ Maintain consistency with project architecture

---

## References

Load these reference files as needed:

| File | Purpose |
|------|---------|
| `references/data_warehouse_layers.md` | ODS/DWD/DWS/ADS layer definitions and best practices |
| `references/flink_starrocks_integration.md` | Integration patterns, JOIN strategies, logging best practices |
| `references/flink_starrocks_type_mapping.md` | Flink to StarRocks type mapping reference |
| `references/join_optimization.md` | JOIN strategy selection and optimization |
| `references/cold_start.md` | 冷启动设计：决策表、R1~R4 规则、懒播种/重试加载/resync 模板、反例表 |

---

## Examples

**📖 Load**: `examples/example_usage.md`

Contains 4 detailed examples:
1. **Simple ETL** - ODS to DWD with small dimension tables (broadcast)
2. **Aggregation** - DWD to DWS with window functions
3. **Large Dimension JOIN** - Using dimension query with caching
4. **Custom Functions** - UDF placement and usage

---

## Important Notes

1. ✅ **Always read the common module** before generating code
2. ✅ **Use Stream Load** instead of JDBC for better performance
3. ✅ **Ask user for JOIN strategy** when JOIN operations exist
4. ⚠️ **CRITICAL for Broadcast Stream**: Must use `keyBy()` + `setParallelism(1)` before broadcasting
5. ✅ **Include comprehensive logging** for debugging and monitoring
6. ✅ **Follow the layered architecture** for proper code organization
7. ✅ **Prioritize code reusability** by using封装好的 utilities
8. ⚠️ **CRITICAL for Code Organization**: Separate ProcessFunction and AggregateFunction into dedicated classes. Complex business logic in Map/Filter should also be separated. Simple transformations can remain inline.
9. ⚠️ **CRITICAL for Cold Start**: 带 State / 本地缓存的算子必须按 `references/cold_start.md` 设计冷启动：keyed State 用懒播种（快照一次性消费，查找只查 State），维表 CDC 不走 keyBy，加载失败分级处理，有状态算子必须设 `.uid()`。

---

## Quick Reference Card

### JOIN Strategy Decision

| Dimension Size | Strategy | Key Configuration |
|----------------|----------|-------------------|
| < 10K records | Broadcast Stream | `keyBy().setParallelism(1).broadcast()` |
| 10K-100K records | Dimension Query + Cache | Cache size: 10K-100K, TTL: 5-10 min |
| > 100K records | Dimension Query (no cache) | Async query for high QPS |
| 多张 CDC 表同 key 拼宽表 | KeyedState JOIN (Strategy 4) | 冷启动懒播种 `seedIfNeeded` → 查找只查 State |

### Code Organization

```
app/{layer}/{table}/
├── {Table}Bean.java        # Data model
├── {Table}Job.java         # Flink job (with @FlinkJobName annotation)
└── Dim{Table}Bean.java     # Dimension beans (if broadcast)
```

### Key Configuration

```java
// Job name annotation
@FlinkJobName("YourTableName Job")
public class YourTableJob {
    public static void main(String[] args) throws Exception {
        // ... job setup ...
        
        // Use job name from annotation
        String jobName = YourTableJob.class
            .getAnnotation(FlinkJobName.class)
            .value();
        env.execute(jobName);
    }
}

// Checkpoint
env.enableCheckpointing(60000); // 1 minute

// Broadcast Stream
.keyBy(dim -> "broadcast_key")
.setParallelism(1)
.broadcast(descriptor);

// Stream Load Sink
new StarRocksStreamLoadSink<>(
    host, port, database, table, 
    username, password
);
```
