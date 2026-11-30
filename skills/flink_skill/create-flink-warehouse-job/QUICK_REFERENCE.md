# Quick Reference Card

> 🚀 Quick lookup for common tasks and configurations

---

## 🎯 Multiple JOIN Tables Strategy

**When SQL has multiple JOINs, configure strategy for EACH table separately:**

### Decision Process

```
Parse SQL → List all JOIN right-side tables → Ask strategy for EACH
```

### Example: Multiple JOINs

**SQL**:
```sql
SELECT o.*, u.name, p.name, c.name
FROM orders o
LEFT JOIN users u ON o.user_id = u.id
LEFT JOIN products p ON o.product_id = p.id
LEFT JOIN categories c ON p.category_id = c.id
```

**Configuration**:
```
Table: users (dim_user)
  Size: 5,000 records → Broadcast Stream ✅
  
Table: products (dim_product)  
  Size: 500,000 records → Dimension Query + Cache ✅
  
Table: categories (dim_category)
  Size: 500 records → Broadcast Stream ✅
```

### Generated Code Structure

```java
// For broadcast tables (dim_user, dim_category)
BroadcastStream<DimUserBean> userBroadcast = ...
BroadcastStream<DimCategoryBean> categoryBroadcast = ...

// For dimension query table (dim_product)
// Use dimension query with cache in process function

// Chain multiple JOINs
mainStream
    .connect(userBroadcast)
    .process(new UserJoinProcessFunction())
    .connect(categoryBroadcast)
    .process(new CategoryJoinProcessFunction())
    .process(new ProductJoinProcessFunction()); // Dimension query
```

---

## 🎯 Single Table JOIN Strategy Decision

```
Dimension Table Size?
│
├─ < 1K records ────────────────> Broadcast Stream
│   Configuration: keyBy().setParallelism(1).broadcast()
│   Latency: 10-100 μs
│
├─ 1K - 10K records ────────────> Broadcast Stream (preferred)
│   Configuration: keyBy().setParallelism(1).broadcast()
│   Latency: 10-100 μs
│   Alternative: Dimension Query + Cache if frequent updates
│
├─ 10K - 100K records ──────────> Dimension Query + Cache
│   Configuration: Cache (10K-100K entries, 5-10 min TTL)
│   Latency: 10 μs (hit) / 5-50 ms (miss)
│   Alternative: Broadcast if memory available
│
└─ > 100K records ──────────────> Dimension Query (no cache)
    Configuration: Direct query or async query
    Latency: 5-50 ms
```

---

## ⚙️ Essential Code Patterns

### Broadcast Stream (CRITICAL)

```java
// ✅ CORRECT - Single-threaded broadcasting
DataStream<Dimension> dimensionStream = env
    .addSource(kafkaConsumer)
    .map(new DimensionMapFunction())
    .keyBy(dim -> "broadcast_key")  // Single partition
    .setParallelism(1)               // Single thread
    .broadcast(dimensionDescriptor);

// Connect with main stream
DataStream<Result> resultStream = mainStream
    .connect(broadcastStream)
    .process(new BroadcastJoinProcessFunction());
```

⚠️ **WARNING**: Without `keyBy()` + `setParallelism(1)`, multiple TaskManagers may simultaneously process broadcast updates, causing race conditions.

---

### Dimension Query with Cache

```java
// Initialize cache
Cache<String, Dimension> cache = CacheBuilder.newBuilder()
    .maximumSize(100000)              // 100K entries
    .expireAfterWrite(5, TimeUnit.MINUTES)  // 5-minute TTL
    .recordStats()
    .build();

// Query function
public Dimension queryDimension(String key) {
    // Check cache first
    Dimension cached = cache.getIfPresent(key);
    if (cached != null) return cached;
    
    // Query StarRocks
    Dimension dimension = queryFromStarRocks(key);
    if (dimension != null) {
        cache.put(key, dimension);
    }
    return dimension;
}
```

---

### StarRocks Stream Load Sink

```java
// Create sink
StarRocksStreamLoadSink<OrderBean> sink = new StarRocksStreamLoadSink<>(
    "localhost",          // StarRocks FE host
    8030,                 // StarRocks HTTP port
    "warehouse",          // Database name
    "dwd_order_detail",   // Table name
    "root",               // Username
    ""                    // Password
);

// Add to stream
dataStream.addSink(sink);

// With batching
StarRocksStreamLoadSink<OrderBean> batchSink = new StarRocksStreamLoadSink<>(
    "localhost", 8030, "warehouse", "dwd_order_detail", "root", "",
    100,    // Batch size: 100 records
    5000    // Batch interval: 5 seconds
);
```

---

### Checkpoint Configuration

```java
// Enable checkpointing
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.enableCheckpointing(60000); // 1 minute

// Configure checkpoint
CheckpointConfig checkpointConfig = env.getCheckpointConfig();
checkpointConfig.setCheckpointTimeout(600000); // 10 minutes
checkpointConfig.setMinPauseBetweenCheckpoints(500);
checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
checkpointConfig.enableExternalizedCheckpoints(
    CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
);

// State backend for large state
env.setStateBackend(new EmbeddedRocksDBStateBackend());
```

---

### Kafka Source

```java
// Configure Kafka consumer
Properties kafkaProps = new Properties();
kafkaProps.setProperty("bootstrap.servers", "localhost:9092");
kafkaProps.setProperty("group.id", "order_detail_group");
kafkaProps.setProperty("auto.offset.reset", "latest");
kafkaProps.setProperty("enable.auto.commit", "false");

// Create consumer
FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
    "ods_orders",
    new SimpleStringSchema(),
    kafkaProps
);

// Add source
DataStream<String> kafkaStream = env.addSource(kafkaConsumer);
```

---

## 🏷️ Job Name Annotation

### FlinkJobName Annotation Definition

Create annotation class in common module:

```java
package com.fwh.bigdata.realtime.warehouse.common.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation to define Flink job name
 * Used for job identification and execution
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
public @interface FlinkJobName {
    /**
     * Job name for Flink execution
     * This name will be used in env.execute(jobName)
     */
    String value();
}
```

### Usage in Job Class

```java
@FlinkJobName("DwdOrderDetail Job")
public class DwdOrderDetailJob {
    
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // ... job logic ...
        
        // Use job name from annotation
        String jobName = DwdOrderDetailJob.class
            .getAnnotation(FlinkJobName.class)
            .value();
        env.execute(jobName);
    }
}
```

### Benefits

- ✅ Single source of truth for job name
- ✅ Easy to identify job in Flink UI
- ✅ Consistent naming across codebase
- ✅ Can be retrieved programmatically for logging/monitoring

---

## 📁 Code Organization

### Directory Structure

**⚠️ CRITICAL**: Complex transformation functions must be in separate files!

```
app/
├── ods/              # Raw data layer
│   └── {table}/
│       ├── {Table}Bean.java
│       ├── {Table}Job.java
│       ├── {Function}ProcessFunction.java  # ProcessFunction (MUST separate)
│       ├── {Function}Mapper.java           # Complex Map functions (separate)
│       └── {Function}Filter.java           # Complex Filter functions (separate)
│
├── dwd/              # Detail layer
│   └── {table}/
│       ├── {Table}Bean.java
│       ├── {Table}Job.java
│       ├── Dim{Table}Bean.java             # If broadcast
│       ├── {Function}ProcessFunction.java  # ProcessFunction (MUST separate)
│       ├── {Function}Mapper.java           # Complex Map functions (separate)
│       └── {Function}Filter.java           # Complex Filter functions (separate)
│
├── dws/              # Summary layer
│   └── {table}/
│       ├── {Table}Bean.java
│       ├── {Table}Job.java
│       ├── {Function}ProcessFunction.java  # ProcessFunction (MUST separate)
│       ├── {Function}Mapper.java           # Complex Map functions (separate)
│       └── {Function}Filter.java           # Complex Filter functions (separate)
│
├── ads/              # Application layer
│   └── {table}/
│       ├── {Table}Bean.java
│       ├── {Table}Job.java
│       ├── {Function}ProcessFunction.java  # ProcessFunction (MUST separate)
│       ├── {Function}Mapper.java           # Complex Map functions (separate)
│       └── {Function}Filter.java           # Complex Filter functions (separate)
│
└── func/             # Custom functions (aggregations, UDFs)
    ├── {Function}AggregateFunction.java    # AggregateFunction (MUST separate)
    └── {Function}Function.java             # UDF functions
```

### Naming Conventions

| Type | Pattern | Example | Location | Must Separate? |
|------|---------|---------|----------|----------------|
| Bean | `{TableName}Bean` | `DwdOrderDetailBean` | `app/{layer}/{table}/` | N/A |
| Job | `{TableName}Job` | `DwdOrderDetailJob` | `app/{layer}/{table}/` | N/A |
| Dimension Bean | `Dim{TableName}Bean` | `DimUserBean` | `app/{layer}/{table}/` | N/A |
| **ProcessFunction** | `{FunctionName}ProcessFunction` | `OrderJoinProcessFunction` | `app/{layer}/{table}/` | ✅ ALWAYS |
| **AggregateFunction** | `{FunctionName}AggregateFunction` | `OrderAmountAggregateFunction` | `app/func/` | ✅ ALWAYS |
| **Map Function** | `{FunctionName}Mapper` | `OrderEnrichMapper` | `app/{layer}/{table}/` | ⚠️ Complex only |
| **Filter Function** | `{FunctionName}Filter` | `ValidOrderFilter` | `app/{layer}/{table}/` | ⚠️ Complex only |
| UDF | `{FunctionName}Function` | `CalculateDiscountFunction` | `app/func/` | ✅ ALWAYS |

### Code Organization Rules

| Function Type | Simple Logic | Complex Logic |
|---------------|--------------|---------------|
| **ProcessFunction** | N/A | ✅ MUST separate |
| **AggregateFunction** | N/A | ✅ MUST separate |
| **MapFunction** | ✅ OK to inline | ⚠️ SHOULD separate |
| **FilterFunction** | ✅ OK to inline | ⚠️ SHOULD separate |
| **FlatMapFunction** | ✅ OK to inline | ⚠️ SHOULD separate |

**Simple Logic Examples** (can inline):
```java
// JSON parsing - simple, OK to inline
DataStream<OrderBean> parsed = jsonStream
    .map(json -> JSON.parseObject(json, OrderBean.class));

// Field extraction - simple, OK to inline
DataStream<String> userIds = orderStream.map(Order::getUserId);

// Simple filter - OK to inline
DataStream<Order> active = orderStream.filter(o -> o.getStatus().equals("ACTIVE"));
```

**Complex Logic Examples** (must separate):
```java
// ProcessFunction - always separate
public class OrderJoinProcessFunction extends KeyedProcessFunction<...> {
    // Complex state management, timers, business logic
}

// AggregateFunction - always separate
public class OrderStatsAggregateFunction implements AggregateFunction<...> {
    // Complex aggregation logic
}

// Complex Map - should separate
public class OrderEnrichMapper implements MapFunction<Order, EnrichedOrder> {
    // Complex business logic, multiple conditions, external calls
}
```

---

## 📊 Performance Targets

| Throughput | Configuration |
|------------|---------------|
| **Low** (< 10K/s) | Parallelism: 1-5, No batching |
| **Medium** (10K-100K/s) | Parallelism: 5-20, Batching: 100-1000 |
| **High** (> 100K/s) | Parallelism: 20-50, Batching: 1000+ |

| Latency | Configuration |
|---------|---------------|
| **Ultra-low** (< 10ms) | Broadcast stream, no batching, checkpoint: 10s |
| **Low** (10-100ms) | Broadcast or cached query, small batches |
| **Medium** (100ms-1s) | Dimension query, batching, checkpoint: 1-5min |

---

## 🔍 Logging Patterns

### Standard Logging

```java
// Process function
@Override
public void processElement(Data value, Context ctx, Collector<Result> out) {
    long startTime = System.currentTimeMillis();
    
    LOG.debug("Processing data: {}", value);
    
    // ... process ...
    
    long latency = System.currentTimeMillis() - startTime;
    LOG.info("Processing completed - Latency: {}ms, Result: {}", latency, result);
}

// Error handling
try {
    // ... operation ...
} catch (Exception e) {
    LOG.error("Operation failed - Data: {}, Error: {}", value, e.getMessage(), e);
    throw e;
}
```

### Stream Load Logging

```java
LOG.info("Stream Load SUCCESS - Label: {}, Table: {}.{}, Latency: {}ms", 
         label, database, table, latency);

LOG.error("Stream Load FAILED - Label: {}, Status: {}, Error: {}", 
          label, status, error);
```

---

## ⚠️ Common Mistakes

| Mistake | Correct | Impact |
|---------|---------|--------|
| `broadcast()` without `setParallelism(1)` | `.keyBy().setParallelism(1).broadcast()` | Race conditions |
| No checkpointing | `env.enableCheckpointing(60000)` | Data loss |
| JDBC sink | Stream Load sink | Poor performance |
| No error handling | Side outputs for failures | Data loss |
| Hardcoded configs | Externalize to properties | Maintenance issues |

---

## 🎓 Configuration Checklist

Before deploying:

- [ ] Checkpoint enabled with reasonable interval
- [ ] Broadcast stream uses `keyBy()` + `setParallelism(1)`
- [ ] Stream Load labels are unique
- [ ] Kafka group ID is correct
- [ ] StarRocks table exists with correct schema
- [ ] Sufficient memory for broadcast state
- [ ] Comprehensive logging enabled
- [ ] Error handling with side outputs
- [ ] Monitoring and alerting configured

---

## 📞 Quick Help

| Issue | Solution |
|-------|----------|
| Memory pressure | Reduce parallelism or use dimension query |
| High latency | Use broadcast stream or increase cache |
| Stream Load failures | Check label uniqueness and StarRocks load |
| Checkpoint timeout | Increase timeout or reduce state size |
| Data loss | Enable checkpointing with exactly-once |

---

## 📚 Reference Links

| Document | Purpose |
|----------|---------|
| `README.md` | Overview and quick start |
| `SKILL.md` | Complete workflow |
| `CONSTRAINTS.md` | Limitations and constraints |
| `references/join_optimization.md` | JOIN strategy details |
| `references/cold_start.md` | 冷启动设计（带 State / 本地缓存的算子必读） |
| `references/flink_starrocks_integration.md` | Integration patterns |
| `examples/example_usage.md` | Detailed examples |

---

**Last Updated**: 2026-04-17  
**Version**: 1.1.0
