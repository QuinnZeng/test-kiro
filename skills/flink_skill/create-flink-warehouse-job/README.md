# Create Flink Warehouse Job Skill

> 🚀 Generate production-ready Flink DataStream applications for real-time data warehouse projects

A comprehensive skill for converting SQL statements into Flink DataStream jobs with Kafka source and StarRocks sink.

---

## ✨ Key Features

| Feature | Description |
|---------|-------------|
| **SQL to Flink** | Convert SQL statements to Flink DataStream jobs automatically |
| **Intelligent JOIN** | Choose optimal JOIN strategy based on dimension table size |
| **Stream Load** | High-performance writing to StarRocks via HTTP Stream Load |
| **Comprehensive Logging** | Detailed logs for debugging, monitoring, and performance analysis |
| **Code Reusability** | Reusable utilities for StarRocks queries and common operations |
| **Layered Architecture** | Proper organization by ODS/DWD/DWS/ADS layers |

---

## 🎯 Quick Start

### 1. Provide Your SQL

```
User: Generate a Flink job for this SQL:
INSERT INTO dwd_order_detail
SELECT o.order_id, o.user_id, u.user_name, o.amount
FROM ods_orders o
LEFT JOIN dim_user u ON o.user_id = u.user_id
```

### 2. Choose JOIN Strategy

The skill will ask you to choose:
- **Broadcast Stream** - For small dimension tables (< 10K records)
- **Dimension Query** - For large dimension tables (> 100K records)

### 3. Get Production-Ready Code

The skill generates:
- ✅ Java Bean classes with serialization
- ✅ Complete Flink job with checkpointing
- ✅ StarRocks Stream Load sink
- ✅ Comprehensive logging
- ✅ Proper error handling

---

## 📁 Generated Output Structure

```
app/
├── dwd/                              # Data Warehouse Detail layer
│   └── dwd_order_detail/
│       ├── DwdOrderDetailBean.java      # Result table Bean
│       ├── DwdOrderDetailJob.java       # Main Flink job
│       ├── DimUserBean.java             # Dimension Bean (if broadcast)
│       └── StarRocksStreamLoadSink.java # Reusable sink
└── func/                             # Custom functions
    └── CalculateDiscountFunction.java   # UDF (if any)
```

---

## 🔧 JOIN Strategies

### Strategy 1: Broadcast Stream

**✅ Use when**:
- Dimension table < 10K records
- Low latency requirement (μs level)
- Sufficient memory available

**⚡ Advantages**:
- Zero network I/O during join
- Highest performance
- Simple implementation

**⚠️ Disadvantages**:
- Memory intensive
- All tasks carry full copy

**🔒 CRITICAL Constraint**:
```java
// MUST use keyBy() + setParallelism(1) before broadcasting
dimensionStream
    .keyBy(dim -> "broadcast_key")  // Single partition
    .setParallelism(1)               // Single thread
    .broadcast(descriptor);
```

> **Why**: Prevents multiple TaskManagers from simultaneously processing broadcast updates, avoiding race conditions and inconsistent state.

---

### Strategy 2: Dimension Table Query

**✅ Use when**:
- Dimension table > 100K records
- Real-time dimension data needed
- Limited memory

**⚡ Advantages**:
- No memory pressure
- Real-time data
- Suitable for large tables

**⚠️ Disadvantages**:
- Network I/O latency (5-50ms)
- Requires caching strategy

**💡 Best Practices**:
```java
// Use caching for 10K-100K records
Cache<String, Dimension> cache = CacheBuilder.newBuilder()
    .maximumSize(100000)
    .expireAfterWrite(5, TimeUnit.MINUTES)
    .build();
```

---

## 🔑 Key Components

### 1. Java Bean Classes

Generated with:
- Proper field mappings (`@JsonProperty`)
- JSON serialization (`toJson()`, `fromJson()`)
- Type conversion utilities
- Comprehensive `toString()` for logging

**📖 Template**: `assets/bean_template.md`

---

### 2. Flink Job Main Class

Includes:
- Checkpoint configuration (exactly-once)
- Kafka source setup
- Transformation logic
- StarRocks Stream Load sink
- Comprehensive logging

**📖 Template**: `assets/flink_job_template.md`

---

### 3. StarRocks Stream Load Sink

Production-ready implementation with:
- HTTP Stream Load for high performance
- Batching support
- Retry logic
- Detailed logging with latency metrics
- Label-based deduplication

**📖 Template**: `assets/stream_load_sink_template.md`

---

### 4. Dimension Query Utility

Reusable utility for querying StarRocks:
- Caching support (Guava Cache)
- Performance logging
- Error handling

**📖 Reference**: `references/flink_starrocks_integration.md`

---

## ⚙️ Configuration

### StarRocks Connection

```java
private static final String STARROCKS_HOST = "localhost";
private static final int STARROCKS_HTTP_PORT = 8030;
private static final String STARROCKS_DATABASE = "warehouse";
private static final String STARROCKS_TABLE = "order_detail";
private static final String STARROCKS_USERNAME = "root";
private static final String STARROCKS_PASSWORD = "";
```

### Kafka Connection

```java
private static final String KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
private static final String KAFKA_GROUP_ID = "order_detail_group";
private static final String KAFKA_TOPIC = "ods_orders";
```

### Checkpoint

```java
env.enableCheckpointing(60000); // 1 minute
checkpointConfig.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
checkpointConfig.enableExternalizedCheckpoints(
    CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
);
```

---

## 📊 Logging

All generated code includes comprehensive logging:

| Log Level | Usage | Example |
|-----------|-------|---------|
| **DEBUG** | Detailed data content | `LOG.debug("Data: {}", data)` |
| **INFO** | Business events, metrics | `LOG.info("Stream Load SUCCESS - Latency: {}ms", latency)` |
| **WARN** | Recoverable errors | `LOG.warn("Dimension not found for key: {}", key)` |
| **ERROR** | Failures with context | `LOG.error("Stream Load FAILED", e)` |

**Example output**:
```
INFO  Stream Load SUCCESS - Label: flink_orders_123, Table: warehouse.order_detail, Latency: 45ms
INFO  Dimension query completed - Table: dim_user, Key: user_123, Latency: 12ms
ERROR Stream Load FAILED - Label: flink_orders_124, Status: Fail, Error: Duplicate label
```

---

## 🔄 Code Reusability

### Using Common Module

**Location**:
```
D:\code\bigdata-realtime-warehouse-service\bigdata-realtime-warehouse-common\src\main\java\com\fwh\bigdata\realtime\warehouse\common\starrocks
```

**Available utilities**:
- StarRocks connection pool
- Query execution utilities
- JSON parsing utilities
- Logging utilities
- Configuration management

⚠️ **Important**: Always check and reuse existing utilities before creating new ones.

---

## 📚 Documentation

### Reference Documentation

| File | Description |
|------|-------------|
| `references/data_warehouse_layers.md` | ODS/DWD/DWS/ADS layer definitions |
| `references/flink_starrocks_integration.md` | Integration patterns and logging |
| `references/flink_starrocks_type_mapping.md` | Type mapping reference |
| `references/join_optimization.md` | JOIN strategy selection guide |

### Examples

| Example | Description |
|---------|-------------|
| Simple ETL | ODS to DWD with small dimensions |
| Aggregation | DWD to DWS with window functions |
| Large Dimension JOIN | Dimension query with caching |
| Custom Functions | UDF placement and usage |

**📖 See**: `examples/example_usage.md`

---

## 📋 Requirements

| Component | Minimum | Recommended |
|-----------|---------|-------------|
| **Flink** | 1.17 | 1.20+ |
| **StarRocks** | 2.5 | 3.5+ |
| **Kafka** | 0.10 | 2.8+ |
| **Java** | 8 | 11+ |

---

## 🎯 Best Practices

### 1. Code Organization

**⚠️ CRITICAL**: Complex transformation functions must be separated from the main job class.

**✅ ALWAYS SEPARATE**:
- **ProcessFunction** → Always in separate file
- **AggregateFunction** → Always in separate file (in `app/func/`)

**✅ SEPARATE FOR COMPLEX LOGIC**:
- **Map functions** with complex business logic → Separate file
- **Filter functions** with complex conditions → Separate file

**✅ OK TO INLINE**:
- Simple transformations (e.g., JSON parsing)
- Simple field extractions
- Simple conditions

**Example Structure**:
```
app/dwd/order_detail/
├── DwdOrderDetailJob.java                # Main job (clean, 200-300 lines)
├── DwdOrderDetailBean.java               # Data model
├── OrderJoinProcessFunction.java         # ProcessFunction (MUST separate)
├── OrderEnrichMapper.java                # Complex business logic (SEPARATE)
└── StarRocksStreamLoadSink.java          # Sink utility

app/func/
└── OrderAmountAggregateFunction.java     # AggregateFunction (MUST separate)
```

**✅ CORRECT - Complex Logic**:
```java
// OrderJoinProcessFunction.java (separate file for ProcessFunction)
public class OrderJoinProcessFunction extends KeyedProcessFunction<...> {
    @Override
    public void processElement(...) {
        // Complex processing logic with state
    }
}

// DwdOrderDetailJob.java (main job - clean)
DataStream<Result> result = orderStream.process(new OrderJoinProcessFunction());
```

**✅ ALSO CORRECT - Simple Logic**:
```java
// Main job - simple transformation inline is OK
DataStream<OrderBean> parsed = jsonStream
    .map(json -> JSON.parseObject(json, OrderBean.class));

DataStream<Order> activeOrders = orderStream
    .filter(order -> order.getStatus().equals("ACTIVE"));
```

### 2. JOIN Strategy Selection

```java
if (dimensionTableSize < 10000) {
    // Use broadcast stream
    useBroadcastStream();
} else if (dimensionTableSize < 100000) {
    // Use dimension query with cache
    useDimensionQueryWithCache();
} else {
    // Use dimension query without cache
    useDimensionQuery();
}
```

### 3. Checkpoint Configuration

- **Interval**: 1-5 minutes for production
- **Timeout**: 5-10 minutes
- **Mode**: EXACTLY_ONCE
- **Externalized**: RETAIN_ON_CANCELLATION

### 3. Logging Guidelines

- Log all I/O operations with latency
- Use DEBUG for data content
- Use INFO for business events
- Use ERROR for failures with context

### 4. Error Handling

- Use side outputs for failed records
- Implement retry logic (3 retries recommended)
- Log all errors with full context

---

## 🚨 Troubleshooting

### Issue: Memory pressure with broadcast stream

**Solution**: Switch to dimension query with caching, or increase TaskManager memory.

### Issue: High latency with dimension query

**Solution**: Increase cache size, use async query, or optimize StarRocks queries.

### Issue: Stream Load failures

**Solution**: Check label uniqueness, StarRocks load, and network connectivity.

**📖 More**: See `CONSTRAINTS.md` for detailed limitations.

---

## 📖 Learning Path

1. **Start**: Read this README for overview
2. **Understand**: Load `references/data_warehouse_layers.md`
3. **Practice**: Try examples in `examples/example_usage.md`
4. **Deep Dive**: Study `references/join_optimization.md`
5. **Troubleshoot**: Check `CONSTRAINTS.md` for limitations

---

## 🤝 Support

For questions or issues:
1. Check examples in `examples/example_usage.md`
2. Review references in `references/` directory
3. Examine templates in `assets/` directory
4. Read constraints in `CONSTRAINTS.md`

---

## 📜 License

This skill is part of the Bigdata skill collection for real-time data warehouse development.

---

## 🎓 Quick Reference

### Decision Matrix

| Dimension Size | Update Frequency | Recommended Strategy |
|----------------|------------------|---------------------|
| < 1K | Any | Broadcast Stream |
| 1K - 10K | Low (< 1/min) | Broadcast Stream |
| 1K - 10K | High (> 1/min) | Broadcast + CDC or Dimension Query + Cache |
| 10K - 100K | Low | Dimension Query + Cache |
| > 100K | Any | Dimension Query |

### Code Snippets

```java
// Broadcast Stream (CRITICAL: use keyBy + setParallelism(1))
dimensionStream
    .keyBy(dim -> "broadcast_key")
    .setParallelism(1)
    .broadcast(descriptor);

// Dimension Query with Cache
Cache<String, Dimension> cache = CacheBuilder.newBuilder()
    .maximumSize(100000)
    .expireAfterWrite(5, TimeUnit.MINUTES)
    .build();

// Stream Load Sink
StarRocksStreamLoadSink<Bean> sink = new StarRocksStreamLoadSink<>(
    "localhost", 8030, "warehouse", "table", "root", ""
);
```
