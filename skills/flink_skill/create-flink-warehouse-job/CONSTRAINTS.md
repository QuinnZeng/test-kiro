# Constraints and Limitations

> 📋 This document outlines all constraints, limitations, and best practices for using the create-flink-warehouse-job skill.

---

## Table of Contents

- [SQL Support](#sql-support)
- [Data Types](#data-types)
- [JOIN Constraints](#join-constraints)
- [Stream Load Constraints](#stream-load-constraints)
- [Resource Requirements](#resource-requirements)
- [Checkpoint Constraints](#checkpoint-constraints)
- [Kafka Constraints](#kafka-constraints)
- [StarRocks Constraints](#starrocks-constraints)
- [Performance Tuning](#performance-tuning)
- [Compatibility](#compatibility)

---

## SQL Support

### ✅ Supported SQL Features

| Feature | Status | Notes |
|---------|--------|-------|
| SELECT statements | ✅ Supported | Full support |
| INSERT INTO statements | ✅ Supported | Target table required |
| JOIN operations | ✅ Supported | LEFT/RIGHT/INNER/FULL OUTER |
| WHERE clauses | ✅ Supported | Basic conditions |
| GROUP BY aggregations | ✅ Supported | With window functions |
| ORDER BY | ⚠️ Limited | Streaming context only |
| Arithmetic operations | ✅ Supported | +, -, *, / |
| String functions | ✅ Supported | CONCAT, SUBSTRING, UPPER, LOWER, etc. |
| Date/time functions | ✅ Supported | NOW, DATE, YEAR, MONTH, etc. |
| Aggregate functions | ✅ Supported | COUNT, SUM, AVG, MAX, MIN |
| DISTINCT | ✅ Supported | |
| CASE WHEN | ✅ Supported | |
| Custom functions (UDF/UDAF) | ✅ Supported | Place in `app/func/` |

### ❌ Not Supported SQL Features

| Feature | Status | Workaround |
|---------|--------|------------|
| Subqueries in FROM | ❌ Not supported | Flatten the query |
| Window functions (OVER) | ⚠️ Limited | Custom implementation required |
| CTE (WITH clause) | ❌ Not supported | Rewrite without CTE |
| UNION/INTERSECT/EXCEPT | ❌ Not supported | Not applicable for streaming |
| Recursive queries | ❌ Not supported | Not applicable |
| Multi-statement transactions | ❌ Not supported | Not applicable for streaming |

---

## Data Types

### Supported Type Mapping

| Flink Type | StarRocks Type | Support | Notes |
|------------|----------------|---------|-------|
| STRING | VARCHAR | ✅ Full | Max 65533 bytes |
| INT | INT | ✅ Full | 4-byte signed integer |
| BIGINT | BIGINT | ✅ Full | 8-byte signed integer |
| FLOAT | FLOAT | ✅ Full | 4-byte float |
| DOUBLE | DOUBLE | ✅ Full | 8-byte double |
| DECIMAL(p,s) | DECIMAL(p,s) | ✅ Full | Max precision: 38, scale: 18 |
| BOOLEAN | BOOLEAN | ✅ Full | |
| DATE | DATE | ✅ Full | |
| TIMESTAMP | DATETIME | ✅ Full | Format: `yyyy-MM-dd HH:mm:ss` |
| ARRAY<T> | ARRAY<T> | ✅ Full | Serialized as JSON |
| MAP<K,V> | MAP<K,V> | ✅ Full | Serialized as JSON |
| ROW | JSON | ⚠️ Limited | Store as JSON string |

### Type Constraints

| Constraint | Limit | Impact |
|------------|-------|--------|
| Decimal precision | Max 38 | May truncate larger decimals |
| Decimal scale | Max 18 | May lose precision |
| Datetime range | '0001-01-01' to '9999-12-31' | Out-of-range values rejected |
| String length | Max 65533 bytes | Longer strings truncated |
| Array/Map depth | Recommended < 3 levels | Performance degradation |

---

## JOIN Constraints

### Broadcast Stream

⚠️ **CRITICAL CONSTRAINT**: See [Broadcast Stream Parallelism](#broadcast-stream-parallelism)

| Constraint | Limit | Reason |
|------------|-------|--------|
| **Maximum dimension table size** | 10,000 records | Memory limit |
| **Memory requirement** | Table size × parallelism × 2-3x | Overhead factor |
| **Update frequency** | < 1 update per minute | Recommended |
| **Parallelism** | **MUST be 1** | ⚠️ CRITICAL |
| **All tasks** | Carry full copy | Memory consumption |

#### ⚠️ Broadcast Stream Parallelism

**Problem**: Without `keyBy()` + `setParallelism(1)`, multiple TaskManagers may simultaneously process broadcast updates.

**Symptoms**:
- Duplicate state updates
- Race conditions
- Inconsistent broadcast state
- Unnecessary resource consumption

**Solution**:
```java
// ✅ CORRECT
dimensionStream
    .keyBy(dim -> "broadcast_key")  // Single partition
    .setParallelism(1)               // Single thread
    .broadcast(descriptor);

// ❌ WRONG
dimensionStream
    .broadcast(descriptor); // May cause issues
```

**Verification**:
```java
LOG.info("Broadcast state updating - TaskId: {}", 
         ctx.getTaskInfo().getTaskNameWithSubtasks());
```

Expected output: `Broadcast (1/1)` only

---

### Dimension Table Query

| Constraint | Limit | Reason |
|------------|-------|--------|
| **Latency** | 5-50ms per query | Network I/O + query execution |
| **QPS limit** | Limited by StarRocks | Depends on cluster capacity |
| **Cache size** | Recommended < 100,000 entries | Memory limit |
| **Cache TTL** | 1-10 minutes | Balance freshness vs performance |

---

## Stream Load Constraints

### Performance Limits

| Metric | Limit | Notes |
|--------|-------|-------|
| **Throughput** | 10K-100K rows/sec per task | Depends on row size |
| **Batch size** | 1-10,000 records | Larger = better throughput |
| **HTTP connection timeout** | 5-10 seconds | Recommended |
| **HTTP read timeout** | 10-30 seconds | For large batches |
| **Maximum row size** | 10MB per row | Hard limit |
| **Maximum batch size** | 100MB per batch | Hard limit |

### Label Constraints

| Constraint | Requirement | Reason |
|------------|-------------|--------|
| **Label uniqueness** | Must be unique across all tasks | Deduplication |
| **Label format** | `flink_{table}_{timestamp}_{taskId}` | Recommended format |
| **Label retention** | 3 days default | StarRocks configuration |

---

## Resource Requirements

### Memory

| Component | Minimum | Recommended | Notes |
|-----------|---------|-------------|-------|
| **JobManager** | 1GB | 2-4GB | Depends on job complexity |
| **TaskManager** | 2GB per slot | 4-8GB per slot | Depends on state size |
| **Network buffers** | 1GB | 2-4GB | For high-throughput jobs |

### CPU

| Component | Minimum | Recommended | Notes |
|-----------|---------|-------------|-------|
| **Cores per TaskManager** | 2 | 4-8 | Parallel tasks |
| **Total cluster** | 4 cores | 16+ cores | Production deployment |

### Network

| Metric | Minimum | Recommended | Notes |
|--------|---------|-------------|-------|
| **Kafka bandwidth** | Depends on source | 10-100MB/s | Data rate |
| **StarRocks bandwidth** | 10MB/s | 50-100MB/s | Stream Load |
| **Dimension query bandwidth** | 1MB/s | 5-10MB/s | Query frequency |

---

## Checkpoint Constraints

### Configuration Limits

| Parameter | Minimum | Recommended | Maximum |
|-----------|---------|-------------|---------|
| **Checkpoint interval** | 10 seconds | 1-5 minutes | No limit |
| **Checkpoint timeout** | 10 seconds | 5-10 minutes | 30 minutes |
| **Min pause between checkpoints** | 0ms | 100-500ms | 1 second |
| **Max concurrent checkpoints** | 1 | 1 | 1 |

### State Backend

| Backend | Suitable for | Max State Size | Performance |
|---------|--------------|----------------|-------------|
| **HashMapStateBackend** | Small state | < 1GB | Fast |
| **RocksDBStateBackend** | Large state | > 1GB | Slower but scalable |
| **Incremental checkpoint** | Large state | Any | Recommended for large state |

---

## Kafka Constraints

### Offset Management

| Configuration | Recommended | Notes |
|---------------|-------------|-------|
| **Commit mode** | Checkpoint-based | Ensures exactly-once |
| **Auto offset reset** | latest or earliest | Depends on use case |
| **Max poll records** | 500-5000 | Balance latency vs throughput |

### Partition Limits

| Metric | Minimum | Recommended | Maximum |
|--------|---------|-------------|---------|
| **Partitions** | 1 | 3-10x TaskManagers | Limited by resources |

---

## StarRocks Constraints

### Table Requirements

| Table Type | Required For | Notes |
|------------|--------------|-------|
| **Primary key table** | UPSERT operations | Required for updates |
| **Duplicate table** | Append-only operations | Higher performance |
| **Partitioning** | Large tables (> 100M rows) | Recommended |
| **Bucketing** | Primary key tables | Recommended for distribution |

### Query Performance

| Query Type | Expected Latency | Notes |
|------------|------------------|-------|
| **Simple query** | < 10ms | Single table, simple filter |
| **JOIN query** | 10-100ms | Depends on table sizes |
| **Aggregation query** | 10-1000ms | Depends on data volume |

---

## Code Organization Constraints

### Complex Function Separation

⚠️ **CRITICAL CONSTRAINT**: Complex transformation functions MUST be separated from the main job class.

#### Process Functions

| Constraint | Requirement | Reason |
|------------|-------------|--------|
| **Separate class** | All `ProcessFunction` implementations must be in separate Java files | Complex logic, maintainability |
| **Location** | `app/{layer}/{table}/` directory | Same level as main job |
| **Naming** | `{FunctionName}ProcessFunction.java` | Clear naming convention |
| **Implementation** | Must extend `KeyedProcessFunction` or `ProcessFunction` | Flink requirement |

**Example structure**:
```
app/dwd/order_detail/
├── DwdOrderDetailJob.java                # Main job (clean and readable)
├── DwdOrderDetailBean.java               # Data model
├── OrderJoinProcessFunction.java         # Process function for JOIN
├── OrderEnrichProcessFunction.java       # Process function for enrichment
└── StarRocksStreamLoadSink.java          # Reusable sink
```

**✅ CORRECT**:
```java
// OrderJoinProcessFunction.java (separate file)
public class OrderJoinProcessFunction extends KeyedProcessFunction<String, Order, EnrichedOrder> {
    @Override
    public void processElement(Order order, Context ctx, Collector<EnrichedOrder> out) {
        // Complex processing logic with state and timers
    }
}

// DwdOrderDetailJob.java (main job - clean)
DataStream<EnrichedOrder> enrichedStream = orderStream
    .process(new OrderJoinProcessFunction());
```

**❌ WRONG**:
```java
// DwdOrderDetailJob.java (main job - cluttered with complex logic)
DataStream<EnrichedOrder> enrichedStream = orderStream
    .process(new KeyedProcessFunction<String, Order, EnrichedOrder>() {
        @Override
        public void processElement(Order order, Context ctx, Collector<EnrichedOrder> out) {
            // 100+ lines of complex logic with state management
        }
    });
```

#### Aggregation Functions

| Constraint | Requirement | Reason |
|------------|-------------|--------|
| **Separate class** | All `AggregateFunction` implementations must be in separate Java files | Complex logic, reusability |
| **Location** | `app/func/` directory | Dedicated function directory |
| **Naming** | `{FunctionName}AggregateFunction.java` | Clear naming convention |
| **Implementation** | Must implement `AggregateFunction<IN, ACC, OUT>` | Flink requirement |

**Example structure**:
```
app/
├── dws/order_summary/
│   ├── DwsOrderSummaryJob.java          # Main job
│   └── DwsOrderSummaryBean.java         # Data model
└── func/
    ├── OrderAmountAggregateFunction.java    # Custom aggregate function
    └── OrderCountAggregateFunction.java     # Custom aggregate function
```

**✅ CORRECT**:
```java
// OrderAmountAggregateFunction.java (separate file in app/func/)
public class OrderAmountAggregateFunction 
    implements AggregateFunction<Order, Long, Long> {
    @Override
    public Long createAccumulator() { return 0L; }
    
    @Override
    public Long add(Order order, Long accumulator) {
        return accumulator + order.getAmount();
    }
    
    @Override
    public Long getResult(Long accumulator) { return accumulator; }
    
    @Override
    public Long merge(Long a, Long b) { return a + b; }
}

// DwsOrderSummaryJob.java (main job - clean)
SingleOutputStreamOperator<Long> totalAmount = orderStream
    .keyBy(Order::getUserId)
    .aggregate(new OrderAmountAggregateFunction());
```

**❌ WRONG**:
```java
// DwsOrderSummaryJob.java (main job - cluttered)
SingleOutputStreamOperator<Long> totalAmount = orderStream
    .keyBy(Order::getUserId)
    .aggregate(new AggregateFunction<Order, Long, Long>() {
        // 50+ lines of aggregation logic
    });
```

#### Complex Map Functions

| Constraint | Requirement | Reason |
|------------|-------------|--------|
| **Separate class** | Complex map functions with business logic must be in separate Java files | Maintainability, testability |
| **Location** | `app/{layer}/{table}/` directory | Same level as main job |
| **Naming** | `{FunctionName}Mapper.java` | Clear naming convention |
| **Simple maps** | Can be inline with lambda or anonymous class | Simple transformations only |

**Example - When to separate**:
```java
// ❌ TOO COMPLEX for inline - should be separate
orderStream.map(order -> {
    // Complex business logic
    // Multiple conditions
    // Data enrichment
    // External API calls
    // 50+ lines
})

// ✅ CORRECT - separate file for complex logic
// OrderEnrichMapper.java
public class OrderEnrichMapper implements MapFunction<Order, EnrichedOrder> {
    @Override
    public EnrichedOrder map(Order order) throws Exception {
        // Complex business logic here
    }
}

// DwdOrderDetailJob.java
DataStream<EnrichedOrder> result = orderStream.map(new OrderEnrichMapper());
```

**Example - When inline is OK**:
```java
// ✅ OK to inline - simple transformation
DataStream<OrderBean> parsedStream = jsonStream
    .map(json -> JSON.parseObject(json, OrderBean.class));

// ✅ OK to inline - simple field extraction
DataStream<String> userIdStream = orderStream
    .map(order -> order.getUserId());

// ✅ OK to inline - simple filter
DataStream<Order> activeOrders = orderStream
    .filter(order -> order.getStatus().equals("ACTIVE"));
```

#### Complex Filter Functions

| Constraint | Requirement | Reason |
|------------|-------------|--------|
| **Separate class** | Complex filter functions should be in separate Java files | Maintainability |
| **Location** | `app/{layer}/{table}/` directory | Same level as main job |
| **Naming** | `{FunctionName}Filter.java` | Clear naming convention |
| **Simple filters** | Can be inline with lambda | Simple conditions only |

**Example - When to separate**:
```java
// ❌ TOO COMPLEX for inline - should be separate
orderStream.filter(order -> {
    // Complex validation logic
    // Multiple conditions
    // Business rules
    // External data checks
})

// ✅ CORRECT - separate file
// ValidOrderFilter.java
public class ValidOrderFilter implements FilterFunction<Order> {
    @Override
    public boolean filter(Order order) throws Exception {
        // Complex validation logic
    }
}
```

### Main Job Class Constraints

| Constraint | Requirement | Reason |
|------------|-------------|--------|
| **Line count** | Should not exceed 200-300 lines | Maintainability |
| **Responsibilities** | Only orchestration and configuration | Single responsibility |
| **Complex business logic** | Must be in separate function classes | Separation of concerns |
| **Simple transformations** | Can be inline (lambdas, simple anonymous classes) | Readability for simple cases |

### Decision Guide: When to Separate

```
Function Type → Logic Complexity → Decision
│
├─ ProcessFunction → Any complexity → ALWAYS SEPARATE ✅
│
├─ AggregateFunction → Any complexity → ALWAYS SEPARATE ✅
│
├─ MapFunction → Complex business logic → SEPARATE ✅
│              → Simple transformation → INLINE OK ✅
│
├─ FilterFunction → Complex conditions → SEPARATE ✅
│                 → Simple condition → INLINE OK ✅
│
└─ FlatMapFunction → Complex logic → SEPARATE ✅
                   → Simple transformation → INLINE OK ✅
```

### Benefits of Separation

| Benefit | Description |
|---------|-------------|
| **Readability** | Main job class is clean and easy to understand |
| **Reusability** | Functions can be reused across multiple jobs |
| **Testability** | Functions can be unit tested independently |
| **Maintainability** | Changes are localized to specific functions |
| **Debugging** | Easier to locate and fix issues |

---

## Performance Tuning

### High Throughput (> 100K records/second)

**Configuration**:
- Parallelism: 10-50
- Batching: 100-1000 records per batch
- Kafka partitions: 10-50
- Checkpoint interval: 1-5 minutes

**Best practices**:
- Use async I/O for dimension queries
- Optimize network buffers
- Monitor StarRocks load

---

### Low Latency (< 100ms end-to-end)

**Configuration**:
- Parallelism: 1-10
- Batching: None or small batches (10-100)
- Checkpoint interval: 10-30 seconds
- Broadcast stream for small dimensions

**Best practices**:
- Use broadcast stream for dimensions
- Avoid dimension queries or use large cache
- Optimize network buffers
- Use faster state backend

---

### Large State (> 10GB)

**Configuration**:
- State backend: RocksDB
- Incremental checkpoint: Enabled
- TaskManager memory: 8GB+ per slot
- Checkpoint timeout: 10-15 minutes

**Best practices**:
- Enable TTL for old data
- Monitor state size
- Regular cleanup jobs

---

## Compatibility

### Version Requirements

| Component | Minimum | Recommended | Tested |
|-----------|---------|-------------|--------|
| **Flink** | 1.17 | 1.20+ | 1.20 |
| **StarRocks** | 2.5 | 3.5+ | 3.5 |
| **Kafka** | 0.10 | 2.8+ | 2.8 |
| **Java** | 8 | 11+ | 11 |

### Compatibility Matrix

| Flink Version | StarRocks Version | Kafka Version | Java Version | Status |
|---------------|-------------------|---------------|--------------|--------|
| 1.20+ | 3.5+ | 2.8+ | 11+ | ✅ Fully supported |
| 1.17+ | 2.5+ | 0.10+ | 8+ | ✅ Supported |
| < 1.17 | Any | Any | Any | ❌ Not supported |

---

## Summary of Critical Constraints

### ⚠️ Must Follow

1. **Broadcast Stream**: MUST use `keyBy()` + `setParallelism(1)`
2. **Checkpoint**: Enable for exactly-once semantics
3. **Stream Load**: Use unique labels for deduplication
4. **State Size**: Monitor and manage for large state
5. **Memory**: Ensure sufficient memory for broadcast state

### ✅ Best Practices

1. **JOIN strategy**: Match dimension table size to strategy
2. **Checkpoint interval**: Balance latency vs recovery time
3. **Logging**: Include comprehensive logging
4. **Error handling**: Use side outputs for failed records
5. **Monitoring**: Track latency, throughput, and errors

### 🚫 Common Pitfalls

1. **Not using `setParallelism(1)`** for broadcast stream
2. **Insufficient memory** for broadcast state
3. **No checkpointing** enabled
4. **Duplicate labels** for Stream Load
5. **No error handling** for dimension queries

---

## Performance Benchmarks

### Small Dimension Table (< 1K records)

| Metric | Broadcast Stream | Dimension Query |
|--------|------------------|-----------------|
| Latency | 10-100 μs | 5-50 ms |
| Throughput | Highest | Medium |
| Memory | Medium | Low |

### Medium Dimension Table (10K-100K records)

| Metric | Broadcast Stream | Dimension Query + Cache |
|--------|------------------|-------------------------|
| Latency | 10-100 μs | 10 μs (hit) / 5-50 ms (miss) |
| Throughput | Highest | High |
| Memory | High | Medium |

### Large Dimension Table (> 100K records)

| Metric | Dimension Query (no cache) | Dimension Query + Cache |
|--------|----------------------------|-------------------------|
| Latency | 5-50 ms | 10 μs (hit) / 5-50 ms (miss) |
| Throughput | Medium | High |
| Memory | Low | Medium |
