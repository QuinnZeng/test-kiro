# Flink + StarRocks Integration

## Overview

This document provides comprehensive guidance on integrating Flink with StarRocks for real-time data warehouse projects, including dimension table queries, Stream Load writing, and logging best practices.

## Dimension Table Query Patterns

### Option 1: Broadcast Stream (广播流)

**Use Case**: Small dimension tables (e.g., < 10,000 records)

**Advantages**:
- No network I/O during join
- Highest performance
- Suitable for frequently changing small tables

**Disadvantages**:
- Memory intensive for large tables
- All dimension data must fit in memory
- Requires restart to refresh dimension data

**Implementation**:

```java
// Step 1: Read dimension table as broadcast stream
DataStream<Dimension> dimensionStream = env
    .addSource(new FlinkKafkaConsumer<>(
        "dimension_topic",
        new SimpleStringSchema(),
        kafkaProps
    ))
    .map(json -> parseDimension(json)); // Parse to dimension object

// Step 2: Create broadcast state descriptor
MapStateDescriptor<String, Dimension> dimensionDescriptor = 
    new MapStateDescriptor<>(
        "dimension-broadcast",
        Types.STRING,
        Types.POJO(Dimension.class)
    );

// Step 3: Broadcast the dimension stream
BroadcastStream<Dimension> broadcastDimensionStream = 
    dimensionStream.broadcast(dimensionDescriptor);

// Step 4: Connect main stream with broadcast stream
DataStream<Result> resultStream = mainStream
    .connect(broadcastDimensionStream)
    .process(new BroadcastProcessFunction<MainData, Dimension, Result>() {
        
        private static final Logger LOG = LoggerFactory.getLogger(BroadcastProcessFunction.class);
        
        @Override
        public void processElement(MainData value, ReadOnlyContext ctx, Collector<Result> out) {
            long startTime = System.currentTimeMillis();
            
            // Read from broadcast state
            ReadOnlyBroadcastState<String, Dimension> state = 
                ctx.getBroadcastState(dimensionDescriptor);
            
            Dimension dimension = state.get(value.getKey());
            
            if (dimension != null) {
                Result result = joinMainWithDimension(value, dimension);
                long latency = System.currentTimeMillis() - startTime;
                
                LOG.debug("Broadcast join completed - Key: {}, Latency: {}μs, MainData: {}, Dimension: {}", 
                         value.getKey(), latency * 1000, value, dimension);
                
                out.collect(result);
            } else {
                LOG.warn("Dimension not found for key: {}, MainData: {}", 
                        value.getKey(), value);
            }
        }
        
        @Override
        public void processBroadcastElement(Dimension value, Context ctx, Collector<Result> out) {
            // Update broadcast state
            ctx.getBroadcastState(dimensionDescriptor).put(value.getKey(), value);
            
            LOG.info("Broadcast state updated - Key: {}, Dimension: {}", 
                    value.getKey(), value);
        }
    });
```

**Logging Pattern**:
- Log state updates in `processBroadcastElement`
- Log join completion with latency in `processElement`
- Log warnings for missing dimension data
- Use DEBUG level for detailed data, INFO for state updates

---

### Option 2: Dimension Table Query (维表查询)

**Use Case**: Large dimension tables (e.g., > 100,000 records)

**Advantages**:
- No memory pressure
- Real-time dimension data
- Suitable for large dimension tables

**Disadvantages**:
- Network I/O for each query
- Higher latency
- May need caching strategy

**Implementation**:

```java
public class StarRocksDimensionQuery {
    
    private static final Logger LOG = LoggerFactory.getLogger(StarRocksDimensionQuery.class);
    
    private final String host;
    private final int port;
    private final String database;
    private final String username;
    private final String password;
    
    // Cache with TTL (optional)
    private final Cache<String, Dimension> cache;
    
    public StarRocksDimensionQuery(String host, int port, String database, 
                                     String username, String password) {
        this.host = host;
        this.port = port;
        this.database = database;
        this.username = username;
        this.password = password;
        
        // Initialize cache (e.g., Guava Cache with 5-minute TTL)
        this.cache = CacheBuilder.newBuilder()
            .expireAfterWrite(5, TimeUnit.MINUTES)
            .maximumSize(10000)
            .build();
    }
    
    public Dimension queryDimension(String tableName, String keyColumn, String keyValue) {
        long startTime = System.currentTimeMillis();
        
        // Check cache first
        Dimension cached = cache.getIfPresent(keyValue);
        if (cached != null) {
            long latency = System.currentTimeMillis() - startTime;
            LOG.debug("Cache hit - Key: {}, Latency: {}μs", keyValue, latency * 1000);
            return cached;
        }
        
        // Query StarRocks
        String sql = String.format("SELECT * FROM %s WHERE %s = '%s'", 
                                  tableName, keyColumn, keyValue);
        
        try {
            // Use封装好的 StarRocks query utility
            Dimension dimension = executeQuery(sql);
            
            long latency = System.currentTimeMillis() - startTime;
            LOG.info("Dimension query completed - Table: {}, Key: {}, Latency: {}ms, Dimension: {}", 
                    tableName, keyValue, latency, dimension);
            
            // Cache the result
            cache.put(keyValue, dimension);
            
            return dimension;
            
        } catch (Exception e) {
            long latency = System.currentTimeMillis() - startTime;
            LOG.error("Dimension query failed - Table: {}, Key: {}, Latency: {}ms, Error: {}", 
                     tableName, keyValue, latency, e.getMessage(), e);
            return null;
        }
    }
    
    private Dimension executeQuery(String sql) {
        // TODO: Implement using封装好的 utility from common module
        // Reference: D:\code\bigdata-realtime-warehouse-service\bigdata-realtime-warehouse-common\src\main\java\com\fwh\bigdata\realtime\warehouse\common\starrocks
        return null;
    }
}

// Usage in ProcessFunction
public class DimensionJoinProcessFunction extends KeyedProcessFunction<String, MainData, Result> {
    
    private transient StarRocksDimensionQuery dimensionQuery;
    
    @Override
    public void open(Configuration parameters) {
        dimensionQuery = new StarRocksDimensionQuery(
            "starrocks-host", 9030, "warehouse", "root", ""
        );
    }
    
    @Override
    public void processElement(MainData value, Context ctx, Collector<Result> out) {
        Dimension dimension = dimensionQuery.queryDimension(
            "dim_user", "user_id", value.getUserId()
        );
        
        if (dimension != null) {
            Result result = joinMainWithDimension(value, dimension);
            out.collect(result);
        }
    }
}
```

**Logging Pattern**:
- Log cache hits with DEBUG level
- Log query completion with latency with INFO level
- Log query failures with ERROR level
- Include table name, key, latency, and dimension details

---

## Stream Load Writing

### Implementation with Comprehensive Logging

```java
public class StarRocksStreamLoadSink<T> extends RichSinkFunction<T> {
    
    private static final Logger LOG = LoggerFactory.getLogger(StarRocksStreamLoadSink.class);
    
    private final String host;
    private final int port;
    private final String database;
    private final String table;
    private final String username;
    private final String password;
    private final String labelPrefix;
    
    private transient HttpURLConnection connection;
    private transient ObjectMapper objectMapper;
    
    public StarRocksStreamLoadSink(String host, int port, String database, 
                                     String table, String username, String password) {
        this.host = host;
        this.port = port;
        this.database = database;
        this.table = table;
        this.username = username;
        this.password = password;
        this.labelPrefix = "flink_" + table + "_";
    }
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        objectMapper = new ObjectMapper();
        LOG.info("StarRocks Stream Load sink initialized - Host: {}, Port: {}, Database: {}, Table: {}", 
                host, port, database, table);
    }
    
    @Override
    public void invoke(T value, Context context) throws Exception {
        long startTime = System.currentTimeMillis();
        String label = labelPrefix + System.currentTimeMillis() + "_" + context.currentProcessingTime();
        
        try {
            // Convert to JSON
            String json = objectMapper.writeValueAsString(value);
            
            LOG.debug("Preparing Stream Load - Label: {}, Table: {}.{}, Data: {}", 
                     label, database, table, json);
            
            // Build URL
            String url = String.format("http://%s:%d/api/%s/%s/_stream_load", 
                                      host, port, database, table);
            
            // Create connection
            connection = (HttpURLConnection) new URL(url).openConnection();
            connection.setRequestMethod("PUT");
            connection.setRequestProperty("Content-Type", "application/json");
            connection.setRequestProperty("Authorization", "Basic " + encodeCredentials());
            connection.setRequestProperty("label", label);
            connection.setRequestProperty("format", "json");
            connection.setRequestProperty("strip_outer_array", "true");
            connection.setDoOutput(true);
            connection.setConnectTimeout(5000);
            connection.setReadTimeout(10000);
            
            long connectStartTime = System.currentTimeMillis();
            
            // Send data
            try (OutputStream os = connection.getOutputStream()) {
                os.write(json.getBytes("UTF-8"));
                os.flush();
            }
            
            long connectLatency = System.currentTimeMillis() - connectStartTime;
            
            // Get response
            int responseCode = connection.getResponseCode();
            String response = readResponse(connection);
            
            long totalLatency = System.currentTimeMillis() - startTime;
            
            // Parse response
            JsonNode responseJson = objectMapper.readTree(response);
            String status = responseJson.get("Status").asText();
            
            if ("Success".equals(status)) {
                LOG.info("Stream Load SUCCESS - Label: {}, Table: {}.{}, ResponseCode: {}, ConnectLatency: {}ms, TotalLatency: {}ms, Data: {}", 
                        label, database, table, responseCode, connectLatency, totalLatency, json);
            } else {
                LOG.error("Stream Load FAILED - Label: {}, Table: {}.{}, Status: {}, Response: {}, Data: {}", 
                         label, database, table, status, response, json);
            }
            
        } catch (Exception e) {
            long latency = System.currentTimeMillis() - startTime;
            LOG.error("Stream Load EXCEPTION - Label: {}, Table: {}.{}, Latency: {}ms, Data: {}, Error: {}", 
                     label, database, table, latency, value, e.getMessage(), e);
            throw e;
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }
    
    private String encodeCredentials() {
        String credentials = username + ":" + password;
        return Base64.getEncoder().encodeToString(credentials.getBytes());
    }
    
    private String readResponse(HttpURLConnection connection) throws IOException {
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(connection.getInputStream()))) {
            StringBuilder response = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                response.append(line);
            }
            return response.toString();
        }
    }
}
```

**Logging Pattern**:
- Log initialization with connection details
- Log data preparation with DEBUG level
- Log HTTP call details (URL, method, headers) with DEBUG level
- Log success with INFO level (include label, latency, data)
- Log failures with ERROR level (include label, status, response, data)
- Log exceptions with ERROR level (include full stack trace)
- Always include latency metrics

---

## Logging Best Practices

### Log Levels

- **TRACE**: Detailed execution flow (use sparingly)
- **DEBUG**: 
  - Detailed data content
  - Cache operations
  - HTTP call details
  - Internal state changes
- **INFO**:
  - Job lifecycle events (start, checkpoint, complete)
  - Business-level operations (joins, aggregations)
  - Performance metrics (latency, throughput)
  - State updates
- **WARN**:
  - Recoverable errors
  - Missing dimension data
  - Performance degradation
  - Deprecated API usage
- **ERROR**:
  - Failures (Stream Load, queries, parsing)
  - Unrecoverable errors
  - Exceptions with stack trace

### Log Format

```
{Operation} {Status} - {Key}: {Value}, {Key}: {Value}, ...
```

**Examples**:
```
INFO  Stream Load SUCCESS - Label: flink_orders_123456, Table: dwd.order_detail, Latency: 45ms, Data: {...}
INFO  Dimension query completed - Table: dim_user, Key: user_123, Latency: 12ms, Dimension: {...}
DEBUG Cache hit - Key: user_123, Latency: 50μs
ERROR Stream Load FAILED - Label: flink_orders_123456, Table: dwd.order_detail, Status: Fail, Error: Duplicate label
```

### Performance Considerations

1. **Use StringBuilder** for log message construction
2. **Avoid toString()** for large objects in DEBUG logs (check log level first)
3. **Use parameterized logging** when possible:
   ```java
   LOG.info("Query completed - Table: {}, Key: {}, Latency: {}ms", table, key, latency);
   ```
4. **Measure and log latency** for all I/O operations
5. **Include request context** (labels, IDs) for traceability

### Common Logging Patterns

```java
// Operation start
LOG.info("Starting {} operation for table: {}", operation, table);

// Operation with latency
long startTime = System.currentTimeMillis();
// ... perform operation ...
long latency = System.currentTimeMillis() - startTime;
LOG.info("Operation {} completed - Table: {}, Latency: {}ms", operation, table, latency);

// Data processing
LOG.debug("Processing record - Key: {}, Data: {}", key, data);

// Error with context
LOG.error("Operation {} failed - Table: {}, Key: {}, Error: {}", 
         operation, table, key, e.getMessage(), e);
```

---

## Code Reusability

### Reusing封装好的 Utilities

Before implementing new utilities, always check the common module:

```
D:\code\bigdata-realtime-warehouse-service\bigdata-realtime-warehouse-common\src\main\java\com\fwh\bigdata\realtime\warehouse\common\starrocks
```

**Common Utilities to Reuse**:
- StarRocks connection pool
- Query execution utilities
- Stream Load utilities
- JSON parsing utilities
- Logging utilities
- Configuration management

**Example**:

```java
// Instead of implementing your own query utility
public class MyJob {
    
    // BAD: Creating new utility
    private void queryDimension() {
        // Implement query logic from scratch
    }
    
    // GOOD: Reusing existing utility
    private void queryDimension() {
        StarRocksQueryUtil queryUtil = new StarRocksQueryUtil(config);
        Dimension dim = queryUtil.queryByKey("dim_user", "user_id", "123");
    }
}
```

---

## Summary

1. **Choose JOIN strategy** based on dimension table size:
   - Broadcast: < 10K records
   - Dimension query: > 100K records
   - With cache: 10K - 100K records

2. **Use Stream Load** for writing to StarRocks (not JDBC)

3. **Add comprehensive logging**:
   - Log all I/O operations with latency
   - Log data content at DEBUG level
   - Log business events at INFO level
   - Log errors with context at ERROR level

4. **Reuse封装好的 utilities** from common module

5. **Follow logging best practices** for maintainability and debugging
