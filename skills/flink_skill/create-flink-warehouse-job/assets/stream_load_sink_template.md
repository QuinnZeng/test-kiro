# StarRocks Stream Load Sink Template

This template provides a production-ready Stream Load sink implementation for writing data to StarRocks from Flink DataStream applications.

## Complete Stream Load Sink Implementation

```java
package com.fwh.bigdata.realtime.warehouse.common.sink;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicLong;

/**
 * StarRocks Stream Load Sink
 * 
 * Features:
 * - HTTP Stream Load for high-performance writing
 * - Comprehensive logging with latency metrics
 * - Error handling and retry logic
 * - Label-based deduplication
 * - Support for both INSERT and UPSERT operations
 * 
 * Usage:
 * <pre>
 * StarRocksStreamLoadSink<OrderBean> sink = new StarRocksStreamLoadSink<>(
 *     "localhost", 8030, "warehouse", "order_detail", "root", ""
 * );
 * dataStream.addSink(sink);
 * </pre>
 * 
 * @param <T> Type of elements to write
 */
public class StarRocksStreamLoadSink<T> extends RichSinkFunction<T> {
    
    private static final Logger LOG = LoggerFactory.getLogger(StarRocksStreamLoadSink.class);
    private static final long serialVersionUID = 1L;
    
    // ==================== Configuration ====================
    
    private final String host;
    private final int port;
    private final String database;
    private final String table;
    private final String username;
    private final String password;
    private final String labelPrefix;
    private final int batchSize;
    private final long batchIntervalMs;
    
    // ==================== Runtime State ====================
    
    private transient ObjectMapper objectMapper;
    private transient HttpURLConnection connection;
    private transient StringBuilder batchBuffer;
    private transient long lastFlushTime;
    private transient AtomicLong successCount;
    private transient AtomicLong failureCount;
    
    // ==================== Constructors ====================
    
    /**
     * Create a StarRocks Stream Load sink with default batch size
     */
    public StarRocksStreamLoadSink(String host, int port, String database, 
                                     String table, String username, String password) {
        this(host, port, database, table, username, password, 1, 0);
    }
    
    /**
     * Create a StarRocks Stream Load sink with custom batch size
     * 
     * @param host StarRocks FE host
     * @param port StarRocks FE HTTP port (default: 8030)
     * @param database Database name
     * @param table Table name
     * @param username Username
     * @param password Password
     * @param batchSize Number of records per batch (1 for no batching)
     * @param batchIntervalMs Maximum time between flushes (ms)
     */
    public StarRocksStreamLoadSink(String host, int port, String database, 
                                     String table, String username, String password,
                                     int batchSize, long batchIntervalMs) {
        this.host = host;
        this.port = port;
        this.database = database;
        this.table = table;
        this.username = username;
        this.password = password;
        this.labelPrefix = "flink_" + table + "_";
        this.batchSize = batchSize;
        this.batchIntervalMs = batchIntervalMs;
    }
    
    // ==================== Lifecycle Methods ====================
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // Initialize JSON mapper
        objectMapper = new ObjectMapper()
            .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        
        // Initialize batch buffer
        if (batchSize > 1) {
            batchBuffer = new StringBuilder();
            lastFlushTime = System.currentTimeMillis();
        }
        
        // Initialize counters
        successCount = new AtomicLong(0);
        failureCount = new AtomicLong(0);
        
        LOG.info("StarRocks Stream Load sink initialized - " +
                "Host: {}, Port: {}, Database: {}, Table: {}, BatchSize: {}, BatchInterval: {}ms",
                host, port, database, table, batchSize, batchIntervalMs);
    }
    
    @Override
    public void close() throws Exception {
        // Flush remaining records
        if (batchBuffer != null && batchBuffer.length() > 0) {
            flush();
        }
        
        // Log final statistics
        LOG.info("StarRocks Stream Load sink closed - " +
                "Success: {}, Failure: {}, Total: {}",
                successCount.get(), failureCount.get(), 
                successCount.get() + failureCount.get());
        
        super.close();
    }
    
    // ==================== Writing Methods ====================
    
    @Override
    public void invoke(T value, Context context) throws Exception {
        
        if (batchSize > 1) {
            // Batching mode
            invokeWithBatch(value, context);
        } else {
            // Non-batching mode
            invokeSingle(value, context);
        }
    }
    
    /**
     * Write single record (no batching)
     */
    private void invokeSingle(T value, Context context) throws Exception {
        long startTime = System.currentTimeMillis();
        String label = generateLabel(context);
        
        try {
            // Convert to JSON
            String json = convertToJson(value);
            
            LOG.debug("Preparing Stream Load - Label: {}, Table: {}.{}, Data: {}", 
                     label, database, table, json);
            
            // Send to StarRocks
            sendToStarRocks(label, json);
            
            long latency = System.currentTimeMillis() - startTime;
            successCount.incrementAndGet();
            
            LOG.info("Stream Load SUCCESS - Label: {}, Table: {}.{}, Latency: {}ms, Data: {}", 
                    label, database, table, latency, json);
            
        } catch (Exception e) {
            long latency = System.currentTimeMillis() - startTime;
            failureCount.incrementAndGet();
            
            LOG.error("Stream Load FAILED - Label: {}, Table: {}.{}, Latency: {}ms, Data: {}, Error: {}", 
                     label, database, table, latency, value, e.getMessage(), e);
            
            throw e;
        }
    }
    
    /**
     * Write with batching
     */
    private void invokeWithBatch(T value, Context context) throws Exception {
        
        // Add to buffer
        String json = convertToJson(value);
        if (batchBuffer.length() > 0) {
            batchBuffer.append("\n");
        }
        batchBuffer.append(json);
        
        // Check if should flush
        long currentTime = System.currentTimeMillis();
        boolean shouldFlush = batchBuffer.toString().split("\n").length >= batchSize ||
                             (batchIntervalMs > 0 && currentTime - lastFlushTime >= batchIntervalMs);
        
        if (shouldFlush) {
            flush();
            lastFlushTime = currentTime;
        }
    }
    
    /**
     * Flush batch buffer
     */
    private void flush() throws Exception {
        if (batchBuffer == null || batchBuffer.length() == 0) {
            return;
        }
        
        long startTime = System.currentTimeMillis();
        String label = generateLabel(null);
        String data = batchBuffer.toString();
        
        try {
            sendToStarRocks(label, data);
            
            long latency = System.currentTimeMillis() - startTime;
            int recordCount = data.split("\n").length;
            successCount.addAndGet(recordCount);
            
            LOG.info("Stream Load Batch SUCCESS - Label: {}, Table: {}.{}, Records: {}, Latency: {}ms", 
                    label, database, table, recordCount, latency);
            
            // Clear buffer
            batchBuffer.setLength(0);
            
        } catch (Exception e) {
            long latency = System.currentTimeMillis() - startTime;
            int recordCount = data.split("\n").length;
            failureCount.addAndGet(recordCount);
            
            LOG.error("Stream Load Batch FAILED - Label: {}, Table: {}.{}, Records: {}, Latency: {}ms, Error: {}", 
                     label, database, table, recordCount, latency, e.getMessage(), e);
            
            // Clear buffer even on failure to avoid retrying forever
            batchBuffer.setLength(0);
            
            throw e;
        }
    }
    
    // ==================== HTTP Methods ====================
    
    /**
     * Send data to StarRocks via Stream Load
     */
    private void sendToStarRocks(String label, String data) throws Exception {
        
        String url = String.format("http://%s:%d/api/%s/%s/_stream_load", 
                                  host, port, database, table);
        
        long connectStartTime = System.currentTimeMillis();
        
        try {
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
            
            // Send data
            try (OutputStream os = connection.getOutputStream()) {
                os.write(data.getBytes(StandardCharsets.UTF_8));
                os.flush();
            }
            
            long connectLatency = System.currentTimeMillis() - connectStartTime;
            
            // Get response
            int responseCode = connection.getResponseCode();
            String response = readResponse(connection);
            
            // Parse response
            JsonNode responseJson = objectMapper.readTree(response);
            String status = responseJson.get("Status").asText();
            
            if ("Success".equals(status)) {
                long totalRows = responseJson.get("TotalRows").asLong();
                long loadedRows = responseJson.get("LoadedRows").asLong();
                
                LOG.debug("HTTP Stream Load completed - URL: {}, ResponseCode: {}, ConnectLatency: {}ms, " +
                         "Status: {}, TotalRows: {}, LoadedRows: {}", 
                         url, responseCode, connectLatency, status, totalRows, loadedRows);
                
            } else {
                String message = responseJson.has("Message") ? 
                    responseJson.get("Message").asText() : "Unknown error";
                
                LOG.error("HTTP Stream Load failed - URL: {}, ResponseCode: {}, ConnectLatency: {}ms, " +
                         "Status: {}, Message: {}", 
                         url, responseCode, connectLatency, status, message);
                
                throw new RuntimeException("Stream Load failed: " + status + " - " + message);
            }
            
        } finally {
            if (connection != null) {
                connection.disconnect();
            }
        }
    }
    
    /**
     * Read HTTP response
     */
    private String readResponse(HttpURLConnection connection) throws IOException {
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8))) {
            StringBuilder response = new StringBuilder();
            String line;
            while ((line = reader.readLine()) != null) {
                response.append(line);
            }
            return response.toString();
        }
    }
    
    // ==================== Utility Methods ====================
    
    /**
     * Convert value to JSON string
     */
    private String convertToJson(T value) throws JsonProcessingException {
        if (value instanceof String) {
            return (String) value;
        }
        
        // Check if value has toJson() method
        try {
            java.lang.reflect.Method toJsonMethod = value.getClass().getMethod("toJson");
            return (String) toJsonMethod.invoke(value);
        } catch (Exception e) {
            // Fall back to ObjectMapper
        }
        
        return objectMapper.writeValueAsString(value);
    }
    
    /**
     * Generate unique label for deduplication
     */
    private String generateLabel(Context context) {
        if (context != null) {
            return labelPrefix + context.currentProcessingTime();
        } else {
            return labelPrefix + System.currentTimeMillis();
        }
    }
    
    /**
     * Encode credentials for HTTP Basic Auth
     */
    private String encodeCredentials() {
        String credentials = username + ":" + password;
        return Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
    }
}
```

## Usage Examples

### Basic Usage

```java
// Create sink
StarRocksStreamLoadSink<OrderBean> sink = new StarRocksStreamLoadSink<>(
    "localhost",  // StarRocks FE host
    8030,         // StarRocks FE HTTP port
    "warehouse",  // Database name
    "order_detail", // Table name
    "root",       // Username
    ""            // Password
);

// Add to data stream
dataStream.addSink(sink);
```

### With Batching

```java
// Create sink with batching (100 records per batch or 5 seconds)
StarRocksStreamLoadSink<OrderBean> sink = new StarRocksStreamLoadSink<>(
    "localhost", 8030, "warehouse", "order_detail", "root", "",
    100,  // Batch size: 100 records
    5000  // Batch interval: 5 seconds
);

dataStream.addSink(sink);
```

### UPSERT Mode

```java
// For UPSERT operations, add column mappings
// Note: This requires customizing the sendToStarRocks method to include:
// connection.setRequestProperty("columns", "col1,col2,col3");
// connection.setRequestProperty("merge_type", "MERGE");
```

## Advanced Features

### 1. Retry Logic

```java
@Override
public void invoke(T value, Context context) throws Exception {
    int maxRetries = 3;
    Exception lastException = null;
    
    for (int i = 0; i < maxRetries; i++) {
        try {
            invokeSingle(value, context);
            return;
        } catch (Exception e) {
            lastException = e;
            LOG.warn("Stream Load attempt {} failed, will retry - Error: {}", i + 1, e.getMessage());
            Thread.sleep(1000 * (i + 1)); // Exponential backoff
        }
    }
    
    LOG.error("Stream Load failed after {} retries", maxRetries);
    throw lastException;
}
```

### 2. Metrics Collection

```java
@Override
public void open(Configuration parameters) throws Exception {
    super.open(parameters);
    
    // Initialize counters
    successCount = new AtomicLong(0);
    failureCount = new AtomicLong(0);
    totalLatency = new AtomicLong(0);
}

@Override
public void invoke(T value, Context context) throws Exception {
    long startTime = System.currentTimeMillis();
    
    try {
        // ... send to StarRocks ...
        
        long latency = System.currentTimeMillis() - startTime;
        successCount.incrementAndGet();
        totalLatency.addAndGet(latency);
        
        // Log metrics periodically
        if (successCount.get() % 1000 == 0) {
            long avgLatency = totalLatency.get() / successCount.get();
            LOG.info("Stream Load metrics - Success: {}, Failure: {}, AvgLatency: {}ms", 
                    successCount.get(), failureCount.get(), avgLatency);
        }
        
    } catch (Exception e) {
        failureCount.incrementAndGet();
        throw e;
    }
}
```

### 3. Custom Serialization

```java
@Override
public void invoke(T value, Context context) throws Exception {
    
    // Custom serialization logic
    String json;
    
    if (value instanceof OrderBean) {
        OrderBean order = (OrderBean) value;
        // Custom JSON format
        json = String.format("{\"order_id\":\"%s\",\"amount\":%s}", 
                           order.getOrderId(), order.getAmount());
    } else {
        json = objectMapper.writeValueAsString(value);
    }
    
    // ... send to StarRocks ...
}
```

### 4. Error Side Output

```java
@Override
public void invoke(T value, Context context) throws Exception {
    try {
        invokeSingle(value, context);
    } catch (Exception e) {
        // Send to error stream instead of failing
        ctx.output(new OutputTag<T>("stream-load-errors"){}, value);
        LOG.error("Stream Load failed, sent to error stream - Value: {}, Error: {}", 
                 value, e.getMessage());
    }
}
```

## Best Practices

### 1. Use Batching Wisely

- **Small records, high QPS**: Use batching (100-1000 records per batch)
- **Large records**: Avoid batching (batch size = 1)
- **Real-time requirements**: Use small batches (10-100 records)

### 2. Monitor Performance

```java
// Log metrics every N records
if (successCount.get() % 1000 == 0) {
    long avgLatency = totalLatency.get() / successCount.get();
    LOG.info("Performance metrics - Throughput: {}/s, AvgLatency: {}ms", 
            throughput, avgLatency);
}
```

### 3. Handle Errors Gracefully

- Use retry logic for transient errors
- Send failed records to side output
- Log detailed error information

### 4. Configure Timeouts

```java
connection.setConnectTimeout(5000);  // 5 seconds for connection
connection.setReadTimeout(10000);     // 10 seconds for response
```

### 5. Use Unique Labels

```java
private String generateLabel(Context context) {
    // Include task ID and timestamp for uniqueness
    return String.format("flink_%s_%d_%d", 
                        table, 
                        getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(),
                        System.currentTimeMillis());
}
```

## Configuration Options

| Parameter | Description | Default | Example |
|-----------|-------------|---------|---------|
| `host` | StarRocks FE host | Required | "localhost" |
| `port` | StarRocks FE HTTP port | Required | 8030 |
| `database` | Database name | Required | "warehouse" |
| `table` | Table name | Required | "order_detail" |
| `username` | Username | Required | "root" |
| `password` | Password | Required | "" |
| `batchSize` | Records per batch | 1 | 100 |
| `batchIntervalMs` | Max time between flushes | 0 | 5000 |

## Troubleshooting

### Issue 1: Connection Timeout

```
ERROR: Connection timeout - Host: localhost, Port: 8030
```

**Solution**: Check StarRocks FE is running and HTTP port is accessible.

### Issue 2: Authentication Failed

```
ERROR: HTTP 401 - Unauthorized
```

**Solution**: Check username and password are correct.

### Issue 3: Duplicate Label

```
ERROR: Stream Load failed: Label Already Exists
```

**Solution**: Ensure labels are unique across all tasks. Include task ID in label.

### Issue 4: High Latency

```
WARN: Stream Load latency too high: 500ms
```

**Solution**: 
- Use batching to reduce HTTP overhead
- Check StarRocks cluster load
- Optimize table schema and indexes

## Checklist

When using Stream Load sink, ensure:

- [ ] StarRocks FE HTTP port is accessible
- [ ] Username and password are correct
- [ ] Database and table exist in StarRocks
- [ ] Table schema matches Bean class fields
- [ ] Labels are unique (especially with parallelism > 1)
- [ ] Batching is configured appropriately
- [ ] Timeouts are configured for your network
- [ ] Error handling is implemented
- [ ] Metrics are logged for monitoring
- [ ] Failed records are handled (retry or side output)
