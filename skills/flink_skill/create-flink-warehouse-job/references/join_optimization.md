# JOIN Optimization Strategies

## Overview

This document provides guidance on choosing and implementing optimal JOIN strategies for real-time data warehouse projects using Flink and StarRocks.

## JOIN Strategy Selection

### Decision Matrix

| Dimension Table Size | Update Frequency | Latency Requirement | Recommended Strategy |
|---------------------|------------------|---------------------|---------------------|
| < 1K records | Any | Any | Broadcast Stream |
| 1K - 10K records | Low (< 1 update/min) | Any | Broadcast Stream |
| 1K - 10K records | High (> 1 update/min) | Low latency | Broadcast Stream with CDC |
| 1K - 10K records | High (> 1 update/min) | High latency tolerance | Dimension Query with Cache |
| 10K - 100K records | Low (< 1 update/min) | Periodic refresh OK | **Local Cache + Broadcast Trigger** |
| 10K - 100K records | High (> 1 update/min) | Any | Dimension Query with Cache |
| 100K - 500K records | Low (< 1 update/min) | Periodic refresh OK | **Local Cache + Broadcast Trigger** |
| > 100K records | High (> 1 update/min) | Any | Dimension Query |
| > 500K records | Any | Any | Dimension Query |
| 多张 CDC 表同 key 拼宽表（主表+属性表） | Any (CDC) | Real-time | **KeyedState JOIN (Strategy 4) + 懒播种冷启动** |

---

## Strategy 1: Broadcast Stream (广播流)

### When to Use

✅ **Suitable for**:
- Small dimension tables (< 10K records)
- Entire dimension table fits in memory
- Dimension updates are relatively infrequent
- Need lowest possible latency

❌ **Not suitable for**:
- Large dimension tables (> 100K records)
- Limited memory resources
- Very frequent dimension updates (real-time updates)

### Advantages

- **Zero network I/O** during join operation
- **Lowest latency** (microseconds)
- **High throughput** (no external calls)
- **Simple implementation**

### Disadvantages

- **Memory intensive** (all dimension data in memory)
- **Restart required** to refresh dimension data (unless using CDC)
- **Not suitable for large tables**
- **All tasks carry full copy** of broadcast state

### ⚠️ Critical Constraint: Single-threaded Broadcasting

**Problem**: Without proper configuration, broadcast stream events may be processed by multiple TaskManagers simultaneously, leading to:
- Duplicate state updates
- Race conditions
- Inconsistent broadcast state across tasks
- Unnecessary resource consumption

**Solution**: Use `keyBy()` followed by `setParallelism(1)` before broadcasting:

```java
// WRONG: Direct broadcasting (may cause issues)
DataStream<Dimension> dimensionStream = env
    .addSource(kafkaConsumer)
    .map(new DimensionMapFunction())
    .broadcast(dimensionDescriptor); // ⚠️ Multiple tasks may process

// CORRECT: Single-threaded broadcasting
DataStream<Dimension> dimensionStream = env
    .addSource(kafkaConsumer)
    .map(new DimensionMapFunction())
    .keyBy(dimension -> "broadcast_key") // ✅ Single partition
    .setParallelism(1)                    // ✅ Single thread
    .broadcast(dimensionDescriptor);
```

### Implementation

#### Basic Broadcast Stream

```java
// Step 1: Define broadcast state descriptor
MapStateDescriptor<String, Dimension> dimensionDescriptor = 
    new MapStateDescriptor<>(
        "dimension-broadcast",
        BasicTypeInfo.STRING_TYPE_INFO,
        TypeInformation.of(Dimension.class)
    );

// Step 2: Read dimension table from Kafka
DataStream<Dimension> dimensionStream = env
    .addSource(new FlinkKafkaConsumer<>("dim_user_topic", new SimpleStringSchema(), kafkaProps))
    .map(new DimensionMapFunction())
    .keyBy(dimension -> "broadcast_key")
    .setParallelism(1);

// Step 3: Broadcast dimension stream
BroadcastStream<Dimension> broadcastStream = dimensionStream.broadcast(dimensionDescriptor);

// Step 4: Connect and process
DataStream<Result> resultStream = mainStream
    .connect(broadcastStream)
    .process(new BroadcastJoinProcessFunction());
```

#### Broadcast Process Function

```java
public class BroadcastJoinProcessFunction 
    extends BroadcastProcessFunction<MainData, Dimension, Result> {
    
    private final MapStateDescriptor<String, Dimension> dimensionDescriptor;
    
    @Override
    public void processElement(MainData mainData, ReadOnlyContext ctx, Collector<Result> out) {
        ReadOnlyBroadcastState<String, Dimension> state = ctx.getBroadcastState(dimensionDescriptor);
        Dimension dimension = state.get(mainData.getDimensionKey());
        
        if (dimension != null) {
            out.collect(new Result(mainData, dimension));
        }
    }
    
    @Override
    public void processBroadcastElement(Dimension dimension, Context ctx, Collector<Result> out) {
        BroadcastState<String, Dimension> state = ctx.getBroadcastState(dimensionDescriptor);
        state.put(dimension.getKey(), dimension);
    }
}
```

---

## Strategy 2: Dimension Table Query (维表查询)

### When to Use

✅ **Suitable for**:
- Large dimension tables (> 100K records)
- Dimension table doesn't fit in memory
- Need real-time dimension data
- Dimension updates frequently
- Memory resources are limited

❌ **Not suitable for**:
- Extremely high QPS requirements
- Zero-latency requirements
- Network instability

### Advantages

- **No memory pressure**
- **Real-time dimension data** (always latest)
- **Suitable for large tables**
- **Flexible caching strategies**

### Disadvantages

- **Network I/O latency** (milliseconds to hundreds of milliseconds)
- **StarRocks query load**
- **Requires caching strategy** for performance

### Implementation with Caching

```java
public class StarRocksDimensionQuery {
    
    private final Cache<String, Dimension> cache;
    
    public StarRocksDimensionQuery(int cacheSize, long cacheTTLMinutes) {
        this.cache = CacheBuilder.newBuilder()
            .maximumSize(cacheSize)
            .expireAfterWrite(cacheTTLMinutes, TimeUnit.MINUTES)
            .build();
    }
    
    public Dimension queryDimension(String table, String keyColumn, String keyValue) {
        Dimension cached = cache.getIfPresent(keyValue);
        if (cached != null) return cached;
        
        Dimension dimension = queryUtil.queryByKey(table, keyColumn, keyValue);
        if (dimension != null) {
            cache.put(keyValue, dimension);
        }
        return dimension;
    }
}
```

---

## Strategy 3: Local Cache + Broadcast Trigger (本地缓存 + 广播流触发)

### When to Use

✅ **Suitable for**:
- Medium to large dimension tables (10K - 500K records)
- Dimension data needs periodic refresh (not real-time)
- Want the performance benefits of local cache
- Need to avoid checkpoint overhead of Broadcast State
- Dimension data can tolerate refresh interval delay (e.g., 1-5 minutes)
- Memory resources are available for local caching

❌ **Not suitable for**:
- Very small tables that fit well in Broadcast State (< 1K records)
- Requires real-time dimension updates (use CDC trigger instead)
- Very large tables that exceed memory limits (> 1M records)
- Tables requiring complex aggregation that can't be pre-computed

### Advantages

- **Fast lookup** - Local HashMap provides O(1) access time
- **No checkpoint overhead** - Local cache is not included in Flink state
- **Memory efficient** - Only store fields that are actually needed
- **Automatic refresh** - Broadcast trigger updates cache periodically
- **Cold start recovery** - Loads data from database on open()
- **High throughput** - No network I/O during join operation

### Disadvantages

- **Refresh delay** - Data may be stale for up to refresh interval
- **Memory usage** - Full dimension data in memory per TaskManager
- **Lost on failure** - Cache must be rebuilt from database on restart
- **Single-point refresh** - DimBroadcastSource runs with parallelism=1

### Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Flink Job                                    │
│                                                                 │
│  ┌─────────────────────┐       ┌──────────────────────────┐    │
│  │ DimBroadcastSource  │       │    JoinFunction          │    │
│  │  (parallelism=1)    │       │  (parallelism=N)         │    │
│  │                     │       │                          │    │
│  │ ┌─────────────────┐ │       │  ┌─────────────────────┐ │    │
│  │ │Timer (2 min)    │ │ JSON  │  │ Local Cache (HashMap)│ │    │
│  │ │      ↓          │ │ ────► │  │   gateway: Map<K,V>  │ │    │
│  │ │ Query StarRocks │ │Broad- │  │   appDevice: Map<K,V>│ │    │
│  │ │      ↓          │ │ cast  │  └─────────────────────┘ │    │
│  │ │ Serialize JSON  │ │       │           ↓              │    │
│  │ │      ↓          │ │       │  processBroadcastElement │    │
│  │ │ ctx.collect()   │ │       │  → Replace local cache   │    │
│  │ └─────────────────┘ │       │                          │    │
│  └─────────────────────┘       │  processElement          │    │
│                                │  → Lookup from local cache│    │
│  ┌─────────────────────┐       │  → Join with main stream │    │
│  │   Main Stream       │ ────► │                          │    │
│  │  (Kafka source)     │       └──────────────────────────┘    │
│  └─────────────────────┘                                       │
└─────────────────────────────────────────────────────────────────┘
                 │
                 ↓
         ┌──────────────┐
         │  StarRocks   │
         │ (维表数据源)  │
         └──────────────┘
```

### Implementation

#### Step 1: DimBroadcastSource - Periodic Dimension Data Fetcher

```java
/**
 * 维表定时全量刷新 Source
 * 定时从 StarRocks 查询维表数据，广播到下游。
 * 只查询实际使用的字段，减少内存占用。
 */
@SuppressWarnings("deprecation")
public class DimBroadcastSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(DimBroadcastSource.class);

    public static final String TABLE_GATEWAY = "gateway";
    public static final String TABLE_APP_DEVICE = "app_device";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;
    private volatile boolean running = true;
    private transient Connection connection;

    public DimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
        this.envConfig = envConfig;
        this.refreshIntervalMs = refreshIntervalMs;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(),
                envConfig.getStarrocksUsername(),
                envConfig.getStarrocksPassword());
        LOG.info("DimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allTables = new HashMap<>();

                // 1. 加载维表数据 (只查询需要的字段)
                Map<String, JSONObject> gatewayData = loadGatewayAggData();
                allTables.put(TABLE_GATEWAY, gatewayData);

                Map<String, JSONObject> appDeviceData = loadAppDeviceLatestData();
                allTables.put(TABLE_APP_DEVICE, appDeviceData);

                // 2. 序列化并发送
                String jsonStr = JSON.toJSONString(allTables);
                ctx.collect(jsonStr);

                LOG.info("维表广播刷新完成: gateway={} 行, app_device={} 行",
                        gatewayData.size(), appDeviceData.size());

            } catch (Exception e) {
                LOG.error("维表广播刷新失败", e);
                reconnect();
            }

            // 等待下一次刷新 (可中断)
            long slept = 0;
            while (running && slept < refreshIntervalMs) {
                Thread.sleep(Math.min(1000L, refreshIntervalMs - slept));
                slept += 1000;
            }
        }
    }

    /**
     * 加载聚合维表数据 - 只选取需要的字段
     */
    private Map<String, JSONObject> loadGatewayAggData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT account, COUNT(*) AS device_count, " +
                "MAX(installer_id) AS installer_id, MAX(installer_name) AS installer_name " +
                "FROM ods_iot_gateway WHERE account IS NOT NULL GROUP BY account";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String key = rs.getString("account");
                if (key == null || key.isEmpty()) continue;

                JSONObject dim = new JSONObject();
                dim.put("device_count", rs.getInt("device_count"));
                dim.put("installer_id", rs.getObject("installer_id"));
                dim.put("installer_name", rs.getString("installer_name"));
                result.put(key, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 gateway 数据失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 加载取最新记录维表 - 使用 ROW_NUMBER() 窗口函数
     */
    private Map<String, JSONObject> loadAppDeviceLatestData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT email, software_version, opt_device, update_time FROM (" +
                "SELECT email, software_version, opt_device, update_time, " +
                "ROW_NUMBER() OVER (PARTITION BY email ORDER BY update_time DESC) AS rn " +
                "FROM ods_app_deviceinfo WHERE email IS NOT NULL) t WHERE rn = 1";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String key = rs.getString("email");
                if (key == null || key.isEmpty()) continue;

                JSONObject dim = new JSONObject();
                dim.put("software_version", rs.getString("software_version"));
                dim.put("opt_device", rs.getString("opt_device"));
                dim.put("update_time", rs.getString("update_time"));
                result.put(key, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 app_device 数据失败: {}", e.getMessage());
        }
        return result;
    }

    @Override
    public void cancel() { running = false; }

    @Override
    public void close() throws Exception {
        running = false;
        if (connection != null && !connection.isClosed()) connection.close();
    }

    private void reconnect() {
        try {
            if (connection != null && !connection.isClosed()) connection.close();
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(),
                    envConfig.getStarrocksUsername(),
                    envConfig.getStarrocksPassword());
        } catch (Exception e) {
            LOG.error("StarRocks JDBC 重连失败", e);
        }
    }
}
```

#### Step 2: JoinFunction with Local Cache

```java
/**
 * 带本地缓存的 Join 处理函数
 * 
 * 处理逻辑：
 * 1. open(): 冷启动从数据库加载数据到本地缓存
 * 2. processElement(): 从本地缓存查找维度数据进行关联
 * 3. processBroadcastElement(): 接收广播数据，替换本地缓存
 */
public class JoinFunctionWithLocalCache 
    extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(JoinFunctionWithLocalCache.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存广播状态描述符 */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存 */
    private transient Map<String, JSONObject> gatewayLocalCache;
    private transient Map<String, JSONObject> appDeviceLocalCache;

    private static final int COLD_START_MAX_RETRIES = 5;
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public JoinFunctionWithLocalCache(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从数据库加载维表数据到本地缓存
        gatewayLocalCache = loadGatewayDataWithRetry();
        appDeviceLocalCache = loadAppDeviceDataWithRetry();
        LOG.info("冷启动维表加载完成: gateway={} 行, app_device={} 行",
                gatewayLocalCache.size(), appDeviceLocalCache.size());
    }

    private Map<String, JSONObject> loadGatewayDataWithRetry() throws Exception {
        String sql = "SELECT account, COUNT(*) AS device_count, " +
                "MAX(installer_id) AS installer_id, MAX(installer_name) AS installer_name " +
                "FROM ods_iot_gateway WHERE account IS NOT NULL GROUP BY account";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                for (JSONObject row : rows) {
                    String key = row.getString("account");
                    if (key != null && !key.isEmpty()) {
                        JSONObject dim = new JSONObject();
                        dim.put("device_count", row.getInteger("device_count"));
                        dim.put("installer_id", row.get("installer_id"));
                        dim.put("installer_name", row.getString("installer_name"));
                        result.put(key, dim);
                    }
                }
                return result;
            } catch (Exception e) {
                LOG.warn("冷启动加载失败 (attempt {}/{}): {}", attempt, COLD_START_MAX_RETRIES, e.getMessage());
                if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        return new HashMap<>();
    }

    private Map<String, JSONObject> loadAppDeviceDataWithRetry() throws Exception {
        // 类似实现...
        return new HashMap<>();
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        JSONObject message = JSON.parseObject(value);
        JSONObject data = message.getJSONObject("data");
        if (data == null) return;

        String account = data.getString("account");

        // 从本地缓存关联维表
        JSONObject dimGateway = account != null ? gatewayLocalCache.get(account) : null;
        JSONObject dimAppDevice = account != null ? appDeviceLocalCache.get(account) : null;

        // 构建宽表数据
        JSONObject joinedData = new JSONObject();
        joinedData.put("account", account);
        joinedData.put("device_count", dimGateway != null ? dimGateway.getInteger("device_count") : 0);
        joinedData.put("installer_name", dimGateway != null ? dimGateway.getString("installer_name") : null);
        joinedData.put("software_version", dimAppDevice != null ? dimAppDevice.getString("software_version") : null);

        JSONObject result = new JSONObject();
        result.put("op", message.getString("op"));
        result.put("data", joinedData);
        out.collect(result.toJSONString());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        // 接收广播数据，替换本地缓存
        Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                new TypeReference<Map<String, Map<String, JSONObject>>>() {});
        
        if (newData == null) return;

        Map<String, JSONObject> newGatewayData = newData.get(DimBroadcastSource.TABLE_GATEWAY);
        if (newGatewayData != null && !newGatewayData.isEmpty()) {
            gatewayLocalCache = newGatewayData;  // 直接替换
        }

        Map<String, JSONObject> newAppDeviceData = newData.get(DimBroadcastSource.TABLE_APP_DEVICE);
        if (newAppDeviceData != null && !newAppDeviceData.isEmpty()) {
            appDeviceLocalCache = newAppDeviceData;
        }

        LOG.info("本地缓存广播刷新完成: gateway={} 行, app_device={} 行",
                gatewayLocalCache.size(), appDeviceLocalCache.size());
    }

    @Override
    public void close() throws Exception {
        if (gatewayLocalCache != null) gatewayLocalCache.clear();
        if (appDeviceLocalCache != null) appDeviceLocalCache.clear();
    }
}
```

#### Step 3: Job Assembly

```java
public class ExampleJob extends BaseFlinkApp {

    @Override
    public void run() throws Exception {
        // 1. 主流 (Kafka)
        DataStreamSource<String> mainStream = env.addSource(
            KafkaUtils.createConsumer(envConfig, "main_topic", "group_id"));

        // 2. 大维表使用 Local Cache + Broadcast Trigger
        DataStreamSource<String> dimBroadcastSource = env.addSource(
            new DimBroadcastSource(envConfig, 120_000L)); // 2分钟刷新
        dimBroadcastSource.setParallelism(1);  // 单线程执行
        
        BroadcastStream<String> dimLocalCacheBroadcast = 
            dimBroadcastSource.broadcast(JoinFunctionWithLocalCache.DIM_LOCAL_CACHE_STATE_DESC);

        // 3. 连接流并处理
        DataStream<String> resultStream = mainStream
            .connect(dimLocalCacheBroadcast)
            .process(new JoinFunctionWithLocalCache(envConfig));

        // 4. 输出
        resultStream.addSink(new StarRocksSink(envConfig));
    }
}
```

### Key Implementation Details

#### 1. Only Store Needed Fields (只存需要的字段)

```java
// ❌ WRONG: Store entire row
result.put(key, row);

// ✅ CORRECT: Store only needed fields
JSONObject dim = new JSONObject();
dim.put("device_count", row.getInteger("device_count"));
dim.put("installer_name", row.getString("installer_name"));
// Don't store: created_at, updated_at, extra_info, etc.
result.put(key, dim);
```

#### 2. Cold Start with Retry (冷启动带重试)

> 失败处理口径、uid、按 subtask 过滤等通用规则见 `references/cold_start.md`（方案 A + R1~R4）。

```java
for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
    try {
        return queryAndBuildCache(sql);
    } catch (Exception e) {
        LOG.warn("Cold start failed (attempt {}/{})", attempt, COLD_START_MAX_RETRIES);
        if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(RETRY_INTERVAL_MS);
    }
}
return new HashMap<>();  // Empty cache as fallback
```

#### 3. Interruptible Sleep (可中断的等待)

```java
// ❌ WRONG: Single long sleep
Thread.sleep(refreshIntervalMs);

// ✅ CORRECT: Chunked sleep (can be interrupted within 1 second)
long slept = 0;
while (running && slept < refreshIntervalMs) {
    Thread.sleep(Math.min(1000L, refreshIntervalMs - slept));
    slept += 1000;
}
```

#### 4. Replace vs Merge Cache

```java
// Strategy A: Replace entire cache (recommended for full refresh)
gatewayLocalCache = newGatewayData;

// Strategy B: Merge cache (for incremental updates)
gatewayLocalCache.putAll(newGatewayData);
```

### Comparison with Other Strategies

| Aspect | Broadcast State | Dimension Query | Local Cache + Broadcast |
|--------|----------------|-----------------|------------------------|
| Latency | ~10μs | 5-50ms | ~10μs |
| Memory Location | Flink State | External DB | JVM Heap |
| Checkpoint | Yes (overhead) | No | No |
| Recovery | Automatic | N/A | Cold start from DB |
| Data Freshness | Real-time (CDC) | Real-time | Periodic (interval) |
| Suitable Size | < 10K | Any | 10K - 500K |

---

## Strategy 4: Multi-CDC-Stream KeyedState JOIN (多表 CDC 状态 JOIN 拼宽表)

> ⚠️ 本策略的冷启动**必须**按 `references/cold_start.md` 实现（方案 B 懒播种 + R1 维表广播），不要回落到“永久快照兜底”。

### When to Use

✅ **Suitable for**:
- 多张源表来自**同一个 ODS CDC Topic**（Header `source_name` 区分），按同一个关联键（如 `gateway_id`）一对一拼宽表
- 主表或任一属性表变化都要触发宽表重新输出（全 CDC：I/U/D）

❌ **Not suitable for**:
- 右表是不随 key 分区的维表（公司、国家、型号配置等）→ 这类表用 Strategy 3 或广播流，**不能放进 keyBy 流**（cold_start.md R1）
- 一对多关系 → 用 cold_start.md 方案 C

### Architecture

```
ODS Kafka (Header 过滤)
   ├─ 维表 CDC (t_company / 国家 / 型号…) ──► broadcast ───────────────┐
   │                                                                   ▼
   └─ 主表 + 属性表 CDC ──► union(resync) ──► keyBy(gateway_id) ──► KeyedBroadcastProcessFunction
                                                                       ├─ open(): 维表缓存加载(方案A) + 属性表快照加载(方案B)
                                                                       ├─ processElement:
                                                                       │    seedIfNeeded(key)  ← 主表+各属性表一次性播种
                                                                       │    更新对应 MapState → 只查 State 做 JOIN → 输出
                                                                       └─ processBroadcastElement: 更新维表缓存
   ▼
side outputs (每张 DWD 表一个 OutputTag) → StarRocks(__op) + Kafka(Header)
```

### Implementation Skeleton

```java
// Job
BroadcastStream<String> dimCdc = odsStream
        .filter(t -> DIM_TABLES.contains(t.f0))
        .map(t -> t.f0 + "\u0001" + t.f1)
        .broadcast(DIM_STATE_DESC);

SingleOutputStreamOperator<String> routed = odsStream
        .filter(t -> FACT_TABLES.contains(t.f0))   // 只有带 gateway_id 的主表/属性表
        .keyBy(DwdXxxJob::extractGatewayId)
        .connect(dimCdc)
        .process(new XxxWideTableFunction(envConfig))
        .name("Route-Xxx").uid("route-xxx");       // R3

// Function：查找只查 State
private JSONObject lookup(MapState<String, JSONObject> state, String key) throws Exception {
    return state.get(key);                          // ❌ 不要 miss 后回落到快照
}

private void processPropertyTable(Context ctx, String op, JSONObject data, MapState<String, JSONObject> state) throws Exception {
    seedIfNeeded(ctx);                               // 先播种（主表 + 所有属性表）
    String key = data.getString("gateway_id");
    if ("d".equals(op)) state.remove(key); else state.put(key, data);
    JSONObject main = mainTableState.get(key);
    if (main != null) ctx.output(TAG_WIDE, buildOutputMessage("u", doJoin(key, main), null));
}
```

`seedIfNeeded`、加载重试、resync 的完整模板见 `references/cold_start.md`。

### Comparison with Strategy 3

| Aspect | Strategy 3: Local Cache + Broadcast Trigger | Strategy 4: KeyedState JOIN |
|--------|--------------------------------------------|----------------------------|
| 右表更新 | 定时全量刷新 | CDC 实时增量写 State |
| 冷启动 | open() 加载本地缓存（方案 A） | 快照懒播种进 State（方案 B） |
| 数据位置 | JVM Heap | Flink State |
| 触发输出 | 只有事实流触发 | 主表、属性表任一变化都触发 |
| 典型场景 | 事实流 JOIN 慢变维 | 多张 CDC 表拼宽表 |

---

## Performance Comparison

### Latency

| Strategy | Typical Latency | Notes |
|----------|----------------|-------|
| Broadcast Stream | 10-100 μs | Memory lookup only |
| Dimension Query (no cache) | 5-50 ms | Network I/O + query |
| Dimension Query (with cache) | 10 μs (hit) / 5-50 ms (miss) | Depends on hit rate |
| Local Cache + Broadcast | 10-100 μs | Memory lookup only |

### Memory Usage

| Strategy | Memory Usage | Notes |
|----------|-------------|-------|
| Broadcast Stream | High | All data in Flink state × parallelism |
| Dimension Query | Low | No in-memory data |
| Local Cache + Broadcast | High | All data in JVM heap × parallelism |

---

## Decision Checklist

Before implementing JOIN, ask:

- [ ] What is the dimension table size? (< 10K, 10K-500K, > 500K)
- [ ] What is the update frequency? (rare, infrequent, frequent, real-time)
- [ ] What is the latency requirement? (μs, ms, seconds)
- [ ] Do you need real-time dimension data? (yes, no)
- [ ] Can you tolerate periodic refresh delay? (yes, no) → If yes, consider **Local Cache + Broadcast**
- [ ] 是否多张 CDC 表按同一个 key 拼宽表、且作业可能无 checkpoint 启动？ → If yes, use **Strategy 4**，冷启动按 `cold_start.md` 方案 B

Based on answers, choose the appropriate strategy from the decision matrix above.
