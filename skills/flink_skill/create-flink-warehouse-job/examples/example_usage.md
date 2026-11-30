# Example Usage

This document provides concrete examples of using the create-flink-warehouse-job skill to generate Flink DataStream applications from SQL statements.

## Prerequisite: Job Name Annotation

All generated Flink jobs require the `@FlinkJobName` annotation. Create this annotation class in your common module:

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
    String value();
}
```

## Example 1: Simple ETL (ODS to DWD)

### Input SQL

```sql
INSERT INTO dwd_order_detail
SELECT
    o.order_id,
    o.user_id,
    u.user_name,
    u.user_level,
    o.product_id,
    p.product_name,
    p.category_id,
    c.category_name,
    o.quantity,
    o.amount,
    o.order_time,
    NOW() as create_time,
    NOW() as update_time
FROM ods_mysql_orders o
LEFT JOIN dim_user u ON o.user_id = u.user_id
LEFT JOIN dim_product p ON o.product_id = p.product_id
LEFT JOIN dim_category c ON p.category_id = c.category_id
WHERE o.order_status = 'VALID';
```

### User Interaction

**Skill**: I detected 3 JOIN operations in your SQL:

1. `LEFT JOIN dim_user` - Table: **dim_user**
2. `LEFT JOIN dim_product` - Table: **dim_product**
3. `LEFT JOIN dim_category` - Table: **dim_category**

Let's configure strategy for each dimension table:

---

**Table: dim_user**

Estimated record count? 
**User**: About 5,000 records

**Skill**: 
- Size: 5,000 records (Small)
- **Recommended: Broadcast Stream** ✅
- Reason: Fits in memory, lowest latency

Confirm Broadcast Stream? (y/n):
**User**: y

---

**Table: dim_product**

Estimated record count?
**User**: About 500,000 records

**Skill**:
- Size: 500,000 records (Large)
- **Recommended: Dimension Table Query** ✅
- Reason: Too large for broadcast, will query StarRocks with cache

Confirm Dimension Table Query? (y/n):
**User**: y

Cache configuration:
- Cache size: 100,000 entries
- Cache TTL: 5 minutes
- Cache hit rate expected: 80-90%

---

**Table: dim_category**

Estimated record count?
**User**: About 500 records

**Skill**:
- Size: 500 records (Small)
- **Recommended: Broadcast Stream** ✅
- Reason: Very small, fits in memory

Confirm Broadcast Stream? (y/n):
**User**: y

---

**Final Configuration**:

| Table | Strategy | Configuration |
|-------|----------|---------------|
| dim_user | Broadcast Stream | `.keyBy().setParallelism(1).broadcast()` |
| dim_product | Dimension Query + Cache | Cache: 100K entries, 5min TTL |
| dim_category | Broadcast Stream | `.keyBy().setParallelism(1).broadcast()` |

**Skill**: Generating Flink job with mixed JOIN strategies...

### Generated Output

**1. Bean Class**: `app/dwd/dwd_order_detail/DwdOrderDetailBean.java`

```java
package com.fwh.bigdata.realtime.warehouse.dwd.dwd_order_detail;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;

public class DwdOrderDetailBean implements Serializable {
    
    private static final long serialVersionUID = 1L;
    
    @JsonProperty("order_id")
    private String orderId;
    
    @JsonProperty("user_id")
    private Integer userId;
    
    @JsonProperty("user_name")
    private String userName;
    
    @JsonProperty("user_level")
    private String userLevel;
    
    @JsonProperty("product_id")
    private String productId;
    
    @JsonProperty("product_name")
    private String productName;
    
    @JsonProperty("category_id")
    private String categoryId;
    
    @JsonProperty("category_name")
    private String categoryName;
    
    @JsonProperty("quantity")
    private Integer quantity;
    
    @JsonProperty("amount")
    private BigDecimal amount;
    
    @JsonProperty("order_time")
    private LocalDateTime orderTime;
    
    @JsonProperty("create_time")
    private LocalDateTime createTime;
    
    @JsonProperty("update_time")
    private LocalDateTime updateTime;
    
    // Getters, setters, toString(), toJson(), fromJson()
}
```

**2. Dimension Bean Classes**:

- `app/dwd/dwd_order_detail/DimUserBean.java` (for broadcast)
- `app/dwd/dwd_order_detail/DimCategoryBean.java` (for broadcast)
- `app/dwd/dwd_order_detail/DimProductBean.java` (for dimension query, optional)

**3. Flink Job**: `app/dwd/dwd_order_detail/DwdOrderDetailJob.java`

```java
package com.fwh.bigdata.realtime.warehouse.dwd.dwd_order_detail;

import com.fwh.bigdata.realtime.warehouse.common.annotation.FlinkJobName;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

@FlinkJobName("DwdOrderDetail Job")
public class DwdOrderDetailJob {
    
    private static final Logger LOG = LoggerFactory.getLogger(DwdOrderDetailJob.class);
    
    public static void main(String[] args) throws Exception {
        
        LOG.info("Starting DwdOrderDetailJob with mixed JOIN strategies...");
        
        // Create execution environment
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000);
        
        // Configure Kafka source
        Properties kafkaProps = new Properties();
        kafkaProps.setProperty("bootstrap.servers", "localhost:9092");
        kafkaProps.setProperty("group.id", "dwd_order_detail_group");
        
        FlinkKafkaConsumer<String> kafkaConsumer = new FlinkKafkaConsumer<>(
            "ods_mysql_orders",
            new SimpleStringSchema(),
            kafkaProps
        );
        
        // Read main stream
        DataStream<DwdOrderDetailBean> mainStream = env
            .addSource(kafkaConsumer)
            .process(new ParseOrderProcessFunction());
        
        // ==================== BROADCAST STREAM TABLES ====================
        // dim_user and dim_category: Small tables → Broadcast Stream
        
        MapStateDescriptor<String, DimUserBean> userDescriptor = 
            new MapStateDescriptor<>("dim-user-broadcast", String.class, DimUserBean.class);
        
        MapStateDescriptor<String, DimCategoryBean> categoryDescriptor = 
            new MapStateDescriptor<>("dim-category-broadcast", String.class, DimCategoryBean.class);
        
        // Broadcast dim_user (CRITICAL: keyBy + setParallelism(1))
        BroadcastStream<DimUserBean> userBroadcast = env
            .addSource(new FlinkKafkaConsumer<>("dim_user", new SimpleStringSchema(), kafkaProps))
            .map(new DimUserMapFunction())
            .keyBy(dim -> "broadcast_key") // Single partition
            .setParallelism(1)              // Single thread
            .broadcast(userDescriptor);
        
        // Broadcast dim_category (CRITICAL: keyBy + setParallelism(1))
        BroadcastStream<DimCategoryBean> categoryBroadcast = env
            .addSource(new FlinkKafkaConsumer<>("dim_category", new SimpleStringSchema(), kafkaProps))
            .map(new DimCategoryMapFunction())
            .keyBy(dim -> "broadcast_key") // Single partition
            .setParallelism(1)              // Single thread
            .broadcast(categoryDescriptor);
        
        LOG.info("Broadcast streams created - dim_user, dim_category (parallelism=1)");
        
        // ==================== DIMENSION QUERY TABLE ====================
        // dim_product: Large table → Dimension Query with Cache
        // No need to create broadcast stream, will query in process function
        
        // ==================== CHAIN JOIN OPERATIONS ====================
        
        // Step 1: JOIN with dim_user (broadcast)
        DataStream<DwdOrderDetailBean> joinedWithUser = mainStream
            .connect(userBroadcast)
            .process(new UserJoinProcessFunction(userDescriptor));
        
        LOG.info("JOIN with dim_user (broadcast) completed");
        
        // Step 2: JOIN with dim_category (broadcast)
        DataStream<DwdOrderDetailBean> joinedWithCategory = joinedWithUser
            .connect(categoryBroadcast)
            .process(new CategoryJoinProcessFunction(categoryDescriptor));
        
        LOG.info("JOIN with dim_category (broadcast) completed");
        
        // Step 3: JOIN with dim_product (dimension query)
        DataStream<DwdOrderDetailBean> finalResult = joinedWithCategory
            .keyBy(DwdOrderDetailBean::getProductId)
            .process(new ProductDimensionQueryProcessFunction());
        
        LOG.info("JOIN with dim_product (dimension query) completed");
        
        // Write to StarRocks
        StarRocksStreamLoadSink<DwdOrderDetailBean> sink = new StarRocksStreamLoadSink<>(
            "localhost", 8030, "warehouse", "dwd_order_detail", "root", ""
        );
        
        finalResult.addSink(sink);
        
        LOG.info("StarRocks sink configured");
        
        // Use job name from annotation
        String jobName = DwdOrderDetailJob.class.getAnnotation(FlinkJobName.class).value();
        env.execute(jobName);
    }
    
    // ==================== PROCESS FUNCTIONS ====================
    
    /**
     * User JOIN (Broadcast Stream)
     */
    public static class UserJoinProcessFunction 
        extends BroadcastProcessFunction<DwdOrderDetailBean, DimUserBean, DwdOrderDetailBean> {
        
        private final MapStateDescriptor<String, DimUserBean> descriptor;
        
        public UserJoinProcessFunction(MapStateDescriptor<String, DimUserBean> descriptor) {
            this.descriptor = descriptor;
        }
        
        @Override
        public void processElement(DwdOrderDetailBean bean, ReadOnlyContext ctx, 
                                    Collector<DwdOrderDetailBean> out) {
            ReadOnlyBroadcastState<String, DimUserBean> state = ctx.getBroadcastState(descriptor);
            DimUserBean user = state.get(bean.getUserId());
            
            if (user != null) {
                bean.setUserName(user.getUserName());
                bean.setUserLevel(user.getUserLevel());
            }
            
            out.collect(bean);
        }
        
        @Override
        public void processBroadcastElement(DimUserBean user, Context ctx, 
                                             Collector<DwdOrderDetailBean> out) {
            ctx.getBroadcastState(descriptor).put(user.getUserId(), user);
            LOG.debug("Broadcast state updated - User: {}", user.getUserId());
        }
    }
    
    /**
     * Category JOIN (Broadcast Stream)
     */
    public static class CategoryJoinProcessFunction 
        extends BroadcastProcessFunction<DwdOrderDetailBean, DimCategoryBean, DwdOrderDetailBean> {
        
        private final MapStateDescriptor<String, DimCategoryBean> descriptor;
        
        public CategoryJoinProcessFunction(MapStateDescriptor<String, DimCategoryBean> descriptor) {
            this.descriptor = descriptor;
        }
        
        @Override
        public void processElement(DwdOrderDetailBean bean, ReadOnlyContext ctx, 
                                    Collector<DwdOrderDetailBean> out) {
            ReadOnlyBroadcastState<String, DimCategoryBean> state = ctx.getBroadcastState(descriptor);
            DimCategoryBean category = state.get(bean.getCategoryId());
            
            if (category != null) {
                bean.setCategoryName(category.getCategoryName());
            }
            
            out.collect(bean);
        }
        
        @Override
        public void processBroadcastElement(DimCategoryBean category, Context ctx, 
                                             Collector<DwdOrderDetailBean> out) {
            ctx.getBroadcastState(descriptor).put(category.getCategoryId(), category);
            LOG.debug("Broadcast state updated - Category: {}", category.getCategoryId());
        }
    }
    
    /**
     * Product JOIN (Dimension Query with Cache)
     */
    public static class ProductDimensionQueryProcessFunction 
        extends KeyedProcessFunction<String, DwdOrderDetailBean, DwdOrderDetailBean> {
        
        private transient StarRocksDimensionQuery productQuery;
        
        @Override
        public void open(Configuration parameters) {
            productQuery = new StarRocksDimensionQuery(
                "localhost", 9030, "warehouse", "root", "",
                100000,  // Cache size: 100K entries
                5        // Cache TTL: 5 minutes
            );
        }
        
        @Override
        public void processElement(DwdOrderDetailBean bean, Context ctx, 
                                    Collector<DwdOrderDetailBean> out) {
            long startTime = System.currentTimeMillis();
            
            // Query product dimension
            DimProductBean product = productQuery.queryDimension(
                "dim_product",
                "product_id",
                bean.getProductId()
            );
            
            long latency = System.currentTimeMillis() - startTime;
            
            if (product != null) {
                bean.setProductName(product.getProductName());
                bean.setCategoryId(product.getCategoryId());
                
                LOG.debug("Product dimension query success - ProductId: {}, Latency: {}ms", 
                         bean.getProductId(), latency);
            } else {
                LOG.warn("Product dimension not found - ProductId: {}, Latency: {}ms", 
                        bean.getProductId(), latency);
            }
            
            out.collect(bean);
        }
    }
}
        
        // Write to StarRocks
        StarRocksStreamLoadSink<DwdOrderDetailBean> sink = new StarRocksStreamLoadSink<>(
            "localhost", 8030, "warehouse", "dwd_order_detail", "root", ""
        );
        
        joinedStream.addSink(sink);
        
        // Use job name from annotation
        String jobName = DwdOrderDetailJob.class.getAnnotation(FlinkJobName.class).value();
        env.execute(jobName);
    }
}
```

---

## Example 2: Aggregation (DWD to DWS)

### Input SQL

```sql
INSERT INTO dws_order_summary_daily
SELECT
    DATE(order_time) as order_date,
    category_id,
    category_name,
    COUNT(*) as order_count,
    SUM(amount) as total_amount,
    AVG(amount) as avg_amount,
    COUNT(DISTINCT user_id) as unique_users,
    NOW() as create_time,
    NOW() as update_time
FROM dwd_order_detail
WHERE order_status = 'VALID'
GROUP BY DATE(order_time), category_id, category_name;
```

### User Interaction

**Skill**: This is an aggregation job. No JOIN strategy needed.

### Generated Output

**1. Bean Class**: `app/dws/dws_order_summary_daily/DwsOrderSummaryDailyBean.java`

```java
package com.fwh.bigdata.realtime.warehouse.dws.dws_order_summary_daily;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.LocalDateTime;

public class DwsOrderSummaryDailyBean implements Serializable {
    
    private static final long serialVersionUID = 1L;
    
    @JsonProperty("order_date")
    private LocalDate orderDate;
    
    @JsonProperty("category_id")
    private String categoryId;
    
    @JsonProperty("category_name")
    private String categoryName;
    
    @JsonProperty("order_count")
    private Long orderCount;
    
    @JsonProperty("total_amount")
    private BigDecimal totalAmount;
    
    @JsonProperty("avg_amount")
    private BigDecimal avgAmount;
    
    @JsonProperty("unique_users")
    private Long uniqueUsers;
    
    @JsonProperty("create_time")
    private LocalDateTime createTime;
    
    @JsonProperty("update_time")
    private LocalDateTime updateTime;
    
    // Getters, setters, toString(), toJson(), fromJson()
}
```

**2. Flink Job**: `app/dws/dws_order_summary_daily/DwsOrderSummaryDailyJob.java`

```java
package com.fwh.bigdata.realtime.warehouse.dws.dws_order_summary_daily;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

@FlinkJobName("DwsOrderSummaryDaily Job")
public class DwsOrderSummaryDailyJob {
    
    private static final Logger LOG = LoggerFactory.getLogger(DwsOrderSummaryDailyJob.class);
    
    public static void main(String[] args) throws Exception {
        
        LOG.info("Starting DwsOrderSummaryDailyJob...");
        
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000);
        
        // Read from DWD layer
        DataStream<DwdOrderDetailBean> dwdStream = env
            .addSource(kafkaConsumer)
            .process(new ParseOrderDetailProcessFunction());
        
        // Perform aggregation
        DataStream<DwsOrderSummaryDailyBean> aggregatedStream = dwdStream
            .filter(order -> "VALID".equals(order.getOrderStatus()))
            .keyBy(order -> order.getOrderDate() + "_" + order.getCategoryId())
            .window(TumblingEventTimeWindows.of(Time.days(1)))
            .aggregate(new OrderSummaryAggregator());
        
        // Write to StarRocks
        StarRocksStreamLoadSink<DwsOrderSummaryDailyBean> sink = new StarRocksStreamLoadSink<>(
            "localhost", 8030, "warehouse", "dws_order_summary_daily", "root", ""
        );
        
        aggregatedStream.addSink(sink);
        
        // Use job name from annotation
        String jobName = DwsOrderSummaryDailyJob.class.getAnnotation(FlinkJobName.class).value();
        env.execute(jobName);
    }
    
    /**
     * Aggregator for order summary
     */
    public static class OrderSummaryAggregator 
        implements AggregateFunction<DwdOrderDetailBean, OrderAccumulator, DwsOrderSummaryDailyBean> {
        
        @Override
        public OrderAccumulator createAccumulator() {
            return new OrderAccumulator();
        }
        
        @Override
        public OrderAccumulator add(DwdOrderDetailBean order, OrderAccumulator acc) {
            acc.orderCount++;
            acc.totalAmount = acc.totalAmount.add(order.getAmount());
            acc.uniqueUsers.add(order.getUserId());
            return acc;
        }
        
        @Override
        public DwsOrderSummaryDailyBean getResult(OrderAccumulator acc) {
            DwsOrderSummaryDailyBean result = new DwsOrderSummaryDailyBean();
            result.setOrderCount((long) acc.orderCount);
            result.setTotalAmount(acc.totalAmount);
            result.setAvgAmount(acc.totalAmount.divide(new BigDecimal(acc.orderCount)));
            result.setUniqueUsers((long) acc.uniqueUsers.size());
            result.setCreateTimeNow();
            result.setUpdateTimeNow();
            return result;
        }
        
        @Override
        public OrderAccumulator merge(OrderAccumulator a, OrderAccumulator b) {
            a.orderCount += b.orderCount;
            a.totalAmount = a.totalAmount.add(b.totalAmount);
            a.uniqueUsers.addAll(b.uniqueUsers);
            return a;
        }
    }
}
```

---

## Example 3: Large Dimension Table JOIN

### Input SQL

```sql
INSERT INTO dwd_user_behavior_detail
SELECT
    b.behavior_id,
    b.user_id,
    u.user_name,
    u.user_level,
    u.vip_expire_date,
    b.product_id,
    p.product_name,
    p.brand,
    b.behavior_type,
    b.behavior_time,
    NOW() as create_time
FROM ods_user_behavior b
LEFT JOIN dim_user u ON b.user_id = u.user_id
LEFT JOIN dim_product p ON b.product_id = p.product_id
WHERE b.behavior_type IN ('CLICK', 'PURCHASE');
```

### User Interaction

**Skill**: I detected JOIN operations. Please choose the JOIN strategy:

**User**: dim_user has 10 million records, dim_product has 5 million records. I'll use dimension query with caching.

### Generated Output

**1. Bean Class**: `app/dwd/dwd_user_behavior_detail/DwdUserBehaviorDetailBean.java`

(Similar to Example 1)

**2. Flink Job**: `app/dwd/dwd_user_behavior_detail/DwdUserBehaviorDetailJob.java`

```java
package com.fwh.bigdata.realtime.warehouse.dwd.dwd_user_behavior_detail;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@FlinkJobName("DwdUserBehaviorDetail Job")
public class DwdUserBehaviorDetailJob {
    
    private static final Logger LOG = LoggerFactory.getLogger(DwdUserBehaviorDetailJob.class);
    
    public static void main(String[] args) throws Exception {
        
        LOG.info("Starting DwdUserBehaviorDetailJob...");
        
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(60000);
        
        // Read main stream
        DataStream<DwdUserBehaviorDetailBean> mainStream = env
            .addSource(kafkaConsumer)
            .process(new ParseBehaviorProcessFunction())
            .filter(behavior -> 
                "CLICK".equals(behavior.getBehaviorType()) || 
                "PURCHASE".equals(behavior.getBehaviorType()));
        
        // JOIN with dimension query
        DataStream<DwdUserBehaviorDetailBean> joinedStream = mainStream
            .keyBy(DwdUserBehaviorDetailBean::getUserId)
            .process(new DimensionJoinProcessFunction());
        
        // Write to StarRocks
        StarRocksStreamLoadSink<DwdUserBehaviorDetailBean> sink = new StarRocksStreamLoadSink<>(
            "localhost", 8030, "warehouse", "dwd_user_behavior_detail", "root", ""
        );
        
        joinedStream.addSink(sink);
        
        // Use job name from annotation
        String jobName = DwdUserBehaviorDetailJob.class.getAnnotation(FlinkJobName.class).value();
        env.execute(jobName);
    }
    
    /**
     * Dimension query process function
     */
    public static class DimensionJoinProcessFunction 
        extends KeyedProcessFunction<String, DwdUserBehaviorDetailBean, DwdUserBehaviorDetailBean> {
        
        private transient StarRocksDimensionQuery userQuery;
        private transient StarRocksDimensionQuery productQuery;
        
        @Override
        public void open(Configuration parameters) {
            userQuery = new StarRocksDimensionQuery(
                "localhost", 9030, "warehouse", "root", "", 100000, 10
            );
            productQuery = new StarRocksDimensionQuery(
                "localhost", 9030, "warehouse", "root", "", 100000, 10
            );
        }
        
        @Override
        public void processElement(DwdUserBehaviorDetailBean behavior, 
                                    Context ctx, 
                                    Collector<DwdUserBehaviorDetailBean> out) {
            
            // Query user dimension
            DimUserBean user = userQuery.queryDimension(
                "dim_user", "user_id", behavior.getUserId()
            );
            
            // Query product dimension
            DimProductBean product = productQuery.queryDimension(
                "dim_product", "product_id", behavior.getProductId()
            );
            
            // Populate dimension fields
            if (user != null) {
                behavior.setUserName(user.getUserName());
                behavior.setUserLevel(user.getUserLevel());
                behavior.setVipExpireDate(user.getVipExpireDate());
            }
            
            if (product != null) {
                behavior.setProductName(product.getProductName());
                behavior.setBrand(product.getBrand());
            }
            
            out.collect(behavior);
        }
    }
}
```

---

## Example 4: Custom Function

### Input SQL

```sql
INSERT INTO dwd_order_detail
SELECT
    order_id,
    user_id,
    product_id,
    quantity,
    amount,
    calculate_discount(amount, quantity) as discount_amount,
    format_order_time(order_time) as order_time,
    NOW() as create_time
FROM ods_mysql_orders;
```

### User Interaction

**Skill**: I detected custom functions: `calculate_discount` and `format_order_time`. These will be placed in `app/func/` directory.

### Generated Output

**1. Custom Functions**: `app/func/CalculateDiscountFunction.java`

```java
package com.fwh.bigdata.realtime.warehouse.func;

import org.apache.flink.table.functions.ScalarFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;

public class CalculateDiscountFunction extends ScalarFunction {
    
    private static final Logger LOG = LoggerFactory.getLogger(CalculateDiscountFunction.class);
    
    public BigDecimal eval(BigDecimal amount, Integer quantity) {
        long startTime = System.currentTimeMillis();
        
        // TODO: Implement discount calculation logic
        BigDecimal discount = amount.multiply(new BigDecimal("0.1"));
        
        long latency = System.currentTimeMillis() - startTime;
        LOG.debug("Discount calculated - Amount: {}, Quantity: {}, Discount: {}, Latency: {}μs", 
                 amount, quantity, discount, latency * 1000);
        
        return discount;
    }
}
```

**2. Flink Job**: Includes function registration and usage

```java
// In main job class
public class DwdOrderDetailJob {
    
    public static void main(String[] args) throws Exception {
        // ... environment setup ...
        
        // Register UDF
        StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);
        tableEnv.createTemporaryFunction("calculate_discount", CalculateDiscountFunction.class);
        tableEnv.createTemporaryFunction("format_order_time", FormatOrderTimeFunction.class);
        
        // ... rest of the job ...
    }
}
```

---

## Summary

These examples demonstrate:

1. **Simple ETL** with small dimension tables → Use broadcast stream
2. **Aggregation** jobs → Use window functions
3. **Large dimension tables** → Use dimension query with caching
4. **Custom functions** → Place in `app/func/` directory

All generated code includes:
- Comprehensive logging with latency metrics
- Proper error handling
- StarRocks Stream Load integration
- Checkpoint configuration
- Code organization by data warehouse layers
