# Flink to StarRocks Type Mapping

## Overview

This document provides the type mapping between Flink SQL/DataStream and StarRocks to ensure proper data serialization and deserialization.

## Basic Type Mapping

| Flink Type | Flink SQL | StarRocks Type | Java Type | Notes |
|------------|-----------|----------------|-----------|-------|
| `Types.STRING` | STRING | VARCHAR | `java.lang.String` | Variable-length string |
| `Types.BOOLEAN` | BOOLEAN | BOOLEAN | `java.lang.Boolean` | Boolean value |
| `Types.BYTE` | TINYINT | TINYINT | `java.lang.Byte` | 1-byte signed integer |
| `Types.SHORT` | SMALLINT | SMALLINT | `java.lang.Short` | 2-byte signed integer |
| `Types.INT` | INT | INT | `java.lang.Integer` | 4-byte signed integer |
| `Types.LONG` | BIGINT | BIGINT | `java.lang.Long` | 8-byte signed integer |
| `Types.FLOAT` | FLOAT | FLOAT | `java.lang.Float` | 4-byte single-precision floating point |
| `Types.DOUBLE` | DOUBLE | DOUBLE | `java.lang.Double` | 8-byte double-precision floating point |
| `Types.DECIMAL` | DECIMAL(p,s) | DECIMAL(p,s) | `java.math.BigDecimal` | Fixed-point decimal |
| `Types.LOCAL_DATE` | DATE | DATE | `java.time.LocalDate` | Date (year, month, day) |
| `Types.LOCAL_TIME` | TIME | - | `java.time.LocalTime` | StarRocks doesn't support TIME type |
| `Types.LOCAL_DATETIME` | TIMESTAMP | DATETIME | `java.time.LocalDateTime` | Timestamp without timezone |
| `Types.INSTANT` | TIMESTAMP_LTZ | DATETIME | `java.time.Instant` | Timestamp with timezone |

## Complex Type Mapping

| Flink Type | Flink SQL | StarRocks Type | Java Type | Notes |
|------------|-----------|----------------|-----------|-------|
| `Types.ARRAY(T)` | ARRAY<T> | ARRAY<T> | `T[]` | Array type |
| `Types.MAP(K,V)` | MAP<K,V> | MAP<K,V> | `java.util.Map<K,V>` | Map type |
| `Types.ROW(...)` | ROW<...> | - | `org.apache.flink.types.Row` | StarRocks doesn't support ROW in table, use JSON instead |
| - | - | JSON | `java.lang.String` | JSON string in StarRocks |

## Date and Time Handling

### Flink to StarRocks

```java
// Flink LocalDateTime -> StarRocks DATETIME
LocalDateTime flinkDateTime = LocalDateTime.of(2024, 1, 1, 12, 30, 45);
String starrocksDateTime = flinkDateTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
// Result: "2024-01-01 12:30:45"

// Flink LocalDate -> StarRocks DATE
LocalDate flinkDate = LocalDate.of(2024, 1, 1);
String starrocksDate = flinkDate.format(DateTimeFormatter.ofPattern("yyyy-MM-dd"));
// Result: "2024-01-01"

// Flink Instant -> StarRocks DATETIME
Instant flinkInstant = Instant.parse("2024-01-01T12:30:45Z");
String starrocksDateTime = LocalDateTime.ofInstant(flinkInstant, ZoneId.systemDefault())
    .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
// Result: "2024-01-01 20:30:45" (depends on timezone)
```

### StarRocks to Flink

```java
// StarRocks DATETIME -> Flink LocalDateTime
String starrocksDateTime = "2024-01-01 12:30:45";
LocalDateTime flinkDateTime = LocalDateTime.parse(starrocksDateTime, 
    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

// StarRocks DATE -> Flink LocalDate
String starrocksDate = "2024-01-01";
LocalDate flinkDate = LocalDate.parse(starrocksDate, 
    DateTimeFormatter.ofPattern("yyyy-MM-dd"));
```

## Decimal Handling

```java
// Flink Decimal
Types.DECIMAL(10, 2); // Precision: 10, Scale: 2

// Java BigDecimal
BigDecimal decimal = new BigDecimal("12345.67");

// StarRocks DECIMAL(10, 2) can store: -99999999.99 to 99999999.99
```

## Array Handling

```java
// Flink Array
Types.ARRAY(Types.STRING);

// Java String array
String[] array = {"a", "b", "c"};

// StarRocks ARRAY<VARCHAR>
// JSON representation: ["a", "b", "c"]
String jsonArray = objectMapper.writeValueAsString(array);
```

## Map Handling

```java
// Flink Map
Types.MAP(Types.STRING, Types.INT);

// Java Map
Map<String, Integer> map = new HashMap<>();
map.put("a", 1);
map.put("b", 2);

// StarRocks MAP<VARCHAR, INT>
// JSON representation: {"a":1, "b":2}
String jsonMap = objectMapper.writeValueAsString(map);
```

## JSON Handling

Since StarRocks supports JSON type (from version 2.5+), complex structures can be stored as JSON strings.

```java
// Complex object -> JSON string for StarRocks
public class OrderDetail {
    private String orderId;
    private List<Item> items;
    private Map<String, String> metadata;
}

// Convert to JSON string
OrderDetail order = new OrderDetail();
String jsonString = objectMapper.writeValueAsString(order);

// Store in StarRocks JSON column
// StarRocks can query JSON fields using: order->>'orderId', order->'items'
```

## Nullable Handling

### Flink

- All basic types can be nullable by default
- Use `Types.OBJECT_ARRAY(T)` instead of `Types.PRIMITIVE_ARRAY(T)` for nullable arrays

### StarRocks

- All columns can be NULL by default
- Use `NOT NULL` constraint to enforce non-null

## Type Conversion Best Practices

### 1. Explicit Type Conversion

```java
// Good: Explicit conversion
public class OrderBean {
    private String orderId;
    private Integer userId;  // Nullable integer
    private BigDecimal amount;
    private LocalDateTime orderTime;
    
    // Convert to StarRocks format for Stream Load
    public String toJson() {
        Map<String, Object> map = new HashMap<>();
        map.put("order_id", orderId);
        map.put("user_id", userId);  // Can be null
        map.put("amount", amount);
        map.put("order_time", orderTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        return objectMapper.writeValueAsString(map);
    }
}
```

### 2. Handle Timezones Carefully

```java
// Recommended: Use Instant for timestamp with timezone
Types.INSTANT; // TIMESTAMP_LTZ in Flink SQL

// When writing to StarRocks DATETIME
Instant instant = Instant.now();
LocalDateTime localDateTime = LocalDateTime.ofInstant(instant, ZoneId.of("UTC+8"));
String starrocksDateTime = localDateTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
```

### 3. Decimal Precision

```java
// Flink
Types.DECIMAL(38, 18); // Max precision: 38, Max scale: 18

// StarRocks
DECIMAL(38, 9); // Max precision: 38, Max scale: varies

// Recommendation: Keep precision <= 38 and scale <= 9 for compatibility
```

## Common Type Conversion Patterns

### Pattern 1: String to Other Types

```java
public class TypeConverter {
    
    public static Integer toInteger(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            LOG.warn("Failed to parse integer: {}", value);
            return null;
        }
    }
    
    public static BigDecimal toDecimal(String value, int precision, int scale) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            BigDecimal decimal = new BigDecimal(value);
            return decimal.setScale(scale, RoundingMode.HALF_UP);
        } catch (NumberFormatException e) {
            LOG.warn("Failed to parse decimal: {}", value);
            return null;
        }
    }
    
    public static LocalDateTime toDateTime(String value) {
        if (value == null || value.isEmpty()) {
            return null;
        }
        try {
            return LocalDateTime.parse(value, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        } catch (DateTimeParseException e) {
            LOG.warn("Failed to parse datetime: {}", value);
            return null;
        }
    }
}
```

### Pattern 2: Bean to JSON for Stream Load

```java
public abstract class BaseBean {
    
    protected static final ObjectMapper objectMapper = new ObjectMapper()
        .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
        .setDateFormat(new SimpleDateFormat("yyyy-MM-dd HH:mm:ss"));
    
    public String toJson() {
        try {
            return objectMapper.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            LOG.error("Failed to serialize bean to JSON", e);
            return "{}";
        }
    }
}
```

## Validation Checklist

When defining a Bean class, verify:

1. **Type Compatibility**: Ensure Flink type matches StarRocks type
2. **Null Handling**: Decide which fields can be null
3. **Decimal Precision**: Check precision and scale match
4. **Datetime Format**: Use correct format string for StarRocks
5. **Array/Map**: Properly serialize to JSON for StarRocks
6. **Field Naming**: Use snake_case for StarRocks columns (automatically handled by JSON serialization with `@JsonProperty`)

## Example Bean with Annotations

```java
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
    
    @JsonProperty("amount")
    private BigDecimal amount;
    
    @JsonProperty("order_time")
    private LocalDateTime orderTime;
    
    @JsonProperty("items")
    private String itemsJson; // Store complex structure as JSON string
    
    // Getters, setters, toString()
    
    public String toJson() {
        // Use Jackson ObjectMapper
        return objectMapper.writeValueAsString(this);
    }
}
```

## Summary

1. **Use appropriate Flink types** that map to StarRocks types
2. **Handle null values** explicitly in conversion
3. **Format datetime correctly** for StarRocks (`yyyy-MM-dd HH:mm:ss`)
4. **Serialize complex types** (ARRAY, MAP) as JSON strings
5. **Validate decimal precision** to avoid overflow
6. **Use Jackson annotations** to control JSON serialization
7. **Add logging** for type conversion errors
