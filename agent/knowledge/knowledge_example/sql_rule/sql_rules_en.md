# FleetView 2.0 Data Warehouse SQL Writing Rules

> **Database**: StarRocks  
> **Schema**: fwh_bigdata  
> **Version**: 1.0  
> **Last Updated**: 2026-10-13  
> **Applicable Domains**: Customer Domain, Operation Domain

---

## Table of Contents

- [Security Rules](#security-rules)
- [Performance Rules](#performance-rules)
- [StarRocks Dialect Features](#starrocks-dialect-features)
- [Customer Domain Specific Rules](#customer-domain-specific-rules)
- [Operation Domain Specific Rules](#operation-domain-specific-rules)
- [Common Time Range Expressions](#common-time-range-expressions)
- [Error Handling Tips](#error-handling-tips)

---

## Security Rules

> **Level Description**: CRITICAL = Must follow, HIGH = Strongly recommended, MEDIUM = Recommended, LOW = Optional

### SEC_001: Prohibit Data Modification Statements

**Level**: CRITICAL

**Rule**: Only SELECT queries are allowed. INSERT/UPDATE/DELETE/DROP/TRUNCATE/ALTER and other data modification operations are prohibited.

**Check**: SQL must start with SELECT and not contain dangerous keywords

**Forbidden Keywords**:
- INSERT
- UPDATE
- DELETE
- DROP
- TRUNCATE
- ALTER
- CREATE
- GRANT
- REVOKE

---

### SEC_002: Prohibit Unconditional Full Table Scan on Large Tables

**Level**: HIGH

**Rule**: Queries on large tables (data volume > 100,000) must have WHERE conditions or LIMIT restrictions

**Check**: Detect whether there is a WHERE clause or LIMIT clause

**Large Tables**:
- dwd_customer_push_message_detail_si
- dwd_operation_third_ota_order_detail_si
- dwd_operation_firmware_order_detail_si

**Example**:
```sql
-- ❌ Wrong Example
SELECT * FROM dwd_customer_push_message_detail_si

-- ✅ Correct Example
SELECT * FROM dwd_customer_push_message_detail_si 
WHERE creation_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
LIMIT 1000
```

---

### SEC_003: Time Range Queries Must Have Defined Boundaries

**Level**: HIGH

**Rule**: Queries involving time fields must have explicit time boundaries to avoid scanning all historical data

**Check**: Time queries need start and end time conditions

**Time Fields**:
- create_time
- creation_time
- update_time
- stat_date
- register_date
- consent_date
- feedback_time
- opt_time
- upgrade_time

**Example**:
```sql
-- ❌ Wrong Example
SELECT * FROM dws_operation_order_agg_dd_si WHERE order_type = 'firmware'

-- ✅ Correct Example
SELECT * FROM dws_operation_order_agg_dd_si 
WHERE order_type = 'firmware'
  AND stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
```

---

## Performance Rules

### PERF_001: Add LIMIT to Query Results

**Level**: MEDIUM

**Rule**: Add LIMIT 1000 by default to prevent response timeout due to too much returned data

| Parameter | Value |
|-----------|-------|
| **Default Limit** | 1000 |
| **Maximum Limit** | 10000 |

**Example**:
```sql
SELECT user_id, account, country
FROM dwd_customer_user_detail_si
WHERE status = 1
LIMIT 1000
```

---

### PERF_002: Prefer Aggregate Tables

**Level**: MEDIUM

**Rule**: For statistical queries, prefer DWS/ADS layer aggregate tables and avoid directly querying DWD detail tables

**Recommended Mapping**:
| Scenario | Recommended Table |
|----------|-------------------|
| User Statistics | dws_customer_user_agg_si |
| Site Statistics | dws_customer_site_agg_si |
| Message Statistics | dws_customer_push_message_agg_dd_si |
| Order Statistics | dws_operation_order_agg_dd_si |
| Operation Log Statistics | dws_operation_device_oplog_agg_dd_si |
| Operation Overview | ads_operation_overview_dd_si |
| Customer Overview | ads_customer_overview_dd_si |

**Example**:
```sql
-- ❌ Not Recommended: Direct aggregation on detail table
SELECT country, COUNT(DISTINCT user_id) as user_count
FROM dwd_customer_user_detail_si
GROUP BY country

-- ✅ Recommended: Use aggregate table
SELECT country, SUM(user_count) as user_count
FROM dws_customer_user_agg_si
GROUP BY country
```

---

### PERF_003: Filter Before JOIN on Large Tables

**Level**: MEDIUM

**Rule**: When JOINing large tables, filter in subqueries first to reduce the amount of data in the JOIN

**Example**:
```sql
-- ✅ Recommended
SELECT t.*, s.site_name
FROM (
  SELECT * FROM dwd_customer_push_message_detail_si 
  WHERE creation_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
) t
LEFT JOIN dwd_customer_site_detail_si s ON t.gateway_id = s.gateway_id

-- ❌ Not Recommended
SELECT t.*, s.site_name
FROM dwd_customer_push_message_detail_si t
LEFT JOIN dwd_customer_site_detail_si s ON t.gateway_id = s.gateway_id
WHERE t.creation_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
```

---

### PERF_004: Avoid SELECT *

**Level**: LOW

**Rule**: Explicitly specify required fields, avoid using SELECT * to reduce data transfer volume

**Example**:
```sql
-- ❌ Not Recommended
SELECT * FROM dwd_customer_user_detail_si

-- ✅ Recommended
SELECT user_id, account, country, status, registration_time
FROM dwd_customer_user_detail_si
```

---

### PERF_005: Use Partition Fields for Filtering

**Level**: MEDIUM

**Rule**: For time-partitioned tables, prefer using partition field (stat_date) for filtering

**Partitioned Tables**:
| Table Name | Partition Key |
|------------|---------------|
| dws_operation_order_agg_dd_si | stat_date |
| dws_operation_device_oplog_agg_dd_si | stat_date |
| dws_operation_upgrade_err_agg_si | stat_date |
| dws_customer_push_message_agg_dd_si | stat_date |
| dws_customer_user_register_trend_dd_si | stat_date |
| ads_operation_overview_dd_si | stat_date |
| ads_customer_overview_dd_si | stat_date |

**Example**:
```sql
-- ✅ Recommended: Use partition field
SELECT * FROM dws_operation_order_agg_dd_si
WHERE stat_date >= '2026-10-01' AND stat_date < '2026-11-01'

-- ❌ Not Recommended: Without partition field
SELECT * FROM dws_operation_order_agg_dd_si
WHERE order_type = 'firmware'
```

---

## StarRocks Dialect Features

### DIAL_001: Use DATE_TRUNC for Date Truncation

**Syntax**: `DATE_TRUNC('unit', date_column)`

**Supported Units**: second, minute, hour, day, week, month, quarter, year

**Example**:
```sql
-- Get first day of this month
DATE_TRUNC('month', CURRENT_DATE())

-- Get first day of this week
DATE_TRUNC('week', CURRENT_DATE())

-- Group by month
SELECT DATE_TRUNC('month', stat_date) as month, SUM(order_count)
FROM dws_operation_order_agg_dd_si
GROUP BY DATE_TRUNC('month', stat_date)
```

---

### DIAL_002: Use DATE_ADD/DATE_SUB for Date Arithmetic

**Syntax**: 
- `DATE_ADD(date, INTERVAL n unit)`
- `DATE_SUB(date, INTERVAL n unit)`

**Supported Units**: DAY, WEEK, MONTH, YEAR, HOUR, MINUTE, SECOND

**Example**:
```sql
-- 7 days ago
DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)

-- 1 month later
DATE_ADD(CURRENT_DATE(), INTERVAL 1 MONTH)

-- Query data from last 30 days
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
```

---

### DIAL_003: Use CONCAT for String Concatenation

**Syntax**: `CONCAT(str1, str2, ...)`

**Example**:
```sql
-- ✅ Correct
SELECT CONCAT(first_name, ' ', last_name) as full_name
FROM dwd_customer_user_detail_si

-- ❌ Avoid
SELECT first_name || ' ' || last_name as full_name
```

---

### DIAL_004: Use IFNULL or COALESCE for Null Handling

**Syntax**: 
- `IFNULL(expr, default_value)`
- `COALESCE(expr1, expr2, ..., default_value)`

**Example**:
```sql
-- Single default value
SELECT IFNULL(country, 'Unknown') as country
FROM dwd_customer_user_detail_si

-- Multiple fallback values
SELECT COALESCE(province, city, country, 'Unknown') as location
FROM dwd_customer_site_detail_si

-- Prevent NULL in numeric calculations
SELECT IFNULL(success_count, 0) / NULLIF(device_count, 0) as success_rate
FROM dws_operation_order_agg_dd_si
```

---

### DIAL_005: Keep Decimals in Percentage Calculations

**Rule**: Use ROUND to keep specified decimal places when calculating percentages, use 100.0 to avoid integer division

**Example**:
```sql
-- Calculate success rate percentage with 2 decimal places
SELECT 
  order_type,
  ROUND(SUM(success_count) * 100.0 / NULLIF(SUM(device_count), 0), 2) as success_rate_pct
FROM dws_operation_order_agg_dd_si
GROUP BY order_type

-- Calculate proportion
SELECT 
  country,
  user_count,
  ROUND(user_count * 100.0 / SUM(user_count) OVER(), 2) as percentage
FROM dws_customer_user_agg_si
```

---

### DIAL_006: Use DATE_FORMAT for Date Formatting

**Syntax**: `DATE_FORMAT(date, format)`

**Common Formats**:
| Format | Example Output |
|--------|----------------|
| %Y-%m-%d | 2026-10-13 |
| %Y-%m | 2026-10 |
| %Y | 2026 |
| %m | 10 |
| %d | 13 |
| %H:%i:%s | 14:30:00 |
| %Y-%m-%d %H:%i:%s | 2026-10-13 14:30:00 |

**Example**:
```sql
-- Format as year-month-day
SELECT DATE_FORMAT(creation_time, '%Y-%m-%d') as date
FROM dwd_customer_push_message_detail_si

-- Group by month
SELECT DATE_FORMAT(stat_date, '%Y-%m') as month, SUM(order_count)
FROM dws_operation_order_agg_dd_si
GROUP BY DATE_FORMAT(stat_date, '%Y-%m')
```

---

### DIAL_007: Use CASE WHEN for Conditional Aggregation

**Example**:
```sql
-- Count different statuses
SELECT 
  SUM(CASE WHEN result = 1 THEN 1 ELSE 0 END) as success_count,
  SUM(CASE WHEN result = 0 THEN 1 ELSE 0 END) as fail_count,
  SUM(CASE WHEN result = -1 THEN 1 ELSE 0 END) as in_progress_count
FROM dwd_operation_device_oplog_si

-- Calculate conditional proportion
SELECT 
  ROUND(SUM(CASE WHEN is_demo = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as formal_user_pct
FROM dwd_customer_user_detail_si
```

---

### DIAL_008: Use Window Functions for Ranking and Cumulative

**Example**:
```sql
-- Ranking
SELECT 
  country,
  user_count,
  ROW_NUMBER() OVER(ORDER BY user_count DESC) as rank_no
FROM dws_customer_user_agg_si

-- Month-over-month calculation
SELECT 
  stat_date,
  daily_register_count,
  LAG(daily_register_count, 1, 0) OVER(ORDER BY stat_date) as prev_day_count,
  daily_register_count - LAG(daily_register_count, 1, 0) OVER(ORDER BY stat_date) as growth
FROM ads_customer_overview_dd_si

-- Cumulative sum
SELECT 
  stat_date,
  daily_register_count,
  SUM(daily_register_count) OVER(ORDER BY stat_date) as cumulative_count
FROM ads_customer_overview_dd_si
```

---

### DIAL_009: Use LIKE or REGEXP for String Matching

**Example**:
```sql
-- LIKE fuzzy matching
SELECT * FROM dwd_customer_user_detail_si
WHERE account LIKE '%@gmail.com'

-- REGEXP regular expression matching
SELECT * FROM dwd_customer_user_detail_si
WHERE account REGEXP '^[a-z]+@'
```

---

## Customer Domain Specific Rules

### CUST_001: Exclude Demo Users

**Rule**: When counting formal user data, Demo users (is_demo=1) need to be excluded

**Example**:
```sql
SELECT COUNT(DISTINCT user_id) as real_user_count
FROM dwd_customer_user_detail_si
WHERE is_demo = 0
```

---

### CUST_002: Distinguish Site Source

**Rule**: When counting site data, distinguish between formal sites and pre-created sites

**Example**:
```sql
-- Only count formal sites
SELECT COUNT(DISTINCT site_pk) as formal_site_count
FROM dwd_customer_site_detail_si
WHERE site_source = 'formal'

-- Count separately
SELECT 
  site_source,
  COUNT(DISTINCT site_pk) as site_count
FROM dwd_customer_site_detail_si
GROUP BY site_source
```

---

### CUST_003: Consider Send Status for Message Statistics

**Rule**: When calculating message read rate, the denominator should be sent messages (send_status=1)

**Example**:
```sql
SELECT 
  ROUND(SUM(read_count) * 100.0 / NULLIF(SUM(send_count), 0), 2) as read_rate
FROM dws_customer_push_message_agg_dd_si
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
```

---

### CUST_004: Distinguish User Types

**Rule**: Distinguish between end users (ter_user) and admin users (man_user), they are in different tables

| Table Name | Description |
|------------|-------------|
| dwd_customer_user_detail_si | End users (APP users) |
| dwd_customer_man_user_detail_si | Admin users (installers, distributors, etc.) |

---

### CUST_005: Consent Status is String Type

**Rule**: consent_status field is string type, values are 'Agree' or 'Reject'

**Example**:
```sql
SELECT 
  SUM(CASE WHEN consent_status = 'Agree' THEN 1 ELSE 0 END) as agree_count,
  SUM(CASE WHEN consent_status = 'Reject' THEN 1 ELSE 0 END) as reject_count
FROM dwd_customer_consent_record_detail_si
```

---

## Operation Domain Specific Rules

### OPR_001: Order Type Filtering

**Rule**: When querying order data, use the order_type field to distinguish different types of orders

**Order Types**:
| order_type | Description |
|------------|-------------|
| firmware | Firmware upgrade order |
| third_ota | Third-party OTA order |
| ahub | Ahub upgrade order |
| control | Control order |
| debug | Debug order |
| dpt_send | Diagnostic parameter send order |

**Example**:
```sql
-- Query firmware upgrade orders
SELECT * FROM dws_operation_order_agg_dd_si
WHERE order_type = 'firmware'

-- Query all upgrade type orders
SELECT * FROM dws_operation_order_agg_dd_si
WHERE order_type IN ('firmware', 'third_ota', 'ahub')
```

---

### OPR_002: Upgrade Result Status Codes

**Rule**: Firmware upgrade result (result) is integer type, note the meaning of different values

**Status Codes**:
| Code | Description |
|------|-------------|
| 0 | Pending |
| 1 | Upgrading |
| 2 | Success |
| 3 | Failed |
| 4 | Timeout |

**Example**:
```sql
-- Count success and failure
SELECT 
  SUM(CASE WHEN result = 2 THEN 1 ELSE 0 END) as success_count,
  SUM(CASE WHEN result IN (3, 4) THEN 1 ELSE 0 END) as fail_count
FROM dwd_operation_firmware_order_detail_si
```

---

### OPR_003: Third-party OTA Status is String Type

**Rule**: Third-party OTA status field is string type, and the same code means different things under different ota_source values ('2' = failed for ahub, success for third_ota). Always use status_desc ('成功' = success, '失败' = failed) to determine success/failure

**Example**:
```sql
SELECT
  ota_source,
  SUM(CASE WHEN status_desc = '成功' THEN 1 ELSE 0 END) as success_count,
  SUM(CASE WHEN status_desc = '失败' THEN 1 ELSE 0 END) as fail_count
FROM dwd_operation_third_ota_order_detail_si
WHERE create_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY ota_source
```

---

### OPR_004: Operation Result Status Codes

**Rule**: Device operation result (result) has three states

**Status Codes**:
| Code | Description |
|------|-------------|
| -1 | In Progress |
| 0 | Failed |
| 1 | Success |

**Example**:
```sql
-- Calculate operation success rate
SELECT 
  opt_records_type_desc,
  COUNT(*) as total,
  SUM(CASE WHEN result = 1 THEN 1 ELSE 0 END) as success,
  ROUND(SUM(CASE WHEN result = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate
FROM dwd_operation_device_oplog_si
WHERE result != -1  -- Exclude in-progress records
GROUP BY opt_records_type_desc
```

---

### OPR_005: Distinguish Upgrade Source

**Rule**: When counting upgrade errors, distinguish between firmware and third_ota sources

**Example**:
```sql
SELECT 
  upgrade_source,
  err_code,
  SUM(fail_count) as total_fails
FROM dws_operation_upgrade_err_agg_si
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY upgrade_source, err_code
ORDER BY total_fails DESC
```

---

## Common Time Range Expressions

### Today
```sql
WHERE DATE(column) = CURRENT_DATE()
```

### Yesterday
```sql
WHERE stat_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
```

### This Week
```sql
WHERE stat_date >= DATE_TRUNC('week', CURRENT_DATE())
```

### Last Week
```sql
WHERE stat_date >= DATE_TRUNC('week', DATE_SUB(CURRENT_DATE(), INTERVAL 1 WEEK))
  AND stat_date < DATE_TRUNC('week', CURRENT_DATE())
```

### This Month
```sql
WHERE stat_date >= DATE_TRUNC('month', CURRENT_DATE())
```

### Last Month
```sql
WHERE stat_date >= DATE_TRUNC('month', DATE_SUB(CURRENT_DATE(), INTERVAL 1 MONTH))
  AND stat_date < DATE_TRUNC('month', CURRENT_DATE())
```

### Last N Days
```sql
-- Last 7 days
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)

-- Last 30 days
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
```

### This Year
```sql
WHERE stat_date >= DATE_TRUNC('year', CURRENT_DATE())
```

### Specific Date Range
```sql
WHERE stat_date >= '2026-10-01' AND stat_date < '2026-11-01'
```

---

## Error Handling Tips

### ERR_001: Division by Zero Error

**Scenario**: Divisor may be 0 in division operations

**Solution**: Use NULLIF to avoid division by zero error

**Example**:
```sql
-- ❌ Wrong: May divide by zero
SELECT success_count / device_count as rate

-- ✅ Correct: Avoid division by zero
SELECT success_count / NULLIF(device_count, 0) as rate
```

---

### ERR_002: NULL Calculation Results Due to Null Values

**Scenario**: Aggregate function encounters all NULL values

**Solution**: Use IFNULL or COALESCE to handle null values

**Example**:
```sql
-- ⚠️ May return NULL
SELECT AVG(score) as avg_score

-- ✅ Handle null values
SELECT IFNULL(AVG(score), 0) as avg_score
```

---

### ERR_003: String and Number Comparison

**Scenario**: Type mismatch causes incorrect query results

**Solution**: Ensure type consistency, convert types if necessary

**Example**:
```sql
-- Note: third_ota status is string
WHERE status = '0'  -- ✅ Correct
WHERE status = 0    -- ❌ May be incorrect
```
