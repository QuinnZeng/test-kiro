# FleetView 2.0 数仓 SQL 编写规则

> **数据库**: StarRocks  
> **Schema**: fwh_bigdata  
> **版本**: 1.0  
> **最后更新**: 2026-10-13  
> **适用域**: 客户域(customer)、运维域(operation)

---

## 目录

- [安全规则](#安全规则)
- [性能规则](#性能规则)
- [StarRocks 方言特性](#starrocks-方言特性)
- [客户域专用规则](#客户域专用规则)
- [运维域专用规则](#运维域专用规则)
- [常用时间范围表达式](#常用时间范围表达式)
- [错误处理提示](#错误处理提示)

---

## 安全规则

> **级别说明**: CRITICAL = 必须遵守, HIGH = 强烈建议, MEDIUM = 建议, LOW = 可选

### SEC_001: 禁止执行数据修改语句

**级别**: CRITICAL

**规则**: 只允许 SELECT 查询，禁止 INSERT/UPDATE/DELETE/DROP/TRUNCATE/ALTER 等数据修改操作

**检查**: SQL必须以SELECT开头，不包含危险关键词

**禁止的关键词**:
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

### SEC_002: 禁止无条件全表扫描大表

**级别**: HIGH

**规则**: 查询大表(数据量>10万)必须有WHERE条件或LIMIT限制

**检查**: 检测是否有WHERE子句或LIMIT子句

**大表列表**:
- dwd_customer_push_message_detail_si
- dwd_operation_third_ota_order_detail_si
- dwd_operation_firmware_order_detail_si

**示例**:
```sql
-- ❌ 错误示例
SELECT * FROM dwd_customer_push_message_detail_si

-- ✅ 正确示例
SELECT * FROM dwd_customer_push_message_detail_si 
WHERE creation_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
LIMIT 1000
```

---

### SEC_003: 时间范围查询必须限定范围

**级别**: HIGH

**规则**: 涉及时间字段的查询必须有明确的时间边界，避免扫描全部历史数据

**检查**: 时间查询需有起止时间条件

**时间字段列表**:
- create_time
- creation_time
- update_time
- stat_date
- register_date
- consent_date
- feedback_time
- opt_time
- upgrade_time

**示例**:
```sql
-- ❌ 错误示例
SELECT * FROM dws_operation_order_agg_dd_si WHERE order_type = 'firmware'

-- ✅ 正确示例
SELECT * FROM dws_operation_order_agg_dd_si 
WHERE order_type = 'firmware'
  AND stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
```

---

## 性能规则

### PERF_001: 查询结果添加LIMIT限制

**级别**: MEDIUM

**规则**: 默认添加 LIMIT 1000，防止返回过多数据导致响应超时

| 参数 | 值 |
|------|-----|
| **默认限制** | 1000 |
| **最大限制** | 10000 |

**示例**:
```sql
SELECT user_id, account, country
FROM dwd_customer_user_detail_si
WHERE status = 1
LIMIT 1000
```

---

### PERF_002: 优先使用聚合表

**级别**: MEDIUM

**规则**: 对于统计类查询，优先使用DWS/ADS层的聚合表，避免直接查询DWD明细表

**推荐映射**:
| 场景 | 推荐表 |
|------|--------|
| 用户统计 | dws_customer_user_agg_si |
| 站点统计 | dws_customer_site_agg_si |
| 消息统计 | dws_customer_push_message_agg_dd_si |
| 工单统计 | dws_operation_order_agg_dd_si |
| 操作日志统计 | dws_operation_device_oplog_agg_dd_si |
| 运维总览 | ads_operation_overview_dd_si |
| 客户总览 | ads_customer_overview_dd_si |

**示例**:
```sql
-- ❌ 不推荐：直接查询明细表做聚合
SELECT country, COUNT(DISTINCT user_id) as user_count
FROM dwd_customer_user_detail_si
GROUP BY country

-- ✅ 推荐：使用聚合表
SELECT country, SUM(user_count) as user_count
FROM dws_customer_user_agg_si
GROUP BY country
```

---

### PERF_003: 大表JOIN时先过滤

**级别**: MEDIUM

**规则**: 对大表进行JOIN时，建议先在子查询中过滤，减少JOIN的数据量

**示例**:
```sql
-- ✅ 推荐
SELECT t.*, s.site_name
FROM (
  SELECT * FROM dwd_customer_push_message_detail_si 
  WHERE creation_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
) t
LEFT JOIN dwd_customer_site_detail_si s ON t.gateway_id = s.gateway_id

-- ❌ 不推荐
SELECT t.*, s.site_name
FROM dwd_customer_push_message_detail_si t
LEFT JOIN dwd_customer_site_detail_si s ON t.gateway_id = s.gateway_id
WHERE t.creation_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
```

---

### PERF_004: 避免SELECT *

**级别**: LOW

**规则**: 明确指定需要的字段，避免使用 SELECT *，减少数据传输量

**示例**:
```sql
-- ❌ 不推荐
SELECT * FROM dwd_customer_user_detail_si

-- ✅ 推荐
SELECT user_id, account, country, status, registration_time
FROM dwd_customer_user_detail_si
```

---

### PERF_005: 使用分区字段过滤

**级别**: MEDIUM

**规则**: 对于按时间分区的表，优先使用分区字段(stat_date)进行过滤

**分区表列表**:
| 表名 | 分区字段 |
|------|----------|
| dws_operation_order_agg_dd_si | stat_date |
| dws_operation_device_oplog_agg_dd_si | stat_date |
| dws_operation_upgrade_err_agg_si | stat_date |
| dws_customer_push_message_agg_dd_si | stat_date |
| dws_customer_user_register_trend_dd_si | stat_date |
| ads_operation_overview_dd_si | stat_date |
| ads_customer_overview_dd_si | stat_date |

**示例**:
```sql
-- ✅ 推荐：使用分区字段
SELECT * FROM dws_operation_order_agg_dd_si
WHERE stat_date >= '2026-10-01' AND stat_date < '2026-11-01'

-- ❌ 不推荐：不使用分区字段
SELECT * FROM dws_operation_order_agg_dd_si
WHERE order_type = 'firmware'
```

---

## StarRocks 方言特性

### DIAL_001: 日期截断使用 DATE_TRUNC

**语法**: `DATE_TRUNC('unit', date_column)`

**支持的单位**: second, minute, hour, day, week, month, quarter, year

**示例**:
```sql
-- 获取本月第一天
DATE_TRUNC('month', CURRENT_DATE())

-- 获取本周第一天
DATE_TRUNC('week', CURRENT_DATE())

-- 按月分组统计
SELECT DATE_TRUNC('month', stat_date) as month, SUM(order_count)
FROM dws_operation_order_agg_dd_si
GROUP BY DATE_TRUNC('month', stat_date)
```

---

### DIAL_002: 日期加减使用 DATE_ADD/DATE_SUB

**语法**: 
- `DATE_ADD(date, INTERVAL n unit)`
- `DATE_SUB(date, INTERVAL n unit)`

**支持的单位**: DAY, WEEK, MONTH, YEAR, HOUR, MINUTE, SECOND

**示例**:
```sql
-- 7天前
DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)

-- 1个月后
DATE_ADD(CURRENT_DATE(), INTERVAL 1 MONTH)

-- 查询近30天数据
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
```

---

### DIAL_003: 字符串拼接使用 CONCAT

**语法**: `CONCAT(str1, str2, ...)`

**示例**:
```sql
-- ✅ 正确
SELECT CONCAT(first_name, ' ', last_name) as full_name
FROM dwd_customer_user_detail_si

-- ❌ 避免使用
SELECT first_name || ' ' || last_name as full_name
```

---

### DIAL_004: 空值处理使用 IFNULL 或 COALESCE

**语法**: 
- `IFNULL(expr, default_value)`
- `COALESCE(expr1, expr2, ..., default_value)`

**示例**:
```sql
-- 单个默认值
SELECT IFNULL(country, 'Unknown') as country
FROM dwd_customer_user_detail_si

-- 多个备选值
SELECT COALESCE(province, city, country, 'Unknown') as location
FROM dwd_customer_site_detail_si

-- 数值计算防止NULL
SELECT IFNULL(success_count, 0) / NULLIF(device_count, 0) as success_rate
FROM dws_operation_order_agg_dd_si
```

---

### DIAL_005: 百分比计算保留小数

**规则**: 计算百分比时使用 ROUND 保留指定位数，使用 100.0 避免整数除法

**示例**:
```sql
-- 计算成功率百分比，保留2位小数
SELECT 
  order_type,
  ROUND(SUM(success_count) * 100.0 / NULLIF(SUM(device_count), 0), 2) as success_rate_pct
FROM dws_operation_order_agg_dd_si
GROUP BY order_type

-- 计算占比
SELECT 
  country,
  user_count,
  ROUND(user_count * 100.0 / SUM(user_count) OVER(), 2) as percentage
FROM dws_customer_user_agg_si
```

---

### DIAL_006: 日期格式化使用 DATE_FORMAT

**语法**: `DATE_FORMAT(date, format)`

**常用格式**:
| 格式 | 示例输出 |
|------|----------|
| %Y-%m-%d | 2026-10-13 |
| %Y-%m | 2026-10 |
| %Y | 2026 |
| %m | 10 |
| %d | 13 |
| %H:%i:%s | 14:30:00 |
| %Y-%m-%d %H:%i:%s | 2026-10-13 14:30:00 |

**示例**:
```sql
-- 格式化为年月日
SELECT DATE_FORMAT(creation_time, '%Y-%m-%d') as date
FROM dwd_customer_push_message_detail_si

-- 按月份分组
SELECT DATE_FORMAT(stat_date, '%Y-%m') as month, SUM(order_count)
FROM dws_operation_order_agg_dd_si
GROUP BY DATE_FORMAT(stat_date, '%Y-%m')
```

---

### DIAL_007: 条件聚合使用 CASE WHEN

**示例**:
```sql
-- 统计不同状态的数量
SELECT 
  SUM(CASE WHEN result = 1 THEN 1 ELSE 0 END) as success_count,
  SUM(CASE WHEN result = 0 THEN 1 ELSE 0 END) as fail_count,
  SUM(CASE WHEN result = -1 THEN 1 ELSE 0 END) as in_progress_count
FROM dwd_operation_device_oplog_si

-- 计算条件占比
SELECT 
  ROUND(SUM(CASE WHEN is_demo = 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as formal_user_pct
FROM dwd_customer_user_detail_si
```

---

### DIAL_008: 使用窗口函数进行排名和累计

**示例**:
```sql
-- 排名
SELECT 
  country,
  user_count,
  ROW_NUMBER() OVER(ORDER BY user_count DESC) as rank_no
FROM dws_customer_user_agg_si

-- 环比计算
SELECT 
  stat_date,
  daily_register_count,
  LAG(daily_register_count, 1, 0) OVER(ORDER BY stat_date) as prev_day_count,
  daily_register_count - LAG(daily_register_count, 1, 0) OVER(ORDER BY stat_date) as growth
FROM ads_customer_overview_dd_si

-- 累计求和
SELECT 
  stat_date,
  daily_register_count,
  SUM(daily_register_count) OVER(ORDER BY stat_date) as cumulative_count
FROM ads_customer_overview_dd_si
```

---

### DIAL_009: 字符串匹配使用 LIKE 或 REGEXP

**示例**:
```sql
-- LIKE 模糊匹配
SELECT * FROM dwd_customer_user_detail_si
WHERE account LIKE '%@gmail.com'

-- REGEXP 正则匹配
SELECT * FROM dwd_customer_user_detail_si
WHERE account REGEXP '^[a-z]+@'
```

---

## 客户域专用规则

### CUST_001: 排除Demo用户

**规则**: 统计正式用户数据时，需要排除Demo用户(is_demo=1)

**示例**:
```sql
SELECT COUNT(DISTINCT user_id) as real_user_count
FROM dwd_customer_user_detail_si
WHERE is_demo = 0
```

---

### CUST_002: 区分站点来源

**规则**: 统计站点数据时，注意区分正式站点(formal)和预创建站点(pre_created)

**示例**:
```sql
-- 只统计正式站点
SELECT COUNT(DISTINCT site_pk) as formal_site_count
FROM dwd_customer_site_detail_si
WHERE site_source = 'formal'

-- 分别统计
SELECT 
  site_source,
  COUNT(DISTINCT site_pk) as site_count
FROM dwd_customer_site_detail_si
GROUP BY site_source
```

---

### CUST_003: 消息统计考虑发送状态

**规则**: 统计消息阅读率时，分母应为已发送的消息(send_status=1)

**示例**:
```sql
SELECT 
  ROUND(SUM(read_count) * 100.0 / NULLIF(SUM(send_count), 0), 2) as read_rate
FROM dws_customer_push_message_agg_dd_si
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
```

---

### CUST_004: 用户类型区分

**规则**: 注意区分终端用户(ter_user)和管理用户(man_user)，它们在不同的表中

| 表名 | 说明 |
|------|------|
| dwd_customer_user_detail_si | 终端用户（APP用户） |
| dwd_customer_man_user_detail_si | 管理后台用户（安装商、分销商等） |

---

### CUST_005: 同意状态为字符串

**规则**: consent_status 字段为字符串类型，值为 'Agree' 或 'Reject'

**示例**:
```sql
SELECT 
  SUM(CASE WHEN consent_status = 'Agree' THEN 1 ELSE 0 END) as agree_count,
  SUM(CASE WHEN consent_status = 'Reject' THEN 1 ELSE 0 END) as reject_count
FROM dwd_customer_consent_record_detail_si
```

---

## 运维域专用规则

### OPR_001: 工单类型过滤

**规则**: 查询工单数据时，使用 order_type 字段区分不同类型的工单

**工单类型说明**:
| order_type | 说明 |
|------------|------|
| firmware | 固件升级工单 |
| third_ota | 第三方OTA工单 |
| ahub | Ahub升级工单 |
| control | 控制工单 |
| debug | 调试工单 |
| dpt_send | 诊断参数下发工单 |

**示例**:
```sql
-- 查询固件升级工单
SELECT * FROM dws_operation_order_agg_dd_si
WHERE order_type = 'firmware'

-- 查询所有升级类工单
SELECT * FROM dws_operation_order_agg_dd_si
WHERE order_type IN ('firmware', 'third_ota', 'ahub')
```

---

### OPR_002: 升级结果状态码

**规则**: 固件升级结果(result)为整数类型，注意不同值的含义

**状态码说明**:
| 状态码 | 说明 |
|--------|------|
| 0 | 待升级 |
| 1 | 升级中 |
| 2 | 升级成功 |
| 3 | 升级失败 |
| 4 | 升级超时 |

**示例**:
```sql
-- 统计成功和失败
SELECT 
  SUM(CASE WHEN result = 2 THEN 1 ELSE 0 END) as success_count,
  SUM(CASE WHEN result IN (3, 4) THEN 1 ELSE 0 END) as fail_count
FROM dwd_operation_firmware_order_detail_si
```

---

### OPR_003: 第三方OTA状态为字符串

**规则**: 第三方OTA的status字段为字符串类型，且同一代码在不同 ota_source 下含义不同（'2' 在 ahub 下为失败、在 third_ota 下为成功），判断成功/失败必须使用 status_desc

**示例**:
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

### OPR_004: 操作结果状态码

**规则**: 设备操作结果(result)有三种状态

**状态码说明**:
| 状态码 | 说明 |
|--------|------|
| -1 | 进行中 |
| 0 | 失败 |
| 1 | 成功 |

**示例**:
```sql
-- 统计操作成功率
SELECT 
  opt_records_type_desc,
  COUNT(*) as total,
  SUM(CASE WHEN result = 1 THEN 1 ELSE 0 END) as success,
  ROUND(SUM(CASE WHEN result = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate
FROM dwd_operation_device_oplog_si
WHERE result != -1  -- 排除进行中的记录
GROUP BY opt_records_type_desc
```

---

### OPR_005: 区分升级来源

**规则**: 升级错误统计时，注意区分 firmware 和 third_ota 来源

**示例**:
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

## 常用时间范围表达式

### 今天
```sql
WHERE DATE(column) = CURRENT_DATE()
```

### 昨天
```sql
WHERE stat_date = DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
```

### 本周
```sql
WHERE stat_date >= DATE_TRUNC('week', CURRENT_DATE())
```

### 上周
```sql
WHERE stat_date >= DATE_TRUNC('week', DATE_SUB(CURRENT_DATE(), INTERVAL 1 WEEK))
  AND stat_date < DATE_TRUNC('week', CURRENT_DATE())
```

### 本月
```sql
WHERE stat_date >= DATE_TRUNC('month', CURRENT_DATE())
```

### 上月
```sql
WHERE stat_date >= DATE_TRUNC('month', DATE_SUB(CURRENT_DATE(), INTERVAL 1 MONTH))
  AND stat_date < DATE_TRUNC('month', CURRENT_DATE())
```

### 最近N天
```sql
-- 最近7天
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)

-- 最近30天
WHERE stat_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
```

### 今年
```sql
WHERE stat_date >= DATE_TRUNC('year', CURRENT_DATE())
```

### 指定日期范围
```sql
WHERE stat_date >= '2026-10-01' AND stat_date < '2026-11-01'
```

---

## 错误处理提示

### ERR_001: 除零错误

**场景**: 除法运算时除数可能为0

**解决方案**: 使用 NULLIF 避免除零错误

**示例**:
```sql
-- ❌ 错误：可能除零
SELECT success_count / device_count as rate

-- ✅ 正确：避免除零
SELECT success_count / NULLIF(device_count, 0) as rate
```

---

### ERR_002: 空值导致计算结果为NULL

**场景**: 聚合函数遇到全部为NULL的情况

**解决方案**: 使用 IFNULL 或 COALESCE 处理空值

**示例**:
```sql
-- ⚠️ 可能返回NULL
SELECT AVG(score) as avg_score

-- ✅ 处理空值
SELECT IFNULL(AVG(score), 0) as avg_score
```

---

### ERR_003: 字符串和数字比较

**场景**: 类型不匹配导致查询结果错误

**解决方案**: 确保类型一致，必要时进行类型转换

**示例**:
```sql
-- 注意 third_ota 的 status 是字符串
WHERE status = '0'  -- ✅ 正确
WHERE status = 0    -- ❌ 可能不正确
```
