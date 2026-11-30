---
business_system: fleetview
domain: customer
knowledge_type: schema
table_name: dwd_customer_activity_join_detail_si
version: "1.0"
updated: 2026-10-13
---

# dwd_customer_activity_join_detail_si 表结构

## 基本信息

| 属性 | 值 |
|------|-----|
| 表名 | dwd_customer_activity_join_detail_si |
| 中文名 | 活动参与明细表 |
| 数据层级 | DWD (明细层) |
| 刷新频率 | 实时 (Flink Streaming) |
| 主键 | activity_pk |
| 数据库 | fwh_bigdata |
| 业务域 | 客户/活动 |

## 表描述

该表存储用户活动参与的详细信息，包括活动来源、用户信息、参与状态等。主要用于NPS调研和普通活动的参与率分析。

## 字段列表

| 序号 | 字段名 | 数据类型 | 是否必填 | 说明 |
|:----:|--------|----------|:--------:|------|
| 1 | activity_pk | VARCHAR(100) | 是 | 活动主键 |
| 2 | activity_source | VARCHAR(20) | 否 | 活动来源 |
| 3 | activity_id | INT | 否 | 活动ID |
| 4 | activity_type | VARCHAR(50) | 否 | 活动类型 |
| 5 | user_id | INT | 否 | 用户ID |
| 6 | account | VARCHAR(100) | 否 | 用户账号 |
| 7 | user_type | INT | 否 | 用户类型代码 |
| 8 | user_type_desc | VARCHAR(20) | 否 | 用户类型描述 |
| 9 | show_tip_flag | INT | 否 | 显示提示标志 |
| 10 | join_flag | INT | 否 | 参与标志代码 |
| 11 | join_flag_desc | VARCHAR(20) | 否 | 参与标志描述 |
| 12 | app_push_flag | INT | 否 | APP推送标志 |
| 13 | times_type | INT | 否 | 次数类型 |
| 14 | msg_user_id | BIGINT | 否 | 消息用户ID |
| 15 | create_time | DATETIME | 否 | 创建时间 |
| 16 | update_time | DATETIME | 否 | 更新时间 |

## 常用查询模式

### 1. 统计活动参与率
```sql
SELECT 
  activity_source,
  COUNT(*) as total_count,
  SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) as joined_count,
  ROUND(SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as join_rate
FROM dwd_customer_activity_join_detail_si
GROUP BY activity_source
```

### 2. NPS调研参与情况
```sql
SELECT 
  COUNT(*) as total_count,
  SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) as joined_count,
  ROUND(SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as join_rate_pct
FROM dwd_customer_activity_join_detail_si
WHERE activity_source = 'nps'
```

### 3. 本月活动参与统计
```sql
SELECT 
  activity_source,
  COUNT(*) as total_count,
  SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) as joined_count,
  ROUND(SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as join_rate_pct
FROM dwd_customer_activity_join_detail_si
WHERE DATE(create_time) >= DATE_TRUNC('month', CURRENT_DATE())
GROUP BY activity_source
```

## 枚举值说明

### activity_source (活动来源)
| 值 | 说明 |
|----|------|
| nps | NPS调研活动 |
| common | 普通活动 |

### join_flag (参与标志)
| 值 | 说明 |
|----|------|
| 0 | 未参与 |
| 1 | 已参与 |
