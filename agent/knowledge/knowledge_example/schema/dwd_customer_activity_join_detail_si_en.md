---
business_system: fleetview
domain: customer
knowledge_type: schema
table_name: dwd_customer_activity_join_detail_si
version: "1.0"
updated: 2026-10-13
---

# dwd_customer_activity_join_detail_si Table Schema

## Basic Information

| Property | Value |
|----------|-------|
| Table Name | dwd_customer_activity_join_detail_si |
| Description | Activity Participation Detail Table |
| Data Layer | DWD (Detail Layer) |
| Refresh Frequency | Real-time (Flink Streaming) |
| Primary Key | activity_pk |
| Database | fwh_bigdata |
| Business Domain | Customer/Activity |

## Table Description

This table stores detailed information about user activity participation, including activity source, user info, participation status, etc. It is mainly used for NPS surveys and general activity participation rate analysis.

## Field List

| No. | Field Name | Data Type | Required | Description |
|:---:|------------|-----------|:--------:|-------------|
| 1 | activity_pk | VARCHAR(100) | Yes | Activity Primary Key |
| 2 | activity_source | VARCHAR(20) | No | Activity Source |
| 3 | activity_id | INT | No | Activity ID |
| 4 | activity_type | VARCHAR(50) | No | Activity Type |
| 5 | user_id | INT | No | User ID |
| 6 | account | VARCHAR(100) | No | User Account |
| 7 | user_type | INT | No | User Type Code |
| 8 | user_type_desc | VARCHAR(20) | No | User Type Description |
| 9 | show_tip_flag | INT | No | Show Tip Flag |
| 10 | join_flag | INT | No | Join Flag Code |
| 11 | join_flag_desc | VARCHAR(20) | No | Join Flag Description |
| 12 | app_push_flag | INT | No | APP Push Flag |
| 13 | times_type | INT | No | Times Type |
| 14 | msg_user_id | BIGINT | No | Message User ID |
| 15 | create_time | DATETIME | No | Creation Time |
| 16 | update_time | DATETIME | No | Update Time |

## Common Query Patterns

### 1. Activity Participation Rate Statistics
```sql
SELECT 
  activity_source,
  COUNT(*) as total_count,
  SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) as joined_count,
  ROUND(SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as join_rate
FROM dwd_customer_activity_join_detail_si
GROUP BY activity_source
```

### 2. NPS Survey Participation
```sql
SELECT 
  COUNT(*) as total_count,
  SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) as joined_count,
  ROUND(SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as join_rate_pct
FROM dwd_customer_activity_join_detail_si
WHERE activity_source = 'nps'
```

### 3. This Month Activity Participation Statistics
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

## Enum Value Descriptions

### activity_source (Activity Source)
| Value | Description |
|-------|-------------|
| nps | NPS Survey Activity |
| common | Common Activity |

### join_flag (Join Flag)
| Value | Description |
|-------|-------------|
| 0 | Not Joined |
| 1 | Joined |
