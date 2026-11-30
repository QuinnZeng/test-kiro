# Fewshot示例 #1

## 问题

正式用户总数：查询排除Demo用户后的终端用户总数

## SQL查询

```sql
SELECT COUNT(DISTINCT user_id) AS formalUserCount FROM dwd_customer_user_detail_si WHERE is_demo = 0
```

## 元信息

| 属性 | 值 |
|------|-----|
| **示例编号** | 1 |
| **复杂度** | simple |
| **涉及表** | dwd_customer_user_detail_si |
| **领域** | customer |
| **语言** | 中文 |
