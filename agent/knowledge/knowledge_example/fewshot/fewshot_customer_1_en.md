# Fewshot Example #1

## Question

Formal User Count: Count end users excluding demo users

## SQL Query

```sql
SELECT COUNT(DISTINCT user_id) AS formalUserCount FROM dwd_customer_user_detail_si WHERE is_demo = 0
```

## Metadata

| Property | Value |
|----------|-------|
| **Example Number** | 1 |
| **Complexity** | simple |
| **Tables Used** | dwd_customer_user_detail_si |
| **Domain** | customer |
| **Language** | English |
