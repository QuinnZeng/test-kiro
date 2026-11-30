# 客户域业务说明

> 本文档描述 FleetView 2.0 客户域的业务背景、核心流程和关键指标定义，供 ChatBI 知识库使用。
>
> 更新时间：2026-11-18

---

## 一、业务概述

### 1.1 什么是客户域

客户域是 FranklinWH 家庭储能系统的用户管理领域，涵盖所有与用户、站点、消息、反馈相关的业务。客户域的核心目标是管理用户全生命周期，提升用户体验和参与度。

### 1.2 FranklinWH 客户业务模式

```
用户注册 → 站点创建 → 设备绑定 → 日常使用 → 消息互动 → 反馈收集
     ↓         ↓          ↓          ↓          ↓          ↓
  账号管理   安装调试    设备分享    APP使用    推送通知    满意度调研
```

### 1.3 用户类型说明

| 用户类型 | 说明 | 数据来源 |
|---------|------|---------|
| **终端用户** | 使用 FranklinWH APP 的家庭储能系统业主 | dwd_customer_user_detail_si |
| **安装商用户** | 负责安装和调试储能系统的专业人员 | dwd_customer_man_user_detail_si |
| **分销商用户** | 负责产品销售和分销的渠道商 | dwd_customer_man_user_detail_si |
| **维护商用户** | 负责设备后期维护的服务人员 | dwd_customer_man_user_detail_si |
| **Demo用户** | 用于演示和测试的虚拟用户 | is_demo = 1 |

> **重要提示**：在统计正式用户数据时，通常需要排除 Demo 用户（is_demo = 0）

---

## 二、核心业务流程

### 2.1 终端用户注册流程

```
1. 用户下载FranklinWH APP
2. 填写注册信息（邮箱、密码、姓名等）
3. 系统发送验证邮件
4. 用户验证邮箱完成注册
5. 首次登录接受隐私政策
6. 完善个人信息和通知设置
```

**关键数据表**：
- `dwd_customer_user_detail_si` - 用户基本信息
- `dwd_customer_consent_record_detail_si` - 隐私同意记录

### 2.2 站点创建与管理流程

```
1. 安装商在管理后台创建站点
2. 填写站点地址、用户信息
3. 预约安装时间
4. 现场安装设备
5. 设备调试和配网
6. 站点激活完成
```

**站点来源说明**：
| 来源类型 | 说明 |
|---------|------|
| formal | 正式站点，已完成安装 |
| pre_created | 预创建站点，等待安装 |

**关键数据表**：
- `dwd_customer_site_detail_si` - 站点明细

### 2.3 消息推送流程

```
1. 系统检测到事件（告警、活动等）
2. 根据用户推送设置过滤
3. 检查用户免打扰时间
4. 通过FCM发送推送消息
5. 记录发送状态
6. 用户打开APP查看消息
7. 更新已读状态
```

**消息类型说明**：
| 类型 | msg_type | 说明 |
|-----|---------|------|
| 告警消息 | 1 | 设备异常、故障告警 |
| 后台推送 | 2 | 运营活动、系统公告 |
| 系统消息 | - | 系统级通知（独立表） |

**关键数据表**：
- `dwd_customer_push_message_detail_si` - 推送消息明细
- `dwd_customer_system_message_detail_si` - 系统消息明细

### 2.4 用户反馈流程

```
1. 用户在APP中提交反馈
2. 选择反馈类型和模块
3. 填写反馈内容和评分
4. 上传截图（可选）
5. 后台人员查看处理
6. 更新处理状态
```

**反馈处理状态**：
| 状态码 | 说明 |
|-------|------|
| 0 | 待处理 |
| 1 | 处理中 |
| 2 | 已处理 |

**关键数据表**：
- `dwd_customer_feedback_detail_si` - 反馈主表（处理状态 status）
- `dwd_customer_feedback_record_detail_si` - 反馈记录明细（评分 score、功能模块 function_module）

### 2.5 活动参与流程

```
1. 运营人员创建活动（NPS调研/营销活动）
2. 系统推送活动通知给目标用户
3. 用户收到活动提醒
4. 用户参与活动（填写问卷/完成任务）
5. 记录参与状态
6. 统计活动数据
```

**活动类型说明**：
| 来源 | 说明 |
|-----|------|
| nps | NPS净推荐值调研 |
| common | 普通营销活动 |

**关键数据表**：
- `dwd_customer_activity_join_detail_si` - 活动参与明细

---

## 三、核心指标定义

> 所有指标均基于 DWD 明细表实时聚合计算。

### 3.1 用户指标

| 指标名称 | 英文名 | 公式 | 数据来源 | 说明 |
|---------|--------|------|---------|------|
| 用户数 | user_count | COUNT(DISTINCT user_id) | dwd_customer_user_detail_si | 终端用户总数（排除Demo） |
| 新增用户数 | new_user_count | COUNT(DISTINCT user_id)，按 register_date 过滤/分组 | dwd_customer_user_detail_si | 指定日期新注册用户 |
| 活跃用户数 | active_user_count | COUNT(DISTINCT user_id)，login_finally_time 在N天内 | dwd_customer_user_detail_si | 指定周期内有登录的用户 |
| 登录次数 | login_count | SUM(login_count) | dwd_customer_user_detail_si | 用户累计登录APP次数 |
| 平均设备数 | avg_device_count | AVG(device_count) | dwd_customer_user_detail_si | 用户平均绑定设备数 |

### 3.2 站点指标

| 指标名称 | 英文名 | 公式 | 数据来源 | 说明 |
|---------|--------|------|---------|------|
| 站点数 | site_count | COUNT(DISTINCT site_pk) | dwd_customer_site_detail_si | 站点总数 |
| 正式站点数 | formal_site_count | COUNT(DISTINCT CASE WHEN site_source = 'formal' THEN site_pk END) | dwd_customer_site_detail_si | 已完成安装的站点 |
| 预创建站点数 | pre_created_site_count | COUNT(DISTINCT CASE WHEN site_source = 'pre_created' THEN site_pk END) | dwd_customer_site_detail_si | 待安装的站点 |
| 安装完成率 | install_complete_rate | 正式站点数 / 总站点数 × 100% | dwd_customer_site_detail_si | 站点安装完成比例 |

### 3.3 消息指标

| 指标名称 | 英文名 | 公式 | 数据来源 | 说明 |
|---------|--------|------|---------|------|
| 消息发送数 | send_count | SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END) | dwd_customer_push_message_detail_si | 成功发送的消息数 |
| 消息阅读数 | read_count | SUM(CASE WHEN read_status = 1 THEN 1 ELSE 0 END) | dwd_customer_push_message_detail_si | 已读消息数 |
| 消息阅读率 | read_rate | SUM(CASE WHEN send_status = 1 AND read_status = 1 THEN 1 ELSE 0 END) / SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END) × 100% | dwd_customer_push_message_detail_si | 已发送消息的打开比例 |
| 告警消息数 | alert_count | SUM(CASE WHEN msg_type = 1 THEN 1 ELSE 0 END) | dwd_customer_push_message_detail_si | 告警类消息数 |
| 后台推送数 | backend_push_count | SUM(CASE WHEN msg_type = 2 THEN 1 ELSE 0 END) | dwd_customer_push_message_detail_si | 运营推送消息数 |

### 3.4 反馈指标

| 指标名称 | 英文名 | 公式 | 数据来源 | 说明 |
|---------|--------|------|---------|------|
| 反馈数 | feedback_count | COUNT(DISTINCT id) | dwd_customer_feedback_detail_si | 用户反馈总数 |
| 平均评分 | avg_score | AVG(score) | dwd_customer_feedback_record_detail_si | 反馈平均评分(1-5) |
| 待处理数 | pending_count | SUM(CASE WHEN status = 0 THEN 1 ELSE 0 END) | dwd_customer_feedback_detail_si | 待处理反馈数 |
| 处理率 | process_rate | SUM(CASE WHEN status = 2 THEN 1 ELSE 0 END) / COUNT(*) × 100% | dwd_customer_feedback_detail_si | 反馈处理完成率 |

### 3.5 隐私同意指标

| 指标名称 | 英文名 | 公式 | 数据来源 | 说明 |
|---------|--------|------|---------|------|
| 同意数 | agree_count | SUM(CASE WHEN consent_status = 'Agree' THEN 1 ELSE 0 END) | dwd_customer_consent_record_detail_si | 同意隐私政策的记录数 |
| 拒绝数 | reject_count | SUM(CASE WHEN consent_status = 'Reject' THEN 1 ELSE 0 END) | dwd_customer_consent_record_detail_si | 拒绝隐私政策的记录数 |
| 同意率 | agree_rate | 同意数 / (同意数 + 拒绝数) × 100% | dwd_customer_consent_record_detail_si | 隐私政策接受比例 |

### 3.6 活动参与指标

| 指标名称 | 英文名 | 公式 | 数据来源 | 说明 |
|---------|--------|------|---------|------|
| 参与数 | joined_count | SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) | dwd_customer_activity_join_detail_si | 参与活动的记录数 |
| 参与率 | join_rate | SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) / COUNT(*) × 100% | dwd_customer_activity_join_detail_si | 活动参与比例 |
| NPS参与数 | nps_join_count | SUM(CASE WHEN activity_source = 'nps' AND join_flag = 1 THEN 1 ELSE 0 END) | dwd_customer_activity_join_detail_si | NPS调研参与数 |

### 3.7 设备分享指标

| 指标名称 | 英文名 | 公式 | 数据来源 | 说明 |
|---------|--------|------|---------|------|
| 分享次数 | share_count | COUNT(*) | dwd_customer_share_detail_si | 设备分享记录数 |
| 分享设备数 | shared_device_count | COUNT(DISTINCT device_no) | dwd_customer_share_detail_si | 被分享的设备数 |
| 分享同意数 | accepted_share_count | SUM(CASE WHEN status = 1 THEN 1 ELSE 0 END) | dwd_customer_share_detail_si | 接收方已同意的分享 |

---

## 四、状态码说明

### 4.1 用户状态 (status)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 1 | 启用 | 账号正常使用 |

### 4.2 是否Demo用户 (is_demo)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 0 | 正式 | 真实终端用户 |
| 1 | Demo | 演示测试用户 |

> **查询提示**：统计正式用户时需加条件 `WHERE is_demo = 0`

### 4.3 管理用户账号类型 (account_type)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 0 | 厂商 | FranklinWH内部账号 |
| 1 | 分销商 | 渠道分销商账号 |
| 2 | 安装商 | 设备安装服务商账号 |
| 3 | 维护商 | 设备维护服务商账号 |

### 4.4 站点来源 (site_source)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| formal | 正式站点 | 设备已安装完成的站点 |
| pre_created | 预创建站点 | 预先创建等待安装的站点 |

### 4.5 站点任务状态 (job_status_code)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 1 | 待处理 | 任务等待分配 |
| 2 | 处理中 | 安装进行中 |
| 3 | 已完成 | 安装完成 |
| 4 | 已取消 | 任务取消 |

### 4.6 消息阅读状态 (read_status)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 0 | 未读 | 消息未被查看 |
| 1 | 已读 | 消息已被查看 |

### 4.7 消息发送状态 (send_status)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 0 | 未发送 | 消息待发送 |
| 1 | 已发送 | 消息发送成功 |
| 2 | 发送失败 | 消息发送失败 |

### 4.8 消息类型 (msg_type)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 1 | 告警 | 设备告警通知 |
| 2 | 后台推送 | 运营活动推送 |

### 4.9 隐私同意状态 (consent_status)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| Agree | 同意 | 用户接受隐私政策 |
| Reject | 拒绝 | 用户拒绝隐私政策 |

### 4.10 反馈处理状态 (status)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 0 | 待处理 | 反馈等待处理 |
| 1 | 处理中 | 反馈正在处理 |
| 2 | 已处理 | 反馈处理完成 |

### 4.11 活动参与标志 (join_flag)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 0 | 未参与 | 用户未参与活动 |
| 1 | 已参与 | 用户已完成参与 |

### 4.12 分享状态 (status)

| 状态码 | 说明 | 业务含义 |
|-------|------|---------|
| 0 | 待确认 | 等待接收方确认 |
| 1 | 已同意 | 接收方已同意 |
| 2 | 已拒绝 | 接收方已拒绝 |

---

## 五、数据分层说明

> 客户域只使用 DWD 层明细表，统计类指标直接对明细表聚合计算。

### 5.1 DWD层（明细数据层）

| 表名 | 中文名 | 数据量级 | 主要用途 |
|-----|--------|---------|---------|
| dwd_customer_user_detail_si | 终端用户明细宽表 | ~3300条 | 用户详细信息、注册趋势 |
| dwd_customer_man_user_detail_si | 管理用户明细表 | ~50条 | 安装商/分销商信息 |
| dwd_customer_man_company_detail_si | 安装商公司明细表 | ~100条 | 公司实体信息 |
| dwd_customer_site_detail_si | 客户站点明细表 | ~3600条 | 站点详细信息 |
| dwd_customer_home_group_device_detail_si | 家庭群组设备明细表 | ~1000条 | 设备分组信息 |
| dwd_customer_consent_record_detail_si | 隐私同意记录明细表 | ~5000条 | 隐私协议记录 |
| dwd_customer_feedback_detail_si | 用户反馈明细表 | ~500条 | 反馈主表 |
| dwd_customer_feedback_record_detail_si | 反馈记录明细表 | ~1000条 | 反馈详细记录 |
| dwd_customer_activity_join_detail_si | 活动参与明细表 | ~2000条 | 活动参与记录 |
| dwd_customer_push_message_detail_si | 推送消息明细表 | ~55万条 | 消息推送记录、事件分类 |
| dwd_customer_system_message_detail_si | 系统消息明细表 | ~1万条 | 系统通知记录 |
| dwd_customer_user_push_setting_detail_si | 用户推送设置明细表 | ~3000条 | 推送偏好设置 |
| dwd_customer_share_detail_si | 设备分享明细表 | - | 设备分享记录 |

---

## 六、常见业务场景

### 6.1 用户增长分析

**业务问题**：分析用户增长趋势，评估获客效果

**推荐表**：
- `dwd_customer_user_detail_si` - 用户明细（按 register_date 统计注册趋势，按国家/省份/安装商分布）

**常用分析维度**：
- 时间维度：日/周/月趋势
- 地域维度：国家、省份、城市分布
- 渠道维度：安装商来源分布

**示例查询**：
```sql
-- 近30天每日新增用户（排除Demo）
SELECT 
  register_date,
  COUNT(DISTINCT user_id) AS new_user_count
FROM dwd_customer_user_detail_si
WHERE is_demo = 0
  AND register_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY register_date
ORDER BY register_date
```

### 6.2 消息触达分析

**业务问题**：评估消息推送效果，优化推送策略

**推荐表**：
- `dwd_customer_push_message_detail_si` - 推送消息明细（按 creation_date 统计日趋势，按 user_id 统计用户维度）

**关键指标**：
- 消息发送量
- 消息阅读率
- 各消息类型占比

**示例查询**：
```sql
-- 近7天各消息类型发送量与阅读率
SELECT 
  msg_type_desc,
  SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END) AS send_count,
  ROUND(SUM(CASE WHEN send_status = 1 AND read_status = 1 THEN 1 ELSE 0 END) * 100.0
        / NULLIF(SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END), 0), 2) AS read_rate_pct
FROM dwd_customer_push_message_detail_si
WHERE creation_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY msg_type_desc
```

### 6.3 用户反馈分析

**业务问题**：了解用户满意度，改进产品体验

**推荐表**：
- `dwd_customer_feedback_detail_si` - 反馈主表（数量、处理状态）
- `dwd_customer_feedback_record_detail_si` - 反馈详情（评分、功能模块）

**关键指标**：
- 反馈数量趋势
- 平均评分
- 各模块反馈分布

**示例查询**：
```sql
-- 近30天各功能模块反馈数与平均评分
SELECT 
  function_module_desc,
  COUNT(*) AS feedback_count,
  ROUND(AVG(score), 2) AS avg_score
FROM dwd_customer_feedback_record_detail_si
WHERE feedback_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY function_module_desc
ORDER BY feedback_count DESC
```

### 6.4 站点分布分析

**业务问题**：了解业务覆盖范围，规划市场策略

**推荐表**：
- `dwd_customer_site_detail_si` - 站点明细

**关键指标**：
- 各国家/省份站点数
- 安装商站点分布
- 安装完成率

**示例查询**：
```sql
-- 各国家站点数及安装完成率
SELECT 
  country,
  COUNT(DISTINCT site_pk) AS site_count,
  ROUND(COUNT(DISTINCT CASE WHEN site_source = 'formal' THEN site_pk END) * 100.0
        / NULLIF(COUNT(DISTINCT site_pk), 0), 2) AS install_complete_rate_pct
FROM dwd_customer_site_detail_si
GROUP BY country
ORDER BY site_count DESC
```

---

## 七、数据查询注意事项

### 7.1 Demo用户过滤

统计正式用户数据时，必须排除 Demo 用户：

```sql
SELECT COUNT(DISTINCT user_id) AS user_count
FROM dwd_customer_user_detail_si
WHERE is_demo = 0
```

### 7.2 站点来源区分

统计正式站点时，需要指定 site_source：

```sql
-- 只统计正式站点
SELECT COUNT(DISTINCT site_pk) as site_count
FROM dwd_customer_site_detail_si
WHERE site_source = 'formal'
```

### 7.3 消息状态过滤

计算阅读率时，分母只算已发送成功的消息（send_status = 1）：

```sql
-- 正确计算阅读率
SELECT 
  ROUND(SUM(CASE WHEN send_status = 1 AND read_status = 1 THEN 1 ELSE 0 END) * 100.0
        / NULLIF(SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END), 0), 2) AS read_rate_pct
FROM dwd_customer_push_message_detail_si
WHERE creation_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
```

### 7.4 明细表聚合注意事项

客户域只使用 DWD 明细表，统计时注意：

- **大表必须加时间范围**：推送消息明细约 55 万条，统计时务必按 creation_date 限定时间范围。
- **注册趋势**：按 `register_date` 分组；推送消息按 `creation_date`，系统消息按 `created_date`，隐私同意按 `consent_date`。
- **计数去重**：用户数用 `COUNT(DISTINCT user_id)`，站点数用 `COUNT(DISTINCT site_pk)`。
- **总览类问题**（如"客户概况"）：对用户、站点、消息等明细表分别聚合，再组合输出。

```sql
-- 客户概况：用户数与站点数
SELECT 
  (SELECT COUNT(DISTINCT user_id) FROM dwd_customer_user_detail_si WHERE is_demo = 0) AS user_count,
  (SELECT COUNT(DISTINCT site_pk) FROM dwd_customer_site_detail_si) AS site_count
```

---

## 八、相关数据表速查

### 按业务功能分类

| 业务功能 | 明细表(DWD) | 说明 |
|---------|------------|------|
| 终端用户 | dwd_customer_user_detail_si | 统计正式用户需 is_demo = 0 |
| 用户注册 | dwd_customer_user_detail_si | 按 register_date 统计 |
| 管理用户 | dwd_customer_man_user_detail_si | account_type 区分厂商/分销商/安装商/维护商 |
| 公司信息 | dwd_customer_man_company_detail_si | - |
| 站点管理 | dwd_customer_site_detail_si | site_source 区分正式/预创建 |
| 设备分组 | dwd_customer_home_group_device_detail_si | - |
| 隐私同意 | dwd_customer_consent_record_detail_si | - |
| 用户反馈 | dwd_customer_feedback_detail_si | - |
| 反馈记录 | dwd_customer_feedback_record_detail_si | 评分、功能模块 |
| 活动参与 | dwd_customer_activity_join_detail_si | - |
| 推送消息 | dwd_customer_push_message_detail_si | 含事件分类 event_classification_* |
| 系统消息 | dwd_customer_system_message_detail_si | - |
| 推送设置 | dwd_customer_user_push_setting_detail_si | - |
| 设备分享 | dwd_customer_share_detail_si | - |
| 客户总览 | 以上各明细表分别聚合 | - |

---

## Metadata 配置

```json
{
  "metadataAttributes": {
    "business_system": "fleetview",
    "knowledge_type": "doc",
    "domain": "customer"
  }
}
```
