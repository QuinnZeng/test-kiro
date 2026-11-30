# Customer Domain Business Glossary

> **Domain**: customer  
> **Version**: 1.0  
> **Last Updated**: 2026-10-13

---

## Table of Contents

- [Term Mappings](#term-mappings)
  - [User Related](#user-related)
  - [Admin User Related](#admin-user-related)
  - [Company Related](#company-related)
  - [Site Related](#site-related)
  - [Home Group Related](#home-group-related)
  - [Privacy Consent Related](#privacy-consent-related)
  - [User Feedback Related](#user-feedback-related)
  - [Activity Participation Related](#activity-participation-related)
  - [Push Message Related](#push-message-related)
  - [System Message Related](#system-message-related)
  - [User Push Setting Related](#user-push-setting-related)
  - [Device Share Related](#device-share-related)
  - [Customer Overview Related](#customer-overview-related)
  - [Benefit Display Related](#benefit-display-related)
  - [Referral Code Related](#referral-code-related)
  - [Smart Feature Related](#smart-feature-related)
- [Abbreviations](#abbreviations)
- [Enumeration Values](#enumeration-values)

---

## Term Mappings

### User Related

#### End User (终端用户)
| Attribute | Value |
|-----------|-------|
| **English Term** | end_user |
| **Field** | user_id |
| **Table** | dwd_customer_user_detail_si |
| **Description** | End consumers using FranklinWH APP, i.e., homeowners of home energy storage systems |
| **Synonyms** | APP用户, 业主, 客户, ter_user, homeowner |

#### User Count (用户数)
| Attribute | Value |
|-----------|-------|
| **English Term** | user_count |
| **Field** | user_id |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Number of end users (distinct user_id) |
| **Synonyms** | 客户数, 用户总数, 业主数 |
| **Formula** | COUNT(DISTINCT user_id) |
| **Example SQL** | `SELECT COUNT(DISTINCT user_id) FROM dwd_customer_user_detail_si WHERE is_demo = 0` |

#### New User Count (新增用户数)
| Attribute | Value |
|-----------|-------|
| **English Term** | new_user_count |
| **Field** | user_id, register_date |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Number of newly registered users on a specified date |
| **Synonyms** | 日注册数, 新注册用户, 每日新增 |
| **Formula** | COUNT(DISTINCT user_id) |
| **Example SQL** | `SELECT COUNT(DISTINCT user_id) FROM dwd_customer_user_detail_si WHERE register_date = DATE_FORMAT(CURRENT_DATE(), '%Y-%m-%d')` |

#### Demo User (Demo用户)
| Attribute | Value |
|-----------|-------|
| **English Term** | demo_user |
| **Field** | is_demo |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Test users for demonstration purposes, is_demo=1 |
| **Synonyms** | 演示用户, 测试用户 |

#### Formal User (正式用户)
| Attribute | Value |
|-----------|-------|
| **English Term** | formal_user |
| **Field** | is_demo |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Real end users, is_demo=0 |
| **Synonyms** | 真实用户, 生产用户 |

#### Active User (活跃用户)
| Attribute | Value |
|-----------|-------|
| **English Term** | active_user |
| **Field** | login_finally_time |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Users with login records within a specified time period |
| **Synonyms** | 活跃客户 |

#### Login Count (登录次数)
| Attribute | Value |
|-----------|-------|
| **English Term** | login_count |
| **Field** | login_count |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Cumulative number of user logins to APP |
| **Synonyms** | 登录数 |

#### Device Count (设备数)
| Attribute | Value |
|-----------|-------|
| **English Term** | device_count |
| **Field** | device_count |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Number of devices bound by user |
| **Synonyms** | 绑定设备数, 关联设备数 |

---

### Admin User Related

#### Admin User (管理员用户)
| Attribute | Value |
|-----------|-------|
| **English Term** | admin_user |
| **Field** | id |
| **Table** | dwd_customer_man_user_detail_si |
| **Description** | Backend management users, including manufacturers, distributors, installers, etc. |
| **Synonyms** | 后台用户, 管理员, man_user |

#### Installer (安装商)
| Attribute | Value |
|-----------|-------|
| **English Term** | installer |
| **Field** | account_type |
| **Table** | dwd_customer_man_user_detail_si |
| **Description** | Companies or personnel responsible for installing energy storage systems, account_type=2 |
| **Synonyms** | 安装人员, 安装公司, installer |

#### Distributor (分销商)
| Attribute | Value |
|-----------|-------|
| **English Term** | distributor |
| **Field** | account_type |
| **Table** | dwd_customer_man_user_detail_si |
| **Description** | Companies responsible for sales and distribution, account_type=1 |
| **Synonyms** | 经销商, distributor |

#### Manufacturer (厂商)
| Attribute | Value |
|-----------|-------|
| **English Term** | manufacturer |
| **Field** | account_type |
| **Table** | dwd_customer_man_user_detail_si |
| **Description** | Device manufacturer, account_type=0 |
| **Synonyms** | 制造商 |

#### Maintainer (维护商)
| Attribute | Value |
|-----------|-------|
| **English Term** | maintainer |
| **Field** | account_type |
| **Table** | dwd_customer_man_user_detail_si |
| **Description** | Companies or personnel responsible for device maintenance, account_type=3 |
| **Synonyms** | 维护人员 |

#### Installer Count (安装商数)
| Attribute | Value |
|-----------|-------|
| **English Term** | installer_count |
| **Field** | id, account_type |
| **Table** | dwd_customer_man_user_detail_si |
| **Description** | Number of installers |
| **Synonyms** | 安装商总数 |
| **Formula** | COUNT(DISTINCT CASE WHEN account_type = 2 THEN id END) |

#### Distributor Count (分销商数)
| Attribute | Value |
|-----------|-------|
| **English Term** | distributor_count |
| **Field** | id, account_type |
| **Table** | dwd_customer_man_user_detail_si |
| **Description** | Number of distributors |
| **Synonyms** | 分销商总数 |
| **Formula** | COUNT(DISTINCT CASE WHEN account_type = 1 THEN id END) |

---

### Company Related

#### Installer Company (安装商公司)
| Attribute | Value |
|-----------|-------|
| **English Term** | installer_company |
| **Field** | id |
| **Table** | dwd_customer_man_company_detail_si |
| **Description** | Company entity that installers belong to |
| **Synonyms** | 安装公司 |

#### Company Certification (公司认证)
| Attribute | Value |
|-----------|-------|
| **English Term** | company_certification |
| **Field** | certification_status |
| **Table** | dwd_customer_man_company_detail_si |
| **Description** | Certification status of company |
| **Synonyms** | 认证状态 |

---

### Site Related

#### Site (站点)
| Attribute | Value |
|-----------|-------|
| **English Term** | site |
| **Field** | site_pk |
| **Table** | dwd_customer_site_detail_si |
| **Description** | Location with installed energy storage system, usually user's residence or commercial premises |
| **Synonyms** | 安装点, 安装地点, 项目地址, site |

#### Formal Site (正式站点)
| Attribute | Value |
|-----------|-------|
| **English Term** | formal_site |
| **Field** | site_source |
| **Table** | dwd_customer_site_detail_si |
| **Description** | Formally installed site, site_source='formal' |
| **Synonyms** | 已安装站点 |

#### Pre-created Site (预创建站点)
| Attribute | Value |
|-----------|-------|
| **English Term** | pre_created_site |
| **Field** | site_source |
| **Table** | dwd_customer_site_detail_si |
| **Description** | Pre-created site not yet installed, site_source='pre_created' |
| **Synonyms** | 预建站点, 待安装站点 |

#### Site Count (站点数)
| Attribute | Value |
|-----------|-------|
| **English Term** | site_count |
| **Field** | site_pk |
| **Table** | dwd_customer_site_detail_si |
| **Description** | Number of sites (distinct site_pk) |
| **Synonyms** | 安装点数 |
| **Formula** | COUNT(DISTINCT site_pk) |

#### Job Status (任务状态)
| Attribute | Value |
|-----------|-------|
| **English Term** | job_status |
| **Field** | job_status_code |
| **Table** | dwd_customer_site_detail_si |
| **Description** | Status of site installation task |
| **Synonyms** | 作业状态, 安装状态 |

---

### Home Group Related

#### Home Group (家庭群组)
| Attribute | Value |
|-----------|-------|
| **English Term** | home_group |
| **Field** | group_id |
| **Table** | dwd_customer_home_group_device_detail_si |
| **Description** | Device groups created by users for managing multiple devices |
| **Synonyms** | 设备群组, 家庭分组 |

---

### Privacy Consent Related

#### Privacy Consent (隐私同意)
| Attribute | Value |
|-----------|-------|
| **English Term** | privacy_consent |
| **Field** | consent_status |
| **Table** | dwd_customer_consent_record_detail_si |
| **Description** | User's consent record for privacy policy |
| **Synonyms** | 同意记录, 隐私协议 |

#### Agree Rate (同意率)
| Attribute | Value |
|-----------|-------|
| **English Term** | agree_rate |
| **Field** | consent_status |
| **Table** | dwd_customer_consent_record_detail_si |
| **Description** | Ratio of users agreeing to privacy policy |
| **Synonyms** | 同意比例, 接受率 |
| **Formula** | SUM(CASE WHEN consent_status = 'Agree' THEN 1 ELSE 0 END) / SUM(CASE WHEN consent_status IN ('Agree', 'Reject') THEN 1 ELSE 0 END) × 100% |
| **Example SQL** | `SELECT ROUND(SUM(CASE WHEN consent_status = 'Agree' THEN 1 ELSE 0 END) * 100.0 / NULLIF(SUM(CASE WHEN consent_status IN ('Agree', 'Reject') THEN 1 ELSE 0 END), 0), 2) as agree_rate_pct FROM dwd_customer_consent_record_detail_si` |

#### Policy Version (政策版本)
| Attribute | Value |
|-----------|-------|
| **English Term** | policy_version |
| **Field** | policy_version |
| **Table** | dwd_customer_consent_record_detail_si |
| **Description** | Version number of privacy policy |
| **Synonyms** | 协议版本 |

---

### User Feedback Related

#### User Feedback (用户反馈)
| Attribute | Value |
|-----------|-------|
| **English Term** | user_feedback |
| **Field** | id |
| **Table** | dwd_customer_feedback_detail_si |
| **Description** | Feedback opinions or issues submitted by users |
| **Synonyms** | 反馈, 意见反馈, feedback |

#### Feedback Count (反馈数)
| Attribute | Value |
|-----------|-------|
| **English Term** | feedback_count |
| **Field** | id |
| **Table** | dwd_customer_feedback_detail_si |
| **Description** | Number of user feedbacks |
| **Synonyms** | 反馈总数 |
| **Formula** | COUNT(DISTINCT id) |

#### Feedback Score (反馈评分)
| Attribute | Value |
|-----------|-------|
| **English Term** | feedback_score |
| **Field** | score |
| **Table** | dwd_customer_feedback_record_detail_si |
| **Description** | User's rating for APP or service |
| **Synonyms** | 评分, 打分 |

#### Average Score (平均评分)
| Attribute | Value |
|-----------|-------|
| **English Term** | avg_score |
| **Field** | score |
| **Table** | dwd_customer_feedback_record_detail_si |
| **Description** | Average rating of user feedback |
| **Synonyms** | 平均分 |
| **Formula** | AVG(score) |

#### Feedback Status (反馈状态)
| Attribute | Value |
|-----------|-------|
| **English Term** | feedback_status |
| **Field** | status |
| **Table** | dwd_customer_feedback_detail_si |
| **Description** | Processing status of feedback |
| **Synonyms** | 处理状态 |

---

### Activity Participation Related

#### Activity Participation (活动参与)
| Attribute | Value |
|-----------|-------|
| **English Term** | activity_join |
| **Field** | join_flag |
| **Table** | dwd_customer_activity_join_detail_si |
| **Description** | Record of user participation in activities |
| **Synonyms** | 活动记录 |

#### NPS Activity (NPS活动)
| Attribute | Value |
|-----------|-------|
| **English Term** | nps_activity |
| **Field** | activity_source |
| **Table** | dwd_customer_activity_join_detail_si |
| **Description** | Net Promoter Score survey activity, activity_source='nps' |
| **Synonyms** | NPS调研, 净推荐值调查 |

#### Common Activity (普通活动)
| Attribute | Value |
|-----------|-------|
| **English Term** | common_activity |
| **Field** | activity_source |
| **Table** | dwd_customer_activity_join_detail_si |
| **Description** | Regular marketing or operation activities, activity_source='common' |
| **Synonyms** | 营销活动 |

#### Join Rate (参与率)
| Attribute | Value |
|-----------|-------|
| **English Term** | join_rate |
| **Field** | join_flag |
| **Table** | dwd_customer_activity_join_detail_si |
| **Description** | Ratio of user participation in activities |
| **Synonyms** | 活动参与率 |
| **Formula** | SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) / COUNT(*) × 100% |

---

### Push Message Related

#### Push Message (推送消息)
| Attribute | Value |
|-----------|-------|
| **English Term** | push_message |
| **Field** | push_message_id |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | APP push notifications sent to users |
| **Synonyms** | 推送通知, 消息推送, push_notification |

#### Alert Message (告警消息)
| Attribute | Value |
|-----------|-------|
| **English Term** | alert_message |
| **Field** | msg_type |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Device alert type push messages, msg_type=1 |
| **Synonyms** | 告警推送, 告警通知 |

#### Backend Push (后台推送)
| Attribute | Value |
|-----------|-------|
| **English Term** | backend_push |
| **Field** | msg_type |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Push messages sent by backend operation staff, msg_type=2 |
| **Synonyms** | 运营推送, 通知推送 |

#### Message Read Rate (消息阅读率)
| Attribute | Value |
|-----------|-------|
| **English Term** | message_read_rate |
| **Field** | read_status, send_status |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Ratio of users reading push messages |
| **Synonyms** | 阅读率, 打开率 |
| **Formula** | SUM(CASE WHEN send_status = 1 AND read_status = 1 THEN 1 ELSE 0 END) / SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END) × 100% |
| **Example SQL** | `SELECT ROUND(SUM(CASE WHEN read_status = 1 THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2) as read_rate_pct FROM dwd_customer_push_message_detail_si WHERE send_status = 1` |

#### Message Send Count (消息发送数)
| Attribute | Value |
|-----------|-------|
| **English Term** | message_send_count |
| **Field** | send_status |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Number of successfully sent messages |
| **Synonyms** | 发送数, 推送数 |
| **Formula** | SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END) |

#### Message Read Count (消息阅读数)
| Attribute | Value |
|-----------|-------|
| **English Term** | message_read_count |
| **Field** | read_status |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Number of messages read by users |
| **Synonyms** | 已读数 |
| **Formula** | SUM(CASE WHEN read_status = 1 THEN 1 ELSE 0 END) |

#### Message Unread Count (消息未读数)
| Attribute | Value |
|-----------|-------|
| **English Term** | message_unread_count |
| **Field** | read_status |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Number of unread messages |
| **Synonyms** | 未读数 |
| **Formula** | SUM(CASE WHEN read_status = 0 THEN 1 ELSE 0 END) |

#### Event Classification (事件分类)
| Attribute | Value |
|-----------|-------|
| **English Term** | event_classification |
| **Field** | event_classification_id |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Event classification associated with push messages |
| **Synonyms** | 消息分类, 告警分类 |

---

### System Message Related

#### System Message (系统消息)
| Attribute | Value |
|-----------|-------|
| **English Term** | system_message |
| **Field** | message_id |
| **Table** | dwd_customer_system_message_detail_si |
| **Description** | System-level notification messages, such as announcements, maintenance notices |
| **Synonyms** | 系统通知, 系统公告 |

---

### User Push Setting Related

#### Push Setting (推送设置)
| Attribute | Value |
|-----------|-------|
| **English Term** | push_setting |
| **Field** | id |
| **Table** | dwd_customer_user_push_setting_detail_si |
| **Description** | User's message push preference settings |
| **Synonyms** | 通知设置, 消息订阅 |

#### Subscribed Count (订阅数)
| Attribute | Value |
|-----------|-------|
| **English Term** | subscribed_count |
| **Field** | subscribed_count |
| **Table** | dwd_customer_user_push_setting_detail_si |
| **Description** | Number of message categories subscribed by user |
| **Synonyms** | 订阅分类数 |

#### Block Time (屏蔽时间)
| Attribute | Value |
|-----------|-------|
| **English Term** | block_time |
| **Field** | block_time |
| **Table** | dwd_customer_user_push_setting_detail_si |
| **Description** | Do-not-disturb time period set by user |
| **Synonyms** | 免打扰时间, 勿扰时间 |

---

### Device Share Related

#### Device Share (设备分享)
| Attribute | Value |
|-----------|-------|
| **English Term** | device_share |
| **Field** | sharer, receiver, device_no |
| **Table** | dwd_customer_share_detail_si |
| **Description** | Records of users sharing devices with other users |
| **Synonyms** | 分享记录 |

#### Share Count (分享次数)
| Attribute | Value |
|-----------|-------|
| **English Term** | share_count |
| **Field** | id |
| **Table** | dwd_customer_share_detail_si |
| **Description** | Total number of times devices have been shared |
| **Synonyms** | 分享数 |
| **Formula** | COUNT(DISTINCT id) |

#### Shared Device Count (被分享设备数)
| Attribute | Value |
|-----------|-------|
| **English Term** | shared_device_count |
| **Field** | device_no |
| **Table** | dwd_customer_share_detail_si |
| **Description** | Number of shared devices |
| **Synonyms** | 分享设备数 |
| **Formula** | COUNT(DISTINCT device_no) |

---

### Customer Overview Related

#### Daily Register Count (当日注册数)
| Attribute | Value |
|-----------|-------|
| **English Term** | daily_register_count |
| **Field** | user_id, register_date |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Number of newly registered users on the current day |
| **Synonyms** | 日注册数, 每日新增用户 |
| **Formula** | COUNT(DISTINCT user_id) GROUP BY register_date |

#### Daily Message Count (当日消息数)
| Attribute | Value |
|-----------|-------|
| **English Term** | daily_message_count |
| **Field** | id, creation_date |
| **Table** | dwd_customer_push_message_detail_si |
| **Description** | Number of push messages sent on the current day |
| **Synonyms** | 日消息数, 每日推送数 |
| **Formula** | COUNT(id) GROUP BY creation_date |

#### Total User Count (累计用户数)
| Attribute | Value |
|-----------|-------|
| **English Term** | total_user_count |
| **Field** | user_id |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Historical cumulative total number of users |
| **Synonyms** | 总用户数, 用户总量 |
| **Formula** | COUNT(DISTINCT user_id) |

#### Total Feedback Count (累计反馈数)
| Attribute | Value |
|-----------|-------|
| **English Term** | total_feedback_count |
| **Field** | id |
| **Table** | dwd_customer_feedback_detail_si |
| **Description** | Historical cumulative total number of feedbacks |
| **Synonyms** | 总反馈数 |
| **Formula** | COUNT(DISTINCT id) |

---

### Benefit Display Related

#### Benefit Display (收益展示)
| Attribute | Value |
|-----------|-------|
| **English Term** | benefit_show |
| **Field** | benefit_show_flag |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Whether to display user's energy benefits in APP |
| **Synonyms** | 收益显示 |

#### Benefit Display On Rate (收益展示开启率)
| Attribute | Value |
|-----------|-------|
| **English Term** | benefit_show_on_rate |
| **Field** | benefit_show_flag, user_id |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Ratio of users with benefit display enabled |
| **Synonyms** | 收益展示率 |
| **Formula** | COUNT(DISTINCT CASE WHEN benefit_show_flag = 1 THEN user_id END) / COUNT(DISTINCT user_id) × 100% |

---

### Referral Code Related

#### Referral Code (推荐码)
| Attribute | Value |
|-----------|-------|
| **English Term** | recommend_code |
| **Field** | recommend_code |
| **Table** | dwd_customer_user_detail_si |
| **Description** | User's exclusive referral code for inviting new users |
| **Synonyms** | 邀请码, 分享码 |

#### Has Referral Code Count (有推荐码用户数)
| Attribute | Value |
|-----------|-------|
| **English Term** | has_recommend_code_count |
| **Field** | has_recommend_code, user_id |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Number of users with referral codes |
| **Synonyms** | 推荐码用户数 |
| **Formula** | COUNT(DISTINCT CASE WHEN has_recommend_code = 1 THEN user_id END) |

---

### Smart Feature Related

#### Smart Question (智能问答)
| Attribute | Value |
|-----------|-------|
| **English Term** | smart_question |
| **Field** | smart_question_count |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Number of times user has used smart Q&A feature |
| **Synonyms** | AI问答 |

#### Bill Recognition (账单识别)
| Attribute | Value |
|-----------|-------|
| **English Term** | bill_recognition |
| **Field** | bill_recognition_count |
| **Table** | dwd_customer_user_detail_si |
| **Description** | Number of times user has used bill recognition feature |
| **Synonyms** | 电费识别, 账单OCR |

---

## Abbreviations

| Abbreviation | Full Name | Chinese Name | Description |
|--------------|-----------|--------------|-------------|
| **APP** | Application | 应用程序 | Mobile application used by FranklinWH end users |
| **NPS** | Net Promoter Score | 净推荐值 | Metric measuring user recommendation willingness, collected through surveys |
| **FCM** | Firebase Cloud Messaging | Firebase云消息 | Push message service provided by Google |
| **TOU** | Time-Of-Use | 分时电价 | Pricing method charging different electricity rates for different time periods |
| **VPP** | Virtual Power Plant | 虚拟电厂 | Platform aggregating distributed energy resources into dispatchable power |
| **FWH** | FranklinWH | 富兰克林家庭储能 | FranklinWH home energy storage system brand |

---

## Enumeration Values

### User Status (user_status)

**Field**: status  
**Table**: dwd_customer_user_detail_si  
**Description**: Account status of end users

| Code | Name | Description |
|------|------|-------------|
| 1 | Enabled | Account in normal use |

### Is Demo User (is_demo)

**Field**: is_demo  
**Table**: dwd_customer_user_detail_si  
**Description**: Whether user is a demo user

| Code | Name | Description |
|------|------|-------------|
| 0 | Formal | Real end user |
| 1 | Demo | Test user for demonstration |

### Admin User Status (man_user_status)

**Field**: status  
**Table**: dwd_customer_man_user_detail_si  
**Description**: Account status of backend management users

| Code | Name | Description |
|------|------|-------------|
| 1 | Enabled | Account in normal use |

### Admin User Account Type (man_user_account_type)

**Field**: account_type  
**Table**: dwd_customer_man_user_detail_si  
**Description**: Account type of backend management users

| Code | Name | Description |
|------|------|-------------|
| 0 | Manufacturer | Device manufacturer account |
| 1 | Distributor | Product distributor account |
| 2 | Installer | Device installer account |
| 3 | Maintainer | Device maintainer account |

### Admin User Level (man_user_level)

**Field**: level  
**Table**: dwd_customer_man_user_detail_si  
**Description**: Permission level of backend management users

| Code | Name | Description |
|------|------|-------------|
| 0 | Super Admin | Administrator with highest permissions |
| 1 | Regular User | User with regular permissions |

### Company Type (company_type)

**Field**: company_type  
**Table**: dwd_customer_man_company_detail_si  
**Description**: Business type of company

| Code | Name | Description |
|------|------|-------------|
| 1 | Distributor | Product distribution company |
| 2 | Installer | Device installation company |
| 4 | Finance | Company providing financial services |

### Site Source (site_source)

**Field**: site_source  
**Table**: dwd_customer_site_detail_si  
**Description**: Source type of site data

| Code | Name | Description |
|------|------|-------------|
| formal | Formal Site | Formally installed site |
| pre_created | Pre-created Site | Pre-created site pending installation |

### Site Job Status (site_job_status)

**Field**: job_status_code  
**Table**: dwd_customer_site_detail_si  
**Description**: Progress status of site installation task

| Code | Name | Description |
|------|------|-------------|
| 1 | Pending | Task waiting to be processed |
| 2 | In Progress | Task being processed |
| 3 | Completed | Task completed |
| 4 | Cancelled | Task cancelled |

### Consent Status (consent_status)

**Field**: consent_status  
**Table**: dwd_customer_consent_record_detail_si  
**Description**: User's consent status for privacy policy

| Code | Name | Description |
|------|------|-------------|
| Agree | Agreed | User agreed to privacy policy |
| Reject | Rejected | User rejected privacy policy |

### Consent User Type (consent_user_type)

**Field**: user_type  
**Table**: dwd_customer_consent_record_detail_si  
**Description**: User type agreeing to privacy policy

| Code | Name | Description |
|------|------|-------------|
| 0 | Type 0 | Uncategorized user |
| 1 | End User | APP end user |
| 2 | Installer | Installer user |

### Feedback Status (feedback_status)

**Field**: status  
**Table**: dwd_customer_feedback_detail_si  
**Description**: Processing status of user feedback

| Code | Name | Description |
|------|------|-------------|
| 0 | Pending | Feedback waiting to be processed |
| 1 | In Progress | Feedback being processed |
| 2 | Processed | Feedback processing completed |

### Activity Source (activity_source)

**Field**: activity_source  
**Table**: dwd_customer_activity_join_detail_si  
**Description**: Source type of activity

| Code | Name | Description |
|------|------|-------------|
| nps | NPS Survey | Net Promoter Score survey activity |
| common | Common Activity | Regular marketing operation activity |

### Activity Join Flag (activity_join_flag)

**Field**: join_flag  
**Table**: dwd_customer_activity_join_detail_si  
**Description**: Whether user participated in activity

| Code | Name | Description |
|------|------|-------------|
| 0 | Not Joined | User did not participate |
| 1 | Joined | User participated |

### Message Read Status (message_read_status)

**Field**: read_status  
**Table**: dwd_customer_push_message_detail_si  
**Description**: Read status of push messages

| Code | Name | Description |
|------|------|-------------|
| 0 | Unread | Message not read |
| 1 | Read | Message has been read |

### Message Send Status (message_send_status)

**Field**: send_status  
**Table**: dwd_customer_push_message_detail_si  
**Description**: Send status of push messages

| Code | Name | Description |
|------|------|-------------|
| 0 | Not Sent | Message waiting to be sent |
| 1 | Sent | Message sent successfully |
| 2 | Send Failed | Message send failed |

### Message Type (message_type)

**Field**: msg_type  
**Table**: dwd_customer_push_message_detail_si  
**Description**: Type of push messages

| Code | Name | Description |
|------|------|-------------|
| 1 | Alert | Device alert type message |
| 2 | Backend Push | Backend operation push message |

### Push Type (push_type)

**Field**: push_type  
**Table**: dwd_customer_push_message_detail_si  
**Description**: Target user type of push messages

| Code | Name | Description |
|------|------|-------------|
| 1 | End User | Push to end users |
| 2 | Installer | Push to installers |

### System Message User Type (system_message_user_type)

**Field**: user_type  
**Table**: dwd_customer_system_message_detail_si  
**Description**: User type of system message recipients

| Code | Name | Description |
|------|------|-------------|
| 1 | End User | APP end user |
| 2 | Installer | Installer user |

### System Message Read Status (system_message_read_status)

**Field**: read_status  
**Table**: dwd_customer_system_message_detail_si  
**Description**: Read status of system messages

| Code | Name | Description |
|------|------|-------------|
| 0 | Unread | Message not read |
| 1 | Read | Message has been read |

### Share Status (share_status)

**Field**: status  
**Table**: dwd_customer_share_detail_si  
**Description**: Confirmation status of device sharing

| Code | Name | Description |
|------|------|-------------|
| 0 | Pending | Waiting for receiver confirmation |
| 1 | Accepted | Receiver accepted the share |
| 2 | Rejected | Receiver rejected the share |
