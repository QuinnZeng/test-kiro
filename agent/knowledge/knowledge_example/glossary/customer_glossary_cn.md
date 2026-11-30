# 客户域业务术语词典

> **领域**: customer  
> **版本**: 1.0  
> **最后更新**: 2026-10-13

---

## 目录

- [术语映射](#术语映射)
  - [用户相关](#用户相关)
  - [管理用户相关](#管理用户相关)
  - [公司相关](#公司相关)
  - [站点相关](#站点相关)
  - [家庭群组相关](#家庭群组相关)
  - [隐私同意相关](#隐私同意相关)
  - [用户反馈相关](#用户反馈相关)
  - [活动参与相关](#活动参与相关)
  - [推送消息相关](#推送消息相关)
  - [系统消息相关](#系统消息相关)
  - [用户推送设置相关](#用户推送设置相关)
  - [设备分享相关](#设备分享相关)
  - [客户总览相关](#客户总览相关)
  - [收益展示相关](#收益展示相关)
  - [推荐码相关](#推荐码相关)
  - [智能功能相关](#智能功能相关)
- [缩写词](#缩写词)
- [枚举值说明](#枚举值说明)

---

## 术语映射

### 用户相关

#### 终端用户
| 属性 | 值 |
|------|-----|
| **英文术语** | end_user |
| **字段** | user_id |
| **表** | dwd_customer_user_detail_si |
| **描述** | 使用FranklinWH APP的终端消费者，即家庭储能系统的业主 |
| **同义词** | APP用户, 业主, 客户, ter_user, homeowner |

#### 用户数
| 属性 | 值 |
|------|-----|
| **英文术语** | user_count |
| **字段** | user_id |
| **表** | dwd_customer_user_detail_si |
| **描述** | 终端用户的数量（去重user_id） |
| **同义词** | 客户数, 用户总数, 业主数 |
| **计算公式** | COUNT(DISTINCT user_id) |
| **示例SQL** | `SELECT COUNT(DISTINCT user_id) FROM dwd_customer_user_detail_si WHERE is_demo = 0` |

#### 新增用户数
| 属性 | 值 |
|------|-----|
| **英文术语** | new_user_count |
| **字段** | user_id, register_date |
| **表** | dwd_customer_user_detail_si |
| **描述** | 指定日期新注册的用户数量 |
| **同义词** | 日注册数, 新注册用户, 每日新增 |
| **计算公式** | COUNT(DISTINCT user_id) |
| **示例SQL** | `SELECT COUNT(DISTINCT user_id) FROM dwd_customer_user_detail_si WHERE register_date = DATE_FORMAT(CURRENT_DATE(), '%Y-%m-%d')` |

#### Demo用户
| 属性 | 值 |
|------|-----|
| **英文术语** | demo_user |
| **字段** | is_demo |
| **表** | dwd_customer_user_detail_si |
| **描述** | 用于演示目的的测试用户，is_demo=1 |
| **同义词** | 演示用户, 测试用户 |

#### 正式用户
| 属性 | 值 |
|------|-----|
| **英文术语** | formal_user |
| **字段** | is_demo |
| **表** | dwd_customer_user_detail_si |
| **描述** | 真实的终端用户，is_demo=0 |
| **同义词** | 真实用户, 生产用户 |

#### 活跃用户
| 属性 | 值 |
|------|-----|
| **英文术语** | active_user |
| **字段** | login_finally_time |
| **表** | dwd_customer_user_detail_si |
| **描述** | 在指定时间段内有登录记录的用户 |
| **同义词** | 活跃客户 |

#### 登录次数
| 属性 | 值 |
|------|-----|
| **英文术语** | login_count |
| **字段** | login_count |
| **表** | dwd_customer_user_detail_si |
| **描述** | 用户累计登录APP的次数 |
| **同义词** | 登录数 |

#### 设备数
| 属性 | 值 |
|------|-----|
| **英文术语** | device_count |
| **字段** | device_count |
| **表** | dwd_customer_user_detail_si |
| **描述** | 用户绑定的设备数量 |
| **同义词** | 绑定设备数, 关联设备数 |

---

### 管理用户相关

#### 管理员用户
| 属性 | 值 |
|------|-----|
| **英文术语** | admin_user |
| **字段** | id |
| **表** | dwd_customer_man_user_detail_si |
| **描述** | 管理后台的用户，包括厂商、分销商、安装商等 |
| **同义词** | 后台用户, 管理员, man_user |

#### 安装商
| 属性 | 值 |
|------|-----|
| **英文术语** | installer |
| **字段** | account_type |
| **表** | dwd_customer_man_user_detail_si |
| **描述** | 负责安装储能系统的公司或人员，account_type=2 |
| **同义词** | 安装人员, 安装公司, installer |

#### 分销商
| 属性 | 值 |
|------|-----|
| **英文术语** | distributor |
| **字段** | account_type |
| **表** | dwd_customer_man_user_detail_si |
| **描述** | 负责销售和分销产品的公司，account_type=1 |
| **同义词** | 经销商, distributor |

#### 厂商
| 属性 | 值 |
|------|-----|
| **英文术语** | manufacturer |
| **字段** | account_type |
| **表** | dwd_customer_man_user_detail_si |
| **描述** | 设备制造商，account_type=0 |
| **同义词** | 制造商 |

#### 维护商
| 属性 | 值 |
|------|-----|
| **英文术语** | maintainer |
| **字段** | account_type |
| **表** | dwd_customer_man_user_detail_si |
| **描述** | 负责设备维护的公司或人员，account_type=3 |
| **同义词** | 维护人员 |

#### 安装商数
| 属性 | 值 |
|------|-----|
| **英文术语** | installer_count |
| **字段** | id, account_type |
| **表** | dwd_customer_man_user_detail_si |
| **描述** | 安装商的数量 |
| **同义词** | 安装商总数 |
| **计算公式** | COUNT(DISTINCT CASE WHEN account_type = 2 THEN id END) |

#### 分销商数
| 属性 | 值 |
|------|-----|
| **英文术语** | distributor_count |
| **字段** | id, account_type |
| **表** | dwd_customer_man_user_detail_si |
| **描述** | 分销商的数量 |
| **同义词** | 分销商总数 |
| **计算公式** | COUNT(DISTINCT CASE WHEN account_type = 1 THEN id END) |

---

### 公司相关

#### 安装商公司
| 属性 | 值 |
|------|-----|
| **英文术语** | installer_company |
| **字段** | id |
| **表** | dwd_customer_man_company_detail_si |
| **描述** | 安装商所属的公司实体 |
| **同义词** | 安装公司 |

#### 公司认证
| 属性 | 值 |
|------|-----|
| **英文术语** | company_certification |
| **字段** | certification_status |
| **表** | dwd_customer_man_company_detail_si |
| **描述** | 公司的认证状态 |
| **同义词** | 认证状态 |

---

### 站点相关

#### 站点
| 属性 | 值 |
|------|-----|
| **英文术语** | site |
| **字段** | site_pk |
| **表** | dwd_customer_site_detail_si |
| **描述** | 安装了储能系统的地点，通常是用户的住宅或商业场所 |
| **同义词** | 安装点, 安装地点, 项目地址, site |

#### 正式站点
| 属性 | 值 |
|------|-----|
| **英文术语** | formal_site |
| **字段** | site_source |
| **表** | dwd_customer_site_detail_si |
| **描述** | 已完成安装的正式站点，site_source='formal' |
| **同义词** | 已安装站点 |

#### 预创建站点
| 属性 | 值 |
|------|-----|
| **英文术语** | pre_created_site |
| **字段** | site_source |
| **表** | dwd_customer_site_detail_si |
| **描述** | 预先创建但尚未完成安装的站点，site_source='pre_created' |
| **同义词** | 预建站点, 待安装站点 |

#### 站点数
| 属性 | 值 |
|------|-----|
| **英文术语** | site_count |
| **字段** | site_pk |
| **表** | dwd_customer_site_detail_si |
| **描述** | 站点的数量（去重site_pk） |
| **同义词** | 安装点数 |
| **计算公式** | COUNT(DISTINCT site_pk) |

#### 任务状态
| 属性 | 值 |
|------|-----|
| **英文术语** | job_status |
| **字段** | job_status_code |
| **表** | dwd_customer_site_detail_si |
| **描述** | 站点安装任务的状态 |
| **同义词** | 作业状态, 安装状态 |

---

### 家庭群组相关

#### 家庭群组
| 属性 | 值 |
|------|-----|
| **英文术语** | home_group |
| **字段** | group_id |
| **表** | dwd_customer_home_group_device_detail_si |
| **描述** | 用户创建的设备分组，用于管理多个设备 |
| **同义词** | 设备群组, 家庭分组 |

---

### 隐私同意相关

#### 隐私同意
| 属性 | 值 |
|------|-----|
| **英文术语** | privacy_consent |
| **字段** | consent_status |
| **表** | dwd_customer_consent_record_detail_si |
| **描述** | 用户对隐私政策的同意记录 |
| **同义词** | 同意记录, 隐私协议 |

#### 同意率
| 属性 | 值 |
|------|-----|
| **英文术语** | agree_rate |
| **字段** | consent_status |
| **表** | dwd_customer_consent_record_detail_si |
| **描述** | 用户同意隐私政策的比例 |
| **同义词** | 同意比例, 接受率 |
| **计算公式** | SUM(CASE WHEN consent_status = 'Agree' THEN 1 ELSE 0 END) / SUM(CASE WHEN consent_status IN ('Agree', 'Reject') THEN 1 ELSE 0 END) × 100% |
| **示例SQL** | `SELECT ROUND(SUM(CASE WHEN consent_status = 'Agree' THEN 1 ELSE 0 END) * 100.0 / NULLIF(SUM(CASE WHEN consent_status IN ('Agree', 'Reject') THEN 1 ELSE 0 END), 0), 2) as agree_rate_pct FROM dwd_customer_consent_record_detail_si` |

#### 政策版本
| 属性 | 值 |
|------|-----|
| **英文术语** | policy_version |
| **字段** | policy_version |
| **表** | dwd_customer_consent_record_detail_si |
| **描述** | 隐私政策的版本号 |
| **同义词** | 协议版本 |

---

### 用户反馈相关

#### 用户反馈
| 属性 | 值 |
|------|-----|
| **英文术语** | user_feedback |
| **字段** | id |
| **表** | dwd_customer_feedback_detail_si |
| **描述** | 用户提交的反馈意见或问题 |
| **同义词** | 反馈, 意见反馈, feedback |

#### 反馈数
| 属性 | 值 |
|------|-----|
| **英文术语** | feedback_count |
| **字段** | id |
| **表** | dwd_customer_feedback_detail_si |
| **描述** | 用户反馈的数量 |
| **同义词** | 反馈总数 |
| **计算公式** | COUNT(DISTINCT id) |

#### 反馈评分
| 属性 | 值 |
|------|-----|
| **英文术语** | feedback_score |
| **字段** | score |
| **表** | dwd_customer_feedback_record_detail_si |
| **描述** | 用户对APP或服务的评分 |
| **同义词** | 评分, 打分 |

#### 平均评分
| 属性 | 值 |
|------|-----|
| **英文术语** | avg_score |
| **字段** | score |
| **表** | dwd_customer_feedback_record_detail_si |
| **描述** | 用户反馈的平均评分 |
| **同义词** | 平均分 |
| **计算公式** | AVG(score) |

#### 反馈状态
| 属性 | 值 |
|------|-----|
| **英文术语** | feedback_status |
| **字段** | status |
| **表** | dwd_customer_feedback_detail_si |
| **描述** | 反馈的处理状态 |
| **同义词** | 处理状态 |

---

### 活动参与相关

#### 活动参与
| 属性 | 值 |
|------|-----|
| **英文术语** | activity_join |
| **字段** | join_flag |
| **表** | dwd_customer_activity_join_detail_si |
| **描述** | 用户参与活动的记录 |
| **同义词** | 活动记录 |

#### NPS活动
| 属性 | 值 |
|------|-----|
| **英文术语** | nps_activity |
| **字段** | activity_source |
| **表** | dwd_customer_activity_join_detail_si |
| **描述** | 净推荐值调研活动，activity_source='nps' |
| **同义词** | NPS调研, 净推荐值调查 |

#### 普通活动
| 属性 | 值 |
|------|-----|
| **英文术语** | common_activity |
| **字段** | activity_source |
| **表** | dwd_customer_activity_join_detail_si |
| **描述** | 普通营销或运营活动，activity_source='common' |
| **同义词** | 营销活动 |

#### 参与率
| 属性 | 值 |
|------|-----|
| **英文术语** | join_rate |
| **字段** | join_flag |
| **表** | dwd_customer_activity_join_detail_si |
| **描述** | 用户参与活动的比例 |
| **同义词** | 活动参与率 |
| **计算公式** | SUM(CASE WHEN join_flag = 1 THEN 1 ELSE 0 END) / COUNT(*) × 100% |

---

### 推送消息相关

#### 推送消息
| 属性 | 值 |
|------|-----|
| **英文术语** | push_message |
| **字段** | push_message_id |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 发送给用户的APP推送通知 |
| **同义词** | 推送通知, 消息推送, push_notification |

#### 告警消息
| 属性 | 值 |
|------|-----|
| **英文术语** | alert_message |
| **字段** | msg_type |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 设备告警类型的推送消息，msg_type=1 |
| **同义词** | 告警推送, 告警通知 |

#### 后台推送
| 属性 | 值 |
|------|-----|
| **英文术语** | backend_push |
| **字段** | msg_type |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 后台运营人员发送的推送消息，msg_type=2 |
| **同义词** | 运营推送, 通知推送 |

#### 消息阅读率
| 属性 | 值 |
|------|-----|
| **英文术语** | message_read_rate |
| **字段** | read_status, send_status |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 用户阅读推送消息的比例 |
| **同义词** | 阅读率, 打开率 |
| **计算公式** | SUM(CASE WHEN send_status = 1 AND read_status = 1 THEN 1 ELSE 0 END) / SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END) × 100% |
| **示例SQL** | `SELECT ROUND(SUM(CASE WHEN read_status = 1 THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2) as read_rate_pct FROM dwd_customer_push_message_detail_si WHERE send_status = 1` |

#### 消息发送数
| 属性 | 值 |
|------|-----|
| **英文术语** | message_send_count |
| **字段** | send_status |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 成功发送的消息数量 |
| **同义词** | 发送数, 推送数 |
| **计算公式** | SUM(CASE WHEN send_status = 1 THEN 1 ELSE 0 END) |

#### 消息阅读数
| 属性 | 值 |
|------|-----|
| **英文术语** | message_read_count |
| **字段** | read_status |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 用户已阅读的消息数量 |
| **同义词** | 已读数 |
| **计算公式** | SUM(CASE WHEN read_status = 1 THEN 1 ELSE 0 END) |

#### 消息未读数
| 属性 | 值 |
|------|-----|
| **英文术语** | message_unread_count |
| **字段** | read_status |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 用户未阅读的消息数量 |
| **同义词** | 未读数 |
| **计算公式** | SUM(CASE WHEN read_status = 0 THEN 1 ELSE 0 END) |

#### 事件分类
| 属性 | 值 |
|------|-----|
| **英文术语** | event_classification |
| **字段** | event_classification_id |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 推送消息关联的事件分类 |
| **同义词** | 消息分类, 告警分类 |

---

### 系统消息相关

#### 系统消息
| 属性 | 值 |
|------|-----|
| **英文术语** | system_message |
| **字段** | message_id |
| **表** | dwd_customer_system_message_detail_si |
| **描述** | 系统级别的通知消息，如公告、维护通知等 |
| **同义词** | 系统通知, 系统公告 |

---

### 用户推送设置相关

#### 推送设置
| 属性 | 值 |
|------|-----|
| **英文术语** | push_setting |
| **字段** | id |
| **表** | dwd_customer_user_push_setting_detail_si |
| **描述** | 用户的消息推送偏好设置 |
| **同义词** | 通知设置, 消息订阅 |

#### 订阅数
| 属性 | 值 |
|------|-----|
| **英文术语** | subscribed_count |
| **字段** | subscribed_count |
| **表** | dwd_customer_user_push_setting_detail_si |
| **描述** | 用户订阅的消息分类数量 |
| **同义词** | 订阅分类数 |

#### 屏蔽时间
| 属性 | 值 |
|------|-----|
| **英文术语** | block_time |
| **字段** | block_time |
| **表** | dwd_customer_user_push_setting_detail_si |
| **描述** | 用户设置的免打扰时间段 |
| **同义词** | 免打扰时间, 勿扰时间 |

---

### 设备分享相关

#### 设备分享
| 属性 | 值 |
|------|-----|
| **英文术语** | device_share |
| **字段** | sharer, receiver, device_no |
| **表** | dwd_customer_share_detail_si |
| **描述** | 用户将设备分享给其他用户的记录 |
| **同义词** | 分享记录 |

#### 分享次数
| 属性 | 值 |
|------|-----|
| **英文术语** | share_count |
| **字段** | id |
| **表** | dwd_customer_share_detail_si |
| **描述** | 设备被分享的总次数 |
| **同义词** | 分享数 |
| **计算公式** | COUNT(DISTINCT id) |

#### 被分享设备数
| 属性 | 值 |
|------|-----|
| **英文术语** | shared_device_count |
| **字段** | device_no |
| **表** | dwd_customer_share_detail_si |
| **描述** | 被分享的设备数量 |
| **同义词** | 分享设备数 |
| **计算公式** | COUNT(DISTINCT device_no) |

---

### 客户总览相关

#### 当日注册数
| 属性 | 值 |
|------|-----|
| **英文术语** | daily_register_count |
| **字段** | user_id, register_date |
| **表** | dwd_customer_user_detail_si |
| **描述** | 当日新注册的用户数量 |
| **同义词** | 日注册数, 每日新增用户 |
| **计算公式** | COUNT(DISTINCT user_id) GROUP BY register_date |

#### 当日消息数
| 属性 | 值 |
|------|-----|
| **英文术语** | daily_message_count |
| **字段** | id, creation_date |
| **表** | dwd_customer_push_message_detail_si |
| **描述** | 当日发送的推送消息数量 |
| **同义词** | 日消息数, 每日推送数 |
| **计算公式** | COUNT(id) GROUP BY creation_date |

#### 累计用户数
| 属性 | 值 |
|------|-----|
| **英文术语** | total_user_count |
| **字段** | user_id |
| **表** | dwd_customer_user_detail_si |
| **描述** | 历史累计的用户总数 |
| **同义词** | 总用户数, 用户总量 |
| **计算公式** | COUNT(DISTINCT user_id) |

#### 累计反馈数
| 属性 | 值 |
|------|-----|
| **英文术语** | total_feedback_count |
| **字段** | id |
| **表** | dwd_customer_feedback_detail_si |
| **描述** | 历史累计的反馈总数 |
| **同义词** | 总反馈数 |
| **计算公式** | COUNT(DISTINCT id) |

---

### 收益展示相关

#### 收益展示
| 属性 | 值 |
|------|-----|
| **英文术语** | benefit_show |
| **字段** | benefit_show_flag |
| **表** | dwd_customer_user_detail_si |
| **描述** | 是否在APP中展示用户的能源收益 |
| **同义词** | 收益显示 |

#### 收益展示开启率
| 属性 | 值 |
|------|-----|
| **英文术语** | benefit_show_on_rate |
| **字段** | benefit_show_flag, user_id |
| **表** | dwd_customer_user_detail_si |
| **描述** | 开启收益展示的用户比例 |
| **同义词** | 收益展示率 |
| **计算公式** | COUNT(DISTINCT CASE WHEN benefit_show_flag = 1 THEN user_id END) / COUNT(DISTINCT user_id) × 100% |

---

### 推荐码相关

#### 推荐码
| 属性 | 值 |
|------|-----|
| **英文术语** | recommend_code |
| **字段** | recommend_code |
| **表** | dwd_customer_user_detail_si |
| **描述** | 用户的专属推荐码，用于邀请新用户 |
| **同义词** | 邀请码, 分享码 |

#### 有推荐码用户数
| 属性 | 值 |
|------|-----|
| **英文术语** | has_recommend_code_count |
| **字段** | has_recommend_code, user_id |
| **表** | dwd_customer_user_detail_si |
| **描述** | 拥有推荐码的用户数量 |
| **同义词** | 推荐码用户数 |
| **计算公式** | COUNT(DISTINCT CASE WHEN has_recommend_code = 1 THEN user_id END) |

---

### 智能功能相关

#### 智能问答
| 属性 | 值 |
|------|-----|
| **英文术语** | smart_question |
| **字段** | smart_question_count |
| **表** | dwd_customer_user_detail_si |
| **描述** | 用户使用智能问答功能的次数 |
| **同义词** | AI问答 |

#### 账单识别
| 属性 | 值 |
|------|-----|
| **英文术语** | bill_recognition |
| **字段** | bill_recognition_count |
| **表** | dwd_customer_user_detail_si |
| **描述** | 用户使用账单识别功能的次数 |
| **同义词** | 电费识别, 账单OCR |

---

## 缩写词

| 缩写 | 英文全称 | 中文全称 | 描述 |
|------|----------|----------|------|
| **APP** | Application | 应用程序 | FranklinWH终端用户使用的移动应用程序 |
| **NPS** | Net Promoter Score | 净推荐值 | 衡量用户推荐意愿的指标，通过调研收集 |
| **FCM** | Firebase Cloud Messaging | Firebase云消息 | Google提供的推送消息服务 |
| **TOU** | Time-Of-Use | 分时电价 | 根据不同时段收取不同电费的定价方式 |
| **VPP** | Virtual Power Plant | 虚拟电厂 | 将分布式能源聚合为可调度电力资源的平台 |
| **FWH** | FranklinWH | 富兰克林家庭储能 | FranklinWH家庭储能系统品牌 |

---

## 枚举值说明

### 用户状态 (user_status)

**字段**: status  
**表**: dwd_customer_user_detail_si  
**描述**: 终端用户的账号状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 1 | 启用 | 账号正常使用 |

### 是否Demo用户 (is_demo)

**字段**: is_demo  
**表**: dwd_customer_user_detail_si  
**描述**: 是否为演示用户

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 正式 | 真实的终端用户 |
| 1 | Demo | 用于演示的测试用户 |

### 管理用户状态 (man_user_status)

**字段**: status  
**表**: dwd_customer_man_user_detail_si  
**描述**: 管理后台用户的账号状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 1 | 启用 | 账号正常使用 |

### 管理用户账号类型 (man_user_account_type)

**字段**: account_type  
**表**: dwd_customer_man_user_detail_si  
**描述**: 管理后台用户的账号类型

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 厂商 | 设备制造商账号 |
| 1 | 分销商 | 产品分销商账号 |
| 2 | 安装商 | 设备安装商账号 |
| 3 | 维护商 | 设备维护商账号 |

### 管理用户级别 (man_user_level)

**字段**: level  
**表**: dwd_customer_man_user_detail_si  
**描述**: 管理后台用户的权限级别

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 超级管理员 | 拥有最高权限的管理员 |
| 1 | 普通用户 | 普通权限用户 |

### 公司类型 (company_type)

**字段**: company_type  
**表**: dwd_customer_man_company_detail_si  
**描述**: 公司的业务类型

| 代码 | 名称 | 描述 |
|------|------|------|
| 1 | 分销商 | 产品分销公司 |
| 2 | 安装商 | 设备安装公司 |
| 4 | 金融商 | 提供金融服务的公司 |

### 站点来源 (site_source)

**字段**: site_source  
**表**: dwd_customer_site_detail_si  
**描述**: 站点数据的来源类型

| 代码 | 名称 | 描述 |
|------|------|------|
| formal | 正式站点 | 已完成安装的正式站点 |
| pre_created | 预创建站点 | 预先创建的待安装站点 |

### 站点任务状态 (site_job_status)

**字段**: job_status_code  
**表**: dwd_customer_site_detail_si  
**描述**: 站点安装任务的进度状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 1 | 待处理 | 任务等待处理 |
| 2 | 处理中 | 任务正在处理 |
| 3 | 已完成 | 任务已完成 |
| 4 | 已取消 | 任务已取消 |

### 隐私同意状态 (consent_status)

**字段**: consent_status  
**表**: dwd_customer_consent_record_detail_si  
**描述**: 用户对隐私政策的同意状态

| 代码 | 名称 | 描述 |
|------|------|------|
| Agree | 同意 | 用户同意隐私政策 |
| Reject | 拒绝 | 用户拒绝隐私政策 |

### 用户类型（隐私同意） (consent_user_type)

**字段**: user_type  
**表**: dwd_customer_consent_record_detail_si  
**描述**: 同意隐私政策的用户类型

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 类型0 | 未分类用户 |
| 1 | 终端用户 | APP终端用户 |
| 2 | 安装商 | 安装商用户 |

### 反馈处理状态 (feedback_status)

**字段**: status  
**表**: dwd_customer_feedback_detail_si  
**描述**: 用户反馈的处理状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 待处理 | 反馈等待处理 |
| 1 | 处理中 | 反馈正在处理 |
| 2 | 已处理 | 反馈已处理完成 |

### 活动来源 (activity_source)

**字段**: activity_source  
**表**: dwd_customer_activity_join_detail_si  
**描述**: 活动的来源类型

| 代码 | 名称 | 描述 |
|------|------|------|
| nps | NPS调研 | 净推荐值调研活动 |
| common | 普通活动 | 普通营销运营活动 |

### 活动参与标志 (activity_join_flag)

**字段**: join_flag  
**表**: dwd_customer_activity_join_detail_si  
**描述**: 用户是否参与活动

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 未参与 | 用户未参与活动 |
| 1 | 已参与 | 用户已参与活动 |

### 消息阅读状态 (message_read_status)

**字段**: read_status  
**表**: dwd_customer_push_message_detail_si  
**描述**: 推送消息的阅读状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 未读 | 消息未被阅读 |
| 1 | 已读 | 消息已被阅读 |

### 消息发送状态 (message_send_status)

**字段**: send_status  
**表**: dwd_customer_push_message_detail_si  
**描述**: 推送消息的发送状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 未发送 | 消息等待发送 |
| 1 | 已发送 | 消息发送成功 |
| 2 | 发送失败 | 消息发送失败 |

### 消息类型 (message_type)

**字段**: msg_type  
**表**: dwd_customer_push_message_detail_si  
**描述**: 推送消息的类型

| 代码 | 名称 | 描述 |
|------|------|------|
| 1 | 告警 | 设备告警类消息 |
| 2 | 后台推送 | 后台运营推送的消息 |

### 推送类型 (push_type)

**字段**: push_type  
**表**: dwd_customer_push_message_detail_si  
**描述**: 推送消息的目标用户类型

| 代码 | 名称 | 描述 |
|------|------|------|
| 1 | 终端用户 | 推送给终端用户 |
| 2 | 安装商 | 推送给安装商 |

### 系统消息用户类型 (system_message_user_type)

**字段**: user_type  
**表**: dwd_customer_system_message_detail_si  
**描述**: 系统消息接收者的用户类型

| 代码 | 名称 | 描述 |
|------|------|------|
| 1 | 终端用户 | APP终端用户 |
| 2 | 安装商 | 安装商用户 |

### 系统消息阅读状态 (system_message_read_status)

**字段**: read_status  
**表**: dwd_customer_system_message_detail_si  
**描述**: 系统消息的阅读状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 未读 | 消息未被阅读 |
| 1 | 已读 | 消息已被阅读 |

### 设备分享状态 (share_status)

**字段**: status  
**表**: dwd_customer_share_detail_si  
**描述**: 设备分享的确认状态

| 代码 | 名称 | 描述 |
|------|------|------|
| 0 | 待确认 | 等待接收方确认 |
| 1 | 已同意 | 接收方已同意 |
| 2 | 已拒绝 | 接收方已拒绝 |
