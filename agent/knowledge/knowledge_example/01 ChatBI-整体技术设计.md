# 01 ChatBI-整体技术设计

## 一、系统概述

### 1.1 项目背景

FranklinWH 是一家专注于家庭储能系统的科技公司，产品包括 aGate（智能网关）和 aPower（电池模组）。为了提升数据分析效率，需要构建一个基于自然语言的数据查询分析系统（ChatBI），让业务人员能够通过自然语言快速获取数据洞察。

### 1.2 核心功能

ChatBI 系统聚焦于 **数据查询分析** 核心功能：

```plaintext
用户自然语言问题 → 领域路由 → 知识检索 → SQL生成 → 执行查询 → 结果解读

```

**支持的查询场景**：

*   VPP项目分析（设备参与率、事件执行率、功率响应）
    
*   设备运维分析（在线率、告警统计、固件分布）
    
*   能源数据分析（发电量、用电量、自用率）
    
*   客户分析（用户活跃度、安装商排名、地域分布）
    
*   运营分析（TOU配置、NPS评分）
    

### 1.3 数据存储架构

采用 **冷热分离** 存储策略（主要针对设备协议数据）：

| 数据类型 | 存储位置 | 时间范围 | 特点 |
| --- | --- | --- | --- |
| **热数据** | StarRocks 内表 | 近 1 年 | 高性能实时查询 |
| **冷数据** | S3 Table 数据湖 | 1 年以前 | 低成本归档存储 |

具体冷热阈值，此处先写1年，可能缩减，后续视实际资源存储容量确定。

**数据链路**：

```plaintext
Kafka/RDS MySQL (源数据) → Spark/Flink (ETL) → StarRocks/S3 Table (查询层)

```

## 二、整体架构

### 2.1 架构图

![FranklinWH ChatBI 整体架构 (1).jpeg](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/8K4nyeLNN9AkpnLb/img/89021cd0-6fb1-4ffe-aeee-a15032a3e918.jpeg)

### 2.2 技术栈

| 层级 | 组件 | 技术选型 |
| --- | --- | --- |
| Agent 运行时 | Agent 托管 | AWS Bedrock AgentCore |
| LLM 模型 | 意图识别/SQL生成/响应生成 | Claude Opus、 Sonnet |
| 知识库 | RAG 知识存储 | AWS Knowledge Bases |
| 向量存储 | 向量索引 | Amazon S3 Vectors (SEMANTIC) |
| 热数据存储 | OLAP 查询 | StarRocks 内表 |
| 冷数据存储 | 数据湖 | S3 Table (Iceberg) |
| 数据同步 | ETL 任务 | AWS EMR (Spark/Flink) |
| 源数据库 | 业务数据 | RDS MySQL |

## 三、知识库设计

![ChatBI 知识库架构设计 - Knowledge Type 分类.jpeg](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/8K4nyeLNN9AkpnLb/img/66925328-7ca3-4d1e-b7f5-b81f96f4015b.jpeg)

知识库的更新-与后端表变更联动

### 3.1 知识类型分类 (knowledge\_type)

基于 NL2SQL 行业最佳实践，将知识库内容划分为 **6 种知识类型**：

| knowledge\_type | 名称 | 用途 | 重要性 |
| --- | --- | --- | --- |
| **schema** | 表结构元数据 | 表名、字段、类型、注释、关系 | ⭐⭐⭐⭐⭐ 核心 |
| **glossary** | 业务术语词典 | 术语→字段映射、同义词、缩写 | ⭐⭐⭐⭐⭐ 核心 |
| **fewshot** | 示例问答对 | 问题→SQL示例，In-Context Learning | ⭐⭐⭐⭐ 重要 |
| **query\_pattern** | 查询模式模板 | 参数化SQL模板、通用查询模式 | ⭐⭐⭐⭐ 重要 |
| **sql\_rule** | SQL编写规则 | 方言特性、安全约束、性能建议 | ⭐⭐⭐ 辅助 |
| **doc** | 业务领域文档 | 业务流程、指标定义、状态码 | ⭐⭐⭐ 辅助 |

### 3.2 各知识类型详解

#### 3.2.1 schema (表结构元数据) ⭐核心

**内容要素**：

*   表名、中文名称、所属领域(domain)
    
*   字段名、数据类型、中文注释
    
*   主键、索引、分区信息
    
*   表间关联关系（外键、关联字段）
    
*   数仓层级（ODS/DWD/DWS/DIM）
    
*   数据存储位置（StarRocks 热表 / S3 Table 冷表）
    

**示例文档**：

```markdown
# dwd_vpp_program_event_detail_si

## 基本信息
- 表名: dwd_vpp_program_event_detail_si
- 中文名: VPP项目事件明细表
- 领域: vpp
- 层级: DWD
- 存储: StarRocks (热数据)

## 字段说明
| 字段名 | 类型 | 说明 | 示例 |
|--------|------|------|------|
| event_id | VARCHAR | 事件ID | "EVT_20260825_001" |
| program_id | VARCHAR | 项目ID | "PROG_CAISO_001" |
| event_start_time | DATETIME | 事件开始时间 | 2026-08-25 14:00:00 |
| event_end_time | DATETIME | 事件结束时间 | 2026-08-25 18:00:00 |
| target_power_kw | DECIMAL | 目标功率(kW) | 5000.0 |
| actual_power_kw | DECIMAL | 实际功率(kW) | 4800.0 |
| execution_rate | DECIMAL | 执行率 | 0.96 |

```

#### 3.2.2 glossary (业务术语词典) ⭐核心

**内容要素**：

*   业务术语 → 数据库字段映射
    
*   同义词/别名识别
    
*   缩写词展开（SOC/EMS/TOU/DR/VPP...）
    
*   行业专业术语解释
    

**示例文档**：

```yaml
# 术语词典 - VPP领域

术语映射:
  参与率:
    字段: participation_rate
    表: dwd_vpp_program_participation_rate_si
    说明: 已注册设备数 / 可参与设备总数
    
  执行率:
    字段: execution_rate
    表: dws_vpp_event_analysis_si
    说明: 正常执行事件数 / 总事件数
    同义词: [完成率, 响应率, 达成率]
    
  功率响应:
    字段: actual_power_kw
    表: dwd_vpp_program_event_detail_si
    说明: VPP调度事件中设备实际响应的功率

缩写词:
  VPP: Virtual Power Plant (虚拟电厂)
  DR: Demand Response (需求响应)
  SOC: State of Charge (电池荷电状态)
  EMS: Energy Management System (能源管理系统)
  TOU: Time of Use (分时电价)

```

#### 3.2.3 fewshot (示例问答对)

**内容要素**：

*   典型问题 → 正确SQL 配对
    
*   覆盖各领域常见查询场景
    
*   包含复杂JOIN、聚合、分组示例
    
*   用于 In-Context Learning
    

**示例文档**：

```yaml
# VPP领域示例问答

examples:
  - question: "本月VPP调度事件的平均执行率是多少？"
    sql: |
      SELECT 
        AVG(execution_rate) as avg_execution_rate
      FROM dws_vpp_event_analysis_si
      WHERE event_date >= DATE_TRUNC('month', CURRENT_DATE())
        AND event_date < DATE_TRUNC('month', CURRENT_DATE()) + INTERVAL 1 MONTH
    domain: vpp
    complexity: simple
    
  - question: "各VPP项目的设备参与数量排名"
    sql: |
      SELECT 
        p.program_name,
        COUNT(DISTINCT d.device_sn) as device_count
      FROM dwd_vpp_program_device_detail_si d
      JOIN dim_vpp_program_si p ON d.program_id = p.program_id
      WHERE d.status = 'active'
      GROUP BY p.program_name
      ORDER BY device_count DESC
      LIMIT 10
    domain: vpp
    complexity: medium

```

#### 3.2.4 query\_pattern (查询模式模板)

**内容要素**：

*   常见查询模式的参数化模板
    
*   时间范围处理模式
    
*   聚合计算模式
    
*   冷热数据联合查询模式
    

**示例文档**：

```yaml
# 查询模式模板

patterns:
  - name: 时间范围统计
    description: 按时间范围统计指标
    template: |
      SELECT {aggregation}({metric_field}) as value
      FROM {table}
      WHERE {time_field} >= '{start_time}'
        AND {time_field} < '{end_time}'
      {group_by_clause}
    variables:
      - aggregation: SUM/AVG/COUNT/MAX/MIN
      - metric_field: 指标字段
      - time_field: 时间字段
      
  - name: 冷热数据联合查询
    description: 跨越1年时间的数据需要联合查询
    template: |
      -- 热数据 (近1年)
      SELECT * FROM {hot_table}
      WHERE {time_field} >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
      UNION ALL
      -- 冷数据 (1年以前)
      SELECT * FROM {cold_table}
      WHERE {time_field} < DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
        AND {time_field} >= '{start_time}'
    note: 冷数据表在S3 Table中，查询性能较慢

```

#### 3.2.5 sql\_rule (SQL编写规则)

**内容要素**：

*   StarRocks SQL 方言特性
    
*   禁止的SQL模式（安全/性能）
    
*   冷热数据查询策略
    
*   性能优化建议
    

**示例文档**：

```yaml
# SQL编写规则

rules:
  - category: 安全规则
    items:
      - rule: 禁止执行 DROP/DELETE/UPDATE/INSERT 语句
        level: CRITICAL
      - rule: 禁止使用 SELECT * FROM large_table 无条件全表扫描
        level: HIGH
      - rule: 时间范围查询必须有时间条件限制
        level: HIGH
        
  - category: 性能规则
    items:
      - rule: 查询结果建议添加 LIMIT 限制，默认 LIMIT 1000
        level: MEDIUM
      - rule: 大表关联时先在子查询中过滤再JOIN
        level: MEDIUM
      - rule: 冷数据查询(S3 Table)响应较慢，需提示用户
        level: INFO
        
  - category: StarRocks特性
    items:
      - rule: 使用 DATE_TRUNC 而非 DATE_FORMAT 处理日期截断
      - rule: 字符串拼接使用 CONCAT() 函数
      - rule: 空值处理使用 IFNULL() 或 COALESCE()

```

#### 3.2.6 doc (业务领域文档)

**内容要素**：

*   VPP项目业务流程
    
*   设备状态码/告警码解释
    
*   能源计算公式说明
    
*   业务指标定义
    

**示例文档**：

```markdown
# VPP需求响应业务说明

## 业务流程
1. 设备注册 → 项目报名 → 资格审核 → 参与调度
2. 调度事件 → 功率响应 → 结果统计 → 收益结算

## 核心指标定义

### 参与率 (Participation Rate)
- 公式: 已注册设备数 / 可参与设备总数 × 100%
- 数据来源: dwd_vpp_program_participation_rate_si

### 执行率 (Execution Rate)
- 公式: 正常执行事件数 / 总调度事件数 × 100%
- 数据来源: dws_vpp_event_analysis_si

### 功率达成率 (Power Achievement Rate)
- 公式: 实际响应功率 / 目标功率 × 100%
- 数据来源: dwd_vpp_program_event_detail_si

```

## 四、数据领域设计

### 4.1 五个核心数据领域 (domain)

| domain | 名称 | 数仓状态 |
| --- | --- | --- |
| **vpp** | VPP/需求响应 | ✅ DWD/DWS 完备 (15表) |
| **device** | 设备主题域 | ODS 层 |
| **energy** | 能源主题域 | ODS 层 |
| **customer** | 客户主题域 | ODS 层 |
| **operation** | 运维主题域 | ODS 层 |

### 4.2 领域详细说明

#### VPP 领域 (vpp) ⭐ 最高优先级(已完成)

*   **业务价值**: 核心收入来源，合规要求
    
*   **数仓状态**: DWD/DWS 已完善建设
    
*   **主要表**: dwd\_vpp\_program\_event\_detail\_si, dws\_vpp\_event\_analysis\_si 等 15 张
    
*   **典型查询**: 参与率、执行率、功率响应、收益统计
    

#### 设备领域 (device)

*   **业务价值**: 设备运维、质量监控
    
*   **包含内容**: 设备基础信息 + 告警故障 + 固件升级
    
*   **主要表**: iot\_gateway, iot\_alarm, iot\_firmware 等
    
*   **典型查询**: 在线率、激活率、告警统计、版本分布
    

#### 能源领域 (energy)

*   **业务价值**: 用户价值交付、营销素材
    
*   **主要表**: iot\_day\_electric, iot\_month\_electric 等
    
*   **典型查询**: 发电量、用电量、自用率、储能效率
    

#### 客户领域 (customer)

*   **业务价值**: 市场分析、渠道管理
    
*   **包含内容**: 用户 + 安装商/经销商 + 站点
    
*   **主要表**: ter\_user, man\_company, iot\_site 等
    
*   **典型查询**: 用户活跃度、安装商排名、地域分布
    

#### 运维领域 (operation)

*   **业务价值**: 运维支撑
    
*   **包含内容**: TOU配置 + 消息推送 + 用户反馈
    
*   **主要表**: iot\_tou\_setting, ter\_feedback, nps\_activity 等
    
*   **典型查询**: TOU使用率、NPS得分、反馈分析
    

## 五、知识库 Metadata 设计

### 5.1 核心 Metadata 字段

| 字段名 | 类型 | 必填 | 说明 | 可选值 |
| --- | --- | --- | --- | --- |
| **business\_system** | string | ✅ | 业务系统 | fleetview |
| **knowledge\_type** | string | ✅ | 知识类型 | schema/glossary/fewshot/query\_pattern/sql\_rule/doc |
| **domain** | string | ✅ | 数据领域 | vpp/device/energy/customer/operation |

### 5.2 扩展 Metadata 字段

| 字段名 | 类型 | 适用类型 | 说明 |
| --- | --- | --- | --- |
| table\_name | string | schema | 表名 |
| data\_layer | string | schema | 数仓层级 (ods/dwd/dws/dim) |
| storage\_type | string | schema | 存储类型 (starrocks/s3\_table) |
| complexity | string | fewshot | 复杂度 (simple/medium/complex) |

### 5.3 S3 存储结构

```plaintext
s3://fwh-platform-fleetview-test/
└── chatbi/
    └── fleetview/
        ├── schema/                    # 表结构元数据
        │   ├── vpp/
        │   │   ├── dwd_vpp_program_event_detail_si.md
        │   │   ├── dwd_vpp_program_event_detail_si.md.metadata.json
        │   │   └── ...
        │   ├── device/
        │   ├── energy/
        │   ├── customer/
        │   └── operation/
        │
        ├── glossary/                  # 业务术语词典
        │   ├── vpp_glossary.md
        │   └── device_glossary.md
        │
        ├── fewshot/                   # 示例问答对
        │   ├── vpp_examples.md
        │   └── device_examples.md
        │
        ├── query_pattern/             # 查询模式模板
        │   └── common_patterns.md
        │
        ├── sql_rule/                  # SQL编写规则
        │   └── starrocks_rules.md
        │
        └── doc/                       # 业务领域文档
            └── vpp_business_guide.md

```

## 六、查询处理流程

### 6.1 完整处理流程

![ChatBI 完整处理流程.jpeg](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/8K4nyeLNN9AkpnLb/img/a0bf6c35-f48e-4f14-8a1a-d5156510a297.jpeg)

### 6.2 冷热数据查询策略

| 查询时间范围 | 数据源 | 查询方式 |
| --- | --- | --- |
| 近1年内 | StarRocks | 直接查询热表 |
| 1年以前 | S3 Table | 查询冷数据湖 |
| 跨越1年 | 两者 | UNION ALL 联合查询 |

**联合查询示例**：

```sql
-- 查询近2年数据需要联合冷热数据
SELECT * FROM (
  -- 热数据 (近1年)
  SELECT event_id, event_date, execution_rate
  FROM dwd_vpp_program_event_detail_si
  WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
  
  UNION ALL
  
  -- 冷数据 (1年以前)
  SELECT event_id, event_date, execution_rate
  FROM s3_table.dwd_vpp_program_event_detail_archive
  WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 YEAR)
    AND event_date < DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
) t
ORDER BY event_date DESC

```

## 七、遗留问题

权限管理：后端 $\color{#0089FF}{@White Huang 000556}$  $\color{#0089FF}{@Harrison Huang 000561}$ 

产品方案文档：下一代产品设计、业务和指标边界 $\color{#0089FF}{@Jeans Huang 000138}$  $\color{#0089FF}{@Skylar Guo 000797}$ 

Connect集成： $\color{#0089FF}{@Soren Huang 000761}$