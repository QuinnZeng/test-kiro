# 02 ChatBI-知识库详细设计

## 一、知识类型(knowledge\_type)详细规范

### 1.1 知识类型总览

```plaintext
┌─────────────────────────────────────────────────────────────────────┐
│                   AWS Knowledge Base (OW0RJUSD1P)                   │
├─────────────────────────────────────────────────────────────────────┤
│                                                                     │
│  ┌───────────────┐  ┌───────────────┐  ┌───────────────┐          │
│  │    schema     │  │   glossary    │  │   fewshot     │          │
│  │  表结构元数据  │  │  业务术语词典  │  │  示例问答对   │          │
│  │  ⭐核心知识   │  │  ⭐核心知识   │  │  ⭐重要知识   │          │
│  └───────────────┘  └───────────────┘  └───────────────┘          │
│                                                                     │
│  ┌───────────────┐  ┌───────────────┐  ┌───────────────┐          │
│  │ query_pattern │  │   sql_rule    │  │     doc       │          │
│  │  查询模式模板  │  │  SQL编写规则  │  │  业务领域文档  │          │
│  │  ⭐重要知识   │  │   辅助知识    │  │   辅助知识    │          │
│  └───────────────┘  └───────────────┘  └───────────────┘          │
│                                                                     │
└─────────────────────────────────────────────────────────────────────┘

```

### 1.2 各知识类型检索优先级

| 知识类型 | 检索优先级 | Top-K | 使用场景 |
| --- | --- | --- | --- |
| schema | 最高 | 5 | 每次SQL生成必需 |
| glossary | 最高 | 3 | 术语识别时使用 |
| fewshot | 高 | 3 | 复杂查询参考 |
| query\_pattern | 中 | 2 | 模式匹配 |
| sql\_rule | 低 | 2 | SQL规则约束 |
| doc | 低 | 1 | 业务理解补充 |

## 二、schema (表结构元数据) 详细规范

### 2.1 文档结构模板

```markdown
# {table_name}

## 基本信息

| 属性 | 值 |
|------|-----|
| **表名** | {table_name} |
| **中文名** | {chinese_name} |
| **领域** | {domain} |
| **数仓层级** | {data_layer: ODS/DWD/DWS/DIM} |
| **存储类型** | {storage_type: starrocks/s3_table} |
| **数据时效** | {hot: 近1年 / cold: 1年以前} |
| **更新频率** | {update_frequency} |
| **数据量级** | {data_volume} |

## 字段说明

| 字段名 | 类型 | 说明 | 示例值 | 是否可空 |
|--------|------|------|--------|---------|
| {column_name} | {data_type} | {description} | {example} | {nullable} |

## 主键与索引

- **主键**: {primary_key}
- **分区键**: {partition_key}
- **常用索引**: {indexes}

## 关联关系

| 关联表 | 关联字段 | 关联类型 |
|--------|---------|---------|
| {related_table} | {join_key} | {relation_type} |

## 常用查询示例

### 示例1: {query_description}
```sql
{sql_example}
```

## 数据质量说明

- {data_quality_notes}
```

### 2.2 schema 文档示例

```plaintext
# dwd_vpp_program_event_detail_si

## 基本信息

| 属性 | 值 |
|------|-----|
| **表名** | dwd_vpp_program_event_detail_si |
| **中文名** | VPP项目事件明细表 |
| **领域** | vpp |
| **数仓层级** | DWD |
| **存储类型** | starrocks |
| **数据时效** | 热数据 (近1年) |
| **更新频率** | T+1 (每日更新) |
| **数据量级** | 约 100万条/年 |

## 字段说明

| 字段名 | 类型 | 说明 | 示例值 | 是否可空 |
|--------|------|------|--------|---------|
| id | BIGINT | 自增主键 | 1001 | NO |
| event_id | VARCHAR(64) | 事件唯一ID | "EVT_20260825_001" | NO |
| program_id | VARCHAR(64) | VPP项目ID | "PROG_CAISO_001" | NO |
| program_name | VARCHAR(255) | 项目名称 | "CAISO DR Program" | NO |
| partner_id | VARCHAR(64) | 合作伙伴ID | "PARTNER_001" | YES |
| event_type | VARCHAR(32) | 事件类型 | "DISPATCH/STORM/TEST" | NO |
| event_start_time | DATETIME | 事件开始时间 | 2026-08-25 14:00:00 | NO |
| event_end_time | DATETIME | 事件结束时间 | 2026-08-25 18:00:00 | NO |
| duration_minutes | INT | 持续时长(分钟) | 240 | NO |
| target_power_kw | DECIMAL(12,2) | 目标功率(kW) | 5000.00 | NO |
| actual_power_kw | DECIMAL(12,2) | 实际功率(kW) | 4800.00 | YES |
| execution_rate | DECIMAL(5,4) | 执行率 | 0.9600 | YES |
| device_count | INT | 参与设备数 | 1200 | NO |
| success_device_count | INT | 成功设备数 | 1150 | YES |
| status | VARCHAR(32) | 事件状态 | "COMPLETED/IN_PROGRESS/FAILED" | NO |
| create_time | DATETIME | 创建时间 | 2026-08-25 10:00:00 | NO |
| update_time | DATETIME | 更新时间 | 2026-08-25 18:30:00 | NO |

## 主键与索引

- **主键**: id
- **分区键**: DATE(event_start_time)，按天分区
- **常用索引**: 
  - idx_event_id (event_id)
  - idx_program_id (program_id)
  - idx_event_time (event_start_time)

## 关联关系

| 关联表 | 关联字段 | 关联类型 |
|--------|---------|---------|
| dim_vpp_program_si | program_id | 多对一 |
| dwd_vpp_program_device_detail_si | event_id | 一对多 |

## 常用查询示例

### 示例1: 查询本月事件执行率
```sql
SELECT 
  program_name,
  COUNT(*) as event_count,
  AVG(execution_rate) as avg_execution_rate
FROM dwd_vpp_program_event_detail_si
WHERE event_start_time >= DATE_TRUNC('month', CURRENT_DATE())
  AND event_start_time < DATE_ADD(DATE_TRUNC('month', CURRENT_DATE()), INTERVAL 1 MONTH)
GROUP BY program_name
ORDER BY avg_execution_rate DESC
```

### 示例2: 查询各状态事件分布
```sql
SELECT 
  status,
  COUNT(*) as count,
  COUNT(*) * 100.0 / SUM(COUNT(*)) OVER() as percentage
FROM dwd_vpp_program_event_detail_si
WHERE event_start_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY status
```

## 数据质量说明

- execution_rate 和 actual_power_kw 在事件未完成时可能为空
- 冷数据（1年以前）已归档至 s3_table.dwd_vpp_program_event_detail_archive
```

### 2.3 schema Metadata 格式

```json
{
  "metadataAttributes": {
    "business_system": "fleetview",
    "knowledge_type": "schema",
    "domain": "vpp",
    "table_name": "dwd_vpp_program_event_detail_si",
    "data_layer": "dwd",
    "storage_type": "starrocks"
  }
}

```

## 三、glossary (业务术语词典) 详细规范

### 3.1 文档结构模板

```yaml
# {domain}_glossary.yaml

domain: {domain}
version: {version}
last_updated: {date}

# 术语到字段的映射
term_mappings:
  {term_cn}:
    term_en: {term_en}
    field: {field_name}
    table: {table_name}
    description: {description}
    synonyms: [{synonym1}, {synonym2}]
    formula: {calculation_formula}  # 可选
    example: {example_query}        # 可选

# 缩写词展开
abbreviations:
  {abbr}:
    full_name: {full_name}
    full_name_cn: {full_name_cn}
    description: {description}

# 枚举值说明
enumerations:
  {enum_name}:
    field: {field_name}
    values:
      - code: {code}
        name: {name}
        description: {description}

```

### 3.2 glossary 文档示例

```yaml
# vpp_glossary.yaml

domain: vpp
version: "1.0"
last_updated: "2026-08-25"

term_mappings:
  参与率:
    term_en: participation_rate
    field: participation_rate
    table: dwd_vpp_program_participation_rate_si
    description: 已注册参与VPP项目的设备数占可参与设备总数的比例
    synonyms: [注册率, 加入率, enrollment_rate]
    formula: "已注册设备数 / 可参与设备总数 × 100%"
    example: "SELECT AVG(participation_rate) FROM dwd_vpp_program_participation_rate_si"
    
  执行率:
    term_en: execution_rate
    field: execution_rate
    table: dws_vpp_event_analysis_si
    description: VPP调度事件中成功执行的比例
    synonyms: [完成率, 响应率, 达成率, success_rate]
    formula: "正常执行事件数 / 总调度事件数 × 100%"
    
  功率响应:
    term_en: power_response
    field: actual_power_kw
    table: dwd_vpp_program_event_detail_si
    description: VPP调度事件中设备实际响应的功率值
    synonyms: [实际功率, 响应功率]
    
  目标功率:
    term_en: target_power
    field: target_power_kw
    table: dwd_vpp_program_event_detail_si
    description: VPP调度事件要求设备达到的目标功率值
    
  功率达成率:
    term_en: power_achievement_rate
    field: null
    table: dwd_vpp_program_event_detail_si
    description: 实际功率与目标功率的比值
    formula: "actual_power_kw / target_power_kw × 100%"
    example: "SELECT actual_power_kw / target_power_kw as achievement_rate FROM ..."

abbreviations:
  VPP:
    full_name: Virtual Power Plant
    full_name_cn: 虚拟电厂
    description: 将分布式能源聚合为可调度电力资源的平台
    
  DR:
    full_name: Demand Response
    full_name_cn: 需求响应
    description: 通过调节用电负荷响应电网调度需求
    
  CAISO:
    full_name: California Independent System Operator
    full_name_cn: 加州独立系统运营商
    description: 加州电力市场运营机构

enumerations:
  event_status:
    field: status
    values:
      - code: "PENDING"
        name: 待执行
        description: 事件已创建，尚未开始
      - code: "IN_PROGRESS"
        name: 执行中
        description: 事件正在进行
      - code: "COMPLETED"
        name: 已完成
        description: 事件正常完成
      - code: "FAILED"
        name: 失败
        description: 事件执行失败
      - code: "CANCELLED"
        name: 已取消
        description: 事件被取消
        
  event_type:
    field: event_type
    values:
      - code: "DISPATCH"
        name: 常规调度
        description: 正常的VPP调度事件
      - code: "STORM"
        name: 风暴事件
        description: 极端天气触发的应急响应
      - code: "TEST"
        name: 测试事件
        description: 测试性质的调度事件

```

### 3.3 glossary Metadata 格式

```json
{
  "metadataAttributes": {
    "business_system": "fleetview",
    "knowledge_type": "glossary",
    "domain": "vpp"
  }
}

```

## 四、fewshot (示例问答对) 详细规范

### 4.1 文档结构模板

```yaml
# {domain}_fewshot.yaml

domain: {domain}
version: {version}
last_updated: {date}

examples:
  - id: {example_id}
    question: {natural_language_question}
    sql: |
      {generated_sql}
    complexity: {simple/medium/complex}
    tables_used: [{table1}, {table2}]
    patterns: [{time_range}, {aggregation}, {join}]
    notes: {additional_notes}

```

### 4.2 fewshot 文档示例

```yaml
# vpp_fewshot.yaml

domain: vpp
version: "1.0"
last_updated: "2026-08-25"

examples:
  - id: vpp_001
    question: "本月VPP调度事件的平均执行率是多少？"
    sql: |
      SELECT 
        ROUND(AVG(execution_rate) * 100, 2) as avg_execution_rate_pct
      FROM dws_vpp_event_analysis_si
      WHERE event_date >= DATE_TRUNC('month', CURRENT_DATE())
        AND event_date < DATE_ADD(DATE_TRUNC('month', CURRENT_DATE()), INTERVAL 1 MONTH)
    complexity: simple
    tables_used: [dws_vpp_event_analysis_si]
    patterns: [time_range, aggregation]
    notes: 使用DWS汇总表，性能最优
    
  - id: vpp_002
    question: "各VPP项目的设备参与数量排名Top10"
    sql: |
      SELECT 
        p.program_name,
        p.partner_name,
        COUNT(DISTINCT d.device_sn) as device_count
      FROM dwd_vpp_program_device_detail_si d
      JOIN dim_vpp_program_si p ON d.program_id = p.program_id
      WHERE d.status = 'active'
      GROUP BY p.program_name, p.partner_name
      ORDER BY device_count DESC
      LIMIT 10
    complexity: medium
    tables_used: [dwd_vpp_program_device_detail_si, dim_vpp_program_si]
    patterns: [join, aggregation, ranking]
    
  - id: vpp_003
    question: "对比本月和上月的VPP事件执行率"
    sql: |
      SELECT 
        '本月' as period,
        COUNT(*) as event_count,
        ROUND(AVG(execution_rate) * 100, 2) as avg_rate
      FROM dws_vpp_event_analysis_si
      WHERE event_date >= DATE_TRUNC('month', CURRENT_DATE())
      
      UNION ALL
      
      SELECT 
        '上月' as period,
        COUNT(*) as event_count,
        ROUND(AVG(execution_rate) * 100, 2) as avg_rate
      FROM dws_vpp_event_analysis_si
      WHERE event_date >= DATE_TRUNC('month', DATE_SUB(CURRENT_DATE(), INTERVAL 1 MONTH))
        AND event_date < DATE_TRUNC('month', CURRENT_DATE())
    complexity: medium
    tables_used: [dws_vpp_event_analysis_si]
    patterns: [time_range, comparison, union]
    
  - id: vpp_004
    question: "统计各州的VPP注册设备分布"
    sql: |
      SELECT 
        COALESCE(s.state, 'Unknown') as state,
        COUNT(DISTINCT d.device_sn) as registered_device_count,
        ROUND(COUNT(DISTINCT d.device_sn) * 100.0 / SUM(COUNT(DISTINCT d.device_sn)) OVER(), 2) as percentage
      FROM dwd_vpp_device_register_status_detail_si d
      LEFT JOIN iot_site s ON d.site_id = s.id
      WHERE d.register_status = 'enrolled'
      GROUP BY s.state
      ORDER BY registered_device_count DESC
    complexity: complex
    tables_used: [dwd_vpp_device_register_status_detail_si, iot_site]
    patterns: [join, aggregation, window_function]
    notes: 需要关联站点表获取州信息
    
  - id: vpp_005
    question: "查询过去一周每天的VPP调度事件数量趋势"
    sql: |
      SELECT 
        DATE(event_start_time) as event_date,
        COUNT(*) as event_count,
        SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) as success_count,
        ROUND(SUM(CASE WHEN status = 'COMPLETED' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) as success_rate
      FROM dwd_vpp_program_event_detail_si
      WHERE event_start_time >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
      GROUP BY DATE(event_start_time)
      ORDER BY event_date
    complexity: medium
    tables_used: [dwd_vpp_program_event_detail_si]
    patterns: [time_range, aggregation, trend]

```

### 4.3 fewshot Metadata 格式

```json
{
  "metadataAttributes": {
    "business_system": "fleetview",
    "knowledge_type": "fewshot",
    "domain": "vpp"
  }
}

```

## 五、query\_pattern (查询模式模板) 详细规范

### 5.1 文档示例

```yaml
# query_patterns.yaml

patterns:
  - name: 时间范围统计
    id: time_range_stat
    description: 按时间范围统计指标值
    template: |
      SELECT {aggregation}({metric_field}) as value
      FROM {table}
      WHERE {time_field} >= '{start_time}'
        AND {time_field} < '{end_time}'
      {group_by_clause}
    variables:
      aggregation: "SUM/AVG/COUNT/MAX/MIN"
      metric_field: "指标字段名"
      table: "表名"
      time_field: "时间字段名"
      start_time: "开始时间"
      end_time: "结束时间"
      group_by_clause: "可选的GROUP BY子句"
    examples:
      - "本月总发电量 → SUM(kwh_solar)"
      - "上周平均在线率 → AVG(online_rate)"
      
  - name: 排名统计
    id: ranking
    description: 按某维度的指标排名
    template: |
      SELECT 
        {dimension_field},
        {aggregation}({metric_field}) as metric_value
      FROM {table}
      WHERE {filter_condition}
      GROUP BY {dimension_field}
      ORDER BY metric_value {order}
      LIMIT {top_n}
    variables:
      dimension_field: "分组维度字段"
      order: "DESC/ASC"
      top_n: "Top N数量"
      
  - name: 同环比对比
    id: period_comparison
    description: 本期与上期数据对比
    template: |
      SELECT 
        '{current_period_name}' as period,
        {aggregation}({metric_field}) as value
      FROM {table}
      WHERE {time_field} >= {current_start} AND {time_field} < {current_end}
      
      UNION ALL
      
      SELECT 
        '{previous_period_name}' as period,
        {aggregation}({metric_field}) as value
      FROM {table}
      WHERE {time_field} >= {previous_start} AND {time_field} < {previous_end}
      
  - name: 冷热数据联合查询
    id: hot_cold_union
    description: 查询跨越1年的数据需要联合热表和冷表
    template: |
      -- 热数据 (近1年，StarRocks内表)
      SELECT {select_fields}
      FROM {hot_table}
      WHERE {time_field} >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
        {and_conditions}
      
      UNION ALL
      
      -- 冷数据 (1年以前，S3 Table)
      SELECT {select_fields}
      FROM {cold_table}
      WHERE {time_field} < DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
        AND {time_field} >= '{query_start_time}'
        {and_conditions}
    notes: |
      - 冷数据表命名规则: {hot_table}_archive
      - 冷数据查询较慢，建议提示用户
      - 建议对结果添加 LIMIT 限制
      
  - name: 趋势分析
    id: trend_analysis
    description: 按时间粒度展示指标趋势
    template: |
      SELECT 
        {time_truncate}({time_field}) as period,
        {aggregation}({metric_field}) as value
      FROM {table}
      WHERE {time_field} >= '{start_time}'
        AND {time_field} < '{end_time}'
      GROUP BY {time_truncate}({time_field})
      ORDER BY period
    variables:
      time_truncate: "DATE_TRUNC('day'/hour'/week'/month', ...)"

```

## 六、sql\_rule (SQL编写规则) 详细规范

### 6.1 文档示例

```yaml
# sql_rules.yaml

rules:
  # 安全规则 - 必须遵守
  security:
    - id: SEC_001
      rule: 禁止执行数据修改语句
      level: CRITICAL
      description: 只允许 SELECT 查询，禁止 INSERT/UPDATE/DELETE/DROP/TRUNCATE
      check: "SQL必须以SELECT开头，不包含危险关键词"
      
    - id: SEC_002
      rule: 禁止无条件全表扫描
      level: HIGH
      description: 查询大表必须有WHERE条件或LIMIT限制
      check: "检测是否有WHERE子句或LIMIT子句"
      
    - id: SEC_003
      rule: 时间范围查询必须限定范围
      level: HIGH
      description: 涉及时间字段的查询必须有时间边界
      check: "时间查询需有起止时间条件"

  # 性能规则 - 建议遵守
  performance:
    - id: PERF_001
      rule: 查询结果添加LIMIT限制
      level: MEDIUM
      description: 默认添加 LIMIT 1000，防止返回过多数据
      default_limit: 1000
      
    - id: PERF_002
      rule: 大表JOIN时先过滤
      level: MEDIUM
      description: 对大表进行JOIN时，建议先在子查询中过滤
      example: |
        -- 推荐
        SELECT * FROM (SELECT * FROM big_table WHERE date > '2026-01-01') t
        JOIN small_table s ON t.id = s.id
        
        -- 不推荐
        SELECT * FROM big_table t
        JOIN small_table s ON t.id = s.id
        WHERE t.date > '2026-01-01'
        
    - id: PERF_003
      rule: 冷数据查询提示
      level: INFO
      description: 查询S3 Table冷数据时，响应可能较慢，需提示用户
      message: "该查询涉及历史归档数据，响应时间可能较长，请耐心等待"

  # StarRocks 方言特性
  dialect:
    - id: DIAL_001
      rule: 日期截断使用 DATE_TRUNC
      description: StarRocks 使用 DATE_TRUNC('day', col) 而非 DATE_FORMAT
      example: "DATE_TRUNC('month', create_time)"
      
    - id: DIAL_002
      rule: 字符串拼接使用 CONCAT
      description: 使用 CONCAT(a, b) 而非 a || b
      example: "CONCAT(first_name, ' ', last_name)"
      
    - id: DIAL_003
      rule: 空值处理使用 IFNULL 或 COALESCE
      description: 处理可能为NULL的字段
      example: "IFNULL(execution_rate, 0) 或 COALESCE(rate1, rate2, 0)"
      
    - id: DIAL_004
      rule: 日期加减使用 DATE_ADD/DATE_SUB
      description: 日期计算函数
      example: |
        DATE_ADD(CURRENT_DATE(), INTERVAL 1 MONTH)
        DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
        
    - id: DIAL_005
      rule: 百分比计算保留小数
      description: 计算百分比时使用 ROUND 保留位数
      example: "ROUND(success_count * 100.0 / total_count, 2) as rate_pct"

  # 冷热数据规则
  hot_cold:
    - id: HC_001
      rule: 识别查询时间范围
      description: 根据查询时间范围决定数据源
      logic: |
        if 查询时间 >= 1月前:
            使用 StarRocks 热表
        elif 查询时间 < 1年前:
            使用 S3 Table 冷表
        elif 时间跨度超过1年:
            使用 UNION ALL 联合查询
            
    - id: HC_002
      rule: 冷表命名规则
      description: 冷数据表名 = 热数据表名 + _archive
      example: |
        热表: dwd_vpp_program_event_detail_si
        冷表: dwd_vpp_program_event_detail_si_archive

```

## 七、doc (业务领域文档) 详细规范

### 7.1 文档示例

```markdown
# VPP需求响应业务说明

## 一、业务概述

### 1.1 什么是VPP
虚拟电厂(Virtual Power Plant, VPP)是将分布式能源资源(如家庭储能系统)聚合起来，
形成可调度的电力资源，参与电力市场的调度和交易。

### 1.2 FranklinWH VPP业务模式

```

设备注册 → 项目报名 → 资格审核 → 参与调度 → 收益结算

```plaintext

## 二、核心业务流程

### 2.1 设备注册流程
1. 用户通过APP发起VPP注册申请
2. 系统校验设备资格(在线状态、容量要求等)
3. 提交至合作伙伴(如Sunrun、CAISO)审核
4. 审核通过后进入可调度状态

### 2.2 调度执行流程
1. 合作伙伴下发调度指令
2. 系统将指令拆分到各设备
3. 设备执行充放电操作
4. 系统采集执行数据
5. 汇总上报执行结果

## 三、核心指标定义

### 3.1 参与率 (Participation Rate)
- **定义**: 已注册参与VPP的设备占可参与设备的比例
- **公式**: 已注册设备数 / 可参与设备总数 × 100%
- **数据来源**: dwd_vpp_program_participation_rate_si
- **业务意义**: 反映设备资源的动员能力

### 3.2 执行率 (Execution Rate)
- **定义**: 调度事件中成功执行的比例
- **公式**: 正常执行事件数 / 总调度事件数 × 100%
- **数据来源**: dws_vpp_event_analysis_si
- **业务意义**: 反映调度执行的可靠性

### 3.3 功率达成率 (Power Achievement Rate)
- **定义**: 实际响应功率与目标功率的比值
- **公式**: actual_power_kw / target_power_kw × 100%
- **数据来源**: dwd_vpp_program_event_detail_si
- **业务意义**: 反映功率响应的精确度

## 四、状态码说明

### 4.1 事件状态 (event_status)
| 状态码 | 说明 |
|--------|------|
| PENDING | 待执行 |
| IN_PROGRESS | 执行中 |
| COMPLETED | 已完成 |
| FAILED | 执行失败 |
| CANCELLED | 已取消 |

### 4.2 注册状态 (register_status)
| 状态码 | 说明 |
|--------|------|
| pending | 审核中 |
| enrolled | 已注册 |
| rejected | 已拒绝 |
| unenrolled | 已退出 |

```

## 八、Metadata 检索过滤策略

### 8.1 检索流程

```python
def retrieve_knowledge(user_query: str, domain: str) -> List[Document]:
    """
    根据用户问题和识别的领域检索相关知识
    """

    results = [ ]

    
    # 1. 检索 schema (必需)
    schema_docs = kb.retrieve(
        query=user_query,
        filter={
            "business_system": "fleetview",
            "knowledge_type": "schema",
            "domain": domain
        },
        top_k=5
    )
    results.extend(schema_docs)
    
    # 2. 检索 glossary (识别术语)
    glossary_docs = kb.retrieve(
        query=user_query,
        filter={
            "knowledge_type": "glossary",
            "domain": domain
        },
        top_k=3
    )
    results.extend(glossary_docs)
    
    # 3. 检索 fewshot (相似示例)
    fewshot_docs = kb.retrieve(
        query=user_query,
        filter={
            "knowledge_type": "fewshot",
            "domain": domain
        },
        top_k=3
    )
    results.extend(fewshot_docs)
    
    # 4. 检索 query_pattern (查询模式)
    pattern_docs = kb.retrieve(
        query=user_query,
        filter={
            "knowledge_type": "query_pattern"
        },
        top_k=2
    )
    results.extend(pattern_docs)
    
    # 5. 检索 sql_rule (SQL规则)
    rule_docs = kb.retrieve(
        query=user_query,
        filter={
            "knowledge_type": "sql_rule"
        },
        top_k=2
    )
    results.extend(rule_docs)
    
    return results

```

### 8.2 过滤条件组合

| 场景 | 过滤条件 |
| --- | --- |
| VPP表结构 | knowledge\_type=schema AND domain=vpp |
| VPP术语 | knowledge\_type=glossary AND domain=vpp |
| VPP示例 | knowledge\_type=fewshot AND domain=vpp |
| 查询模式 | knowledge\_type=query\_pattern |
| SQL规则 | knowledge\_type=sql\_rule |
| VPP业务文档 | knowledge\_type=doc AND domain=vpp |