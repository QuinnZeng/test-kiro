# Data Warehouse Layers (数仓分层)

## Overview

Real-time data warehouse typically follows a layered architecture for better data organization, quality control, and query performance.

## Layer Definitions

### ODS (Operational Data Store) - 操作数据层

**Purpose**: Original data layer, stores raw data from source systems

**Characteristics**:
- Raw data without transformation
- Keeps original data structure and format
- Provides historical data archiving
- Data quality: Same as source system

**Example Jobs**:
- Kafka to StarRocks direct sync
- CDC (Change Data Capture) from MySQL to StarRocks

**Naming Convention**:
- Table: `ods_{source_system}_{table_name}`
- Job: `Ods{SourceSystem}{TableName}Job`
- Directory: `app/ods/{table_name}/`

---

### DWD (Data Warehouse Detail) - 明细数据层

**Purpose**: Clean and standardized detail data layer

**Characteristics**:
- Cleaned and transformed data
- Standardized field names and formats
- Data validation and quality checks
- Dimensional modeling (star schema)
- Data quality: Cleaned and validated

**Example Jobs**:
- Fact table construction with dimension joins
- Data cleaning and standardization
- Field mapping and transformation

**Naming Convention**:
- Table: `dwd_{business_domain}_{fact_name}`
- Job: `Dwd{BusinessDomain}{FactName}Job`
- Directory: `app/dwd/{fact_name}/`

**Common Operations**:
- LEFT JOIN with dimension tables
- Data validation (remove null, invalid values)
- Field standardization (date format, currency, etc.)
- Custom UDFs for complex transformations

---

### DWS (Data Warehouse Summary) - 汇总数据层

**Purpose**: Aggregated and summarized data layer

**Characteristics**:
- Pre-aggregated metrics and KPIs
- Multi-dimensional analysis support
- Performance optimization for queries
- Data quality: Aggregated and validated

**Example Jobs**:
- Daily/weekly/monthly aggregation
- Cross-dimensional analysis
- Rolling window calculations
- Metric computations

**Naming Convention**:
- Table: `dws_{business_domain}_{metric_name}_{granularity}`
- Job: `Dws{BusinessDomain}{MetricName}Job`
- Directory: `app/dws/{metric_name}/`

**Common Operations**:
- GROUP BY aggregations
- Window functions (tumbling, sliding, session)
- Metric calculations (SUM, COUNT, AVG, MAX, MIN)
- Multi-level aggregation

---

### ADS (Application Data Store) - 应用数据层

**Purpose**: Application-specific data layer for downstream services

**Characteristics**:
- Business-specific data models
- Optimized for specific queries
- May contain derived metrics
- Data quality: Business-ready

**Example Jobs**:
- Dashboard data preparation
- Report generation
- API data support
- Real-time metrics computation

**Naming Convention**:
- Table: `ads_{business_domain}_{application_name}`
- Job: `Ads{BusinessDomain}{ApplicationName}Job`
- Directory: `app/ads/{application_name}/`

**Common Operations**:
- Complex business logic
- Multi-source data joining
- Final calculations and formatting
- Custom sorting and filtering

---

## Layer Dependencies

```
ODS (Raw Data)
  ↓
DWD (Detail Data)
  ↓
DWS (Summary Data)
  ↓
ADS (Application Data)
```

**Data Flow**:
1. ODS: Source systems → Kafka → StarRocks
2. DWD: ODS tables + Dimension tables → Transformation → StarRocks
3. DWS: DWD tables → Aggregation → StarRocks
4. ADS: DWS tables + DWD tables → Business Logic → StarRocks

## Best Practices

### 1. Layer Assignment
- Identify the business purpose of your transformation
- Choose the appropriate layer based on data characteristics
- Follow naming conventions consistently

### 2. Data Quality
- ODS: Minimal validation (only format checks)
- DWD: Full validation (null, range, format, business rules)
- DWS: Aggregation validation (completeness, accuracy)
- ADS: Business validation (business rules, SLA compliance)

### 3. Performance Considerations
- ODS: Focus on throughput, minimize transformation
- DWD: Balance between detail and performance
- DWS: Pre-aggregate frequently used metrics
- ADS: Optimize for specific query patterns

### 4. Data Lineage
- Maintain clear data lineage across layers
- Document transformation logic
- Track data quality metrics per layer

## Example Scenario

### E-commerce Order Analysis

**ODS Layer**:
- `ods_mysql_orders`: Raw orders from MySQL CDC
- `ods_mysql_users`: Raw users from MySQL CDC
- `ods_mysql_products`: Raw products from MySQL CDC

**DWD Layer**:
- `dwd_order_detail`: Order fact table with user and product dimensions
  - Job: Join orders with users and products
  - Add derived fields: order_date, order_amount_usd, etc.

**DWS Layer**:
- `dws_order_summary_daily`: Daily order summary
  - Metrics: total_orders, total_amount, avg_order_value
  - Dimensions: date, region, category

**ADS Layer**:
- `ads_realtime_dashboard`: Real-time dashboard data
  - Pre-computed metrics for dashboard widgets
  - Optimized for dashboard query patterns
