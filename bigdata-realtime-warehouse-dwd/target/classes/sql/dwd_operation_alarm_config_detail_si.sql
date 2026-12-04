-- ============================================================
-- DWD 层运营告警配置明细表
-- 表名: dwd_operation_alarm_config_detail_si
-- 数据来源: ods_hes_rds_iot_alarm_si
-- 作业名: DwdOperationAlarmConfigDetailJob
-- ============================================================

INSERT INTO dwd_operation_alarm_config_detail_si
SELECT
    -- ========== 主键与基础信息 ==========
    a.id,
    a.alarm_code,
    a.alarm_name_zh,
    a.alarm_name_en,
    a.common_alarm_code,
    a.alarm_level,

    -- ========== 告警类型（枚举翻译）==========
    a.alarm_type,
    CASE a.alarm_type
        WHEN 1 THEN '系统告警'
        WHEN 2 THEN 'EMS告警'
        WHEN 3 THEN '从DSP告警'
        WHEN 4 THEN 'PE告警'
        WHEN 5 THEN 'BMS告警'
        WHEN 6 THEN 'Ahub告警'
        WHEN 7 THEN 'MPPT告警'
        WHEN 8 THEN '其他告警'
        ELSE COALESCE(CONCAT('类型', a.alarm_type), '未知')
    END AS alarm_type_desc,

    -- ========== 审核状态（枚举翻译）==========
    a.approval_status,
    CASE a.approval_status
        WHEN 1 THEN '草稿'
        WHEN 2 THEN '待审核'
        WHEN 3 THEN '已通过'
        WHEN 4 THEN '已退回'
        ELSE COALESCE(CONCAT('状态', a.approval_status), '未知')
    END AS approval_status_desc,

    -- ========== 启用状态（枚举翻译）==========
    a.enable_status,
    CASE a.enable_status
        WHEN 1 THEN '启用'
        WHEN 2 THEN '禁用'
        ELSE COALESCE(CONCAT('状态', a.enable_status), '未知')
    END AS enable_status_desc,

    -- ========== 维度信息 ==========
    a.country_id,
    a.sys_hd_version,
    a.role_scope,

    -- ========== 责任人信息 ==========
    a.development_user_name,
    a.service_user_name,
    a.approval_user_name,

    -- ========== 时间字段 ==========
    a.create_time,
    a.update_time

FROM ods_hes_rds_iot_alarm_si a;


-- ============================================================
-- StarRocks DDL (目标表)
-- ============================================================

-- CREATE TABLE IF NOT EXISTS dwd_operation_alarm_config_detail_si (
--     id BIGINT NOT NULL COMMENT '主键ID',
--     alarm_code VARCHAR(100) COMMENT '告警编码',
--     alarm_name_zh VARCHAR(500) COMMENT '告警名称(中文)',
--     alarm_name_en VARCHAR(500) COMMENT '告警名称(英文)',
--     common_alarm_code VARCHAR(100) COMMENT '通用告警编码',
--     alarm_level INT COMMENT '告警等级',
--     alarm_type INT COMMENT '告警类型: 1-系统告警, 2-EMS告警, 3-从DSP告警, 4-PE告警, 5-BMS告警, 6-Ahub告警, 7-MPPT告警, 8-其他告警',
--     alarm_type_desc VARCHAR(50) COMMENT '告警类型描述',
--     approval_status INT COMMENT '审核状态: 1-草稿, 2-待审核, 3-已通过, 4-已退回',
--     approval_status_desc VARCHAR(50) COMMENT '审核状态描述',
--     enable_status INT COMMENT '启用状态: 1-启用, 2-禁用',
--     enable_status_desc VARCHAR(50) COMMENT '启用状态描述',
--     country_id BIGINT COMMENT '国家ID',
--     sys_hd_version VARCHAR(100) COMMENT '系统硬件版本',
--     role_scope VARCHAR(500) COMMENT '角色范围',
--     development_user_name VARCHAR(200) COMMENT '研发责任人',
--     service_user_name VARCHAR(200) COMMENT '服务责任人',
--     approval_user_name VARCHAR(200) COMMENT '审核人',
--     create_time DATETIME COMMENT '创建时间',
--     update_time DATETIME COMMENT '更新时间'
-- ) ENGINE = OLAP
-- PRIMARY KEY (id)
-- DISTRIBUTED BY HASH(id) BUCKETS 4
-- PROPERTIES (
--     "replication_num" = "3",
--     "enable_persistent_index" = "true"
-- );
