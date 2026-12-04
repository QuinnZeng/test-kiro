-- =====================================================
-- DWD 层控制/调试工单明细宽表
-- 目标表: dwd_operation_control_order_detail_si
-- =====================================================

-- 控制工单部分（添加控制回调字段）
SELECT
    CONCAT('control_', d.id) AS detail_pk,
    'control' AS order_source,
    d.order_id,
    o.company_id,  -- control_order有company_id
    d.gateway_id,
    d.gateway_name,
    d.gateway_status,
    CASE d.gateway_status
        WHEN 0 THEN '离线'
        WHEN 1 THEN '正常'
        WHEN 2 THEN '告警'
        WHEN 3 THEN '故障'
    END AS gateway_status_desc,
    d.activated_status,
    d.account,
    d.result AS result_json,
    -- ========== 控制回调信息 ==========
    cb.id AS callback_id,
    cb.type AS callback_type,
    CASE
        WHEN cb.type LIKE 'SELECT%' THEN 'SELECT'
        WHEN cb.type LIKE 'UPDATE%' THEN 'UPDATE'
        ELSE 'OTHER'
    END AS callback_category,
    cb.result AS callback_result,
    CASE cb.result
        WHEN 0 THEN '失败'
        WHEN 1 THEN '成功'
    END AS callback_result_desc,
    cb.status AS callback_status,
    CASE cb.status
        WHEN 0 THEN '初始'
        WHEN 1 THEN '完成'
        WHEN 2 THEN '超时'
    END AS callback_status_desc,
    cb.creation_time AS callback_time,
    d.create_time
FROM ods_hes_rds_iot_control_order_detail_si d
LEFT JOIN ods_hes_rds_iot_control_order_si o
    ON d.order_id = o.id
-- 关联: ods_hes_rds_iot_control_callback_updates_si（按gateway_id取最近的回调）
LEFT JOIN (
    SELECT
        gateway_id,
        id,
        type,
        result,
        status,
        creation_time,
        ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY creation_time DESC) AS rn
    FROM ods_hes_rds_iot_control_callback_updates_si
) cb ON d.gateway_id = cb.gateway_id AND cb.rn = 1

UNION ALL

-- 调试工单部分（无回调信息）
SELECT
    CONCAT('debug_', d.id) AS detail_pk,
    'debug' AS order_source,
    CAST(d.order_id AS CHAR) AS order_id,
    NULL AS company_id,  -- 修正：debug_order无company_id，设为NULL
    d.gateway_id,
    d.gateway_name,
    d.gateway_status,
    CASE d.gateway_status
        WHEN 0 THEN '离线'
        WHEN 1 THEN '正常'
        WHEN 2 THEN '告警'
        WHEN 3 THEN '故障'
    END AS gateway_status_desc,
    d.activated_status,
    d.account,
    d.result AS result_json,
    -- 调试工单无回调信息
    NULL AS callback_id,
    NULL AS callback_type,
    NULL AS callback_category,
    NULL AS callback_result,
    NULL AS callback_result_desc,
    NULL AS callback_status,
    NULL AS callback_status_desc,
    NULL AS callback_time,
    d.create_time
FROM ods_hes_rds_iot_debug_order_detail_si d;


-- =====================================================
-- StarRocks DDL (参考)
-- =====================================================
/*
CREATE TABLE IF NOT EXISTS dwd_operation_control_order_detail_si (
    detail_pk               VARCHAR(100)    NOT NULL COMMENT '明细主键: control_{id} 或 debug_{id}',
    order_source            VARCHAR(20)     NULL     COMMENT '工单来源: control / debug',
    order_id                VARCHAR(50)     NULL     COMMENT '工单ID',
    company_id              BIGINT          NULL     COMMENT '公司ID (控制工单有，调试工单为 null)',
    gateway_id              VARCHAR(100)    NULL     COMMENT '网关ID',
    gateway_name            VARCHAR(200)    NULL     COMMENT '网关名称',
    gateway_status          TINYINT         NULL     COMMENT '网关状态: 0-离线, 1-正常, 2-告警, 3-故障',
    gateway_status_desc     VARCHAR(20)     NULL     COMMENT '网关状态描述',
    activated_status        TINYINT         NULL     COMMENT '激活状态',
    account                 VARCHAR(100)    NULL     COMMENT '账号',
    result_json             TEXT            NULL     COMMENT '结果 JSON',
    callback_id             BIGINT          NULL     COMMENT '回调ID',
    callback_type           VARCHAR(100)    NULL     COMMENT '回调类型',
    callback_category       VARCHAR(20)     NULL     COMMENT '回调类别: SELECT / UPDATE / OTHER',
    callback_result         TINYINT         NULL     COMMENT '回调结果: 0-失败, 1-成功',
    callback_result_desc    VARCHAR(20)     NULL     COMMENT '回调结果描述',
    callback_status         TINYINT         NULL     COMMENT '回调状态: 0-初始, 1-完成, 2-超时',
    callback_status_desc    VARCHAR(20)     NULL     COMMENT '回调状态描述',
    callback_time           DATETIME        NULL     COMMENT '回调时间',
    create_time             DATETIME        NULL     COMMENT '创建时间'
)
PRIMARY KEY (detail_pk)
DISTRIBUTED BY HASH(detail_pk) BUCKETS 8
PROPERTIES (
    "replication_num" = "3",
    "enable_persistent_index" = "true"
);
*/
