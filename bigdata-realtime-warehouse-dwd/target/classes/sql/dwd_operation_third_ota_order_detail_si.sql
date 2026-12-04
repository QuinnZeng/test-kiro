-- =====================================================
-- DWD 层第三方OTA订单明细宽表
-- 表名: dwd_operation_third_ota_order_detail_si
-- =====================================================
-- 数据来源:
--   - 第三方OTA部分: ods_hes_rds_iot_third_ota_order_detail_si (d) 
--                   LEFT JOIN ods_hes_rds_iot_third_ota_order_si (o)
--   - Ahub升级部分: ods_hes_rds_iot_firmware_order_ahub_si (a)
--
-- JOIN 策略:
--   - ods_hes_rds_iot_third_ota_order_si (> 100K): 维度表查询 + LRU 缓存
--   - ods_hes_rds_iot_firmware_order_ahub_si: 无 JOIN，直接映射
-- =====================================================

INSERT INTO dwd_operation_third_ota_order_detail_si

-- 第三方OTA部分
SELECT 
    CONCAT('third_ota_', d.id) AS detail_pk,
    'third_ota' AS ota_source,
    d.order_id,
    d.gateway_id,
    d.device_sn,
    o.firmware_type AS device_type,
    CASE o.firmware_type 
        WHEN 1 THEN 'Eaton Break' 
        ELSE CONCAT('类型', o.firmware_type) 
    END AS device_type_desc,
    d.initial_version AS current_version,
    d.target_version,
    d.upgrade_status AS status,
    CASE d.upgrade_status 
        WHEN 2 THEN '成功' 
        WHEN 3 THEN '失败'
        WHEN 5 THEN '下载中'
        WHEN 6 THEN '升级中'
        WHEN 7 THEN '等待'
        ELSE CONCAT('状态', d.upgrade_status)
    END AS status_desc,
    d.upgrade_status_reason AS error_code,
    d.create_time
FROM ods_hes_rds_iot_third_ota_order_detail_si d
LEFT JOIN ods_hes_rds_iot_third_ota_order_si o ON d.order_id = o.id

UNION ALL

-- Ahub升级部分
SELECT 
    CONCAT('ahub_', a.id) AS detail_pk,
    'ahub' AS ota_source,
    a.id AS order_id,
    a.gateway_id,
    a.ahub_sn AS device_sn,
    NULL AS device_type, 
    'Ahub' AS device_type_desc,
    COALESCE(a.old_boot_version, a.old_app_version) AS current_version,
    COALESCE(a.boot_version, a.app_version) AS target_version,
    a.upgrade_result AS status,  -- 注意: VARCHAR类型
    CASE a.upgrade_result 
        WHEN '0' THEN '成功'
        WHEN '1' THEN '部分成功'
        WHEN '2' THEN '失败'
        ELSE CONCAT('状态', a.upgrade_result)
    END AS status_desc,
    COALESCE(a.boot_reason, a.app_reason) AS error_code,
    a.end_time AS create_time
FROM ods_hes_rds_iot_firmware_order_ahub_si a;

-- =====================================================
-- StarRocks DDL (建表语句)
-- =====================================================
/*
CREATE TABLE IF NOT EXISTS dwd_operation_third_ota_order_detail_si (
    detail_pk VARCHAR(100) NOT NULL COMMENT '明细主键: CONCAT(ota_source, "_", id)',
    ota_source VARCHAR(20) NOT NULL COMMENT 'OTA来源: third_ota 或 ahub',
    order_id BIGINT COMMENT '订单ID',
    gateway_id VARCHAR(100) COMMENT '网关ID',
    device_sn VARCHAR(100) COMMENT '设备SN',
    device_type INT COMMENT '设备类型 (仅third_ota有值)',
    device_type_desc VARCHAR(50) COMMENT '设备类型描述',
    current_version VARCHAR(100) COMMENT '当前版本',
    target_version VARCHAR(100) COMMENT '目标版本',
    status VARCHAR(20) COMMENT '升级状态',
    status_desc VARCHAR(50) COMMENT '升级状态描述',
    error_code VARCHAR(200) COMMENT '错误码/原因',
    create_time DATETIME COMMENT '创建时间'
) ENGINE=OLAP
PRIMARY KEY(detail_pk)
COMMENT 'DWD层-第三方OTA订单明细宽表'
DISTRIBUTED BY HASH(detail_pk) BUCKETS 8
PROPERTIES (
    "replication_num" = "3",
    "enable_persistent_index" = "true"
);
*/
