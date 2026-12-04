-- ============================================
-- DWD 层固件订单明细宽表 DDL
-- 表名: dwd_operation_firmware_order_detail_si
-- ============================================

-- 创建 StarRocks 目标表
CREATE TABLE IF NOT EXISTS dwd_operation_firmware_order_detail_si (
    -- 主键
    id BIGINT NOT NULL COMMENT '主键ID',
    
    -- 主表字段 (ods_hes_rds_iot_firmware_order_detail_si)
    order_id BIGINT COMMENT '订单ID (关联 iot_firmware_order.id)',
    gateway_id VARCHAR(64) COMMENT '网关ID',
    gateway_status TINYINT COMMENT '网关状态: 0-离线, 1-正常, 2-告警, 3-故障',
    gateway_status_desc VARCHAR(32) COMMENT '网关状态描述',
    result TINYINT COMMENT '升级结果: 0-待升级, 1-升级中, 2-升级成功, 3-升级失败, 4-升级超时',
    result_desc VARCHAR(32) COMMENT '升级结果描述',
    err_code VARCHAR(64) COMMENT '错误码',
    opt_type TINYINT COMMENT '操作类型',
    release_env TINYINT COMMENT '发布环境',
    upgrade_time DATETIME COMMENT '升级时间',
    create_time DATETIME COMMENT '创建时间',
    update_time DATETIME COMMENT '更新时间 (turnover_time)',
    
    -- 维度表字段 (ods_hes_rds_iot_firmware_order_si)
    order_no VARCHAR(64) COMMENT '订单编号',
    firmware_name VARCHAR(128) COMMENT '固件名称',
    firmware_version VARCHAR(64) COMMENT '固件版本',
    company_id BIGINT COMMENT '公司ID',
    
    -- 维度表字段 (ods_hes_rds_error_code_dic_si)
    err_desc VARCHAR(512) COMMENT '错误描述 (err_msg_zh)'
)
PRIMARY KEY (id)
DISTRIBUTED BY HASH(id) BUCKETS 4
PROPERTIES (
    "replication_num" = "1",
    "enable_persistent_index" = "true"
);

-- ============================================
-- 原始 SQL 逻辑参考
-- ============================================
/*
INSERT INTO dwd_operation_firmware_order_detail_si
SELECT 
    d.id,
    d.order_id,
    o.order_no,
    o.name AS firmware_name,
    o.version AS firmware_version,
    o.company_id,
    d.gateway_id,
    d.gateway_status,
    CASE d.gateway_status 
        WHEN 0 THEN '离线' 
        WHEN 1 THEN '正常' 
        WHEN 2 THEN '告警' 
        WHEN 3 THEN '故障' 
    END AS gateway_status_desc,
    d.result,
    CASE d.result 
        WHEN 0 THEN '待升级' 
        WHEN 1 THEN '升级中' 
        WHEN 2 THEN '升级成功' 
        WHEN 3 THEN '升级失败' 
        WHEN 4 THEN '升级超时' 
        ELSE '其他'
    END AS result_desc,
    d.err_code,
    e.err_msg_zh AS err_desc,
    d.opt_type,
    d.release_env,
    d.upgrade_time,
    d.create_time,
    d.turnover_time AS update_time
FROM ods_hes_rds_iot_firmware_order_detail_si d
LEFT JOIN ods_hes_rds_iot_firmware_order_si o ON d.order_id = o.id
LEFT JOIN ods_hes_rds_error_code_dic_si e ON d.err_code = e.err_code AND e.type = 1;
*/
