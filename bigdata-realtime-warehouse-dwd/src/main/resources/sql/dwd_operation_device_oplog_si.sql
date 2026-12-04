-- ============================================
-- DWD 层设备操作日志明细表 DDL
-- 表名: dwd_operation_device_oplog_si
-- ============================================

-- 创建 StarRocks 目标表
CREATE TABLE IF NOT EXISTS dwd_operation_device_oplog_si (
    -- 主键
    id BIGINT NOT NULL COMMENT '主键ID',
    
    -- 主表字段 (ods_hes_rds_operation_log_si)
    user_id BIGINT COMMENT '用户ID',
    opt_account VARCHAR(128) COMMENT '操作账号',
    device_id VARCHAR(64) COMMENT '设备ID',
    equip_type TINYINT COMMENT '设备类型: 0-未选择, 1-FWH, 2-sunnova',
    equip_type_desc VARCHAR(32) COMMENT '设备类型描述',
    opt_records_type INT COMMENT '操作记录类型: 0-未知, 1-修改或删除站点, 2-编辑设备信息, ...',
    opt_records_type_desc VARCHAR(64) COMMENT '操作记录类型描述',
    opt_source TINYINT COMMENT '操作来源: 1-APP-MQTT, 2-APP-Socket, 3-APP-HTTP, 4-WEB-HTTP',
    opt_source_desc VARCHAR(32) COMMENT '操作来源描述',
    ip VARCHAR(64) COMMENT 'IP地址',
    result TINYINT COMMENT '操作结果: -1-进行中, 0-失败, 1-成功',
    result_desc VARCHAR(32) COMMENT '操作结果描述',
    distributor_id BIGINT COMMENT '分销商ID',
    installer_id BIGINT COMMENT '安装商ID',
    software_version VARCHAR(64) COMMENT '软件版本',
    opt_time DATETIME COMMENT '操作时间',
    create_time DATETIME COMMENT '创建时间'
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
INSERT INTO dwd_operation_device_oplog_si
SELECT 
    id,
    user_id,
    opt_account,
    device_id,
    equip_type,
    CASE equip_type 
        WHEN 0 THEN '未选择' 
        WHEN 1 THEN 'FWH' 
        WHEN 2 THEN 'sunnova' 
    END AS equip_type_desc,
    opt_records_type,
    CASE opt_records_type 
        WHEN 0 THEN '未知' 
        WHEN 1 THEN '修改或删除站点' 
        WHEN 2 THEN '编辑设备信息'
        WHEN 3 THEN '设置能源管理参数' 
        WHEN 4 THEN '设置TOU参数' 
        WHEN 5 THEN '设置aPower开关'
        WHEN 6 THEN '设置智能电路' 
        WHEN 7 THEN '设置电网事件' 
        WHEN 8 THEN '查询升级记录列表'
        WHEN 9 THEN '设置电网参数' 
        WHEN 10 THEN '设置电网互连合规' 
        WHEN 11 THEN '调试参数'
        ELSE CONCAT('类型', opt_records_type)
    END AS opt_records_type_desc,
    opt_source,
    CASE opt_source 
        WHEN 1 THEN 'APP-MQTT' 
        WHEN 2 THEN 'APP-Socket' 
        WHEN 3 THEN 'APP-HTTP' 
        WHEN 4 THEN 'WEB-HTTP'
    END AS opt_source_desc,
    ip,
    result,
    CASE result 
        WHEN 0 THEN '失败' 
        WHEN 1 THEN '成功' 
        WHEN -1 THEN '进行中' 
    END AS result_desc,
    distributor_id,
    installer_id,
    software_version,
    opt_time,
    create_time
FROM ods_hes_rds_operation_log_si;
*/
