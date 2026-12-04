-- ============================================
-- DWD 层系统模块操作日志明细表
-- 表名: dwd_operation_sys_module_oplog_si
-- 来源: ods_hes_rds_system_module_opt_log_si
-- 特点: 无 JOIN 操作，纯 ODS → DWD 转换
-- ============================================

INSERT INTO dwd_operation_sys_module_oplog_si
SELECT 
    id,
    opt_id,
    login_name,
    user_name,
    email,
    company_id,
    gateway_id,
    account_type,
    CASE account_type 
        WHEN 0 THEN 'APP用户' 
        WHEN 1 THEN '外部账户' 
        WHEN 2 THEN '内部账户' 
        WHEN 3 THEN '厂商子账户' 
        WHEN 88 THEN '终端用户'
    END AS account_type_desc,
    opt_source,
    CASE opt_source 
        WHEN 1 THEN 'APP-MQTT' 
        WHEN 2 THEN 'APP-Socket' 
        WHEN 3 THEN 'APP-HTTP' 
        WHEN 4 THEN 'WEB-HTTP'
    END AS opt_source_desc,
    type,
    CASE type 
        WHEN 1 THEN '系统操作日志' 
        WHEN 2 THEN '设备操作日志' 
    END AS type_desc,
    module_name,
    module_children_name,
    opt_name,
    res_result,
    CASE res_result 
        WHEN 1 THEN '成功' 
        WHEN 2 THEN '失败' 
        WHEN -1 THEN '进行中' 
        WHEN 0 THEN '未知' 
    END AS res_result_desc,
    opt_system_version,
    software_version,
    opt_device,
    create_time
FROM ods_hes_rds_system_module_opt_log_si;
