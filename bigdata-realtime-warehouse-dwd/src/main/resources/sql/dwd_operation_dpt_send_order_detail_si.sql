-- DWD 层 DPT 下发工单明细宽表
-- 表名: dwd_operation_dpt_send_order_detail_si
-- 
-- 数据来源:
-- - 主表: ods_hes_rds_dpt_send_order_detail_si (d) - DPT下发工单明细表
-- - 维度表: ods_hes_rds_dpt_send_order_si (o) - DPT下发工单主表 (广播流, < 10K)
--
-- JOIN 策略:
-- - ods_hes_rds_dpt_send_order_si: 广播流 (数据量 < 10K)

INSERT INTO dwd_operation_dpt_send_order_detail_si
SELECT
    -- ========== 明细主键信息 ==========
    d.id,
    d.order_id,

    -- ========== 退化订单主表字段 ==========
    o.order_no,
    o.dpt_type,
    CASE o.dpt_type
        WHEN 0 THEN 'Modbus'
        WHEN 1 THEN 'AWS'
        WHEN 2 THEN 'AWS-V2'
        ELSE COALESCE(CONCAT('类型', o.dpt_type), '未知')
    END AS dpt_type_desc,
    o.dpt_version,
    o.per_version,
    o.financier_tag,

    -- ========== 设备信息 ==========
    d.gateway_id,
    d.fhp_name,
    d.dpt_info_id,

    -- ========== 下发状态（枚举翻译）==========
    d.send_status,
    CASE d.send_status
        WHEN 0 THEN '下发中'
        WHEN 1 THEN '成功'
        WHEN 2 THEN '失败'
        ELSE COALESCE(CONCAT('状态', d.send_status), '未知')
    END AS send_status_desc,

    -- ========== 失败原因 ==========
    d.reason,

    -- ========== 时间字段 ==========
    d.send_time,
    d.create_time,
    o.create_time AS order_create_time

FROM ods_hes_rds_dpt_send_order_detail_si d
LEFT JOIN ods_hes_rds_dpt_send_order_si o ON d.order_id = o.id;
