-- ============================================
-- DWD 层故障录波明细表 SQL 逻辑
-- ============================================
-- 目标表: dwd_operation_fault_recording_detail_si
-- 主表: ods_hes_rds_fault_recording_sub_si (故障录波子表)
-- 维度表: ods_hes_rds_fault_recording_information_si (故障录波信息表，< 10K 条)
--
-- JOIN 策略: 广播流 (Broadcast Stream)
-- ============================================

INSERT INTO dwd_operation_fault_recording_detail_si
SELECT 
    sub.id,
    fri.gateway_id,                                           -- 通过 fault_id 关联获取
    fri.device_type,                                          -- 0=apower, 1=agate
    CASE fri.device_type 
        WHEN 0 THEN 'aPower' 
        WHEN 1 THEN 'aGate' 
    END AS device_type_desc,
    sub.failure_time AS record_time,                          -- 修正：故障发生时间
    sub.event_trigger_source AS trigger_code,                 -- 修正：触发源代码
    -- trigger_type_desc 需根据业务确认 event_trigger_source 的含义
    fri.wave_status AS device_wave_status,                    -- 设备录波状态
    CASE fri.wave_status 
        WHEN 0 THEN '不使能' 
        WHEN 1 THEN '使能' 
    END AS device_wave_status_desc,
    sub.sampling_count AS channel_count,                      -- 采样通道数
    sub.index_name,
    sub.create_time
FROM ods_hes_rds_fault_recording_sub_si sub
LEFT JOIN ods_hes_rds_fault_recording_information_si fri 
    ON sub.fault_id = fri.id;

-- ============================================
-- 字段映射说明
-- ============================================
-- | 目标字段                | 来源字段                           | 说明                    |
-- |------------------------|-----------------------------------|------------------------|
-- | id                     | sub.id                            | 主键                    |
-- | gateway_id             | fri.gateway_id                    | 网关ID                  |
-- | device_type            | fri.device_type                   | 设备类型码 (0/1)         |
-- | device_type_desc       | CASE fri.device_type              | 设备类型描述            |
-- | record_time            | sub.failure_time                  | 故障发生时间            |
-- | trigger_code           | sub.event_trigger_source          | 触发源代码              |
-- | device_wave_status     | fri.wave_status                   | 录波状态 (0/1)          |
-- | device_wave_status_desc| CASE fri.wave_status              | 录波状态描述            |
-- | channel_count          | sub.sampling_count                | 采样通道数              |
-- | index_name             | sub.index_name                    | 索引名称                |
-- | create_time            | sub.create_time                   | 创建时间                |
