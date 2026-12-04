package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层故障录波明细宽表 Bean
 * <p>
 * 目标表: dwd_operation_fault_recording_detail_si
 * <p>
 * 数据来源:
 * <ul>
 *   <li>主表: ods_hes_rds_fault_recording_sub_si (故障录波子表)</li>
 *   <li>维度表: ods_hes_rds_fault_recording_information_si (故障录波信息表)</li>
 * </ul>
 * <p>
 * SQL 逻辑:
 * <pre>
 * SELECT sub.id, fri.gateway_id, fri.device_type,
 *        CASE fri.device_type WHEN 0 THEN 'aPower' WHEN 1 THEN 'aGate' END AS device_type_desc,
 *        sub.failure_time AS record_time, sub.event_trigger_source AS trigger_code,
 *        fri.wave_status AS device_wave_status,
 *        CASE fri.wave_status WHEN 0 THEN '不使能' WHEN 1 THEN '使能' END AS device_wave_status_desc,
 *        sub.sampling_count AS channel_count, sub.index_name, sub.create_time
 * FROM ods_hes_rds_fault_recording_sub_si sub
 * LEFT JOIN ods_hes_rds_fault_recording_information_si fri ON sub.fault_id = fri.id
 * </pre>
 */
public class DwdFaultRecordingDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键字段 ====================

    /** 故障录波子表ID (主键) */
    private Long id;

    // ==================== 关联维度表字段 ====================

    /** 网关ID (来自 fault_recording_information) */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 设备类型: 0=aPower, 1=aGate (来自 fault_recording_information) */
    @JSONField(name = "device_type")
    private Integer deviceType;

    /** 设备类型描述: aPower / aGate */
    @JSONField(name = "device_type_desc")
    private String deviceTypeDesc;

    /** 设备录波状态: 0=不使能, 1=使能 (来自 fault_recording_information) */
    @JSONField(name = "device_wave_status")
    private Integer deviceWaveStatus;

    /** 设备录波状态描述: 不使能 / 使能 */
    @JSONField(name = "device_wave_status_desc")
    private String deviceWaveStatusDesc;

    // ==================== 主表字段 ====================

    /** 故障发生时间 (sub.failure_time) */
    @JSONField(name = "record_time")
    private String recordTime;

    /** 触发源代码 (sub.event_trigger_source) */
    @JSONField(name = "trigger_code")
    private Integer triggerCode;

    /** 采样通道数 (sub.sampling_count) */
    @JSONField(name = "channel_count")
    private Integer channelCount;

    /** 索引名称 (sub.index_name) */
    @JSONField(name = "index_name")
    private String indexName;

    /** 创建时间 (sub.create_time) */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DwdFaultRecordingDetailBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdFaultRecordingDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdFaultRecordingDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdFaultRecordingDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdFaultRecordingDetailBean.class);
    }

    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return JSON.toJSONString(this);
    }

    /**
     * 转换为 JSONObject
     */
    public JSONObject toJsonObject() {
        return JSON.parseObject(JSON.toJSONString(this));
    }

    // ==================== 静态工厂方法 ====================

    /**
     * 根据设备类型码计算描述
     * <p>
     * 0 = aPower, 1 = aGate
     */
    public static String computeDeviceTypeDesc(Integer deviceType) {
        if (deviceType == null) {
            return null;
        }
        switch (deviceType) {
            case 0: return "aPower";
            case 1: return "aGate";
            default: return null;
        }
    }

    /**
     * 根据录波状态码计算描述
     * <p>
     * 0 = 不使能, 1 = 使能
     */
    public static String computeDeviceWaveStatusDesc(Integer waveStatus) {
        if (waveStatus == null) {
            return null;
        }
        switch (waveStatus) {
            case 0: return "不使能";
            case 1: return "使能";
            default: return null;
        }
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getDeviceType() {
        return deviceType;
    }

    public void setDeviceType(Integer deviceType) {
        this.deviceType = deviceType;
    }

    public String getDeviceTypeDesc() {
        return deviceTypeDesc;
    }

    public void setDeviceTypeDesc(String deviceTypeDesc) {
        this.deviceTypeDesc = deviceTypeDesc;
    }

    public Integer getDeviceWaveStatus() {
        return deviceWaveStatus;
    }

    public void setDeviceWaveStatus(Integer deviceWaveStatus) {
        this.deviceWaveStatus = deviceWaveStatus;
    }

    public String getDeviceWaveStatusDesc() {
        return deviceWaveStatusDesc;
    }

    public void setDeviceWaveStatusDesc(String deviceWaveStatusDesc) {
        this.deviceWaveStatusDesc = deviceWaveStatusDesc;
    }

    public String getRecordTime() {
        return recordTime;
    }

    public void setRecordTime(String recordTime) {
        this.recordTime = recordTime;
    }

    public Integer getTriggerCode() {
        return triggerCode;
    }

    public void setTriggerCode(Integer triggerCode) {
        this.triggerCode = triggerCode;
    }

    public Integer getChannelCount() {
        return channelCount;
    }

    public void setChannelCount(Integer channelCount) {
        this.channelCount = channelCount;
    }

    public String getIndexName() {
        return indexName;
    }

    public void setIndexName(String indexName) {
        this.indexName = indexName;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DwdFaultRecordingDetailBean{" +
                "id=" + id +
                ", gatewayId='" + gatewayId + '\'' +
                ", deviceType=" + deviceType +
                ", deviceTypeDesc='" + deviceTypeDesc + '\'' +
                ", deviceWaveStatus=" + deviceWaveStatus +
                ", deviceWaveStatusDesc='" + deviceWaveStatusDesc + '\'' +
                ", recordTime='" + recordTime + '\'' +
                ", triggerCode=" + triggerCode +
                ", channelCount=" + channelCount +
                ", indexName='" + indexName + '\'' +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
