package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * 故障录波信息表维度 Bean (用于广播流)
 * <p>
 * 表名: ods_hes_rds_fault_recording_information_si
 * <p>
 * 广播流策略: 数据量 < 10K，适合全量加载到内存
 * <p>
 * JOIN 条件: sub.fault_id = fri.id
 */
public class DimFaultRecordingInformationBean implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 故障录波信息ID (主键，用于 JOIN) */
    private Long id;

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 设备类型: 0=aPower, 1=aGate */
    @JSONField(name = "device_type")
    private Integer deviceType;

    /** 录波状态: 0=不使能, 1=使能 */
    @JSONField(name = "wave_status")
    private Integer waveStatus;

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DimFaultRecordingInformationBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DimFaultRecordingInformationBean fromJson(String json) {
        return JSON.parseObject(json, DimFaultRecordingInformationBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DimFaultRecordingInformationBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DimFaultRecordingInformationBean.class);
    }

    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return JSON.toJSONString(this);
    }

    /**
     * 生成缓存 key (故障录波信息 ID)
     */
    public String getCacheKey() {
        return String.valueOf(id);
    }

    /**
     * 静态方法生成缓存 key
     */
    public static String buildCacheKey(Long id) {
        return String.valueOf(id);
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

    public Integer getWaveStatus() {
        return waveStatus;
    }

    public void setWaveStatus(Integer waveStatus) {
        this.waveStatus = waveStatus;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DimFaultRecordingInformationBean{" +
                "id=" + id +
                ", gatewayId='" + gatewayId + '\'' +
                ", deviceType=" + deviceType +
                ", waveStatus=" + waveStatus +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
