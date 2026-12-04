package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层第三方OTA订单明细宽表 Bean
 * <p>
 * 表名: dwd_operation_third_ota_order_detail_si
 * <p>
 * 数据来源:
 * <ul>
 *   <li>第三方OTA部分: ods_hes_rds_iot_third_ota_order_detail_si (d) LEFT JOIN ods_hes_rds_iot_third_ota_order_si (o)</li>
 *   <li>Ahub升级部分: ods_hes_rds_iot_firmware_order_ahub_si (a)</li>
 * </ul>
 * <p>
 * UNION ALL 合并两部分数据，通过 ota_source 字段区分来源
 */
public class DwdThirdOtaOrderDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与来源标识 ====================

    /** 明细主键: CONCAT(ota_source, '_', id) */
    @JSONField(name = "detail_pk")
    private String detailPk;

    /** OTA来源: 'third_ota' 或 'ahub' */
    @JSONField(name = "ota_source")
    private String otaSource;

    // ==================== 公共字段 ====================

    /** 订单ID (third_ota: d.order_id, ahub: a.id) */
    @JSONField(name = "order_id")
    private Long orderId;

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 设备SN (third_ota: d.device_sn, ahub: a.ahub_sn) */
    @JSONField(name = "device_sn")
    private String deviceSn;

    /** 设备类型 (third_ota: o.firmware_type, ahub: NULL) */
    @JSONField(name = "device_type")
    private Integer deviceType;

    /** 设备类型描述 */
    @JSONField(name = "device_type_desc")
    private String deviceTypeDesc;

    /** 当前版本 (third_ota: d.initial_version, ahub: COALESCE(old_boot_version, old_app_version)) */
    @JSONField(name = "current_version")
    private String currentVersion;

    /** 目标版本 (third_ota: d.target_version, ahub: COALESCE(boot_version, app_version)) */
    @JSONField(name = "target_version")
    private String targetVersion;

    /** 升级状态 (third_ota: d.upgrade_status, ahub: a.upgrade_result) */
    private String status;

    /** 升级状态描述 */
    @JSONField(name = "status_desc")
    private String statusDesc;

    /** 错误码 (third_ota: d.upgrade_status_reason, ahub: COALESCE(boot_reason, app_reason)) */
    @JSONField(name = "error_code")
    private String errorCode;

    /** 创建时间 (third_ota: d.create_time, ahub: a.end_time) */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DwdThirdOtaOrderDetailBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdThirdOtaOrderDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdThirdOtaOrderDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdThirdOtaOrderDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdThirdOtaOrderDetailBean.class);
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
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算第三方OTA设备类型描述
     * CASE o.firmware_type WHEN 1 THEN 'Eaton Break' ELSE CONCAT('类型', o.firmware_type) END
     */
    public static String computeThirdOtaDeviceTypeDesc(Integer firmwareType) {
        if (firmwareType == null) {
            return null;
        }
        if (firmwareType == 1) {
            return "Eaton Break";
        }
        return "类型" + firmwareType;
    }

    /**
     * 计算第三方OTA升级状态描述
     * CASE d.upgrade_status 
     *   WHEN 2 THEN '成功' 
     *   WHEN 3 THEN '失败'
     *   WHEN 5 THEN '下载中'
     *   WHEN 6 THEN '升级中'
     *   WHEN 7 THEN '等待'
     *   ELSE CONCAT('状态', d.upgrade_status) END
     */
    public static String computeThirdOtaStatusDesc(Integer upgradeStatus) {
        if (upgradeStatus == null) {
            return null;
        }
        switch (upgradeStatus) {
            case 2: return "成功";
            case 3: return "失败";
            case 5: return "下载中";
            case 6: return "升级中";
            case 7: return "等待";
            default: return "状态" + upgradeStatus;
        }
    }

    /**
     * 计算Ahub升级状态描述
     * 注意: upgrade_result 是 VARCHAR 类型
     * CASE a.upgrade_result 
     *   WHEN '0' THEN '成功'
     *   WHEN '1' THEN '部分成功'
     *   WHEN '2' THEN '失败'
     *   ELSE CONCAT('状态', a.upgrade_result) END
     */
    public static String computeAhubStatusDesc(String upgradeResult) {
        if (upgradeResult == null || upgradeResult.isEmpty()) {
            return null;
        }
        switch (upgradeResult) {
            case "0": return "成功";
            case "1": return "部分成功";
            case "2": return "失败";
            default: return "状态" + upgradeResult;
        }
    }

    // ==================== Getter/Setter ====================

    public String getDetailPk() {
        return detailPk;
    }

    public void setDetailPk(String detailPk) {
        this.detailPk = detailPk;
    }

    public String getOtaSource() {
        return otaSource;
    }

    public void setOtaSource(String otaSource) {
        this.otaSource = otaSource;
    }

    public Long getOrderId() {
        return orderId;
    }

    public void setOrderId(Long orderId) {
        this.orderId = orderId;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getDeviceSn() {
        return deviceSn;
    }

    public void setDeviceSn(String deviceSn) {
        this.deviceSn = deviceSn;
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

    public String getCurrentVersion() {
        return currentVersion;
    }

    public void setCurrentVersion(String currentVersion) {
        this.currentVersion = currentVersion;
    }

    public String getTargetVersion() {
        return targetVersion;
    }

    public void setTargetVersion(String targetVersion) {
        this.targetVersion = targetVersion;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getStatusDesc() {
        return statusDesc;
    }

    public void setStatusDesc(String statusDesc) {
        this.statusDesc = statusDesc;
    }

    public String getErrorCode() {
        return errorCode;
    }

    public void setErrorCode(String errorCode) {
        this.errorCode = errorCode;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DwdThirdOtaOrderDetailBean{" +
                "detailPk='" + detailPk + '\'' +
                ", otaSource='" + otaSource + '\'' +
                ", orderId=" + orderId +
                ", gatewayId='" + gatewayId + '\'' +
                ", deviceSn='" + deviceSn + '\'' +
                ", deviceType=" + deviceType +
                ", deviceTypeDesc='" + deviceTypeDesc + '\'' +
                ", currentVersion='" + currentVersion + '\'' +
                ", targetVersion='" + targetVersion + '\'' +
                ", status='" + status + '\'' +
                ", statusDesc='" + statusDesc + '\'' +
                ", errorCode='" + errorCode + '\'' +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
