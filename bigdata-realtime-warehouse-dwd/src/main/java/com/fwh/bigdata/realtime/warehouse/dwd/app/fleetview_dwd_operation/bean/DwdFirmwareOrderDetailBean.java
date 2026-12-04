package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层固件订单明细宽表 Bean
 * <p>
 * 表名: dwd_operation_firmware_order_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_iot_firmware_order_detail_si (d) - 固件订单明细表
 * - 维度表: ods_hes_rds_iot_firmware_order_si (o) - 固件订单主表 (维度查询)
 * - 维度表: ods_hes_rds_error_code_dic_si (e) - 错误码字典表 (广播流)
 */
public class DwdFirmwareOrderDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主表字段 (ods_hes_rds_iot_firmware_order_detail_si) ====================

    /** 主键ID */
    private Long id;

    /** 订单ID (关联 iot_firmware_order.id) */
    @JSONField(name = "order_id")
    private Long orderId;

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 网关状态: 0-离线, 1-正常, 2-告警, 3-故障 */
    @JSONField(name = "gateway_status")
    private Integer gatewayStatus;

    /** 升级结果: 0-待升级, 1-升级中, 2-升级成功, 3-升级失败, 4-升级超时 */
    private Integer result;

    /** 错误码 (关联 error_code_dic.err_code) */
    @JSONField(name = "err_code")
    private String errCode;

    /** 操作类型 */
    @JSONField(name = "opt_type")
    private Integer optType;

    /** 发布环境 */
    @JSONField(name = "release_env")
    private Integer releaseEnv;

    /** 升级时间 */
    @JSONField(name = "upgrade_time")
    private String upgradeTime;

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    /** 更新时间 (turnover_time) */
    @JSONField(name = "update_time")
    private String updateTime;

    // ==================== 维度表字段 (ods_hes_rds_iot_firmware_order_si) ====================

    /** 订单编号 */
    @JSONField(name = "order_no")
    private String orderNo;

    /** 固件名称 */
    @JSONField(name = "firmware_name")
    private String firmwareName;

    /** 固件版本 */
    @JSONField(name = "firmware_version")
    private String firmwareVersion;

    /** 公司ID */
    @JSONField(name = "company_id")
    private Long companyId;

    // ==================== 维度表字段 (ods_hes_rds_error_code_dic_si) ====================

    /** 错误描述 (err_msg_zh) */
    @JSONField(name = "err_desc")
    private String errDesc;

    // ==================== 派生字段 ====================

    /** 网关状态描述 */
    @JSONField(name = "gateway_status_desc")
    private String gatewayStatusDesc;

    /** 升级结果描述 */
    @JSONField(name = "result_desc")
    private String resultDesc;

    // ==================== 构造方法 ====================

    public DwdFirmwareOrderDetailBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdFirmwareOrderDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdFirmwareOrderDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdFirmwareOrderDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdFirmwareOrderDetailBean.class);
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
     * 计算网关状态描述
     */
    public void computeGatewayStatusDesc() {
        if (this.gatewayStatus == null) {
            this.gatewayStatusDesc = null;
            return;
        }
        switch (this.gatewayStatus) {
            case 0: this.gatewayStatusDesc = "离线"; break;
            case 1: this.gatewayStatusDesc = "正常"; break;
            case 2: this.gatewayStatusDesc = "告警"; break;
            case 3: this.gatewayStatusDesc = "故障"; break;
            default: this.gatewayStatusDesc = null;
        }
    }

    /**
     * 计算升级结果描述
     */
    public void computeResultDesc() {
        if (this.result == null) {
            this.resultDesc = "其他";
            return;
        }
        switch (this.result) {
            case 0: this.resultDesc = "待升级"; break;
            case 1: this.resultDesc = "升级中"; break;
            case 2: this.resultDesc = "升级成功"; break;
            case 3: this.resultDesc = "升级失败"; break;
            case 4: this.resultDesc = "升级超时"; break;
            default: this.resultDesc = "其他";
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeGatewayStatusDesc();
        computeResultDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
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

    public Integer getGatewayStatus() {
        return gatewayStatus;
    }

    public void setGatewayStatus(Integer gatewayStatus) {
        this.gatewayStatus = gatewayStatus;
    }

    public Integer getResult() {
        return result;
    }

    public void setResult(Integer result) {
        this.result = result;
    }

    public String getErrCode() {
        return errCode;
    }

    public void setErrCode(String errCode) {
        this.errCode = errCode;
    }

    public Integer getOptType() {
        return optType;
    }

    public void setOptType(Integer optType) {
        this.optType = optType;
    }

    public Integer getReleaseEnv() {
        return releaseEnv;
    }

    public void setReleaseEnv(Integer releaseEnv) {
        this.releaseEnv = releaseEnv;
    }

    public String getUpgradeTime() {
        return upgradeTime;
    }

    public void setUpgradeTime(String upgradeTime) {
        this.upgradeTime = upgradeTime;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    public String getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(String updateTime) {
        this.updateTime = updateTime;
    }

    public String getOrderNo() {
        return orderNo;
    }

    public void setOrderNo(String orderNo) {
        this.orderNo = orderNo;
    }

    public String getFirmwareName() {
        return firmwareName;
    }

    public void setFirmwareName(String firmwareName) {
        this.firmwareName = firmwareName;
    }

    public String getFirmwareVersion() {
        return firmwareVersion;
    }

    public void setFirmwareVersion(String firmwareVersion) {
        this.firmwareVersion = firmwareVersion;
    }

    public Long getCompanyId() {
        return companyId;
    }

    public void setCompanyId(Long companyId) {
        this.companyId = companyId;
    }

    public String getErrDesc() {
        return errDesc;
    }

    public void setErrDesc(String errDesc) {
        this.errDesc = errDesc;
    }

    public String getGatewayStatusDesc() {
        return gatewayStatusDesc;
    }

    public void setGatewayStatusDesc(String gatewayStatusDesc) {
        this.gatewayStatusDesc = gatewayStatusDesc;
    }

    public String getResultDesc() {
        return resultDesc;
    }

    public void setResultDesc(String resultDesc) {
        this.resultDesc = resultDesc;
    }

    @Override
    public String toString() {
        return "DwdFirmwareOrderDetailBean{" +
                "id=" + id +
                ", orderId=" + orderId +
                ", orderNo='" + orderNo + '\'' +
                ", firmwareName='" + firmwareName + '\'' +
                ", firmwareVersion='" + firmwareVersion + '\'' +
                ", companyId=" + companyId +
                ", gatewayId='" + gatewayId + '\'' +
                ", gatewayStatus=" + gatewayStatus +
                ", gatewayStatusDesc='" + gatewayStatusDesc + '\'' +
                ", result=" + result +
                ", resultDesc='" + resultDesc + '\'' +
                ", errCode='" + errCode + '\'' +
                ", errDesc='" + errDesc + '\'' +
                ", optType=" + optType +
                ", releaseEnv=" + releaseEnv +
                ", upgradeTime='" + upgradeTime + '\'' +
                ", createTime='" + createTime + '\'' +
                ", updateTime='" + updateTime + '\'' +
                '}';
    }
}
