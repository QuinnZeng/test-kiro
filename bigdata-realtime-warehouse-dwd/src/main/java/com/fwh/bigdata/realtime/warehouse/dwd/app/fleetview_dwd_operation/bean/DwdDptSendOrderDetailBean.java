package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层 DPT 下发工单明细宽表 Bean
 * <p>
 * 表名: dwd_operation_dpt_send_order_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_dpt_send_order_detail_si (d) - DPT下发工单明细表
 * - 维度表: ods_hes_rds_dpt_send_order_si (o) - DPT下发工单主表 (广播流)
 */
public class DwdDptSendOrderDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 明细主键信息 ====================

    /** 主键ID */
    private Long id;

    /** 订单ID (关联 dpt_send_order.id) */
    @JSONField(name = "order_id")
    private Long orderId;

    // ==================== 退化订单主表字段 ====================

    /** 订单编号 */
    @JSONField(name = "order_no")
    private String orderNo;

    /** DPT 类型: 0-Modbus, 1-AWS, 2-AWS-V2 */
    @JSONField(name = "dpt_type")
    private Integer dptType;

    /** DPT 类型描述 */
    @JSONField(name = "dpt_type_desc")
    private String dptTypeDesc;

    /** DPT 版本 */
    @JSONField(name = "dpt_version")
    private String dptVersion;

    /** PER 版本 */
    @JSONField(name = "per_version")
    private String perVersion;

    /** 金融标签 */
    @JSONField(name = "financier_tag")
    private String financierTag;

    // ==================== 设备信息 ====================

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** FHP 名称 */
    @JSONField(name = "fhp_name")
    private String fhpName;

    /** DPT 信息 ID */
    @JSONField(name = "dpt_info_id")
    private Long dptInfoId;

    // ==================== 下发状态 ====================

    /** 下发状态: 0-下发中, 1-成功, 2-失败 */
    @JSONField(name = "send_status")
    private Integer sendStatus;

    /** 下发状态描述 */
    @JSONField(name = "send_status_desc")
    private String sendStatusDesc;

    // ==================== 失败原因 ====================

    /** 失败原因 */
    private String reason;

    // ==================== 时间字段 ====================

    /** 下发时间 */
    @JSONField(name = "send_time")
    private String sendTime;

    /** 创建时间 (明细表) */
    @JSONField(name = "create_time")
    private String createTime;

    /** 订单创建时间 (主表) */
    @JSONField(name = "order_create_time")
    private String orderCreateTime;

    // ==================== 构造方法 ====================

    public DwdDptSendOrderDetailBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdDptSendOrderDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdDptSendOrderDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdDptSendOrderDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdDptSendOrderDetailBean.class);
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
     * 计算 DPT 类型描述
     */
    public void computeDptTypeDesc() {
        if (this.dptType == null) {
            this.dptTypeDesc = "未知";
            return;
        }
        switch (this.dptType) {
            case 0: this.dptTypeDesc = "Modbus"; break;
            case 1: this.dptTypeDesc = "AWS"; break;
            case 2: this.dptTypeDesc = "AWS-V2"; break;
            default: this.dptTypeDesc = "类型" + this.dptType;
        }
    }

    /**
     * 计算下发状态描述
     */
    public void computeSendStatusDesc() {
        if (this.sendStatus == null) {
            this.sendStatusDesc = "未知";
            return;
        }
        switch (this.sendStatus) {
            case 0: this.sendStatusDesc = "下发中"; break;
            case 1: this.sendStatusDesc = "成功"; break;
            case 2: this.sendStatusDesc = "失败"; break;
            default: this.sendStatusDesc = "状态" + this.sendStatus;
        }
    }

    /**
     * 静态方法: 计算 DPT 类型描述
     */
    public static String computeDptTypeDesc(Integer dptType) {
        if (dptType == null) {
            return "未知";
        }
        switch (dptType) {
            case 0: return "Modbus";
            case 1: return "AWS";
            case 2: return "AWS-V2";
            default: return "类型" + dptType;
        }
    }

    /**
     * 静态方法: 计算下发状态描述
     */
    public static String computeSendStatusDesc(Integer sendStatus) {
        if (sendStatus == null) {
            return "未知";
        }
        switch (sendStatus) {
            case 0: return "下发中";
            case 1: return "成功";
            case 2: return "失败";
            default: return "状态" + sendStatus;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeDptTypeDesc();
        computeSendStatusDesc();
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

    public String getOrderNo() {
        return orderNo;
    }

    public void setOrderNo(String orderNo) {
        this.orderNo = orderNo;
    }

    public Integer getDptType() {
        return dptType;
    }

    public void setDptType(Integer dptType) {
        this.dptType = dptType;
    }

    public String getDptTypeDesc() {
        return dptTypeDesc;
    }

    public void setDptTypeDesc(String dptTypeDesc) {
        this.dptTypeDesc = dptTypeDesc;
    }

    public String getDptVersion() {
        return dptVersion;
    }

    public void setDptVersion(String dptVersion) {
        this.dptVersion = dptVersion;
    }

    public String getPerVersion() {
        return perVersion;
    }

    public void setPerVersion(String perVersion) {
        this.perVersion = perVersion;
    }

    public String getFinancierTag() {
        return financierTag;
    }

    public void setFinancierTag(String financierTag) {
        this.financierTag = financierTag;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getFhpName() {
        return fhpName;
    }

    public void setFhpName(String fhpName) {
        this.fhpName = fhpName;
    }

    public Long getDptInfoId() {
        return dptInfoId;
    }

    public void setDptInfoId(Long dptInfoId) {
        this.dptInfoId = dptInfoId;
    }

    public Integer getSendStatus() {
        return sendStatus;
    }

    public void setSendStatus(Integer sendStatus) {
        this.sendStatus = sendStatus;
    }

    public String getSendStatusDesc() {
        return sendStatusDesc;
    }

    public void setSendStatusDesc(String sendStatusDesc) {
        this.sendStatusDesc = sendStatusDesc;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public String getSendTime() {
        return sendTime;
    }

    public void setSendTime(String sendTime) {
        this.sendTime = sendTime;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    public String getOrderCreateTime() {
        return orderCreateTime;
    }

    public void setOrderCreateTime(String orderCreateTime) {
        this.orderCreateTime = orderCreateTime;
    }

    @Override
    public String toString() {
        return "DwdDptSendOrderDetailBean{" +
                "id=" + id +
                ", orderId=" + orderId +
                ", orderNo='" + orderNo + '\'' +
                ", dptType=" + dptType +
                ", dptTypeDesc='" + dptTypeDesc + '\'' +
                ", dptVersion='" + dptVersion + '\'' +
                ", perVersion='" + perVersion + '\'' +
                ", financierTag='" + financierTag + '\'' +
                ", gatewayId='" + gatewayId + '\'' +
                ", fhpName='" + fhpName + '\'' +
                ", dptInfoId=" + dptInfoId +
                ", sendStatus=" + sendStatus +
                ", sendStatusDesc='" + sendStatusDesc + '\'' +
                ", reason='" + reason + '\'' +
                ", sendTime='" + sendTime + '\'' +
                ", createTime='" + createTime + '\'' +
                ", orderCreateTime='" + orderCreateTime + '\'' +
                '}';
    }
}
