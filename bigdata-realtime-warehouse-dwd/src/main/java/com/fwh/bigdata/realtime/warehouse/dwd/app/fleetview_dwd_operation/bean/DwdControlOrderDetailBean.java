package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层控制/调试工单明细宽表 Bean
 * <p>
 * 目标表: dwd_operation_control_order_detail_si
 * <p>
 * 数据来源:
 * <ul>
 *   <li>控制工单: ods_hes_rds_iot_control_order_detail_si + ods_hes_rds_iot_control_order_si + ods_hes_rds_iot_control_callback_updates_si</li>
 *   <li>调试工单: ods_hes_rds_iot_debug_order_detail_si</li>
 * </ul>
 */
public class DwdControlOrderDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与来源标识 ====================

    /** 明细主键: control_{id} 或 debug_{id} */
    @JSONField(name = "detail_pk")
    private String detailPk;

    /** 工单来源: control / debug */
    @JSONField(name = "order_source")
    private String orderSource;

    // ==================== 工单主表字段 ====================

    /** 工单ID */
    @JSONField(name = "order_id")
    private String orderId;

    /** 公司ID (控制工单有，调试工单为 null) */
    @JSONField(name = "company_id")
    private Long companyId;

    // ==================== 明细表字段 ====================

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 网关名称 */
    @JSONField(name = "gateway_name")
    private String gatewayName;

    /** 网关状态: 0-离线, 1-正常, 2-告警, 3-故障 */
    @JSONField(name = "gateway_status")
    private Integer gatewayStatus;

    /** 网关状态描述 */
    @JSONField(name = "gateway_status_desc")
    private String gatewayStatusDesc;

    /** 激活状态 */
    @JSONField(name = "activated_status")
    private Integer activatedStatus;

    /** 账号 */
    private String account;

    /** 结果 JSON */
    @JSONField(name = "result_json")
    private String resultJson;

    // ==================== 控制回调信息 (仅控制工单有) ====================

    /** 回调ID */
    @JSONField(name = "callback_id")
    private Long callbackId;

    /** 回调类型 */
    @JSONField(name = "callback_type")
    private String callbackType;

    /** 回调类别: SELECT / UPDATE / OTHER */
    @JSONField(name = "callback_category")
    private String callbackCategory;

    /** 回调结果: 0-失败, 1-成功 */
    @JSONField(name = "callback_result")
    private Integer callbackResult;

    /** 回调结果描述 */
    @JSONField(name = "callback_result_desc")
    private String callbackResultDesc;

    /** 回调状态: 0-初始, 1-完成, 2-超时 */
    @JSONField(name = "callback_status")
    private Integer callbackStatus;

    /** 回调状态描述 */
    @JSONField(name = "callback_status_desc")
    private String callbackStatusDesc;

    /** 回调时间 */
    @JSONField(name = "callback_time")
    private String callbackTime;

    // ==================== 时间字段 ====================

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DwdControlOrderDetailBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdControlOrderDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdControlOrderDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdControlOrderDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdControlOrderDetailBean.class);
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
     * 根据网关状态码计算描述
     */
    public static String computeGatewayStatusDesc(Integer gatewayStatus) {
        if (gatewayStatus == null) {
            return null;
        }
        switch (gatewayStatus) {
            case 0: return "离线";
            case 1: return "正常";
            case 2: return "告警";
            case 3: return "故障";
            default: return null;
        }
    }

    /**
     * 根据回调类型计算回调类别
     */
    public static String computeCallbackCategory(String callbackType) {
        if (callbackType == null) {
            return "OTHER";
        }
        if (callbackType.startsWith("SELECT")) {
            return "SELECT";
        } else if (callbackType.startsWith("UPDATE")) {
            return "UPDATE";
        } else {
            return "OTHER";
        }
    }

    /**
     * 根据回调结果码计算描述
     */
    public static String computeCallbackResultDesc(Integer callbackResult) {
        if (callbackResult == null) {
            return null;
        }
        switch (callbackResult) {
            case 0: return "失败";
            case 1: return "成功";
            default: return null;
        }
    }

    /**
     * 根据回调状态码计算描述
     */
    public static String computeCallbackStatusDesc(Integer callbackStatus) {
        if (callbackStatus == null) {
            return null;
        }
        switch (callbackStatus) {
            case 0: return "初始";
            case 1: return "完成";
            case 2: return "超时";
            default: return null;
        }
    }

    // ==================== Getter/Setter ====================

    public String getDetailPk() {
        return detailPk;
    }

    public void setDetailPk(String detailPk) {
        this.detailPk = detailPk;
    }

    public String getOrderSource() {
        return orderSource;
    }

    public void setOrderSource(String orderSource) {
        this.orderSource = orderSource;
    }

    public String getOrderId() {
        return orderId;
    }

    public void setOrderId(String orderId) {
        this.orderId = orderId;
    }

    public Long getCompanyId() {
        return companyId;
    }

    public void setCompanyId(Long companyId) {
        this.companyId = companyId;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getGatewayName() {
        return gatewayName;
    }

    public void setGatewayName(String gatewayName) {
        this.gatewayName = gatewayName;
    }

    public Integer getGatewayStatus() {
        return gatewayStatus;
    }

    public void setGatewayStatus(Integer gatewayStatus) {
        this.gatewayStatus = gatewayStatus;
    }

    public String getGatewayStatusDesc() {
        return gatewayStatusDesc;
    }

    public void setGatewayStatusDesc(String gatewayStatusDesc) {
        this.gatewayStatusDesc = gatewayStatusDesc;
    }

    public Integer getActivatedStatus() {
        return activatedStatus;
    }

    public void setActivatedStatus(Integer activatedStatus) {
        this.activatedStatus = activatedStatus;
    }

    public String getAccount() {
        return account;
    }

    public void setAccount(String account) {
        this.account = account;
    }

    public String getResultJson() {
        return resultJson;
    }

    public void setResultJson(String resultJson) {
        this.resultJson = resultJson;
    }

    public Long getCallbackId() {
        return callbackId;
    }

    public void setCallbackId(Long callbackId) {
        this.callbackId = callbackId;
    }

    public String getCallbackType() {
        return callbackType;
    }

    public void setCallbackType(String callbackType) {
        this.callbackType = callbackType;
    }

    public String getCallbackCategory() {
        return callbackCategory;
    }

    public void setCallbackCategory(String callbackCategory) {
        this.callbackCategory = callbackCategory;
    }

    public Integer getCallbackResult() {
        return callbackResult;
    }

    public void setCallbackResult(Integer callbackResult) {
        this.callbackResult = callbackResult;
    }

    public String getCallbackResultDesc() {
        return callbackResultDesc;
    }

    public void setCallbackResultDesc(String callbackResultDesc) {
        this.callbackResultDesc = callbackResultDesc;
    }

    public Integer getCallbackStatus() {
        return callbackStatus;
    }

    public void setCallbackStatus(Integer callbackStatus) {
        this.callbackStatus = callbackStatus;
    }

    public String getCallbackStatusDesc() {
        return callbackStatusDesc;
    }

    public void setCallbackStatusDesc(String callbackStatusDesc) {
        this.callbackStatusDesc = callbackStatusDesc;
    }

    public String getCallbackTime() {
        return callbackTime;
    }

    public void setCallbackTime(String callbackTime) {
        this.callbackTime = callbackTime;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DwdControlOrderDetailBean{" +
                "detailPk='" + detailPk + '\'' +
                ", orderSource='" + orderSource + '\'' +
                ", orderId='" + orderId + '\'' +
                ", companyId=" + companyId +
                ", gatewayId='" + gatewayId + '\'' +
                ", gatewayName='" + gatewayName + '\'' +
                ", gatewayStatus=" + gatewayStatus +
                ", gatewayStatusDesc='" + gatewayStatusDesc + '\'' +
                ", activatedStatus=" + activatedStatus +
                ", account='" + account + '\'' +
                ", resultJson='" + resultJson + '\'' +
                ", callbackId=" + callbackId +
                ", callbackType='" + callbackType + '\'' +
                ", callbackCategory='" + callbackCategory + '\'' +
                ", callbackResult=" + callbackResult +
                ", callbackResultDesc='" + callbackResultDesc + '\'' +
                ", callbackStatus=" + callbackStatus +
                ", callbackStatusDesc='" + callbackStatusDesc + '\'' +
                ", callbackTime='" + callbackTime + '\'' +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
