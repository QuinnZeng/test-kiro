package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层客户反馈记录明细表 Bean
 * <p>
 * 表名: dwd_customer_feedback_record_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_ter_feedback_record_si (r) - 客户反馈记录表
 * <p>
 * 特点: 纯 ETL 转换，无 JOIN 操作，仅做字段映射和 CASE WHEN 转换
 */
public class DwdCustomerFeedbackRecordDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 反馈记录基础信息 ====================

    /** 反馈记录ID (主键) */
    private Long id;

    /** 用户账号 */
    private String account;

    /** 用户名 */
    @JSONField(name = "user_name")
    private String userName;

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    // ==================== 来源信息 ====================

    /** 来源: 1-App, 2-FleetView */
    private Integer source;

    /** 来源描述 */
    @JSONField(name = "source_desc")
    private String sourceDesc;

    // ==================== 功能模块信息 ====================

    /** 功能模块: 1-首页, 2-能源管理, 3-设备设置, 4-个人中心 */
    @JSONField(name = "function_module")
    private Integer functionModule;

    /** 功能模块描述 */
    @JSONField(name = "function_module_desc")
    private String functionModuleDesc;

    // ==================== 反馈类型信息 ====================

    /** 反馈类型: 1-功能建议, 2-问题反馈, 3-投诉, 4-其他 */
    private Integer type;

    /** 反馈类型描述 */
    @JSONField(name = "type_desc")
    private String typeDesc;

    // ==================== 反馈内容 ====================

    /** 反馈内容 */
    private String content;

    // ==================== 评分与版本信息 ====================

    /** 评分 */
    private Integer score;

    /** APP版本 */
    @JSONField(name = "app_ver")
    private String appVer;

    // ==================== 时间信息 ====================

    /** 反馈时间 */
    @JSONField(name = "feedback_time")
    private String feedbackTime;

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DwdCustomerFeedbackRecordDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerFeedbackRecordDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerFeedbackRecordDetailBean.class);
    }

    public static DwdCustomerFeedbackRecordDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerFeedbackRecordDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算来源描述
     * CASE source 
     *     WHEN 1 THEN 'App' 
     *     WHEN 2 THEN 'FleetView' 
     *     ELSE CONCAT('来源', source) 
     * END
     */
    public void computeSourceDesc() {
        if (this.source == null) {
            this.sourceDesc = "来源null";
            return;
        }
        switch (this.source) {
            case 1: this.sourceDesc = "App"; break;
            case 2: this.sourceDesc = "FleetView"; break;
            default: this.sourceDesc = "来源" + this.source;
        }
    }

    /**
     * 计算功能模块描述
     * CASE function_module 
     *     WHEN 1 THEN '首页' 
     *     WHEN 2 THEN '能源管理' 
     *     WHEN 3 THEN '设备设置' 
     *     WHEN 4 THEN '个人中心' 
     *     ELSE CONCAT('模块', function_module) 
     * END
     */
    public void computeFunctionModuleDesc() {
        if (this.functionModule == null) {
            this.functionModuleDesc = "模块null";
            return;
        }
        switch (this.functionModule) {
            case 1: this.functionModuleDesc = "首页"; break;
            case 2: this.functionModuleDesc = "能源管理"; break;
            case 3: this.functionModuleDesc = "设备设置"; break;
            case 4: this.functionModuleDesc = "个人中心"; break;
            default: this.functionModuleDesc = "模块" + this.functionModule;
        }
    }

    /**
     * 计算反馈类型描述
     * CASE type 
     *     WHEN 1 THEN '功能建议' 
     *     WHEN 2 THEN '问题反馈' 
     *     WHEN 3 THEN '投诉' 
     *     WHEN 4 THEN '其他' 
     *     ELSE CONCAT('类型', type) 
     * END
     */
    public void computeTypeDesc() {
        if (this.type == null) {
            this.typeDesc = "类型null";
            return;
        }
        switch (this.type) {
            case 1: this.typeDesc = "功能建议"; break;
            case 2: this.typeDesc = "问题反馈"; break;
            case 3: this.typeDesc = "投诉"; break;
            case 4: this.typeDesc = "其他"; break;
            default: this.typeDesc = "类型" + this.type;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeSourceDesc();
        computeFunctionModuleDesc();
        computeTypeDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getAccount() {
        return account;
    }

    public void setAccount(String account) {
        this.account = account;
    }

    public String getUserName() {
        return userName;
    }

    public void setUserName(String userName) {
        this.userName = userName;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getSource() {
        return source;
    }

    public void setSource(Integer source) {
        this.source = source;
    }

    public String getSourceDesc() {
        return sourceDesc;
    }

    public void setSourceDesc(String sourceDesc) {
        this.sourceDesc = sourceDesc;
    }

    public Integer getFunctionModule() {
        return functionModule;
    }

    public void setFunctionModule(Integer functionModule) {
        this.functionModule = functionModule;
    }

    public String getFunctionModuleDesc() {
        return functionModuleDesc;
    }

    public void setFunctionModuleDesc(String functionModuleDesc) {
        this.functionModuleDesc = functionModuleDesc;
    }

    public Integer getType() {
        return type;
    }

    public void setType(Integer type) {
        this.type = type;
    }

    public String getTypeDesc() {
        return typeDesc;
    }

    public void setTypeDesc(String typeDesc) {
        this.typeDesc = typeDesc;
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public Integer getScore() {
        return score;
    }

    public void setScore(Integer score) {
        this.score = score;
    }

    public String getAppVer() {
        return appVer;
    }

    public void setAppVer(String appVer) {
        this.appVer = appVer;
    }

    public String getFeedbackTime() {
        return feedbackTime;
    }

    public void setFeedbackTime(String feedbackTime) {
        this.feedbackTime = feedbackTime;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DwdCustomerFeedbackRecordDetailBean{" +
                "id=" + id +
                ", account='" + account + '\'' +
                ", userName='" + userName + '\'' +
                ", gatewayId='" + gatewayId + '\'' +
                ", source=" + source +
                ", sourceDesc='" + sourceDesc + '\'' +
                ", functionModule=" + functionModule +
                ", functionModuleDesc='" + functionModuleDesc + '\'' +
                ", type=" + type +
                ", typeDesc='" + typeDesc + '\'' +
                ", content='" + content + '\'' +
                ", score=" + score +
                ", appVer='" + appVer + '\'' +
                ", feedbackTime='" + feedbackTime + '\'' +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
