package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层身份明细宽表 Bean
 * <p>
 * 表名: dwd_auth_identity_detail_si
 * <p>
 * 数据来源:
 * - 主表: authorization.identity (i) - 身份主表 (从 bigdata_ods_master 消费)
 * - 维度表: ods_auth_rds_account_si (a) - 账号表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_tenant_si (t) - 租户表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_application_si (app) - 应用表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_identity_extension_si (ie) - 身份扩展表 [< 10K, 本地缓存]
 * <p>
 * JOIN 策略:
 * - 所有维度表数据量 < 10K，使用本地缓存 + 广播流定时刷新
 */
public class DwdAuthIdentityDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 (来自 i 表) ====================

    /** 主键ID */
    @JSONField(name = "id")
    private Long id;

    /** 账号ID */
    @JSONField(name = "account_id")
    private Long accountId;

    // ==================== 账号关联字段 (来自 a 表) ====================

    /** 账号邮箱 */
    @JSONField(name = "account_email")
    private String accountEmail;

    /** 账号名称 (CONCAT(first_name, ' ', last_name)) */
    @JSONField(name = "account_name")
    private String accountName;

    // ==================== 租户关联字段 (来自 t 表) ====================

    /** 租户ID */
    @JSONField(name = "tenant_id")
    private Long tenantId;

    /** 租户名称 */
    @JSONField(name = "tenant_name")
    private String tenantName;

    // ==================== 应用关联字段 (来自 app 表) ====================

    /** 应用ID */
    @JSONField(name = "app_id")
    private Long appId;

    /** 应用名称 */
    @JSONField(name = "app_name")
    private String appName;

    /** 应用编码 */
    @JSONField(name = "app_code")
    private String appCode;

    // ==================== 身份信息字段 (来自 i 表) ====================

    /** 身份名称 */
    @JSONField(name = "identity_name")
    private String identityName;

    /** 身份类型: EMPLOYEE/CUSTOMER/SUPPLIER/PARTNER */
    @JSONField(name = "identity_type")
    private String identityType;

    /** 身份类型描述 (计算字段) */
    @JSONField(name = "identity_type_desc")
    private String identityTypeDesc;

    /** 是否需要授权 */
    @JSONField(name = "requires_authorization")
    private Integer requiresAuthorization;

    /** 状态: ACTIVE/DISABLED */
    @JSONField(name = "status")
    private String status;

    /** 状态描述 (计算字段) */
    @JSONField(name = "status_desc")
    private String statusDesc;

    // ==================== 扩展信息字段 (来自 ie 表) ====================

    /** 头像 */
    @JSONField(name = "avatar")
    private String avatar;

    /** 工号 */
    @JSONField(name = "job_number")
    private String jobNumber;

    /** 职位 */
    @JSONField(name = "title")
    private String title;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    /** 更新时间 */
    @JSONField(name = "updated_time")
    private String updatedTime;

    // ==================== 构造方法 ====================

    public DwdAuthIdentityDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthIdentityDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthIdentityDetailBean.class);
    }

    public static DwdAuthIdentityDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthIdentityDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算身份类型描述
     * CASE identity_type
     *   WHEN 'EMPLOYEE' THEN '员工'
     *   WHEN 'CUSTOMER' THEN '客户'
     *   WHEN 'SUPPLIER' THEN '供应商'
     *   WHEN 'PARTNER' THEN '合作伙伴'
     *   ELSE identity_type
     * END
     */
    public void computeIdentityTypeDesc() {
        if (this.identityType == null) {
            this.identityTypeDesc = null;
            return;
        }
        switch (this.identityType) {
            case "EMPLOYEE": this.identityTypeDesc = "员工"; break;
            case "CUSTOMER": this.identityTypeDesc = "客户"; break;
            case "SUPPLIER": this.identityTypeDesc = "供应商"; break;
            case "PARTNER": this.identityTypeDesc = "合作伙伴"; break;
            default: this.identityTypeDesc = this.identityType;
        }
    }

    /**
     * 计算状态描述
     * CASE status
     *   WHEN 'ACTIVE' THEN '活跃'
     *   WHEN 'DISABLED' THEN '禁用'
     *   ELSE status
     * END
     */
    public void computeStatusDesc() {
        if (this.status == null) {
            this.statusDesc = null;
            return;
        }
        switch (this.status) {
            case "ACTIVE": this.statusDesc = "活跃"; break;
            case "DISABLED": this.statusDesc = "禁用"; break;
            default: this.statusDesc = this.status;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeIdentityTypeDesc();
        computeStatusDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Long getAccountId() {
        return accountId;
    }

    public void setAccountId(Long accountId) {
        this.accountId = accountId;
    }

    public String getAccountEmail() {
        return accountEmail;
    }

    public void setAccountEmail(String accountEmail) {
        this.accountEmail = accountEmail;
    }

    public String getAccountName() {
        return accountName;
    }

    public void setAccountName(String accountName) {
        this.accountName = accountName;
    }

    public Long getTenantId() {
        return tenantId;
    }

    public void setTenantId(Long tenantId) {
        this.tenantId = tenantId;
    }

    public String getTenantName() {
        return tenantName;
    }

    public void setTenantName(String tenantName) {
        this.tenantName = tenantName;
    }

    public Long getAppId() {
        return appId;
    }

    public void setAppId(Long appId) {
        this.appId = appId;
    }

    public String getAppName() {
        return appName;
    }

    public void setAppName(String appName) {
        this.appName = appName;
    }

    public String getAppCode() {
        return appCode;
    }

    public void setAppCode(String appCode) {
        this.appCode = appCode;
    }

    public String getIdentityName() {
        return identityName;
    }

    public void setIdentityName(String identityName) {
        this.identityName = identityName;
    }

    public String getIdentityType() {
        return identityType;
    }

    public void setIdentityType(String identityType) {
        this.identityType = identityType;
    }

    public String getIdentityTypeDesc() {
        return identityTypeDesc;
    }

    public void setIdentityTypeDesc(String identityTypeDesc) {
        this.identityTypeDesc = identityTypeDesc;
    }

    public Integer getRequiresAuthorization() {
        return requiresAuthorization;
    }

    public void setRequiresAuthorization(Integer requiresAuthorization) {
        this.requiresAuthorization = requiresAuthorization;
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

    public String getAvatar() {
        return avatar;
    }

    public void setAvatar(String avatar) {
        this.avatar = avatar;
    }

    public String getJobNumber() {
        return jobNumber;
    }

    public void setJobNumber(String jobNumber) {
        this.jobNumber = jobNumber;
    }

    public String getTitle() {
        return title;
    }

    public void setTitle(String title) {
        this.title = title;
    }

    public String getCreatedTime() {
        return createdTime;
    }

    public void setCreatedTime(String createdTime) {
        this.createdTime = createdTime;
    }

    public String getUpdatedTime() {
        return updatedTime;
    }

    public void setUpdatedTime(String updatedTime) {
        this.updatedTime = updatedTime;
    }

    @Override
    public String toString() {
        return "DwdAuthIdentityDetailBean{" +
                "id=" + id +
                ", accountId=" + accountId +
                ", accountEmail='" + accountEmail + '\'' +
                ", accountName='" + accountName + '\'' +
                ", tenantId=" + tenantId +
                ", tenantName='" + tenantName + '\'' +
                ", appId=" + appId +
                ", appName='" + appName + '\'' +
                ", appCode='" + appCode + '\'' +
                ", identityName='" + identityName + '\'' +
                ", identityType='" + identityType + '\'' +
                ", identityTypeDesc='" + identityTypeDesc + '\'' +
                ", requiresAuthorization=" + requiresAuthorization +
                ", status='" + status + '\'' +
                ", statusDesc='" + statusDesc + '\'' +
                ", avatar='" + avatar + '\'' +
                ", jobNumber='" + jobNumber + '\'' +
                ", title='" + title + '\'' +
                ", createdTime='" + createdTime + '\'' +
                ", updatedTime='" + updatedTime + '\'' +
                '}';
    }
}
