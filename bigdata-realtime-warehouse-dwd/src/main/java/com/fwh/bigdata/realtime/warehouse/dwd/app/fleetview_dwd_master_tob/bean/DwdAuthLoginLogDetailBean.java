package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层登录日志明细宽表 Bean
 * <p>
 * 表名: dwd_auth_login_log_detail_si
 * <p>
 * 数据来源:
 * - 主表: authorization.login_log (l) - 登录日志主表 (从 bigdata_ods_master 消费)
 * - 维度表: ods_auth_rds_account_si (a) - 账号表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_tenant_si (t) - 租户表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_application_si (app) - 应用表 [< 10K, 本地缓存]
 * <p>
 * JOIN 策略:
 * - 所有维度表数据量 < 10K，使用本地缓存 + 广播流定时刷新
 */
public class DwdAuthLoginLogDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 (来自 l 表) ====================

    /** 主键ID */
    @JSONField(name = "id")
    private Long id;

    // ==================== 账号关联字段 (来自 a 表) ====================

    /** 账号ID */
    @JSONField(name = "account_id")
    private Long accountId;

    /** 账号邮箱 */
    @JSONField(name = "account_email")
    private String accountEmail;

    /** 账号名称 (CONCAT(first_name, ' ', last_name)) */
    @JSONField(name = "account_name")
    private String accountName;

    // ==================== 身份与租户关联字段 ====================

    /** 身份ID */
    @JSONField(name = "identity_id")
    private Long identityId;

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

    /** 应用编码 (来自主表) */
    @JSONField(name = "app_code")
    private String appCode;

    /** 应用名称 */
    @JSONField(name = "app_name")
    private String appName;

    // ==================== 登录类型字段 ====================

    /** 登录类型: PASSWORD/SMS/EMAIL/OAUTH_DINGTALK/OAUTH_TEAMS/OAUTH_GOOGLE/SSO */
    @JSONField(name = "login_type")
    private String loginType;

    /** 登录类型描述 (计算字段) */
    @JSONField(name = "login_type_desc")
    private String loginTypeDesc;

    // ==================== 登录信息字段 ====================

    /** 登录标识 */
    @JSONField(name = "login_identifier")
    private String loginIdentifier;

    /** 登录IP */
    @JSONField(name = "login_ip")
    private String loginIp;

    /** 设备信息 */
    @JSONField(name = "device_info")
    private String deviceInfo;

    // ==================== 时间戳字段 ====================

    /** 登录时间 */
    @JSONField(name = "login_time")
    private String loginTime;

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    // ==================== 构造方法 ====================

    public DwdAuthLoginLogDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthLoginLogDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthLoginLogDetailBean.class);
    }

    public static DwdAuthLoginLogDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthLoginLogDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算登录类型描述
     * CASE login_type
     *   WHEN 'PASSWORD' THEN '密码登录'
     *   WHEN 'SMS' THEN '短信验证码'
     *   WHEN 'EMAIL' THEN '邮箱验证码'
     *   WHEN 'OAUTH_DINGTALK' THEN '钉钉OAuth'
     *   WHEN 'OAUTH_TEAMS' THEN 'Teams OAuth'
     *   WHEN 'OAUTH_GOOGLE' THEN 'Google OAuth'
     *   WHEN 'SSO' THEN '单点登录'
     *   ELSE login_type
     * END
     */
    public void computeLoginTypeDesc() {
        if (this.loginType == null) {
            this.loginTypeDesc = null;
            return;
        }
        switch (this.loginType) {
            case "PASSWORD": this.loginTypeDesc = "密码登录"; break;
            case "SMS": this.loginTypeDesc = "短信验证码"; break;
            case "EMAIL": this.loginTypeDesc = "邮箱验证码"; break;
            case "OAUTH_DINGTALK": this.loginTypeDesc = "钉钉OAuth"; break;
            case "OAUTH_TEAMS": this.loginTypeDesc = "Teams OAuth"; break;
            case "OAUTH_GOOGLE": this.loginTypeDesc = "Google OAuth"; break;
            case "SSO": this.loginTypeDesc = "单点登录"; break;
            default: this.loginTypeDesc = this.loginType;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeLoginTypeDesc();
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

    public Long getIdentityId() {
        return identityId;
    }

    public void setIdentityId(Long identityId) {
        this.identityId = identityId;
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

    public String getAppCode() {
        return appCode;
    }

    public void setAppCode(String appCode) {
        this.appCode = appCode;
    }

    public String getAppName() {
        return appName;
    }

    public void setAppName(String appName) {
        this.appName = appName;
    }

    public String getLoginType() {
        return loginType;
    }

    public void setLoginType(String loginType) {
        this.loginType = loginType;
    }

    public String getLoginTypeDesc() {
        return loginTypeDesc;
    }

    public void setLoginTypeDesc(String loginTypeDesc) {
        this.loginTypeDesc = loginTypeDesc;
    }

    public String getLoginIdentifier() {
        return loginIdentifier;
    }

    public void setLoginIdentifier(String loginIdentifier) {
        this.loginIdentifier = loginIdentifier;
    }

    public String getLoginIp() {
        return loginIp;
    }

    public void setLoginIp(String loginIp) {
        this.loginIp = loginIp;
    }

    public String getDeviceInfo() {
        return deviceInfo;
    }

    public void setDeviceInfo(String deviceInfo) {
        this.deviceInfo = deviceInfo;
    }

    public String getLoginTime() {
        return loginTime;
    }

    public void setLoginTime(String loginTime) {
        this.loginTime = loginTime;
    }

    public String getCreatedTime() {
        return createdTime;
    }

    public void setCreatedTime(String createdTime) {
        this.createdTime = createdTime;
    }

    @Override
    public String toString() {
        return "DwdAuthLoginLogDetailBean{" +
                "id=" + id +
                ", accountId=" + accountId +
                ", accountEmail='" + accountEmail + '\'' +
                ", accountName='" + accountName + '\'' +
                ", identityId=" + identityId +
                ", tenantId=" + tenantId +
                ", tenantName='" + tenantName + '\'' +
                ", appId=" + appId +
                ", appCode='" + appCode + '\'' +
                ", appName='" + appName + '\'' +
                ", loginType='" + loginType + '\'' +
                ", loginTypeDesc='" + loginTypeDesc + '\'' +
                ", loginIdentifier='" + loginIdentifier + '\'' +
                ", loginIp='" + loginIp + '\'' +
                ", deviceInfo='" + deviceInfo + '\'' +
                ", loginTime='" + loginTime + '\'' +
                ", createdTime='" + createdTime + '\'' +
                '}';
    }
}
