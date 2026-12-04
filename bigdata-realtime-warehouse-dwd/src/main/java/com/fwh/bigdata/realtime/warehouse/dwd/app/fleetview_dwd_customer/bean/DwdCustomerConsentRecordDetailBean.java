package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层隐私政策同意记录明细表 Bean
 * <p>
 * 表名: dwd_customer_consent_record_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_consent_record_si (c) - 隐私政策同意记录表
 * - 维度表: ods_hes_rds_ter_user_si (u) - 终端用户表 [维表查询]
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_ter_user_si (> 100K): 维表查询 + LRU缓存（按account查询user_id）
 */
public class DwdCustomerConsentRecordDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与关联字段 ====================

    /** 主键ID (来自 consent_record) */
    @JSONField(name = "id")
    private Long id;

    /** 用户ID (来自 ter_user 维表) */
    @JSONField(name = "user_id")
    private Long userId;

    /** 账号 */
    @JSONField(name = "account")
    private String account;

    /** 邮箱 */
    @JSONField(name = "email")
    private String email;

    // ==================== 用户类型字段 ====================

    /** 用户类型: 1-终端用户, 2-安装商, 3-管理员 */
    @JSONField(name = "user_type")
    private Integer userType;

    /** 用户类型描述（计算字段） */
    @JSONField(name = "user_type_desc")
    private String userTypeDesc;

    /** 公司 */
    @JSONField(name = "company")
    private String company;

    // ==================== 政策信息字段 ====================

    /** 政策版本 */
    @JSONField(name = "policy_version")
    private String policyVersion;

    /** 政策国家 */
    @JSONField(name = "policy_country")
    private String policyCountry;

    /** 政策语言 */
    @JSONField(name = "policy_language")
    private String policyLanguage;

    // ==================== 同意状态字段 ====================

    /** 同意状态: Agree-同意, Reject-拒绝 */
    @JSONField(name = "consent_status")
    private String consentStatus;

    /** 同意状态描述（计算字段） */
    @JSONField(name = "consent_status_desc")
    private String consentStatusDesc;

    /** 同意时间 */
    @JSONField(name = "consent_time")
    private String consentTime;

    // ==================== 其他信息字段 ====================

    /** IP地址 */
    @JSONField(name = "ip_address")
    private String ipAddress;

    /** 国家 */
    @JSONField(name = "country")
    private String country;

    /** 语言 */
    @JSONField(name = "language")
    private String language;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    /** 同意日期（计算字段） */
    @JSONField(name = "consent_date")
    private String consentDate;

    // ==================== 构造方法 ====================

    public DwdCustomerConsentRecordDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerConsentRecordDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerConsentRecordDetailBean.class);
    }

    public static DwdCustomerConsentRecordDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerConsentRecordDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算用户类型描述
     * CASE user_type WHEN 1 THEN '终端用户' WHEN 2 THEN '安装商' WHEN 3 THEN '管理员' 
     *                ELSE CONCAT('类型', user_type) END
     */
    public void computeUserTypeDesc() {
        if (this.userType == null) {
            this.userTypeDesc = "类型" + this.userType;
            return;
        }
        switch (this.userType) {
            case 1: this.userTypeDesc = "终端用户"; break;
            case 2: this.userTypeDesc = "安装商"; break;
            case 3: this.userTypeDesc = "管理员"; break;
            default: this.userTypeDesc = "类型" + this.userType;
        }
    }

    /**
     * 计算同意状态描述
     * CASE consent_status WHEN 'Agree' THEN '同意' WHEN 'Reject' THEN '拒绝' 
     *                     ELSE consent_status END
     */
    public void computeConsentStatusDesc() {
        if (this.consentStatus == null) {
            this.consentStatusDesc = null;
            return;
        }
        switch (this.consentStatus) {
            case "Agree": this.consentStatusDesc = "同意"; break;
            case "Reject": this.consentStatusDesc = "拒绝"; break;
            default: this.consentStatusDesc = this.consentStatus;
        }
    }

    /**
     * 计算同意日期
     * DATE(consent_time)
     */
    public void computeConsentDate() {
        if (this.consentTime == null || this.consentTime.isEmpty()) {
            this.consentDate = null;
            return;
        }
        // 取前10个字符作为日期 (yyyy-MM-dd)
        if (this.consentTime.length() >= 10) {
            this.consentDate = this.consentTime.substring(0, 10);
        } else {
            this.consentDate = this.consentTime;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeUserTypeDesc();
        computeConsentStatusDesc();
        computeConsentDate();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Long getUserId() {
        return userId;
    }

    public void setUserId(Long userId) {
        this.userId = userId;
    }

    public String getAccount() {
        return account;
    }

    public void setAccount(String account) {
        this.account = account;
    }

    public String getEmail() {
        return email;
    }

    public void setEmail(String email) {
        this.email = email;
    }

    public Integer getUserType() {
        return userType;
    }

    public void setUserType(Integer userType) {
        this.userType = userType;
    }

    public String getUserTypeDesc() {
        return userTypeDesc;
    }

    public void setUserTypeDesc(String userTypeDesc) {
        this.userTypeDesc = userTypeDesc;
    }

    public String getCompany() {
        return company;
    }

    public void setCompany(String company) {
        this.company = company;
    }

    public String getPolicyVersion() {
        return policyVersion;
    }

    public void setPolicyVersion(String policyVersion) {
        this.policyVersion = policyVersion;
    }

    public String getPolicyCountry() {
        return policyCountry;
    }

    public void setPolicyCountry(String policyCountry) {
        this.policyCountry = policyCountry;
    }

    public String getPolicyLanguage() {
        return policyLanguage;
    }

    public void setPolicyLanguage(String policyLanguage) {
        this.policyLanguage = policyLanguage;
    }

    public String getConsentStatus() {
        return consentStatus;
    }

    public void setConsentStatus(String consentStatus) {
        this.consentStatus = consentStatus;
    }

    public String getConsentStatusDesc() {
        return consentStatusDesc;
    }

    public void setConsentStatusDesc(String consentStatusDesc) {
        this.consentStatusDesc = consentStatusDesc;
    }

    public String getConsentTime() {
        return consentTime;
    }

    public void setConsentTime(String consentTime) {
        this.consentTime = consentTime;
    }

    public String getIpAddress() {
        return ipAddress;
    }

    public void setIpAddress(String ipAddress) {
        this.ipAddress = ipAddress;
    }

    public String getCountry() {
        return country;
    }

    public void setCountry(String country) {
        this.country = country;
    }

    public String getLanguage() {
        return language;
    }

    public void setLanguage(String language) {
        this.language = language;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    public String getConsentDate() {
        return consentDate;
    }

    public void setConsentDate(String consentDate) {
        this.consentDate = consentDate;
    }

    @Override
    public String toString() {
        return "DwdCustomerConsentRecordDetailBean{" +
                "id=" + id +
                ", userId=" + userId +
                ", account='" + account + '\'' +
                ", email='" + email + '\'' +
                ", userType=" + userType +
                ", userTypeDesc='" + userTypeDesc + '\'' +
                ", company='" + company + '\'' +
                ", policyVersion='" + policyVersion + '\'' +
                ", policyCountry='" + policyCountry + '\'' +
                ", policyLanguage='" + policyLanguage + '\'' +
                ", consentStatus='" + consentStatus + '\'' +
                ", consentStatusDesc='" + consentStatusDesc + '\'' +
                ", consentTime='" + consentTime + '\'' +
                ", ipAddress='" + ipAddress + '\'' +
                ", country='" + country + '\'' +
                ", language='" + language + '\'' +
                ", createTime='" + createTime + '\'' +
                ", consentDate='" + consentDate + '\'' +
                '}';
    }
}
