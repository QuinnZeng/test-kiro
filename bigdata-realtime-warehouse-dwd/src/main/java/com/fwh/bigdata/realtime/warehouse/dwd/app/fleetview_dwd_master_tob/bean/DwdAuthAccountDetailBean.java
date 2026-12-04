package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层账号明细宽表 Bean
 * <p>
 * 表名: dwd_auth_account_detail_si
 * <p>
 * 数据来源:
 * - 主表: authentication.account (a) - 账号主表 (从 bigdata_ods_master 消费)
 * - 维度表: ods_auth_rds_tenant_si (t) - 租户表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_account_extension_si (ae) - 账号扩展表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_account_security_si (asec) - 账号安全表 [< 10K, 本地缓存]
 * <p>
 * JOIN 策略:
 * - 所有维度表数据量 < 10K，使用本地缓存 + 广播流定时刷新
 */
public class DwdAuthAccountDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 (来自 a 表) ====================

    /** 主键ID */
    @JSONField(name = "id")
    private Long id;

    /** 名 */
    @JSONField(name = "first_name")
    private String firstName;

    /** 姓 */
    @JSONField(name = "last_name")
    private String lastName;

    /** 全名 (计算字段: CONCAT(first_name, ' ', last_name)) */
    @JSONField(name = "full_name")
    private String fullName;

    /** 邮箱 */
    @JSONField(name = "email")
    private String email;

    /** 电话 */
    @JSONField(name = "phone")
    private String phone;

    // ==================== 账号类型字段 ====================

    /** 账号类型: USER/ADMIN/DEVICE/SERVICE */
    @JSONField(name = "account_type")
    private String accountType;

    /** 账号类型描述 (计算字段) */
    @JSONField(name = "account_type_desc")
    private String accountTypeDesc;

    // ==================== 状态字段 ====================

    /** 账号状态: ACTIVE/DISABLED */
    @JSONField(name = "status")
    private String status;

    /** 状态描述 (计算字段) */
    @JSONField(name = "status_desc")
    private String statusDesc;

    // ==================== 注册来源字段 ====================

    /** 注册来源: WEB/APP/IMPORT/THIRD_PARTY */
    @JSONField(name = "register_source")
    private String registerSource;

    /** 注册来源描述 (计算字段) */
    @JSONField(name = "register_source_desc")
    private String registerSourceDesc;

    // ==================== 租户关联字段 (来自 t 表) ====================

    /** 租户ID */
    @JSONField(name = "tenant_id")
    private Long tenantId;

    /** 租户名称 (来自 tenant 维表) */
    @JSONField(name = "tenant_name")
    private String tenantName;

    // ==================== 分组字段 ====================

    /** 分组ID */
    @JSONField(name = "group_id")
    private Long groupId;

    // ==================== 扩展信息字段 (来自 ae 表) ====================

    /** 显示名称 */
    @JSONField(name = "display_name")
    private String displayName;

    /** 职位 */
    @JSONField(name = "title")
    private String title;

    /** 地址 */
    @JSONField(name = "address")
    private String address;

    // ==================== 安全信息字段 (来自 asec 表) ====================

    /** MFA是否启用 */
    @JSONField(name = "mfa_enabled")
    private Integer mfaEnabled;

    /** 密码错误次数 */
    @JSONField(name = "password_error_cnt")
    private Integer passwordErrorCnt;

    /** 锁定截止时间 */
    @JSONField(name = "locked_until")
    private String lockedUntil;

    /** 密码过期时间 */
    @JSONField(name = "password_expires_at")
    private String passwordExpiresAt;

    /** 激活时间 */
    @JSONField(name = "activated_at")
    private String activatedAt;

    // ==================== 时间戳字段 ====================

    /** 最后登录时间 */
    @JSONField(name = "last_login_time")
    private String lastLoginTime;

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    /** 更新时间 */
    @JSONField(name = "updated_time")
    private String updatedTime;

    // ==================== 构造方法 ====================

    public DwdAuthAccountDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthAccountDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthAccountDetailBean.class);
    }

    public static DwdAuthAccountDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthAccountDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算全名: CONCAT(first_name, ' ', last_name)
     */
    public void computeFullName() {
        StringBuilder sb = new StringBuilder();
        if (this.firstName != null && !this.firstName.isEmpty()) {
            sb.append(this.firstName);
        }
        if (this.lastName != null && !this.lastName.isEmpty()) {
            if (sb.length() > 0) {
                sb.append(" ");
            }
            sb.append(this.lastName);
        }
        this.fullName = sb.length() > 0 ? sb.toString() : null;
    }

    /**
     * 计算账号类型描述
     * CASE account_type
     *   WHEN 'USER' THEN '普通用户'
     *   WHEN 'ADMIN' THEN '管理员'
     *   WHEN 'DEVICE' THEN '设备账号'
     *   WHEN 'SERVICE' THEN '服务账号'
     *   ELSE account_type
     * END
     */
    public void computeAccountTypeDesc() {
        if (this.accountType == null) {
            this.accountTypeDesc = null;
            return;
        }
        switch (this.accountType) {
            case "USER": this.accountTypeDesc = "普通用户"; break;
            case "ADMIN": this.accountTypeDesc = "管理员"; break;
            case "DEVICE": this.accountTypeDesc = "设备账号"; break;
            case "SERVICE": this.accountTypeDesc = "服务账号"; break;
            default: this.accountTypeDesc = this.accountType;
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
     * 计算注册来源描述
     * CASE register_source
     *   WHEN 'WEB' THEN '网页注册'
     *   WHEN 'APP' THEN 'APP注册'
     *   WHEN 'IMPORT' THEN '导入'
     *   WHEN 'THIRD_PARTY' THEN '第三方'
     *   ELSE register_source
     * END
     */
    public void computeRegisterSourceDesc() {
        if (this.registerSource == null) {
            this.registerSourceDesc = null;
            return;
        }
        switch (this.registerSource) {
            case "WEB": this.registerSourceDesc = "网页注册"; break;
            case "APP": this.registerSourceDesc = "APP注册"; break;
            case "IMPORT": this.registerSourceDesc = "导入"; break;
            case "THIRD_PARTY": this.registerSourceDesc = "第三方"; break;
            default: this.registerSourceDesc = this.registerSource;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeFullName();
        computeAccountTypeDesc();
        computeStatusDesc();
        computeRegisterSourceDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getFirstName() {
        return firstName;
    }

    public void setFirstName(String firstName) {
        this.firstName = firstName;
    }

    public String getLastName() {
        return lastName;
    }

    public void setLastName(String lastName) {
        this.lastName = lastName;
    }

    public String getFullName() {
        return fullName;
    }

    public void setFullName(String fullName) {
        this.fullName = fullName;
    }

    public String getEmail() {
        return email;
    }

    public void setEmail(String email) {
        this.email = email;
    }

    public String getPhone() {
        return phone;
    }

    public void setPhone(String phone) {
        this.phone = phone;
    }

    public String getAccountType() {
        return accountType;
    }

    public void setAccountType(String accountType) {
        this.accountType = accountType;
    }

    public String getAccountTypeDesc() {
        return accountTypeDesc;
    }

    public void setAccountTypeDesc(String accountTypeDesc) {
        this.accountTypeDesc = accountTypeDesc;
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

    public String getRegisterSource() {
        return registerSource;
    }

    public void setRegisterSource(String registerSource) {
        this.registerSource = registerSource;
    }

    public String getRegisterSourceDesc() {
        return registerSourceDesc;
    }

    public void setRegisterSourceDesc(String registerSourceDesc) {
        this.registerSourceDesc = registerSourceDesc;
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

    public Long getGroupId() {
        return groupId;
    }

    public void setGroupId(Long groupId) {
        this.groupId = groupId;
    }

    public String getDisplayName() {
        return displayName;
    }

    public void setDisplayName(String displayName) {
        this.displayName = displayName;
    }

    public String getTitle() {
        return title;
    }

    public void setTitle(String title) {
        this.title = title;
    }

    public String getAddress() {
        return address;
    }

    public void setAddress(String address) {
        this.address = address;
    }

    public Integer getMfaEnabled() {
        return mfaEnabled;
    }

    public void setMfaEnabled(Integer mfaEnabled) {
        this.mfaEnabled = mfaEnabled;
    }

    public Integer getPasswordErrorCnt() {
        return passwordErrorCnt;
    }

    public void setPasswordErrorCnt(Integer passwordErrorCnt) {
        this.passwordErrorCnt = passwordErrorCnt;
    }

    public String getLockedUntil() {
        return lockedUntil;
    }

    public void setLockedUntil(String lockedUntil) {
        this.lockedUntil = lockedUntil;
    }

    public String getPasswordExpiresAt() {
        return passwordExpiresAt;
    }

    public void setPasswordExpiresAt(String passwordExpiresAt) {
        this.passwordExpiresAt = passwordExpiresAt;
    }

    public String getActivatedAt() {
        return activatedAt;
    }

    public void setActivatedAt(String activatedAt) {
        this.activatedAt = activatedAt;
    }

    public String getLastLoginTime() {
        return lastLoginTime;
    }

    public void setLastLoginTime(String lastLoginTime) {
        this.lastLoginTime = lastLoginTime;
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
        return "DwdAuthAccountDetailBean{" +
                "id=" + id +
                ", firstName='" + firstName + '\'' +
                ", lastName='" + lastName + '\'' +
                ", fullName='" + fullName + '\'' +
                ", email='" + email + '\'' +
                ", phone='" + phone + '\'' +
                ", accountType='" + accountType + '\'' +
                ", accountTypeDesc='" + accountTypeDesc + '\'' +
                ", status='" + status + '\'' +
                ", statusDesc='" + statusDesc + '\'' +
                ", registerSource='" + registerSource + '\'' +
                ", registerSourceDesc='" + registerSourceDesc + '\'' +
                ", tenantId=" + tenantId +
                ", tenantName='" + tenantName + '\'' +
                ", groupId=" + groupId +
                ", displayName='" + displayName + '\'' +
                ", title='" + title + '\'' +
                ", address='" + address + '\'' +
                ", mfaEnabled=" + mfaEnabled +
                ", passwordErrorCnt=" + passwordErrorCnt +
                ", lockedUntil='" + lockedUntil + '\'' +
                ", passwordExpiresAt='" + passwordExpiresAt + '\'' +
                ", activatedAt='" + activatedAt + '\'' +
                ", lastLoginTime='" + lastLoginTime + '\'' +
                ", createdTime='" + createdTime + '\'' +
                ", updatedTime='" + updatedTime + '\'' +
                '}';
    }
}
