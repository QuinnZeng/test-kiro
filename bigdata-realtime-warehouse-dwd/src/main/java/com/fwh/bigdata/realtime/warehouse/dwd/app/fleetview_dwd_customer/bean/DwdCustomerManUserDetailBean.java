package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层管理后台用户明细宽表 Bean
 * <p>
 * 表名: dwd_customer_man_user_detail_si
 * <p>
 * 数据来源:
 * <ul>
 *   <li>主表: ods_hes_rds_man_user_si (u) - 管理后台用户表</li>
 *   <li>维度表: ods_hes_rds_man_user_si (p) - 自关联获取父级账号</li>
 *   <li>维度表: ods_hes_rds_man_company_si (c) - 公司信息</li>
 *   <li>维度表: ods_hes_rds_man_user_role_si (ur) - 用户角色关系</li>
 *   <li>维度表: ods_hes_rds_man_role_si (r) - 角色信息</li>
 * </ul>
 * <p>
 * 特点: 4个 JOIN 操作，全部使用广播流（所有维度表 < 10K）
 */
public class DwdCustomerManUserDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 用户基础信息 ====================

    /** 用户ID (主键) */
    private Long id;

    /** 登录账号 */
    private String account;

    // ==================== 父级账号信息 ====================

    /** 父级账号ID */
    @JSONField(name = "parent_admin_id")
    private Long parentAdminId;

    /** 父级账号 */
    @JSONField(name = "parent_account")
    private String parentAccount;

    // ==================== 账号状态信息 ====================

    /** 账号状态码: 0-禁用, 1-启用 */
    private Integer status;

    /** 账号状态描述 */
    @JSONField(name = "status_desc")
    private String statusDesc;

    // ==================== 账号类型信息 ====================

    /** 账号类型码: 0-厂商, 1-分销商, 2-安装商, 3-维护商, 4-研发, 5-市场营销, 6-售后运维 */
    @JSONField(name = "account_type")
    private Integer accountType;

    /** 账号类型描述 */
    @JSONField(name = "account_type_desc")
    private String accountTypeDesc;

    // ==================== 账号级别信息 ====================

    /** 账号级别码: 0-超级管理员, 1-普通用户 */
    private Integer level;

    /** 账号级别描述 */
    @JSONField(name = "level_desc")
    private String levelDesc;

    // ==================== 公司信息 ====================

    /** 公司编码 */
    @JSONField(name = "company_id")
    private Long companyId;

    /** 公司名称 */
    @JSONField(name = "company_name")
    private String companyName;

    // ==================== 认证状态信息 ====================

    /** 认证状态码: 0-未认证, 1-已认证 */
    @JSONField(name = "installer_status")
    private Integer installerStatus;

    /** 认证状态描述 */
    @JSONField(name = "installer_status_desc")
    private String installerStatusDesc;

    // ==================== 角色信息 ====================

    /** 角色ID */
    @JSONField(name = "role_id")
    private Long roleId;

    /** 角色名称 */
    @JSONField(name = "role_name")
    private String roleName;

    /** 角色类型码: 0-超级管理员角色, 1-普通角色 */
    @JSONField(name = "role_level")
    private Integer roleLevel;

    /** 角色类型描述 */
    @JSONField(name = "role_level_desc")
    private String roleLevelDesc;

    /** 角色创建人ID */
    @JSONField(name = "role_admin_id")
    private Long roleAdminId;

    /** 角色备注 */
    @JSONField(name = "role_remark")
    private String roleRemark;

    /** 角色创建时间 */
    @JSONField(name = "role_creation_time")
    private String roleCreationTime;

    /** 角色更新时间 */
    @JSONField(name = "role_turnover_time")
    private String roleTurnoverTime;

    // ==================== 管理员标识 ====================

    /** 是否管理员: 0-否, 1-是 */
    @JSONField(name = "is_admin")
    private Integer isAdmin;

    /** 是否管理员描述 */
    @JSONField(name = "is_admin_desc")
    private String isAdminDesc;

    // ==================== 用户详细信息 ====================

    /** 用户昵称 */
    private String nickname;

    /** 联系人名称 */
    @JSONField(name = "linkman_name")
    private String linkmanName;

    /** 邮箱地址 */
    private String email;

    /** 联系方式 */
    @JSONField(name = "contact_way")
    private String contactWay;

    /** 地址 */
    private String address;

    /** 职位 */
    private String position;

    /** 备注 */
    private String remark;

    // ==================== 登录信息 ====================

    /** 登录次数 */
    @JSONField(name = "login_count")
    private Integer loginCount;

    /** 最后登录时间 */
    @JSONField(name = "login_finally_time")
    private String loginFinallyTime;

    // ==================== 时间信息 ====================

    /** 创建时间 */
    @JSONField(name = "creation_time")
    private String creationTime;

    /** 更新时间 */
    @JSONField(name = "turnover_time")
    private String turnoverTime;

    /** 注册日期 (派生字段) */
    @JSONField(name = "register_date")
    private String registerDate;

    // ==================== 构造方法 ====================

    public DwdCustomerManUserDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerManUserDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerManUserDetailBean.class);
    }

    public static DwdCustomerManUserDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerManUserDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算账号状态描述
     */
    public void computeStatusDesc() {
        if (this.status == null) {
            this.statusDesc = "未知";
            return;
        }
        switch (this.status) {
            case 0: this.statusDesc = "禁用"; break;
            case 1: this.statusDesc = "启用"; break;
            default: this.statusDesc = "状态" + this.status;
        }
    }

    /**
     * 计算账号类型描述
     * 账号类型码: 0-厂商, 1-分销商, 2-安装商, 3-维护商, 4-研发, 5-市场营销, 6-售后运维
     */
    public void computeAccountTypeDesc() {
        if (this.accountType == null) {
            this.accountTypeDesc = "未知";
            return;
        }
        switch (this.accountType) {
            case 0: this.accountTypeDesc = "厂商"; break;
            case 1: this.accountTypeDesc = "分销商"; break;
            case 2: this.accountTypeDesc = "安装商"; break;
            case 3: this.accountTypeDesc = "维护商"; break;
            case 4: this.accountTypeDesc = "研发"; break;
            case 5: this.accountTypeDesc = "市场营销"; break;
            case 6: this.accountTypeDesc = "售后运维"; break;
            default: this.accountTypeDesc = "类型" + this.accountType;
        }
    }

    /**
     * 计算账号级别描述
     */
    public void computeLevelDesc() {
        if (this.level == null) {
            this.levelDesc = "未知";
            return;
        }
        switch (this.level) {
            case 0: this.levelDesc = "超级管理员"; break;
            case 1: this.levelDesc = "普通用户"; break;
            default: this.levelDesc = "级别" + this.level;
        }
    }

    /**
     * 计算认证状态描述
     */
    public void computeInstallerStatusDesc() {
        if (this.installerStatus == null) {
            this.installerStatusDesc = "未知";
            return;
        }
        switch (this.installerStatus) {
            case 0: this.installerStatusDesc = "未认证"; break;
            case 1: this.installerStatusDesc = "已认证"; break;
            default: this.installerStatusDesc = "未知";
        }
    }

    /**
     * 计算是否管理员描述
     */
    public void computeIsAdminDesc() {
        if (this.isAdmin == null) {
            this.isAdminDesc = "未知";
            return;
        }
        switch (this.isAdmin) {
            case 0: this.isAdminDesc = "否"; break;
            case 1: this.isAdminDesc = "是"; break;
            default: this.isAdminDesc = "未知";
        }
    }

    /**
     * 计算角色类型描述
     */
    public void computeRoleLevelDesc() {
        if (this.roleLevel == null) {
            this.roleLevelDesc = "未知";
            return;
        }
        switch (this.roleLevel) {
            case 0: this.roleLevelDesc = "超级管理员角色"; break;
            case 1: this.roleLevelDesc = "普通角色"; break;
            default: this.roleLevelDesc = "类型" + this.roleLevel;
        }
    }

    /**
     * 计算注册日期
     */
    public void computeRegisterDate() {
        if (this.creationTime == null || this.creationTime.isEmpty()) {
            this.registerDate = null;
            return;
        }
        try {
            if (this.creationTime.length() >= 10) {
                this.registerDate = this.creationTime.substring(0, 10);
            } else {
                this.registerDate = this.creationTime;
            }
        } catch (Exception e) {
            this.registerDate = null;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeStatusDesc();
        computeAccountTypeDesc();
        computeLevelDesc();
        computeInstallerStatusDesc();
        computeIsAdminDesc();
        computeRoleLevelDesc();
        computeRegisterDate();
    }

    // ==================== Getter/Setter ====================

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public String getAccount() { return account; }
    public void setAccount(String account) { this.account = account; }

    public Long getParentAdminId() { return parentAdminId; }
    public void setParentAdminId(Long parentAdminId) { this.parentAdminId = parentAdminId; }

    public String getParentAccount() { return parentAccount; }
    public void setParentAccount(String parentAccount) { this.parentAccount = parentAccount; }

    public Integer getStatus() { return status; }
    public void setStatus(Integer status) { this.status = status; }

    public String getStatusDesc() { return statusDesc; }
    public void setStatusDesc(String statusDesc) { this.statusDesc = statusDesc; }

    public Integer getAccountType() { return accountType; }
    public void setAccountType(Integer accountType) { this.accountType = accountType; }

    public String getAccountTypeDesc() { return accountTypeDesc; }
    public void setAccountTypeDesc(String accountTypeDesc) { this.accountTypeDesc = accountTypeDesc; }

    public Integer getLevel() { return level; }
    public void setLevel(Integer level) { this.level = level; }

    public String getLevelDesc() { return levelDesc; }
    public void setLevelDesc(String levelDesc) { this.levelDesc = levelDesc; }

    public Long getCompanyId() { return companyId; }
    public void setCompanyId(Long companyId) { this.companyId = companyId; }

    public String getCompanyName() { return companyName; }
    public void setCompanyName(String companyName) { this.companyName = companyName; }

    public Integer getInstallerStatus() { return installerStatus; }
    public void setInstallerStatus(Integer installerStatus) { this.installerStatus = installerStatus; }

    public String getInstallerStatusDesc() { return installerStatusDesc; }
    public void setInstallerStatusDesc(String installerStatusDesc) { this.installerStatusDesc = installerStatusDesc; }

    public Long getRoleId() { return roleId; }
    public void setRoleId(Long roleId) { this.roleId = roleId; }

    public String getRoleName() { return roleName; }
    public void setRoleName(String roleName) { this.roleName = roleName; }

    public Integer getRoleLevel() { return roleLevel; }
    public void setRoleLevel(Integer roleLevel) { this.roleLevel = roleLevel; }

    public String getRoleLevelDesc() { return roleLevelDesc; }
    public void setRoleLevelDesc(String roleLevelDesc) { this.roleLevelDesc = roleLevelDesc; }

    public Long getRoleAdminId() { return roleAdminId; }
    public void setRoleAdminId(Long roleAdminId) { this.roleAdminId = roleAdminId; }

    public String getRoleRemark() { return roleRemark; }
    public void setRoleRemark(String roleRemark) { this.roleRemark = roleRemark; }

    public String getRoleCreationTime() { return roleCreationTime; }
    public void setRoleCreationTime(String roleCreationTime) { this.roleCreationTime = roleCreationTime; }

    public String getRoleTurnoverTime() { return roleTurnoverTime; }
    public void setRoleTurnoverTime(String roleTurnoverTime) { this.roleTurnoverTime = roleTurnoverTime; }

    public Integer getIsAdmin() { return isAdmin; }
    public void setIsAdmin(Integer isAdmin) { this.isAdmin = isAdmin; }

    public String getIsAdminDesc() { return isAdminDesc; }
    public void setIsAdminDesc(String isAdminDesc) { this.isAdminDesc = isAdminDesc; }

    public String getNickname() { return nickname; }
    public void setNickname(String nickname) { this.nickname = nickname; }

    public String getLinkmanName() { return linkmanName; }
    public void setLinkmanName(String linkmanName) { this.linkmanName = linkmanName; }

    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }

    public String getContactWay() { return contactWay; }
    public void setContactWay(String contactWay) { this.contactWay = contactWay; }

    public String getAddress() { return address; }
    public void setAddress(String address) { this.address = address; }

    public String getPosition() { return position; }
    public void setPosition(String position) { this.position = position; }

    public String getRemark() { return remark; }
    public void setRemark(String remark) { this.remark = remark; }

    public Integer getLoginCount() { return loginCount; }
    public void setLoginCount(Integer loginCount) { this.loginCount = loginCount; }

    public String getLoginFinallyTime() { return loginFinallyTime; }
    public void setLoginFinallyTime(String loginFinallyTime) { this.loginFinallyTime = loginFinallyTime; }

    public String getCreationTime() { return creationTime; }
    public void setCreationTime(String creationTime) { this.creationTime = creationTime; }

    public String getTurnoverTime() { return turnoverTime; }
    public void setTurnoverTime(String turnoverTime) { this.turnoverTime = turnoverTime; }

    public String getRegisterDate() { return registerDate; }
    public void setRegisterDate(String registerDate) { this.registerDate = registerDate; }

    @Override
    public String toString() {
        return "DwdCustomerManUserDetailBean{" +
                "id=" + id +
                ", account='" + account + '\'' +
                ", parentAdminId=" + parentAdminId +
                ", parentAccount='" + parentAccount + '\'' +
                ", status=" + status +
                ", statusDesc='" + statusDesc + '\'' +
                ", accountType=" + accountType +
                ", accountTypeDesc='" + accountTypeDesc + '\'' +
                ", level=" + level +
                ", levelDesc='" + levelDesc + '\'' +
                ", companyId=" + companyId +
                ", companyName='" + companyName + '\'' +
                ", installerStatus=" + installerStatus +
                ", installerStatusDesc='" + installerStatusDesc + '\'' +
                ", roleId=" + roleId +
                ", roleName='" + roleName + '\'' +
                ", roleLevel=" + roleLevel +
                ", roleLevelDesc='" + roleLevelDesc + '\'' +
                ", roleAdminId=" + roleAdminId +
                ", roleRemark='" + roleRemark + '\'' +
                ", roleCreationTime='" + roleCreationTime + '\'' +
                ", roleTurnoverTime='" + roleTurnoverTime + '\'' +
                ", isAdmin=" + isAdmin +
                ", isAdminDesc='" + isAdminDesc + '\'' +
                ", nickname='" + nickname + '\'' +
                ", linkmanName='" + linkmanName + '\'' +
                ", email='" + email + '\'' +
                ", contactWay='" + contactWay + '\'' +
                ", address='" + address + '\'' +
                ", position='" + position + '\'' +
                ", remark='" + remark + '\'' +
                ", loginCount=" + loginCount +
                ", loginFinallyTime='" + loginFinallyTime + '\'' +
                ", creationTime='" + creationTime + '\'' +
                ", turnoverTime='" + turnoverTime + '\'' +
                ", registerDate='" + registerDate + '\'' +
                '}';
    }
}
