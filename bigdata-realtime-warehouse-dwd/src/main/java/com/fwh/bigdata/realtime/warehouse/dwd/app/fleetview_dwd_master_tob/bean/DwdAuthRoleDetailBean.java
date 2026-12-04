package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层角色明细宽表 Bean
 * <p>
 * 表名: dwd_auth_role_detail_si
 * <p>
 * 数据来源:
 * - 主表: authorization.role (r) - 角色主表 (从 bigdata_ods_master 消费)
 * - 维度表: ods_auth_rds_tenant_si (t) - 租户表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_application_si (app) - 应用表 [< 10K, 本地缓存]
 * <p>
 * JOIN 策略:
 * - 所有维度表数据量 < 10K，使用本地缓存 + 广播流定时刷新
 */
public class DwdAuthRoleDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 (来自 r 表) ====================

    /** 主键ID */
    @JSONField(name = "id")
    private Long id;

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

    // ==================== 角色信息字段 (来自 r 表) ====================

    /** 分组ID */
    @JSONField(name = "group_id")
    private Long groupId;

    /** 角色名称 */
    @JSONField(name = "role_name")
    private String roleName;

    /** 角色编码 */
    @JSONField(name = "role_code")
    private String roleCode;

    /** 角色类型: SYSTEM/CUSTOM/TEMPLATE */
    @JSONField(name = "role_type")
    private String roleType;

    /** 角色类型描述 (计算字段) */
    @JSONField(name = "role_type_desc")
    private String roleTypeDesc;

    /** 角色描述 */
    @JSONField(name = "description")
    private String description;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    /** 更新时间 */
    @JSONField(name = "updated_time")
    private String updatedTime;

    // ==================== 构造方法 ====================

    public DwdAuthRoleDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthRoleDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthRoleDetailBean.class);
    }

    public static DwdAuthRoleDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthRoleDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算角色类型描述
     * CASE role_type
     *   WHEN 'SYSTEM' THEN '系统角色'
     *   WHEN 'CUSTOM' THEN '自定义角色'
     *   WHEN 'TEMPLATE' THEN '模板角色'
     *   ELSE role_type
     * END
     */
    public void computeRoleTypeDesc() {
        if (this.roleType == null) {
            this.roleTypeDesc = null;
            return;
        }
        switch (this.roleType) {
            case "SYSTEM": this.roleTypeDesc = "系统角色"; break;
            case "CUSTOM": this.roleTypeDesc = "自定义角色"; break;
            case "TEMPLATE": this.roleTypeDesc = "模板角色"; break;
            default: this.roleTypeDesc = this.roleType;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeRoleTypeDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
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

    public Long getGroupId() {
        return groupId;
    }

    public void setGroupId(Long groupId) {
        this.groupId = groupId;
    }

    public String getRoleName() {
        return roleName;
    }

    public void setRoleName(String roleName) {
        this.roleName = roleName;
    }

    public String getRoleCode() {
        return roleCode;
    }

    public void setRoleCode(String roleCode) {
        this.roleCode = roleCode;
    }

    public String getRoleType() {
        return roleType;
    }

    public void setRoleType(String roleType) {
        this.roleType = roleType;
    }

    public String getRoleTypeDesc() {
        return roleTypeDesc;
    }

    public void setRoleTypeDesc(String roleTypeDesc) {
        this.roleTypeDesc = roleTypeDesc;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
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
        return "DwdAuthRoleDetailBean{" +
                "id=" + id +
                ", tenantId=" + tenantId +
                ", tenantName='" + tenantName + '\'' +
                ", appId=" + appId +
                ", appName='" + appName + '\'' +
                ", appCode='" + appCode + '\'' +
                ", groupId=" + groupId +
                ", roleName='" + roleName + '\'' +
                ", roleCode='" + roleCode + '\'' +
                ", roleType='" + roleType + '\'' +
                ", roleTypeDesc='" + roleTypeDesc + '\'' +
                ", description='" + description + '\'' +
                ", createdTime='" + createdTime + '\'' +
                ", updatedTime='" + updatedTime + '\'' +
                '}';
    }
}
