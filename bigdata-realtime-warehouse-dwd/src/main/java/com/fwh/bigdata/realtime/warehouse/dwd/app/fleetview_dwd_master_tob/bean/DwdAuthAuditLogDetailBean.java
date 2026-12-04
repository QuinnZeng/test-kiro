package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层审计日志明细宽表 Bean
 * <p>
 * 表名: dwd_auth_audit_log_detail_si
 * <p>
 * 数据来源:
 * - 主表: authorization.audit_log (al) - 审计日志主表 (从 bigdata_ods_master 消费)
 * - 维度表: ods_auth_rds_tenant_si (t) - 租户表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_account_si (a) - 账号表 [< 10K, 本地缓存]
 * <p>
 * JOIN 策略:
 * - 所有维度表数据量 < 10K，使用本地缓存 + 广播流定时刷新
 */
public class DwdAuthAuditLogDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 (来自 al 表) ====================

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

    // ==================== 身份与分组字段 ====================

    /** 身份ID */
    @JSONField(name = "identity_id")
    private Long identityId;

    /** 分组ID */
    @JSONField(name = "group_id")
    private Long groupId;

    // ==================== 操作类型字段 ====================

    /** 操作类型: CREATE/UPDATE/DELETE/LOGIN/LOGOUT/GRANT_ROLE/REVOKE_ROLE/GRANT_PERMISSION/REVOKE_PERMISSION */
    @JSONField(name = "operation_type")
    private String operationType;

    /** 操作类型描述 (计算字段) */
    @JSONField(name = "operation_type_desc")
    private String operationTypeDesc;

    /** 操作描述 */
    @JSONField(name = "operation_desc")
    private String operationDesc;

    // ==================== 资源信息字段 ====================

    /** 资源类型 */
    @JSONField(name = "resource_type")
    private String resourceType;

    /** 资源ID */
    @JSONField(name = "resource_id")
    private String resourceId;

    // ==================== 请求信息字段 ====================

    /** IP地址 */
    @JSONField(name = "ip_address")
    private String ipAddress;

    /** 用户代理 */
    @JSONField(name = "user_agent")
    private String userAgent;

    // ==================== 状态字段 ====================

    /** 状态: SUCCESS/FAILED */
    @JSONField(name = "status")
    private String status;

    /** 状态描述 (计算字段) */
    @JSONField(name = "status_desc")
    private String statusDesc;

    /** 错误消息 */
    @JSONField(name = "error_message")
    private String errorMessage;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    // ==================== 构造方法 ====================

    public DwdAuthAuditLogDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthAuditLogDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthAuditLogDetailBean.class);
    }

    public static DwdAuthAuditLogDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthAuditLogDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算操作类型描述
     */
    public void computeOperationTypeDesc() {
        if (this.operationType == null) {
            this.operationTypeDesc = null;
            return;
        }
        switch (this.operationType) {
            case "CREATE": this.operationTypeDesc = "创建"; break;
            case "UPDATE": this.operationTypeDesc = "更新"; break;
            case "DELETE": this.operationTypeDesc = "删除"; break;
            case "LOGIN": this.operationTypeDesc = "登录"; break;
            case "LOGOUT": this.operationTypeDesc = "登出"; break;
            case "GRANT_ROLE": this.operationTypeDesc = "授予角色"; break;
            case "REVOKE_ROLE": this.operationTypeDesc = "撤销角色"; break;
            case "GRANT_PERMISSION": this.operationTypeDesc = "授予权限"; break;
            case "REVOKE_PERMISSION": this.operationTypeDesc = "撤销权限"; break;
            default: this.operationTypeDesc = this.operationType;
        }
    }

    /**
     * 计算状态描述
     */
    public void computeStatusDesc() {
        if (this.status == null) {
            this.statusDesc = null;
            return;
        }
        switch (this.status) {
            case "SUCCESS": this.statusDesc = "成功"; break;
            case "FAILED": this.statusDesc = "失败"; break;
            default: this.statusDesc = this.status;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeOperationTypeDesc();
        computeStatusDesc();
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

    public Long getGroupId() {
        return groupId;
    }

    public void setGroupId(Long groupId) {
        this.groupId = groupId;
    }

    public String getOperationType() {
        return operationType;
    }

    public void setOperationType(String operationType) {
        this.operationType = operationType;
    }

    public String getOperationTypeDesc() {
        return operationTypeDesc;
    }

    public void setOperationTypeDesc(String operationTypeDesc) {
        this.operationTypeDesc = operationTypeDesc;
    }

    public String getOperationDesc() {
        return operationDesc;
    }

    public void setOperationDesc(String operationDesc) {
        this.operationDesc = operationDesc;
    }

    public String getResourceType() {
        return resourceType;
    }

    public void setResourceType(String resourceType) {
        this.resourceType = resourceType;
    }

    public String getResourceId() {
        return resourceId;
    }

    public void setResourceId(String resourceId) {
        this.resourceId = resourceId;
    }

    public String getIpAddress() {
        return ipAddress;
    }

    public void setIpAddress(String ipAddress) {
        this.ipAddress = ipAddress;
    }

    public String getUserAgent() {
        return userAgent;
    }

    public void setUserAgent(String userAgent) {
        this.userAgent = userAgent;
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

    public String getErrorMessage() {
        return errorMessage;
    }

    public void setErrorMessage(String errorMessage) {
        this.errorMessage = errorMessage;
    }

    public String getCreatedTime() {
        return createdTime;
    }

    public void setCreatedTime(String createdTime) {
        this.createdTime = createdTime;
    }

    @Override
    public String toString() {
        return "DwdAuthAuditLogDetailBean{" +
                "id=" + id +
                ", tenantId=" + tenantId +
                ", tenantName='" + tenantName + '\'' +
                ", accountId=" + accountId +
                ", accountEmail='" + accountEmail + '\'' +
                ", accountName='" + accountName + '\'' +
                ", identityId=" + identityId +
                ", groupId=" + groupId +
                ", operationType='" + operationType + '\'' +
                ", operationTypeDesc='" + operationTypeDesc + '\'' +
                ", operationDesc='" + operationDesc + '\'' +
                ", resourceType='" + resourceType + '\'' +
                ", resourceId='" + resourceId + '\'' +
                ", ipAddress='" + ipAddress + '\'' +
                ", userAgent='" + userAgent + '\'' +
                ", status='" + status + '\'' +
                ", statusDesc='" + statusDesc + '\'' +
                ", errorMessage='" + errorMessage + '\'' +
                ", createdTime='" + createdTime + '\'' +
                '}';
    }
}
