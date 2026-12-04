package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层组织明细宽表 Bean
 * <p>
 * 表名: dwd_auth_group_detail_si
 * <p>
 * 数据来源:
 * - 主表: authorization.group (g) - 组织主表 (从 bigdata_ods_master 消费)
 * - 维度表: ods_auth_rds_tenant_si (t) - 租户表 [< 10K, 本地缓存]
 * - 维度表: ods_auth_rds_group_si (pg) - 父组织 [< 10K, 本地缓存，自关联]
 * <p>
 * JOIN 策略:
 * - 所有维度表数据量 < 10K，使用本地缓存 + 广播流定时刷新
 */
public class DwdAuthGroupDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 (来自 g 表) ====================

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

    // ==================== 父组织关联字段 (来自 pg 表) ====================

    /** 父组织ID */
    @JSONField(name = "parent_id")
    private Long parentId;

    /** 父组织名称 */
    @JSONField(name = "parent_name")
    private String parentName;

    // ==================== 组织基本信息 ====================

    /** 组织名称 */
    @JSONField(name = "group_name")
    private String groupName;

    /** 组织编码 */
    @JSONField(name = "group_code")
    private String groupCode;

    /** 组织类型: COMPANY/DEPARTMENT/TEAM */
    @JSONField(name = "group_type")
    private String groupType;

    /** 组织类型描述 (计算字段) */
    @JSONField(name = "group_type_desc")
    private String groupTypeDesc;

    /** 描述 */
    @JSONField(name = "description")
    private String description;

    // ==================== 层级关系字段 ====================

    /** 层级 */
    @JSONField(name = "level")
    private Integer level;

    /** 路径 */
    @JSONField(name = "path")
    private String path;

    /** 排序顺序 */
    @JSONField(name = "sort_order")
    private Integer sortOrder;

    // ==================== 来源平台字段 ====================

    /** 来源平台: dingtalk/teams/manual */
    @JSONField(name = "source_platform")
    private String sourcePlatform;

    /** 来源平台描述 (计算字段) */
    @JSONField(name = "source_platform_desc")
    private String sourcePlatformDesc;

    // ==================== 数据权限字段 ====================

    /** 节点数据范围: ALL/ORG_AND_BELOW/SELF */
    @JSONField(name = "node_data_scope")
    private String nodeDataScope;

    /** 节点数据范围描述 (计算字段) */
    @JSONField(name = "node_data_scope_desc")
    private String nodeDataScopeDesc;

    // ==================== 状态字段 ====================

    /** 是否删除: 0=未删除, 1=已删除 */
    @JSONField(name = "deleted")
    private Integer deleted;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    /** 更新时间 */
    @JSONField(name = "updated_time")
    private String updatedTime;

    // ==================== 构造方法 ====================

    public DwdAuthGroupDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthGroupDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthGroupDetailBean.class);
    }

    public static DwdAuthGroupDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthGroupDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算组织类型描述
     */
    public void computeGroupTypeDesc() {
        if (this.groupType == null) {
            this.groupTypeDesc = null;
            return;
        }
        switch (this.groupType) {
            case "COMPANY": this.groupTypeDesc = "公司"; break;
            case "DEPARTMENT": this.groupTypeDesc = "部门"; break;
            case "TEAM": this.groupTypeDesc = "团队"; break;
            default: this.groupTypeDesc = this.groupType;
        }
    }

    /**
     * 计算来源平台描述
     */
    public void computeSourcePlatformDesc() {
        if (this.sourcePlatform == null) {
            this.sourcePlatformDesc = null;
            return;
        }
        switch (this.sourcePlatform) {
            case "dingtalk": this.sourcePlatformDesc = "钉钉"; break;
            case "teams": this.sourcePlatformDesc = "Teams"; break;
            case "manual": this.sourcePlatformDesc = "手动创建"; break;
            default: this.sourcePlatformDesc = this.sourcePlatform;
        }
    }

    /**
     * 计算节点数据范围描述
     */
    public void computeNodeDataScopeDesc() {
        if (this.nodeDataScope == null) {
            this.nodeDataScopeDesc = null;
            return;
        }
        switch (this.nodeDataScope) {
            case "ALL": this.nodeDataScopeDesc = "全部数据"; break;
            case "ORG_AND_BELOW": this.nodeDataScopeDesc = "本组织及下级"; break;
            case "SELF": this.nodeDataScopeDesc = "仅本人"; break;
            default: this.nodeDataScopeDesc = this.nodeDataScope;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeGroupTypeDesc();
        computeSourcePlatformDesc();
        computeNodeDataScopeDesc();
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

    public Long getParentId() {
        return parentId;
    }

    public void setParentId(Long parentId) {
        this.parentId = parentId;
    }

    public String getParentName() {
        return parentName;
    }

    public void setParentName(String parentName) {
        this.parentName = parentName;
    }

    public String getGroupName() {
        return groupName;
    }

    public void setGroupName(String groupName) {
        this.groupName = groupName;
    }

    public String getGroupCode() {
        return groupCode;
    }

    public void setGroupCode(String groupCode) {
        this.groupCode = groupCode;
    }

    public String getGroupType() {
        return groupType;
    }

    public void setGroupType(String groupType) {
        this.groupType = groupType;
    }

    public String getGroupTypeDesc() {
        return groupTypeDesc;
    }

    public void setGroupTypeDesc(String groupTypeDesc) {
        this.groupTypeDesc = groupTypeDesc;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public Integer getLevel() {
        return level;
    }

    public void setLevel(Integer level) {
        this.level = level;
    }

    public String getPath() {
        return path;
    }

    public void setPath(String path) {
        this.path = path;
    }

    public Integer getSortOrder() {
        return sortOrder;
    }

    public void setSortOrder(Integer sortOrder) {
        this.sortOrder = sortOrder;
    }

    public String getSourcePlatform() {
        return sourcePlatform;
    }

    public void setSourcePlatform(String sourcePlatform) {
        this.sourcePlatform = sourcePlatform;
    }

    public String getSourcePlatformDesc() {
        return sourcePlatformDesc;
    }

    public void setSourcePlatformDesc(String sourcePlatformDesc) {
        this.sourcePlatformDesc = sourcePlatformDesc;
    }

    public String getNodeDataScope() {
        return nodeDataScope;
    }

    public void setNodeDataScope(String nodeDataScope) {
        this.nodeDataScope = nodeDataScope;
    }

    public String getNodeDataScopeDesc() {
        return nodeDataScopeDesc;
    }

    public void setNodeDataScopeDesc(String nodeDataScopeDesc) {
        this.nodeDataScopeDesc = nodeDataScopeDesc;
    }

    public Integer getDeleted() {
        return deleted;
    }

    public void setDeleted(Integer deleted) {
        this.deleted = deleted;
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
        return "DwdAuthGroupDetailBean{" +
                "id=" + id +
                ", tenantId=" + tenantId +
                ", tenantName='" + tenantName + '\'' +
                ", parentId=" + parentId +
                ", parentName='" + parentName + '\'' +
                ", groupName='" + groupName + '\'' +
                ", groupCode='" + groupCode + '\'' +
                ", groupType='" + groupType + '\'' +
                ", groupTypeDesc='" + groupTypeDesc + '\'' +
                ", description='" + description + '\'' +
                ", level=" + level +
                ", path='" + path + '\'' +
                ", sortOrder=" + sortOrder +
                ", sourcePlatform='" + sourcePlatform + '\'' +
                ", sourcePlatformDesc='" + sourcePlatformDesc + '\'' +
                ", nodeDataScope='" + nodeDataScope + '\'' +
                ", nodeDataScopeDesc='" + nodeDataScopeDesc + '\'' +
                ", deleted=" + deleted +
                ", createdTime='" + createdTime + '\'' +
                ", updatedTime='" + updatedTime + '\'' +
                '}';
    }
}
