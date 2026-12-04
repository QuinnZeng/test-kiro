package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层资源明细宽表 Bean
 * <p>
 * 表名: dwd_auth_resource_detail_si
 * <p>
 * 数据来源:
 * - 主表: authorization.resource (r) - 资源主表 (从 bigdata_ods_master 消费)
 * - 维度表: ods_auth_rds_application_si (app) - 应用表 [< 10K, 本地缓存]
 * <p>
 * JOIN 策略:
 * - 维度表数据量 < 10K，使用本地缓存 + 广播流定时刷新
 */
public class DwdAuthResourceDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 (来自 r 表) ====================

    /** 主键ID */
    @JSONField(name = "id")
    private Long id;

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

    // ==================== 资源基础信息字段 (来自 r 表) ====================

    /** 父资源ID */
    @JSONField(name = "parent_id")
    private Long parentId;

    /** 资源名称 */
    @JSONField(name = "resource_name")
    private String resourceName;

    /** 资源编码 */
    @JSONField(name = "resource_code")
    private String resourceCode;

    /** 资源描述 */
    @JSONField(name = "description")
    private String description;

    /** 图标 */
    @JSONField(name = "icon")
    private String icon;

    /** 组件路径 */
    @JSONField(name = "component_path")
    private String componentPath;

    // ==================== 资源类型字段 ====================

    /** 资源类型: MENU/BUTTON/API */
    @JSONField(name = "resource_type")
    private String resourceType;

    /** 资源类型描述 (计算字段) */
    @JSONField(name = "resource_type_desc")
    private String resourceTypeDesc;

    // ==================== URL与HTTP配置字段 ====================

    /** 资源URL */
    @JSONField(name = "resource_url")
    private String resourceUrl;

    /** HTTP方法 */
    @JSONField(name = "http_method")
    private String httpMethod;

    // ==================== 平台类型字段 ====================

    /** 平台类型: WEB/APP */
    @JSONField(name = "platform_type")
    private String platformType;

    /** 平台类型描述 (计算字段) */
    @JSONField(name = "platform_type_desc")
    private String platformTypeDesc;

    // ==================== 可见性与状态字段 ====================

    /** 是否公开 */
    @JSONField(name = "is_public")
    private Integer isPublic;

    /** 是否可见 */
    @JSONField(name = "visible")
    private Integer visible;

    /** 状态: ACTIVE/DISABLED */
    @JSONField(name = "status")
    private String status;

    /** 状态描述 (计算字段) */
    @JSONField(name = "status_desc")
    private String statusDesc;

    // ==================== 服务与来源字段 ====================

    /** 服务名称 */
    @JSONField(name = "service_name")
    private String serviceName;

    /** 来源: MANUAL/AUTO */
    @JSONField(name = "source")
    private String source;

    /** 来源描述 (计算字段) */
    @JSONField(name = "source_desc")
    private String sourceDesc;

    // ==================== 排序字段 ====================

    /** 排序顺序 */
    @JSONField(name = "sort_order")
    private Integer sortOrder;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    /** 更新时间 */
    @JSONField(name = "updated_time")
    private String updatedTime;

    // ==================== 构造方法 ====================

    public DwdAuthResourceDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthResourceDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthResourceDetailBean.class);
    }

    public static DwdAuthResourceDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthResourceDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算资源类型描述
     * CASE resource_type
     *   WHEN 'MENU' THEN '菜单'
     *   WHEN 'BUTTON' THEN '按钮'
     *   WHEN 'API' THEN '接口'
     *   ELSE resource_type
     * END
     */
    public void computeResourceTypeDesc() {
        if (this.resourceType == null) {
            this.resourceTypeDesc = null;
            return;
        }
        switch (this.resourceType) {
            case "MENU": this.resourceTypeDesc = "菜单"; break;
            case "BUTTON": this.resourceTypeDesc = "按钮"; break;
            case "API": this.resourceTypeDesc = "接口"; break;
            default: this.resourceTypeDesc = this.resourceType;
        }
    }

    /**
     * 计算平台类型描述
     * CASE platform_type
     *   WHEN 'WEB' THEN '网页端'
     *   WHEN 'APP' THEN '移动端'
     *   ELSE platform_type
     * END
     */
    public void computePlatformTypeDesc() {
        if (this.platformType == null) {
            this.platformTypeDesc = null;
            return;
        }
        switch (this.platformType) {
            case "WEB": this.platformTypeDesc = "网页端"; break;
            case "APP": this.platformTypeDesc = "移动端"; break;
            default: this.platformTypeDesc = this.platformType;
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
     * 计算来源描述
     * CASE source
     *   WHEN 'MANUAL' THEN '手动注册'
     *   WHEN 'AUTO' THEN '自动注册'
     *   ELSE source
     * END
     */
    public void computeSourceDesc() {
        if (this.source == null) {
            this.sourceDesc = null;
            return;
        }
        switch (this.source) {
            case "MANUAL": this.sourceDesc = "手动注册"; break;
            case "AUTO": this.sourceDesc = "自动注册"; break;
            default: this.sourceDesc = this.source;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeResourceTypeDesc();
        computePlatformTypeDesc();
        computeStatusDesc();
        computeSourceDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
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

    public Long getParentId() {
        return parentId;
    }

    public void setParentId(Long parentId) {
        this.parentId = parentId;
    }

    public String getResourceName() {
        return resourceName;
    }

    public void setResourceName(String resourceName) {
        this.resourceName = resourceName;
    }

    public String getResourceCode() {
        return resourceCode;
    }

    public void setResourceCode(String resourceCode) {
        this.resourceCode = resourceCode;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public String getIcon() {
        return icon;
    }

    public void setIcon(String icon) {
        this.icon = icon;
    }

    public String getComponentPath() {
        return componentPath;
    }

    public void setComponentPath(String componentPath) {
        this.componentPath = componentPath;
    }

    public String getResourceType() {
        return resourceType;
    }

    public void setResourceType(String resourceType) {
        this.resourceType = resourceType;
    }

    public String getResourceTypeDesc() {
        return resourceTypeDesc;
    }

    public void setResourceTypeDesc(String resourceTypeDesc) {
        this.resourceTypeDesc = resourceTypeDesc;
    }

    public String getResourceUrl() {
        return resourceUrl;
    }

    public void setResourceUrl(String resourceUrl) {
        this.resourceUrl = resourceUrl;
    }

    public String getHttpMethod() {
        return httpMethod;
    }

    public void setHttpMethod(String httpMethod) {
        this.httpMethod = httpMethod;
    }

    public String getPlatformType() {
        return platformType;
    }

    public void setPlatformType(String platformType) {
        this.platformType = platformType;
    }

    public String getPlatformTypeDesc() {
        return platformTypeDesc;
    }

    public void setPlatformTypeDesc(String platformTypeDesc) {
        this.platformTypeDesc = platformTypeDesc;
    }

    public Integer getIsPublic() {
        return isPublic;
    }

    public void setIsPublic(Integer isPublic) {
        this.isPublic = isPublic;
    }

    public Integer getVisible() {
        return visible;
    }

    public void setVisible(Integer visible) {
        this.visible = visible;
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

    public String getServiceName() {
        return serviceName;
    }

    public void setServiceName(String serviceName) {
        this.serviceName = serviceName;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public String getSourceDesc() {
        return sourceDesc;
    }

    public void setSourceDesc(String sourceDesc) {
        this.sourceDesc = sourceDesc;
    }

    public Integer getSortOrder() {
        return sortOrder;
    }

    public void setSortOrder(Integer sortOrder) {
        this.sortOrder = sortOrder;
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
        return "DwdAuthResourceDetailBean{" +
                "id=" + id +
                ", appId=" + appId +
                ", appName='" + appName + '\'' +
                ", appCode='" + appCode + '\'' +
                ", parentId=" + parentId +
                ", resourceName='" + resourceName + '\'' +
                ", resourceCode='" + resourceCode + '\'' +
                ", description='" + description + '\'' +
                ", icon='" + icon + '\'' +
                ", componentPath='" + componentPath + '\'' +
                ", resourceType='" + resourceType + '\'' +
                ", resourceTypeDesc='" + resourceTypeDesc + '\'' +
                ", resourceUrl='" + resourceUrl + '\'' +
                ", httpMethod='" + httpMethod + '\'' +
                ", platformType='" + platformType + '\'' +
                ", platformTypeDesc='" + platformTypeDesc + '\'' +
                ", isPublic=" + isPublic +
                ", visible=" + visible +
                ", status='" + status + '\'' +
                ", statusDesc='" + statusDesc + '\'' +
                ", serviceName='" + serviceName + '\'' +
                ", source='" + source + '\'' +
                ", sourceDesc='" + sourceDesc + '\'' +
                ", sortOrder=" + sortOrder +
                ", createdTime='" + createdTime + '\'' +
                ", updatedTime='" + updatedTime + '\'' +
                '}';
    }
}
