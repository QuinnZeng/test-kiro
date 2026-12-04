package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层租户明细宽表 Bean
 * <p>
 * 表名: dwd_auth_tenant_detail_si
 * <p>
 * 数据来源:
 * - 主表: authorization.tenant (t) - 租户主表 (从 bigdata_ods_master 消费)
 * <p>
 * 特点:
 * - 无 JOIN 操作，纯 ETL 转换
 * - 计算多个派生字段
 */
public class DwdAuthTenantDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础字段 ====================

    /** 主键ID */
    @JSONField(name = "id")
    private Long id;

    /** 租户名称 */
    @JSONField(name = "tenant_name")
    private String tenantName;

    /** 租户编码 */
    @JSONField(name = "tenant_code")
    private String tenantCode;

    // ==================== 租户类型字段 ====================

    /** 租户类型: DISTRIBUTOR/INSTALLER/INTERNAL */
    @JSONField(name = "tenant_type")
    private String tenantType;

    /** 租户类型描述 (计算字段) */
    @JSONField(name = "tenant_type_desc")
    private String tenantTypeDesc;

    // ==================== 市场与描述字段 ====================

    /** 市场 */
    @JSONField(name = "market")
    private String market;

    /** 描述 */
    @JSONField(name = "description")
    private String description;

    // ==================== 公司联系信息字段 ====================

    /** 公司邮箱 */
    @JSONField(name = "company_email")
    private String companyEmail;

    /** 公司电话 */
    @JSONField(name = "company_phone")
    private String companyPhone;

    /** 网站 */
    @JSONField(name = "website")
    private String website;

    // ==================== 地址字段 ====================

    /** 国家 */
    @JSONField(name = "country")
    private String country;

    /** 州/省 */
    @JSONField(name = "state")
    private String state;

    /** 城市 */
    @JSONField(name = "city")
    private String city;

    /** 邮编 */
    @JSONField(name = "zip_code")
    private String zipCode;

    /** 街道地址 */
    @JSONField(name = "street_address")
    private String streetAddress;

    /** 完整地址 (计算字段) */
    @JSONField(name = "full_address")
    private String fullAddress;

    // ==================== 代理人信息字段 ====================

    /** 代理人姓名 */
    @JSONField(name = "agent_name")
    private String agentName;

    /** 代理人邮箱 */
    @JSONField(name = "agent_email")
    private String agentEmail;

    /** 代理人电话 */
    @JSONField(name = "agent_phone")
    private String agentPhone;

    /** 代理人职位 */
    @JSONField(name = "agent_title")
    private String agentTitle;

    // ==================== 业务信息字段 ====================

    /** 营业年限 */
    @JSONField(name = "business_years")
    private Integer businessYears;

    /** 员工数量 */
    @JSONField(name = "employee_count")
    private Integer employeeCount;

    // ==================== 认证状态字段 ====================

    /** 认证状态: PENDING/APPROVED/REJECTED */
    @JSONField(name = "certification_status")
    private String certificationStatus;

    /** 认证状态描述 (计算字段) */
    @JSONField(name = "certification_status_desc")
    private String certificationStatusDesc;

    // ==================== 状态字段 ====================

    /** 状态: ACTIVE/DISABLED */
    @JSONField(name = "status")
    private String status;

    /** 状态描述 (计算字段) */
    @JSONField(name = "status_desc")
    private String statusDesc;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "created_time")
    private String createdTime;

    /** 更新时间 */
    @JSONField(name = "updated_time")
    private String updatedTime;

    // ==================== 构造方法 ====================

    public DwdAuthTenantDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdAuthTenantDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdAuthTenantDetailBean.class);
    }

    public static DwdAuthTenantDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdAuthTenantDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算租户类型描述
     * CASE tenant_type
     *   WHEN 'DISTRIBUTOR' THEN '分销商'
     *   WHEN 'INSTALLER' THEN '安装商'
     *   WHEN 'INTERNAL' THEN '内部租户'
     *   ELSE tenant_type
     * END
     */
    public void computeTenantTypeDesc() {
        if (this.tenantType == null) {
            this.tenantTypeDesc = null;
            return;
        }
        switch (this.tenantType) {
            case "DISTRIBUTOR": this.tenantTypeDesc = "分销商"; break;
            case "INSTALLER": this.tenantTypeDesc = "安装商"; break;
            case "INTERNAL": this.tenantTypeDesc = "内部租户"; break;
            default: this.tenantTypeDesc = this.tenantType;
        }
    }

    /**
     * 计算完整地址
     * CONCAT_WS(', ', NULLIF(street_address, ''), NULLIF(city, ''), CONCAT(state, ' ', zip_code))
     */
    public void computeFullAddress() {
        StringBuilder sb = new StringBuilder();
        
        // street_address
        if (this.streetAddress != null && !this.streetAddress.isEmpty()) {
            sb.append(this.streetAddress);
        }
        
        // city
        if (this.city != null && !this.city.isEmpty()) {
            if (sb.length() > 0) sb.append(", ");
            sb.append(this.city);
        }
        
        // state + zip_code
        String stateZip = buildStateZip();
        if (stateZip != null && !stateZip.isEmpty()) {
            if (sb.length() > 0) sb.append(", ");
            sb.append(stateZip);
        }
        
        this.fullAddress = sb.length() > 0 ? sb.toString() : null;
    }
    
    private String buildStateZip() {
        StringBuilder sb = new StringBuilder();
        if (this.state != null && !this.state.isEmpty()) {
            sb.append(this.state);
        }
        if (this.zipCode != null && !this.zipCode.isEmpty()) {
            if (sb.length() > 0) sb.append(" ");
            sb.append(this.zipCode);
        }
        return sb.length() > 0 ? sb.toString() : null;
    }

    /**
     * 计算认证状态描述
     * CASE certification_status
     *   WHEN 'PENDING' THEN '待审核'
     *   WHEN 'APPROVED' THEN '已通过'
     *   WHEN 'REJECTED' THEN '已拒绝'
     *   ELSE certification_status
     * END
     */
    public void computeCertificationStatusDesc() {
        if (this.certificationStatus == null) {
            this.certificationStatusDesc = null;
            return;
        }
        switch (this.certificationStatus) {
            case "PENDING": this.certificationStatusDesc = "待审核"; break;
            case "APPROVED": this.certificationStatusDesc = "已通过"; break;
            case "REJECTED": this.certificationStatusDesc = "已拒绝"; break;
            default: this.certificationStatusDesc = this.certificationStatus;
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
        computeTenantTypeDesc();
        computeFullAddress();
        computeCertificationStatusDesc();
        computeStatusDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getTenantName() {
        return tenantName;
    }

    public void setTenantName(String tenantName) {
        this.tenantName = tenantName;
    }

    public String getTenantCode() {
        return tenantCode;
    }

    public void setTenantCode(String tenantCode) {
        this.tenantCode = tenantCode;
    }

    public String getTenantType() {
        return tenantType;
    }

    public void setTenantType(String tenantType) {
        this.tenantType = tenantType;
    }

    public String getTenantTypeDesc() {
        return tenantTypeDesc;
    }

    public void setTenantTypeDesc(String tenantTypeDesc) {
        this.tenantTypeDesc = tenantTypeDesc;
    }

    public String getMarket() {
        return market;
    }

    public void setMarket(String market) {
        this.market = market;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public String getCompanyEmail() {
        return companyEmail;
    }

    public void setCompanyEmail(String companyEmail) {
        this.companyEmail = companyEmail;
    }

    public String getCompanyPhone() {
        return companyPhone;
    }

    public void setCompanyPhone(String companyPhone) {
        this.companyPhone = companyPhone;
    }

    public String getWebsite() {
        return website;
    }

    public void setWebsite(String website) {
        this.website = website;
    }

    public String getCountry() {
        return country;
    }

    public void setCountry(String country) {
        this.country = country;
    }

    public String getState() {
        return state;
    }

    public void setState(String state) {
        this.state = state;
    }

    public String getCity() {
        return city;
    }

    public void setCity(String city) {
        this.city = city;
    }

    public String getZipCode() {
        return zipCode;
    }

    public void setZipCode(String zipCode) {
        this.zipCode = zipCode;
    }

    public String getStreetAddress() {
        return streetAddress;
    }

    public void setStreetAddress(String streetAddress) {
        this.streetAddress = streetAddress;
    }

    public String getFullAddress() {
        return fullAddress;
    }

    public void setFullAddress(String fullAddress) {
        this.fullAddress = fullAddress;
    }

    public String getAgentName() {
        return agentName;
    }

    public void setAgentName(String agentName) {
        this.agentName = agentName;
    }

    public String getAgentEmail() {
        return agentEmail;
    }

    public void setAgentEmail(String agentEmail) {
        this.agentEmail = agentEmail;
    }

    public String getAgentPhone() {
        return agentPhone;
    }

    public void setAgentPhone(String agentPhone) {
        this.agentPhone = agentPhone;
    }

    public String getAgentTitle() {
        return agentTitle;
    }

    public void setAgentTitle(String agentTitle) {
        this.agentTitle = agentTitle;
    }

    public Integer getBusinessYears() {
        return businessYears;
    }

    public void setBusinessYears(Integer businessYears) {
        this.businessYears = businessYears;
    }

    public Integer getEmployeeCount() {
        return employeeCount;
    }

    public void setEmployeeCount(Integer employeeCount) {
        this.employeeCount = employeeCount;
    }

    public String getCertificationStatus() {
        return certificationStatus;
    }

    public void setCertificationStatus(String certificationStatus) {
        this.certificationStatus = certificationStatus;
    }

    public String getCertificationStatusDesc() {
        return certificationStatusDesc;
    }

    public void setCertificationStatusDesc(String certificationStatusDesc) {
        this.certificationStatusDesc = certificationStatusDesc;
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
        return "DwdAuthTenantDetailBean{" +
                "id=" + id +
                ", tenantName='" + tenantName + '\'' +
                ", tenantCode='" + tenantCode + '\'' +
                ", tenantType='" + tenantType + '\'' +
                ", tenantTypeDesc='" + tenantTypeDesc + '\'' +
                ", market='" + market + '\'' +
                ", description='" + description + '\'' +
                ", companyEmail='" + companyEmail + '\'' +
                ", companyPhone='" + companyPhone + '\'' +
                ", website='" + website + '\'' +
                ", country='" + country + '\'' +
                ", state='" + state + '\'' +
                ", city='" + city + '\'' +
                ", zipCode='" + zipCode + '\'' +
                ", streetAddress='" + streetAddress + '\'' +
                ", fullAddress='" + fullAddress + '\'' +
                ", agentName='" + agentName + '\'' +
                ", agentEmail='" + agentEmail + '\'' +
                ", agentPhone='" + agentPhone + '\'' +
                ", agentTitle='" + agentTitle + '\'' +
                ", businessYears=" + businessYears +
                ", employeeCount=" + employeeCount +
                ", certificationStatus='" + certificationStatus + '\'' +
                ", certificationStatusDesc='" + certificationStatusDesc + '\'' +
                ", status='" + status + '\'' +
                ", statusDesc='" + statusDesc + '\'' +
                ", createdTime='" + createdTime + '\'' +
                ", updatedTime='" + updatedTime + '\'' +
                '}';
    }
}
