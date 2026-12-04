package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层管理后台公司明细宽表 Bean
 * <p>
 * 表名: dwd_customer_man_company_detail_si
 * <p>
 * 数据来源:
 * <ul>
 *   <li>主表: ods_hes_rds_t_company_si (tc) - 公司表</li>
 *   <li>维度表: ods_hes_rds_t_company_certification_si (cc) - 公司认证表</li>
 * </ul>
 * <p>
 * 过滤条件: tc.del_flag = 0 OR tc.del_flag IS NULL
 * <p>
 * JOIN 策略: 广播流（认证表 < 10K）
 */
public class DwdCustomerManCompanyDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 公司基础信息 ====================

    /** 公司ID (主键) */
    private Long id;

    /** 公司名称 */
    private String name;

    /** 公司编码 */
    @JSONField(name = "company_code")
    private String companyCode;

    // ==================== 公司类型信息 ====================

    /** 公司类型码: 1-分销商, 2-安装商, 4-金融商 */
    @JSONField(name = "company_type")
    private Integer companyType;

    /** 公司类型描述 */
    @JSONField(name = "company_type_desc")
    private String companyTypeDesc;

    // ==================== 国家信息 ====================

    /** 国家ID */
    @JSONField(name = "country_id")
    private Long countryId;

    /** 国家名称 */
    @JSONField(name = "country_name")
    private String countryName;

    // ==================== 认证状态信息（关联认证表）====================

    /** 认证状态码: 1-待审核, 2-已认证, 3-已拒绝 */
    @JSONField(name = "certification_status")
    private Integer certificationStatus;

    /** 认证状态描述 */
    @JSONField(name = "certification_status_desc")
    private String certificationStatusDesc;

    // ==================== 联系信息 ====================

    /** 邮箱地址 */
    private String email;

    /** 电话 */
    private String phone;

    /** 街道地址 */
    @JSONField(name = "street_address")
    private String streetAddress;

    /** 城市 */
    private String city;

    /** 邮编 */
    @JSONField(name = "post_code")
    private String postCode;

    /** 网站 */
    private String website;

    // ==================== 代表人信息 ====================

    /** 公司代表人 */
    @JSONField(name = "company_representative")
    private String companyRepresentative;

    /** 公司代表人邮箱 */
    @JSONField(name = "company_representative_email")
    private String companyRepresentativeEmail;

    /** 公司代表人电话 */
    @JSONField(name = "company_representative_phone")
    private String companyRepresentativePhone;

    // ==================== 其他业务信息 ====================

    /** 分销商编码 */
    @JSONField(name = "distributor_code")
    private String distributorCode;

    /** 服务区域 */
    @JSONField(name = "service_area")
    private String serviceArea;

    /** 员工数量 */
    @JSONField(name = "employee_number")
    private Integer employeeNumber;

    // ==================== 时间信息 ====================

    /** 创建时间 */
    @JSONField(name = "creation_time")
    private String creationTime;

    /** 更新时间 */
    @JSONField(name = "turnover_time")
    private String turnoverTime;

    // ==================== 构造方法 ====================

    public DwdCustomerManCompanyDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerManCompanyDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerManCompanyDetailBean.class);
    }

    public static DwdCustomerManCompanyDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerManCompanyDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算公司类型描述
     * 类型码: 1-分销商, 2-安装商, 4-金融商
     */
    public void computeCompanyTypeDesc() {
        if (this.companyType == null) {
            this.companyTypeDesc = null;
            return;
        }
        switch (this.companyType) {
            case 1: this.companyTypeDesc = "分销商"; break;
            case 2: this.companyTypeDesc = "安装商"; break;
            case 4: this.companyTypeDesc = "金融商"; break;
            default: this.companyTypeDesc = "类型" + this.companyType;
        }
    }

    /**
     * 计算认证状态描述
     * 状态码: 1-待审核, 2-已认证, 3-已拒绝, null-未认证
     */
    public void computeCertificationStatusDesc() {
        if (this.certificationStatus == null) {
            this.certificationStatusDesc = "未认证";
            return;
        }
        switch (this.certificationStatus) {
            case 1: this.certificationStatusDesc = "待审核"; break;
            case 2: this.certificationStatusDesc = "已认证"; break;
            case 3: this.certificationStatusDesc = "已拒绝"; break;
            default: this.certificationStatusDesc = "未认证";
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeCompanyTypeDesc();
        computeCertificationStatusDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public String getCompanyCode() { return companyCode; }
    public void setCompanyCode(String companyCode) { this.companyCode = companyCode; }

    public Integer getCompanyType() { return companyType; }
    public void setCompanyType(Integer companyType) { this.companyType = companyType; }

    public String getCompanyTypeDesc() { return companyTypeDesc; }
    public void setCompanyTypeDesc(String companyTypeDesc) { this.companyTypeDesc = companyTypeDesc; }

    public Long getCountryId() { return countryId; }
    public void setCountryId(Long countryId) { this.countryId = countryId; }

    public String getCountryName() { return countryName; }
    public void setCountryName(String countryName) { this.countryName = countryName; }

    public Integer getCertificationStatus() { return certificationStatus; }
    public void setCertificationStatus(Integer certificationStatus) { this.certificationStatus = certificationStatus; }

    public String getCertificationStatusDesc() { return certificationStatusDesc; }
    public void setCertificationStatusDesc(String certificationStatusDesc) { this.certificationStatusDesc = certificationStatusDesc; }

    public String getEmail() { return email; }
    public void setEmail(String email) { this.email = email; }

    public String getPhone() { return phone; }
    public void setPhone(String phone) { this.phone = phone; }

    public String getStreetAddress() { return streetAddress; }
    public void setStreetAddress(String streetAddress) { this.streetAddress = streetAddress; }

    public String getCity() { return city; }
    public void setCity(String city) { this.city = city; }

    public String getPostCode() { return postCode; }
    public void setPostCode(String postCode) { this.postCode = postCode; }

    public String getWebsite() { return website; }
    public void setWebsite(String website) { this.website = website; }

    public String getCompanyRepresentative() { return companyRepresentative; }
    public void setCompanyRepresentative(String companyRepresentative) { this.companyRepresentative = companyRepresentative; }

    public String getCompanyRepresentativeEmail() { return companyRepresentativeEmail; }
    public void setCompanyRepresentativeEmail(String companyRepresentativeEmail) { this.companyRepresentativeEmail = companyRepresentativeEmail; }

    public String getCompanyRepresentativePhone() { return companyRepresentativePhone; }
    public void setCompanyRepresentativePhone(String companyRepresentativePhone) { this.companyRepresentativePhone = companyRepresentativePhone; }

    public String getDistributorCode() { return distributorCode; }
    public void setDistributorCode(String distributorCode) { this.distributorCode = distributorCode; }

    public String getServiceArea() { return serviceArea; }
    public void setServiceArea(String serviceArea) { this.serviceArea = serviceArea; }

    public Integer getEmployeeNumber() { return employeeNumber; }
    public void setEmployeeNumber(Integer employeeNumber) { this.employeeNumber = employeeNumber; }

    public String getCreationTime() { return creationTime; }
    public void setCreationTime(String creationTime) { this.creationTime = creationTime; }

    public String getTurnoverTime() { return turnoverTime; }
    public void setTurnoverTime(String turnoverTime) { this.turnoverTime = turnoverTime; }

    @Override
    public String toString() {
        return "DwdCustomerManCompanyDetailBean{" +
                "id=" + id +
                ", name='" + name + '\'' +
                ", companyCode='" + companyCode + '\'' +
                ", companyType=" + companyType +
                ", companyTypeDesc='" + companyTypeDesc + '\'' +
                ", countryId=" + countryId +
                ", countryName='" + countryName + '\'' +
                ", certificationStatus=" + certificationStatus +
                ", certificationStatusDesc='" + certificationStatusDesc + '\'' +
                ", email='" + email + '\'' +
                ", phone='" + phone + '\'' +
                ", streetAddress='" + streetAddress + '\'' +
                ", city='" + city + '\'' +
                ", postCode='" + postCode + '\'' +
                ", website='" + website + '\'' +
                ", companyRepresentative='" + companyRepresentative + '\'' +
                ", companyRepresentativeEmail='" + companyRepresentativeEmail + '\'' +
                ", companyRepresentativePhone='" + companyRepresentativePhone + '\'' +
                ", distributorCode='" + distributorCode + '\'' +
                ", serviceArea='" + serviceArea + '\'' +
                ", employeeNumber=" + employeeNumber +
                ", creationTime='" + creationTime + '\'' +
                ", turnoverTime='" + turnoverTime + '\'' +
                '}';
    }
}
