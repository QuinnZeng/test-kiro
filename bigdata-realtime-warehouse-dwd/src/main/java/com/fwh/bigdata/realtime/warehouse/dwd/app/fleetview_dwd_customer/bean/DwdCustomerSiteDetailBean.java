package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层客户站点明细宽表 Bean
 * <p>
 * 表名: dwd_customer_site_detail_si
 * <p>
 * 数据来源:
 * - 正式站点主表: ods_hes_rds_iot_site_si (s)
 * - 预创建站点主表: ods_hes_rds_iot_pre_created_site_si (p)
 * - 维度表: ods_hes_rds_site_address_info_si (a) - 地址信息 [维度查询 + 缓存]
 * <p>
 * SQL逻辑:
 * - 正式站点: site_pk = 'formal_' + id, JOIN条件 user_account = user_account
 * - 预创建站点: site_pk = 'pre_created_' + id, JOIN条件 email = user_account
 */
public class DwdCustomerSiteDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与来源标识 ====================

    /** 站点主键: formal_{id} 或 pre_created_{id} */
    @JSONField(name = "site_pk")
    private String sitePk;

    /** 站点来源: formal=正式站点, pre_created=预创建站点 */
    @JSONField(name = "site_source")
    private String siteSource;

    // ==================== 站点基础信息 ====================

    /** 站点ID (正式站点为site_id, 预创建站点为site_code) */
    @JSONField(name = "site_id")
    private String siteId;

    /** 站点名称 */
    @JSONField(name = "site_name")
    private String siteName;

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 用户账号 */
    @JSONField(name = "user_account")
    private String userAccount;

    // ==================== 安装商信息 (仅正式站点) ====================

    /** 安装商ID */
    @JSONField(name = "installer_id")
    private Long installerId;

    /** 安装商名称 */
    @JSONField(name = "installer_name")
    private String installerName;

    // ==================== 地理位置信息 ====================

    /** 经度 */
    private String longitude;

    /** 纬度 */
    private String latitude;

    /** 国家 (来自地址维表) */
    private String country;

    /** 省份 (来自地址维表) */
    private String province;

    /** 城市 (来自地址维表) */
    private String city;

    /** 详细地址: COALESCE(s.complete_address, s.address, a.complete_address) */
    private String address;

    /** 邮编: COALESCE(s.post_code, a.post_code) */
    @JSONField(name = "post_code")
    private String postCode;

    // ==================== 站点属性 (仅正式站点) ====================

    /** 时区 */
    @JSONField(name = "time_zone")
    private String timeZone;

    /** 站点类型: 1=住宅, 2=商业 */
    @JSONField(name = "site_type")
    private Integer siteType;

    /** 站点类型描述 */
    @JSONField(name = "site_type_desc")
    private String siteTypeDesc;

    // ==================== 预创建站点属性 ====================

    /** 来源: 1=Sunrun, 2=Sunnova */
    @JSONField(name = "source_from")
    private Integer sourceFrom;

    /** 来源描述 */
    @JSONField(name = "source_from_desc")
    private String sourceFromDesc;

    /** 任务状态码: 1=待处理, 2=处理中, 3=已完成, 4=已取消 */
    @JSONField(name = "job_status_code")
    private Integer jobStatusCode;

    /** 任务状态描述 */
    @JSONField(name = "job_status_desc")
    private String jobStatusDesc;

    // ==================== 时间信息 ====================

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    /** 更新时间 */
    @JSONField(name = "update_time")
    private String updateTime;

    // ==================== 构造方法 ====================

    public DwdCustomerSiteDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerSiteDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerSiteDetailBean.class);
    }

    public static DwdCustomerSiteDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerSiteDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算站点类型描述
     * CASE site_type WHEN 1 THEN '住宅' WHEN 2 THEN '商业' ELSE CONCAT('类型', site_type) END
     */
    public void computeSiteTypeDesc() {
        if (this.siteType == null) {
            this.siteTypeDesc = null;
            return;
        }
        switch (this.siteType) {
            case 1: this.siteTypeDesc = "住宅"; break;
            case 2: this.siteTypeDesc = "商业"; break;
            default: this.siteTypeDesc = "类型" + this.siteType;
        }
    }

    /**
     * 计算来源描述
     * CASE source_from WHEN 1 THEN 'Sunrun' WHEN 2 THEN 'Sunnova' ELSE CONCAT('来源', source_from) END
     */
    public void computeSourceFromDesc() {
        if (this.sourceFrom == null) {
            this.sourceFromDesc = null;
            return;
        }
        switch (this.sourceFrom) {
            case 1: this.sourceFromDesc = "Sunrun"; break;
            case 2: this.sourceFromDesc = "Sunnova"; break;
            default: this.sourceFromDesc = "来源" + this.sourceFrom;
        }
    }

    /**
     * 计算任务状态描述
     * CASE job_status_code WHEN 1 THEN '待处理' WHEN 2 THEN '处理中' WHEN 3 THEN '已完成' WHEN 4 THEN '已取消' ELSE job_status END
     */
    public void computeJobStatusDesc(String jobStatus) {
        if (this.jobStatusCode == null) {
            this.jobStatusDesc = jobStatus;
            return;
        }
        switch (this.jobStatusCode) {
            case 1: this.jobStatusDesc = "待处理"; break;
            case 2: this.jobStatusDesc = "处理中"; break;
            case 3: this.jobStatusDesc = "已完成"; break;
            case 4: this.jobStatusDesc = "已取消"; break;
            default: this.jobStatusDesc = jobStatus;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields(String jobStatus) {
        computeSiteTypeDesc();
        computeSourceFromDesc();
        computeJobStatusDesc(jobStatus);
    }

    // ==================== Getter/Setter ====================

    public String getSitePk() {
        return sitePk;
    }

    public void setSitePk(String sitePk) {
        this.sitePk = sitePk;
    }

    public String getSiteSource() {
        return siteSource;
    }

    public void setSiteSource(String siteSource) {
        this.siteSource = siteSource;
    }

    public String getSiteId() {
        return siteId;
    }

    public void setSiteId(String siteId) {
        this.siteId = siteId;
    }

    public String getSiteName() {
        return siteName;
    }

    public void setSiteName(String siteName) {
        this.siteName = siteName;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getUserAccount() {
        return userAccount;
    }

    public void setUserAccount(String userAccount) {
        this.userAccount = userAccount;
    }

    public Long getInstallerId() {
        return installerId;
    }

    public void setInstallerId(Long installerId) {
        this.installerId = installerId;
    }

    public String getInstallerName() {
        return installerName;
    }

    public void setInstallerName(String installerName) {
        this.installerName = installerName;
    }

    public String getLongitude() {
        return longitude;
    }

    public void setLongitude(String longitude) {
        this.longitude = longitude;
    }

    public String getLatitude() {
        return latitude;
    }

    public void setLatitude(String latitude) {
        this.latitude = latitude;
    }

    public String getCountry() {
        return country;
    }

    public void setCountry(String country) {
        this.country = country;
    }

    public String getProvince() {
        return province;
    }

    public void setProvince(String province) {
        this.province = province;
    }

    public String getCity() {
        return city;
    }

    public void setCity(String city) {
        this.city = city;
    }

    public String getAddress() {
        return address;
    }

    public void setAddress(String address) {
        this.address = address;
    }

    public String getPostCode() {
        return postCode;
    }

    public void setPostCode(String postCode) {
        this.postCode = postCode;
    }

    public String getTimeZone() {
        return timeZone;
    }

    public void setTimeZone(String timeZone) {
        this.timeZone = timeZone;
    }

    public Integer getSiteType() {
        return siteType;
    }

    public void setSiteType(Integer siteType) {
        this.siteType = siteType;
    }

    public String getSiteTypeDesc() {
        return siteTypeDesc;
    }

    public void setSiteTypeDesc(String siteTypeDesc) {
        this.siteTypeDesc = siteTypeDesc;
    }

    public Integer getSourceFrom() {
        return sourceFrom;
    }

    public void setSourceFrom(Integer sourceFrom) {
        this.sourceFrom = sourceFrom;
    }

    public String getSourceFromDesc() {
        return sourceFromDesc;
    }

    public void setSourceFromDesc(String sourceFromDesc) {
        this.sourceFromDesc = sourceFromDesc;
    }

    public Integer getJobStatusCode() {
        return jobStatusCode;
    }

    public void setJobStatusCode(Integer jobStatusCode) {
        this.jobStatusCode = jobStatusCode;
    }

    public String getJobStatusDesc() {
        return jobStatusDesc;
    }

    public void setJobStatusDesc(String jobStatusDesc) {
        this.jobStatusDesc = jobStatusDesc;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    public String getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(String updateTime) {
        this.updateTime = updateTime;
    }

    @Override
    public String toString() {
        return "DwdCustomerSiteDetailBean{" +
                "sitePk='" + sitePk + '\'' +
                ", siteSource='" + siteSource + '\'' +
                ", siteId='" + siteId + '\'' +
                ", siteName='" + siteName + '\'' +
                ", gatewayId='" + gatewayId + '\'' +
                ", userAccount='" + userAccount + '\'' +
                ", installerId=" + installerId +
                ", installerName='" + installerName + '\'' +
                ", longitude='" + longitude + '\'' +
                ", latitude='" + latitude + '\'' +
                ", country='" + country + '\'' +
                ", province='" + province + '\'' +
                ", city='" + city + '\'' +
                ", address='" + address + '\'' +
                ", postCode='" + postCode + '\'' +
                ", timeZone='" + timeZone + '\'' +
                ", siteType=" + siteType +
                ", siteTypeDesc='" + siteTypeDesc + '\'' +
                ", sourceFrom=" + sourceFrom +
                ", sourceFromDesc='" + sourceFromDesc + '\'' +
                ", jobStatusCode=" + jobStatusCode +
                ", jobStatusDesc='" + jobStatusDesc + '\'' +
                ", createTime='" + createTime + '\'' +
                ", updateTime='" + updateTime + '\'' +
                '}';
    }
}
