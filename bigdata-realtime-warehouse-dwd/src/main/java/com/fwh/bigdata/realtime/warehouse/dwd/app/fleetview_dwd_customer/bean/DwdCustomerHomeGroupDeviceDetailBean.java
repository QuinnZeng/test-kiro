package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层 Home Group Device 明细宽表 Bean
 * <p>
 * 表名: dwd_customer_home_group_device_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_iot_home_group_device_si (d) - 设备绑定表
 * - 维度表: ods_hes_rds_iot_home_group_si (g) - 群组表 [广播流]
 * - 维度表: ods_hes_rds_ter_user_si (u) - 用户表 [维度查询]
 * - 维度表: ods_hes_rds_site_address_info_si (a) - 地址信息表 [维度查询]
 */
public class DwdCustomerHomeGroupDeviceDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 设备绑定信息 (iot_home_group_device) ====================

    /** 设备绑定记录ID */
    private Integer id;

    /** 群组ID */
    @JSONField(name = "group_id")
    private Integer groupId;

    // ==================== 群组信息 (iot_home_group) ====================

    /** 群组名称 */
    @JSONField(name = "group_name")
    private String groupName;

    // ==================== 账户信息 ====================

    /** 设备绑定账号 */
    private String account;

    /** 群组所属用户账号 */
    @JSONField(name = "user_account")
    private String userAccount;

    // ==================== 用户信息 (ter_user) ====================

    /** 用户ID */
    @JSONField(name = "user_id")
    private Long userId;

    // ==================== 设备与安装信息 ====================

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 安装商ID */
    @JSONField(name = "installer_id")
    private Integer installerId;

    /** 安装商名称 */
    @JSONField(name = "installer_name")
    private String installerName;

    /** 站点ID */
    @JSONField(name = "site_id")
    private Integer siteId;

    // ==================== 地址信息 (site_address_info) ====================

    /** 国家 */
    private String country;

    /** 省份 */
    private String province;

    /** 城市 */
    private String city;

    // ==================== 群组其他信息 (iot_home_group) ====================

    /** 地址 */
    private String address;

    /** 时区 */
    @JSONField(name = "time_zone")
    private Float timeZone;

    // ==================== 构造方法 ====================

    public DwdCustomerHomeGroupDeviceDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerHomeGroupDeviceDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerHomeGroupDeviceDetailBean.class);
    }

    public static DwdCustomerHomeGroupDeviceDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerHomeGroupDeviceDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== Getter/Setter ====================

    public Integer getId() {
        return id;
    }

    public void setId(Integer id) {
        this.id = id;
    }

    public Integer getGroupId() {
        return groupId;
    }

    public void setGroupId(Integer groupId) {
        this.groupId = groupId;
    }

    public String getGroupName() {
        return groupName;
    }

    public void setGroupName(String groupName) {
        this.groupName = groupName;
    }

    public String getAccount() {
        return account;
    }

    public void setAccount(String account) {
        this.account = account;
    }

    public String getUserAccount() {
        return userAccount;
    }

    public void setUserAccount(String userAccount) {
        this.userAccount = userAccount;
    }

    public Long getUserId() {
        return userId;
    }

    public void setUserId(Long userId) {
        this.userId = userId;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getInstallerId() {
        return installerId;
    }

    public void setInstallerId(Integer installerId) {
        this.installerId = installerId;
    }

    public String getInstallerName() {
        return installerName;
    }

    public void setInstallerName(String installerName) {
        this.installerName = installerName;
    }

    public Integer getSiteId() {
        return siteId;
    }

    public void setSiteId(Integer siteId) {
        this.siteId = siteId;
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

    public Float getTimeZone() {
        return timeZone;
    }

    public void setTimeZone(Float timeZone) {
        this.timeZone = timeZone;
    }

    @Override
    public String toString() {
        return "DwdCustomerHomeGroupDeviceDetailBean{" +
                "id=" + id +
                ", groupId=" + groupId +
                ", groupName='" + groupName + '\'' +
                ", account='" + account + '\'' +
                ", userAccount='" + userAccount + '\'' +
                ", userId=" + userId +
                ", gatewayId='" + gatewayId + '\'' +
                ", installerId=" + installerId +
                ", installerName='" + installerName + '\'' +
                ", siteId=" + siteId +
                ", country='" + country + '\'' +
                ", province='" + province + '\'' +
                ", city='" + city + '\'' +
                ", address='" + address + '\'' +
                ", timeZone=" + timeZone +
                '}';
    }
}
