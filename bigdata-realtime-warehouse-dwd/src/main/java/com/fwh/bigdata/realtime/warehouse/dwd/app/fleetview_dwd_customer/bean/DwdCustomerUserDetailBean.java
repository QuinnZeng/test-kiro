package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层终端用户明细宽表 Bean
 * <p>
 * 表名: dwd_customer_user_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_ter_user_si (u) - 终端用户表
 * - 维度表: ods_hes_rds_world_countries_si (c) - 国家字典表 [广播流]
 * - 维度表: ods_hes_rds_iot_gateway_si (gw) - 设备表聚合 [维度查询]
 * - 维度表: ods_hes_rds_ter_app_deviceinfo_si (app) - APP设备信息 [维度查询]
 * - 维度表: ods_hes_rds_ter_app_demo_si (demo) - Demo用户标记 [广播流]
 * - 维度表: ods_hes_rds_ter_user_configuration_si (cfg) - 用户配置 [广播流]
 * - 维度表: ods_hes_rds_app_user_global_config_si (glb) - APP全局配置 [广播流]
 * - 维度表: ods_hes_rds_ter_user_fcm_si (fcm) - FCM推送信息聚合 [广播流]
 */
public class DwdCustomerUserDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 用户基础信息 (ter_user) ====================

    /** 用户ID */
    @JSONField(name = "user_id")
    private Long userId;

    /** 账号 */
    private String account;

    /** 昵称 */
    private String nickname;

    /** 用户名 */
    @JSONField(name = "user_name")
    private String userName;

    /** 联系电话 */
    @JSONField(name = "contact_number")
    private String contactNumber;

    /** 名 */
    @JSONField(name = "first_name")
    private String firstName;

    /** 姓 */
    @JSONField(name = "last_name")
    private String lastName;

    // ==================== 地理位置信息 (ter_user + world_countries) ====================

    /** 国家ID */
    @JSONField(name = "country_id")
    private Integer countryId;

    /** 国家名称(英文) */
    private String country;

    /** 国家名称(中文) */
    @JSONField(name = "country_zh")
    private String countryZh;

    /** 国家代码 */
    @JSONField(name = "country_code")
    private String countryCode;

    /** 省份 */
    private String province;

    /** 城市 */
    private String city;

    /** 地区 */
    private String region;

    /** 邮编 */
    @JSONField(name = "zip_code")
    private String zipCode;

    // ==================== 状态与活跃信息 ====================

    /** 状态: 0-禁用, 1-启用 */
    private Integer status;

    /** 状态描述 */
    @JSONField(name = "status_desc")
    private String statusDesc;

    /** 注册时间 */
    @JSONField(name = "registration_time")
    private String registrationTime;

    /** 最后登录时间 */
    @JSONField(name = "login_finally_time")
    private String loginFinallyTime;

    /** 登录次数 */
    @JSONField(name = "login_count")
    private Integer loginCount;

    /** 注册日期 */
    @JSONField(name = "register_date")
    private String registerDate;

    // ==================== 设备与安装商信息 (iot_gateway聚合) ====================

    /** 设备数量 */
    @JSONField(name = "device_count")
    private Integer deviceCount;

    /** 安装商ID */
    @JSONField(name = "installer_id")
    private Integer installerId;

    /** 安装商名称 */
    @JSONField(name = "installer_name")
    private String installerName;

    /** 分销商ID */
    @JSONField(name = "distributor_id")
    private Integer distributorId;

    /** 分销商名称 */
    @JSONField(name = "distributor_name")
    private String distributorName;

    // ==================== APP设备信息 (ter_app_deviceinfo) ====================

    /** APP版本 */
    @JSONField(name = "app_version")
    private String appVersion;

    /** 设备类型 */
    @JSONField(name = "device_type")
    private String deviceType;

    /** 操作系统版本 */
    @JSONField(name = "os_version")
    private String osVersion;

    /** APP最后活跃时间 */
    @JSONField(name = "app_last_active_time")
    private String appLastActiveTime;

    // ==================== Demo用户标记 (ter_app_demo) ====================

    /** 是否Demo用户: 0-否, 1-是 */
    @JSONField(name = "is_demo")
    private Integer isDemo;

    /** Demo用户描述 */
    @JSONField(name = "is_demo_desc")
    private String isDemoDesc;

    // ==================== 其他标记字段 (ter_user) ====================

    /** 调查标志 */
    @JSONField(name = "survey_flag")
    private Integer surveyFlag;

    /** 调查时间 */
    @JSONField(name = "survey_time")
    private String surveyTime;

    /** 告警标志 */
    @JSONField(name = "warn_flag")
    private Integer warnFlag;

    /** VPP横幅是否已关闭 */
    @JSONField(name = "vpp_banner_dismissed")
    private Integer vppBannerDismissed;

    /** 创建时间 */
    @JSONField(name = "creation_time")
    private String creationTime;

    /** 更新时间 */
    @JSONField(name = "turnover_time")
    private String turnoverTime;

    // ==================== 用户配置信息 (ter_user_configuration) ====================

    /** 收益展示标志: 0-关闭, 1-开启 */
    @JSONField(name = "benefit_show_flag")
    private Integer benefitShowFlag;

    /** 收益展示描述 */
    @JSONField(name = "benefit_show_desc")
    private String benefitShowDesc;

    /** 是否启用推荐码 */
    @JSONField(name = "enable_recommend_code")
    private Integer enableRecommendCode;

    /** 推荐码 */
    @JSONField(name = "recommend_code")
    private String recommendCode;

    /** 是否有推荐码: 0-否, 1-是 */
    @JSONField(name = "has_recommend_code")
    private Integer hasRecommendCode;

    /** 欢迎介绍 */
    @JSONField(name = "welcome_introduction")
    private Integer welcomeIntroduction;

    /** 使用说明解决方案 */
    @JSONField(name = "instructions_solutions")
    private Integer instructionsSolutions;

    /** 智能问题数量 */
    @JSONField(name = "smart_question_count")
    private Integer smartQuestionCount;

    /** 账单识别数量 */
    @JSONField(name = "bill_recognition_count")
    private Integer billRecognitionCount;

    /** 反馈价格标志 */
    @JSONField(name = "feedback_price_flag")
    private Integer feedbackPriceFlag;

    // ==================== APP全局配置 (app_user_global_config) ====================

    /** 入口配置 */
    @JSONField(name = "entrance_config")
    private String entranceConfig;

    /** 提示配置 */
    @JSONField(name = "tip_config")
    private String tipConfig;

    // ==================== FCM推送信息 (ter_user_fcm聚合) ====================

    /** FCM Token数量 */
    @JSONField(name = "fcm_token_count")
    private Integer fcmTokenCount;

    /** 最新FCM语言 */
    @JSONField(name = "latest_fcm_lang")
    private String latestFcmLang;

    /** 配置首次登录时间 */
    @JSONField(name = "config_first_login_time")
    private String configFirstLoginTime;

    // ==================== 构造方法 ====================

    public DwdCustomerUserDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerUserDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerUserDetailBean.class);
    }

    public static DwdCustomerUserDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerUserDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算状态描述
     * CASE status WHEN 0 THEN '禁用' WHEN 1 THEN '启用' END
     */
    public void computeStatusDesc() {
        if (this.status == null) {
            this.statusDesc = "状态" + this.status;
            return;
        }
        switch (this.status) {
            case 0: this.statusDesc = "禁用"; break;
            case 1: this.statusDesc = "启用"; break;
            default: this.statusDesc = "状态" + this.status;
        }
    }

    /**
     * 计算收益展示描述
     * CASE benefit_show_flag WHEN 0 THEN '关闭' WHEN 1 THEN '开启' END
     */
    public void computeBenefitShowDesc() {
        if (this.benefitShowFlag == null) {
            this.benefitShowDesc = null;
            return;
        }
        switch (this.benefitShowFlag) {
            case 0: this.benefitShowDesc = "关闭"; break;
            case 1: this.benefitShowDesc = "开启"; break;
            default: this.benefitShowDesc = null;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeStatusDesc();
        computeBenefitShowDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getUserId() {
        return userId;
    }

    public void setUserId(Long userId) {
        this.userId = userId;
    }

    public String getAccount() {
        return account;
    }

    public void setAccount(String account) {
        this.account = account;
    }

    public String getNickname() {
        return nickname;
    }

    public void setNickname(String nickname) {
        this.nickname = nickname;
    }

    public String getUserName() {
        return userName;
    }

    public void setUserName(String userName) {
        this.userName = userName;
    }

    public String getContactNumber() {
        return contactNumber;
    }

    public void setContactNumber(String contactNumber) {
        this.contactNumber = contactNumber;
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

    public Integer getCountryId() {
        return countryId;
    }

    public void setCountryId(Integer countryId) {
        this.countryId = countryId;
    }

    public String getCountry() {
        return country;
    }

    public void setCountry(String country) {
        this.country = country;
    }

    public String getCountryZh() {
        return countryZh;
    }

    public void setCountryZh(String countryZh) {
        this.countryZh = countryZh;
    }

    public String getCountryCode() {
        return countryCode;
    }

    public void setCountryCode(String countryCode) {
        this.countryCode = countryCode;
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

    public String getRegion() {
        return region;
    }

    public void setRegion(String region) {
        this.region = region;
    }

    public String getZipCode() {
        return zipCode;
    }

    public void setZipCode(String zipCode) {
        this.zipCode = zipCode;
    }

    public Integer getStatus() {
        return status;
    }

    public void setStatus(Integer status) {
        this.status = status;
    }

    public String getStatusDesc() {
        return statusDesc;
    }

    public void setStatusDesc(String statusDesc) {
        this.statusDesc = statusDesc;
    }

    public String getRegistrationTime() {
        return registrationTime;
    }

    public void setRegistrationTime(String registrationTime) {
        this.registrationTime = registrationTime;
    }

    public String getLoginFinallyTime() {
        return loginFinallyTime;
    }

    public void setLoginFinallyTime(String loginFinallyTime) {
        this.loginFinallyTime = loginFinallyTime;
    }

    public Integer getLoginCount() {
        return loginCount;
    }

    public void setLoginCount(Integer loginCount) {
        this.loginCount = loginCount;
    }

    public String getRegisterDate() {
        return registerDate;
    }

    public void setRegisterDate(String registerDate) {
        this.registerDate = registerDate;
    }

    public Integer getDeviceCount() {
        return deviceCount;
    }

    public void setDeviceCount(Integer deviceCount) {
        this.deviceCount = deviceCount;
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

    public Integer getDistributorId() {
        return distributorId;
    }

    public void setDistributorId(Integer distributorId) {
        this.distributorId = distributorId;
    }

    public String getDistributorName() {
        return distributorName;
    }

    public void setDistributorName(String distributorName) {
        this.distributorName = distributorName;
    }

    public String getAppVersion() {
        return appVersion;
    }

    public void setAppVersion(String appVersion) {
        this.appVersion = appVersion;
    }

    public String getDeviceType() {
        return deviceType;
    }

    public void setDeviceType(String deviceType) {
        this.deviceType = deviceType;
    }

    public String getOsVersion() {
        return osVersion;
    }

    public void setOsVersion(String osVersion) {
        this.osVersion = osVersion;
    }

    public String getAppLastActiveTime() {
        return appLastActiveTime;
    }

    public void setAppLastActiveTime(String appLastActiveTime) {
        this.appLastActiveTime = appLastActiveTime;
    }

    public Integer getIsDemo() {
        return isDemo;
    }

    public void setIsDemo(Integer isDemo) {
        this.isDemo = isDemo;
    }

    public String getIsDemoDesc() {
        return isDemoDesc;
    }

    public void setIsDemoDesc(String isDemoDesc) {
        this.isDemoDesc = isDemoDesc;
    }

    public Integer getSurveyFlag() {
        return surveyFlag;
    }

    public void setSurveyFlag(Integer surveyFlag) {
        this.surveyFlag = surveyFlag;
    }

    public String getSurveyTime() {
        return surveyTime;
    }

    public void setSurveyTime(String surveyTime) {
        this.surveyTime = surveyTime;
    }

    public Integer getWarnFlag() {
        return warnFlag;
    }

    public void setWarnFlag(Integer warnFlag) {
        this.warnFlag = warnFlag;
    }

    public Integer getVppBannerDismissed() {
        return vppBannerDismissed;
    }

    public void setVppBannerDismissed(Integer vppBannerDismissed) {
        this.vppBannerDismissed = vppBannerDismissed;
    }

    public String getCreationTime() {
        return creationTime;
    }

    public void setCreationTime(String creationTime) {
        this.creationTime = creationTime;
    }

    public String getTurnoverTime() {
        return turnoverTime;
    }

    public void setTurnoverTime(String turnoverTime) {
        this.turnoverTime = turnoverTime;
    }

    public Integer getBenefitShowFlag() {
        return benefitShowFlag;
    }

    public void setBenefitShowFlag(Integer benefitShowFlag) {
        this.benefitShowFlag = benefitShowFlag;
    }

    public String getBenefitShowDesc() {
        return benefitShowDesc;
    }

    public void setBenefitShowDesc(String benefitShowDesc) {
        this.benefitShowDesc = benefitShowDesc;
    }

    public Integer getEnableRecommendCode() {
        return enableRecommendCode;
    }

    public void setEnableRecommendCode(Integer enableRecommendCode) {
        this.enableRecommendCode = enableRecommendCode;
    }

    public String getRecommendCode() {
        return recommendCode;
    }

    public void setRecommendCode(String recommendCode) {
        this.recommendCode = recommendCode;
    }

    public Integer getHasRecommendCode() {
        return hasRecommendCode;
    }

    public void setHasRecommendCode(Integer hasRecommendCode) {
        this.hasRecommendCode = hasRecommendCode;
    }

    public Integer getWelcomeIntroduction() {
        return welcomeIntroduction;
    }

    public void setWelcomeIntroduction(Integer welcomeIntroduction) {
        this.welcomeIntroduction = welcomeIntroduction;
    }

    public Integer getInstructionsSolutions() {
        return instructionsSolutions;
    }

    public void setInstructionsSolutions(Integer instructionsSolutions) {
        this.instructionsSolutions = instructionsSolutions;
    }

    public Integer getSmartQuestionCount() {
        return smartQuestionCount;
    }

    public void setSmartQuestionCount(Integer smartQuestionCount) {
        this.smartQuestionCount = smartQuestionCount;
    }

    public Integer getBillRecognitionCount() {
        return billRecognitionCount;
    }

    public void setBillRecognitionCount(Integer billRecognitionCount) {
        this.billRecognitionCount = billRecognitionCount;
    }

    public Integer getFeedbackPriceFlag() {
        return feedbackPriceFlag;
    }

    public void setFeedbackPriceFlag(Integer feedbackPriceFlag) {
        this.feedbackPriceFlag = feedbackPriceFlag;
    }

    public String getEntranceConfig() {
        return entranceConfig;
    }

    public void setEntranceConfig(String entranceConfig) {
        this.entranceConfig = entranceConfig;
    }

    public String getTipConfig() {
        return tipConfig;
    }

    public void setTipConfig(String tipConfig) {
        this.tipConfig = tipConfig;
    }

    public Integer getFcmTokenCount() {
        return fcmTokenCount;
    }

    public void setFcmTokenCount(Integer fcmTokenCount) {
        this.fcmTokenCount = fcmTokenCount;
    }

    public String getLatestFcmLang() {
        return latestFcmLang;
    }

    public void setLatestFcmLang(String latestFcmLang) {
        this.latestFcmLang = latestFcmLang;
    }

    public String getConfigFirstLoginTime() {
        return configFirstLoginTime;
    }

    public void setConfigFirstLoginTime(String configFirstLoginTime) {
        this.configFirstLoginTime = configFirstLoginTime;
    }

    @Override
    public String toString() {
        return "DwdCustomerUserDetailBean{" +
                "userId=" + userId +
                ", account='" + account + '\'' +
                ", nickname='" + nickname + '\'' +
                ", userName='" + userName + '\'' +
                ", contactNumber='" + contactNumber + '\'' +
                ", firstName='" + firstName + '\'' +
                ", lastName='" + lastName + '\'' +
                ", countryId=" + countryId +
                ", country='" + country + '\'' +
                ", countryZh='" + countryZh + '\'' +
                ", countryCode='" + countryCode + '\'' +
                ", province='" + province + '\'' +
                ", city='" + city + '\'' +
                ", region='" + region + '\'' +
                ", zipCode='" + zipCode + '\'' +
                ", status=" + status +
                ", statusDesc='" + statusDesc + '\'' +
                ", registrationTime='" + registrationTime + '\'' +
                ", loginFinallyTime='" + loginFinallyTime + '\'' +
                ", loginCount=" + loginCount +
                ", registerDate='" + registerDate + '\'' +
                ", deviceCount=" + deviceCount +
                ", installerId=" + installerId +
                ", installerName='" + installerName + '\'' +
                ", distributorId=" + distributorId +
                ", distributorName='" + distributorName + '\'' +
                ", appVersion='" + appVersion + '\'' +
                ", deviceType='" + deviceType + '\'' +
                ", osVersion='" + osVersion + '\'' +
                ", appLastActiveTime='" + appLastActiveTime + '\'' +
                ", isDemo=" + isDemo +
                ", isDemoDesc='" + isDemoDesc + '\'' +
                ", surveyFlag=" + surveyFlag +
                ", surveyTime='" + surveyTime + '\'' +
                ", warnFlag=" + warnFlag +
                ", vppBannerDismissed=" + vppBannerDismissed +
                ", creationTime='" + creationTime + '\'' +
                ", turnoverTime='" + turnoverTime + '\'' +
                ", benefitShowFlag=" + benefitShowFlag +
                ", benefitShowDesc='" + benefitShowDesc + '\'' +
                ", enableRecommendCode=" + enableRecommendCode +
                ", recommendCode='" + recommendCode + '\'' +
                ", hasRecommendCode=" + hasRecommendCode +
                ", welcomeIntroduction=" + welcomeIntroduction +
                ", instructionsSolutions=" + instructionsSolutions +
                ", smartQuestionCount=" + smartQuestionCount +
                ", billRecognitionCount=" + billRecognitionCount +
                ", feedbackPriceFlag=" + feedbackPriceFlag +
                ", entranceConfig='" + entranceConfig + '\'' +
                ", tipConfig='" + tipConfig + '\'' +
                ", fcmTokenCount=" + fcmTokenCount +
                ", latestFcmLang='" + latestFcmLang + '\'' +
                ", configFirstLoginTime='" + configFirstLoginTime + '\'' +
                '}';
    }
}
