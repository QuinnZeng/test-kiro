package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;


import java.io.Serializable;
import java.util.Date;

/**
 * iot_tou_setting
 *
 * @author soren.huang
 * @date 2026-07-13
 */
public class IotTouSetting implements Serializable {
    private static final long serialVersionUID = 1L;


    /**
     * 设置的值
     */
    private Long id;

    /**
     * 设备id
     */
    private String gatewayId;

    /**
     * 电力公司id
     */
    private Integer eletricCompanyId;

    /**
     * 电力公司
     */
    private String electricCompany;

    /**
     * 电力公司全称
     */
    private String eleCompanyFullName;

    /**
     * der
     */
    private String derSchdule;

    /**
     * 电网套餐如：CSS
     */
    private String gridType;

    /**
     * 参数表名称
     */
    private String name;

    /**
     * 电费类型.1：分时电价；2：阶梯电价；3：固定电价；4：分时&阶梯,5:BB 套餐 6：peak demand
     */
    private Byte electricityType;

    /**
     * 使用系统模板中的模板时，使用的工作模式。当电费类型为 2,3,5时，可能是自发自用的工作模式。工作模式 tou1， 自发自用 2
     */
    private Byte templateWorkMode;

    /**
     * 使用系统模板中的模板id，如果为0则自定义的
     */
    private Long templateId;
    /**
     * 使用系统模板中的模板id，如果为0则自定义的,老版本的id，即为用户当时设置时的id
     */
    private Long oldVersionTemplateId;

    /**
     * 直接使用模版更改了 1：一致（默认值）  0：不一致
     */
    private Byte tariffChangeSendFlag;
    /**
     * 0:系统模板  1:设备模板 2：个人的模板库,目前之应用0 2
     */
    private Byte templateFromType;

    /**
     * 国家id
     */
    private Integer countryId;

    /**
     * 国家名称中文
     */
    private String countryZh;

    /**
     * 国家名称英文
     */
    private String countryEn;

    /**
     * 省份英文
     */
    private String provinceEn;

    /**
     * 省份id
     */
    private Integer provinceId;

    /**
     * 省份中文
     */
    private String provinceZh;

    /**
     * 使用环境
     */
    private Integer env;

    /**
     * 模拟执行次数
     */
    private Integer mookRunCount;

    /**
     * 优先级
     */
    private Integer priority;

    /**
     * 光伏充电比例单位 %
     */
    private Integer solarChargeMin;

    /**
     * 工作模式 tou1， 自发自用 2
     */
    private Byte workMode;


    /**
     * 是否在设备 的工作序列中1 不在  0 在
     */
    private Byte workListStatus;

    /**
     * 上一次的id，特殊id
     */
    private Long oldId;


    /**
     * 0:默认值 1:BB政策 2:SDCP
     */
    private Byte energyIncentivesType;


    /**
     * 创建时间
     */
    private Date createTime;

    /**
     * 更新时间
     */
    private Date updateTime;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getEletricCompanyId() {
        return eletricCompanyId;
    }

    public void setEletricCompanyId(Integer eletricCompanyId) {
        this.eletricCompanyId = eletricCompanyId;
    }

    public String getElectricCompany() {
        return electricCompany;
    }

    public void setElectricCompany(String electricCompany) {
        this.electricCompany = electricCompany;
    }

    public String getEleCompanyFullName() {
        return eleCompanyFullName;
    }

    public void setEleCompanyFullName(String eleCompanyFullName) {
        this.eleCompanyFullName = eleCompanyFullName;
    }

    public String getDerSchdule() {
        return derSchdule;
    }

    public void setDerSchdule(String derSchdule) {
        this.derSchdule = derSchdule;
    }

    public String getGridType() {
        return gridType;
    }

    public void setGridType(String gridType) {
        this.gridType = gridType;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Byte getElectricityType() {
        return electricityType;
    }

    public void setElectricityType(Byte electricityType) {
        this.electricityType = electricityType;
    }

    public Byte getTemplateWorkMode() {
        return templateWorkMode;
    }

    public void setTemplateWorkMode(Byte templateWorkMode) {
        this.templateWorkMode = templateWorkMode;
    }

    public Long getTemplateId() {
        return templateId;
    }

    public void setTemplateId(Long templateId) {
        this.templateId = templateId;
    }

    public Long getOldVersionTemplateId() {
        return oldVersionTemplateId;
    }

    public void setOldVersionTemplateId(Long oldVersionTemplateId) {
        this.oldVersionTemplateId = oldVersionTemplateId;
    }

    public Byte getTariffChangeSendFlag() {
        return tariffChangeSendFlag;
    }

    public void setTariffChangeSendFlag(Byte tariffChangeSendFlag) {
        this.tariffChangeSendFlag = tariffChangeSendFlag;
    }

    public Byte getTemplateFromType() {
        return templateFromType;
    }

    public void setTemplateFromType(Byte templateFromType) {
        this.templateFromType = templateFromType;
    }

    public Integer getCountryId() {
        return countryId;
    }

    public void setCountryId(Integer countryId) {
        this.countryId = countryId;
    }

    public String getCountryZh() {
        return countryZh;
    }

    public void setCountryZh(String countryZh) {
        this.countryZh = countryZh;
    }

    public String getCountryEn() {
        return countryEn;
    }

    public void setCountryEn(String countryEn) {
        this.countryEn = countryEn;
    }

    public String getProvinceEn() {
        return provinceEn;
    }

    public void setProvinceEn(String provinceEn) {
        this.provinceEn = provinceEn;
    }

    public Integer getProvinceId() {
        return provinceId;
    }

    public void setProvinceId(Integer provinceId) {
        this.provinceId = provinceId;
    }

    public String getProvinceZh() {
        return provinceZh;
    }

    public void setProvinceZh(String provinceZh) {
        this.provinceZh = provinceZh;
    }

    public Integer getEnv() {
        return env;
    }

    public void setEnv(Integer env) {
        this.env = env;
    }

    public Integer getMookRunCount() {
        return mookRunCount;
    }

    public void setMookRunCount(Integer mookRunCount) {
        this.mookRunCount = mookRunCount;
    }

    public Integer getPriority() {
        return priority;
    }

    public void setPriority(Integer priority) {
        this.priority = priority;
    }

    public Integer getSolarChargeMin() {
        return solarChargeMin;
    }

    public void setSolarChargeMin(Integer solarChargeMin) {
        this.solarChargeMin = solarChargeMin;
    }

    public Byte getWorkMode() {
        return workMode;
    }

    public void setWorkMode(Byte workMode) {
        this.workMode = workMode;
    }

    public Byte getWorkListStatus() {
        return workListStatus;
    }

    public void setWorkListStatus(Byte workListStatus) {
        this.workListStatus = workListStatus;
    }

    public Long getOldId() {
        return oldId;
    }

    public void setOldId(Long oldId) {
        this.oldId = oldId;
    }

    public Byte getEnergyIncentivesType() {
        return energyIncentivesType;
    }

    public void setEnergyIncentivesType(Byte energyIncentivesType) {
        this.energyIncentivesType = energyIncentivesType;
    }

    public Date getCreateTime() {
        return createTime;
    }

    public void setCreateTime(Date createTime) {
        this.createTime = createTime;
    }

    public Date getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(Date updateTime) {
        this.updateTime = updateTime;
    }

    @Override
    public String toString() {
        return "IotTouSetting{" +
                "id=" + id +
                ", gatewayId='" + gatewayId + '\'' +
                ", eletricCompanyId=" + eletricCompanyId +
                ", electricCompany='" + electricCompany + '\'' +
                ", eleCompanyFullName='" + eleCompanyFullName + '\'' +
                ", derSchdule='" + derSchdule + '\'' +
                ", gridType='" + gridType + '\'' +
                ", name='" + name + '\'' +
                ", electricityType=" + electricityType +
                ", templateWorkMode=" + templateWorkMode +
                ", templateId=" + templateId +
                ", oldVersionTemplateId=" + oldVersionTemplateId +
                ", tariffChangeSendFlag=" + tariffChangeSendFlag +
                ", templateFromType=" + templateFromType +
                ", countryId=" + countryId +
                ", countryZh='" + countryZh + '\'' +
                ", countryEn='" + countryEn + '\'' +
                ", provinceEn='" + provinceEn + '\'' +
                ", provinceId=" + provinceId +
                ", provinceZh='" + provinceZh + '\'' +
                ", env=" + env +
                ", mookRunCount=" + mookRunCount +
                ", priority=" + priority +
                ", solarChargeMin=" + solarChargeMin +
                ", workMode=" + workMode +
                ", workListStatus=" + workListStatus +
                ", oldId=" + oldId +
                ", energyIncentivesType=" + energyIncentivesType +
                ", createTime=" + createTime +
                ", updateTime=" + updateTime +
                '}';
    }
}