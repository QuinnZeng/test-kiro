package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import java.io.Serializable;

/**
 * @author soren.huang
 * @description
 * @date 2026-07-13
 */
public class CachedTouSettingIdInfoItem implements Serializable {
    private static final long serialVersionUID = 1L;

    private Long id;

    /**
     * 电费类型.1：分时电价；2：阶梯电价；3：固定电价；4：分时&阶梯,5:BB 套餐 6：peak demand
     */
    private Byte electricityType;
    /**
     * 0:默认值 1:BB政策 2:SDCP
     */
    private Byte energyIncentivesType;

    /**
     * 工作模式 tou1， 自发自用 2
     */
    private Byte workMode;

    public CachedTouSettingIdInfoItem() {
    }

    public CachedTouSettingIdInfoItem(Long id, Byte workMode, Byte electricityType, Byte energyIncentivesType) {
        this.id = id;
        this.electricityType = electricityType;
        this.energyIncentivesType = energyIncentivesType;
        this.workMode = workMode;
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Byte getElectricityType() {
        return electricityType;
    }

    public void setElectricityType(Byte electricityType) {
        this.electricityType = electricityType;
    }

    public Byte getEnergyIncentivesType() {
        return energyIncentivesType;
    }

    public void setEnergyIncentivesType(Byte energyIncentivesType) {
        this.energyIncentivesType = energyIncentivesType;
    }

    public Byte getWorkMode() {
        return workMode;
    }

    public void setWorkMode(Byte workMode) {
        this.workMode = workMode;
    }

    @Override
    public String toString() {
        return "CachedTouSettingIdInfoItem{" +
                "id=" + id +
                ", electricityType=" + electricityType +
                ", energyIncentivesType=" + energyIncentivesType +
                ", workMode=" + workMode +
                '}';
    }
}
