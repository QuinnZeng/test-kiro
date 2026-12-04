package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * @author soren.huang
 * @description 计算电量差值实体
 * @date 2026-07-09
 */
public class CalElectricDiffData implements Serializable {
    private static final long serialVersionUID = 1L;
    private BigDecimal kwhSolarLoadFixedDiff;
    private BigDecimal kwhGridLoadFixedDiff;
    private BigDecimal kwhFhpLoadFixedDiff;
    private BigDecimal soOutGridFixedDiff;
    private BigDecimal soChBatFixedDiff;
    private BigDecimal gridChBatFixedDiff;
    private BigDecimal batOutGridFixedDiff;

    public CalElectricDiffData(BigDecimal kwhSolarLoadFixedDiff, BigDecimal kwhGridLoadFixedDiff, BigDecimal kwhFhpLoadFixedDiff,
                               BigDecimal soOutGridFixedDiff, BigDecimal soChBatFixedDiff, BigDecimal gridChBatFixedDiff,
                               BigDecimal batOutGridFixedDiff) {
        this.kwhSolarLoadFixedDiff = kwhSolarLoadFixedDiff;
        this.kwhGridLoadFixedDiff = kwhGridLoadFixedDiff;
        this.kwhFhpLoadFixedDiff = kwhFhpLoadFixedDiff;
        this.soOutGridFixedDiff = soOutGridFixedDiff;
        this.soChBatFixedDiff = soChBatFixedDiff;
        this.gridChBatFixedDiff = gridChBatFixedDiff;
        this.batOutGridFixedDiff = batOutGridFixedDiff;
    }

    public BigDecimal getKwhSolarLoadFixedDiff() {
        return kwhSolarLoadFixedDiff;
    }

    public void setKwhSolarLoadFixedDiff(BigDecimal kwhSolarLoadFixedDiff) {
        this.kwhSolarLoadFixedDiff = kwhSolarLoadFixedDiff;
    }

    public BigDecimal getKwhGridLoadFixedDiff() {
        return kwhGridLoadFixedDiff;
    }

    public void setKwhGridLoadFixedDiff(BigDecimal kwhGridLoadFixedDiff) {
        this.kwhGridLoadFixedDiff = kwhGridLoadFixedDiff;
    }

    public BigDecimal getKwhFhpLoadFixedDiff() {
        return kwhFhpLoadFixedDiff;
    }

    public void setKwhFhpLoadFixedDiff(BigDecimal kwhFhpLoadFixedDiff) {
        this.kwhFhpLoadFixedDiff = kwhFhpLoadFixedDiff;
    }

    public BigDecimal getSoOutGridFixedDiff() {
        return soOutGridFixedDiff;
    }

    public void setSoOutGridFixedDiff(BigDecimal soOutGridFixedDiff) {
        this.soOutGridFixedDiff = soOutGridFixedDiff;
    }

    public BigDecimal getSoChBatFixedDiff() {
        return soChBatFixedDiff;
    }

    public void setSoChBatFixedDiff(BigDecimal soChBatFixedDiff) {
        this.soChBatFixedDiff = soChBatFixedDiff;
    }

    public BigDecimal getGridChBatFixedDiff() {
        return gridChBatFixedDiff;
    }

    public void setGridChBatFixedDiff(BigDecimal gridChBatFixedDiff) {
        this.gridChBatFixedDiff = gridChBatFixedDiff;
    }

    public BigDecimal getBatOutGridFixedDiff() {
        return batOutGridFixedDiff;
    }

    public void setBatOutGridFixedDiff(BigDecimal batOutGridFixedDiff) {
        this.batOutGridFixedDiff = batOutGridFixedDiff;
    }

    @Override
    public String toString() {
        return "CalElectricDiffData{" +
                "kwhSolarLoadFixedDiff=" + kwhSolarLoadFixedDiff +
                ", kwhGridLoadFixedDiff=" + kwhGridLoadFixedDiff +
                ", kwhFhpLoadFixedDiff=" + kwhFhpLoadFixedDiff +
                ", soOutGridFixedDiff=" + soOutGridFixedDiff +
                ", soChBatFixedDiff=" + soChBatFixedDiff +
                ", gridChBatFixedDiff=" + gridChBatFixedDiff +
                ", batOutGridFixedDiff=" + batOutGridFixedDiff +
                '}';
    }
}
