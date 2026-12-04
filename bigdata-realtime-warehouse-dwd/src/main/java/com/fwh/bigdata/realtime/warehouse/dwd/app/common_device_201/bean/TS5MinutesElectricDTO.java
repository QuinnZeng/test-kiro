package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import java.math.BigDecimal;

/**
 * 查询5分钟粒度的电量数据，从TS查询的结果中，直接转换成该对象
 *
 * @author soren.huang
 * &#064;date  2026-07-24
 */
public class TS5MinutesElectricDTO {
    /**
     * 原始值
     */
    private BigDecimal kwhLoad;
    private BigDecimal kwhUtiIn;
    private BigDecimal kwhUtiOut;
    private BigDecimal kwhSun;
    private BigDecimal kwhFhpDi;
    private BigDecimal kwhFhpChg;

    /**
     * 原始值
     */
    private BigDecimal kwhSolarLoad;
    private BigDecimal kwhGridLoad;
    private BigDecimal kwhFhpLoad;
    private BigDecimal kwhGenLoad;
    private BigDecimal soOutGrid;
    private BigDecimal soChBat;
    private BigDecimal gridChBat;
    private BigDecimal batOutGrid;
    private BigDecimal kwhV2l;

    /**
     * 太阳能功率
     */
    private BigDecimal pSun;

    /**
     * 市电功率数组
     */
    private BigDecimal pUti;

    private Integer mode;
    private String protocolVer;
    private String deviceTime;

    public BigDecimal getKwhLoad() {
        return kwhLoad;
    }

    public void setKwhLoad(BigDecimal kwhLoad) {
        this.kwhLoad = kwhLoad;
    }

    public BigDecimal getKwhUtiIn() {
        return kwhUtiIn;
    }

    public void setKwhUtiIn(BigDecimal kwhUtiIn) {
        this.kwhUtiIn = kwhUtiIn;
    }

    public BigDecimal getKwhUtiOut() {
        return kwhUtiOut;
    }

    public void setKwhUtiOut(BigDecimal kwhUtiOut) {
        this.kwhUtiOut = kwhUtiOut;
    }

    public BigDecimal getKwhSun() {
        return kwhSun;
    }

    public void setKwhSun(BigDecimal kwhSun) {
        this.kwhSun = kwhSun;
    }

    public BigDecimal getKwhFhpDi() {
        return kwhFhpDi;
    }

    public void setKwhFhpDi(BigDecimal kwhFhpDi) {
        this.kwhFhpDi = kwhFhpDi;
    }

    public BigDecimal getKwhFhpChg() {
        return kwhFhpChg;
    }

    public void setKwhFhpChg(BigDecimal kwhFhpChg) {
        this.kwhFhpChg = kwhFhpChg;
    }

    public BigDecimal getKwhSolarLoad() {
        return kwhSolarLoad;
    }

    public void setKwhSolarLoad(BigDecimal kwhSolarLoad) {
        this.kwhSolarLoad = kwhSolarLoad;
    }

    public BigDecimal getKwhGridLoad() {
        return kwhGridLoad;
    }

    public void setKwhGridLoad(BigDecimal kwhGridLoad) {
        this.kwhGridLoad = kwhGridLoad;
    }

    public BigDecimal getKwhFhpLoad() {
        return kwhFhpLoad;
    }

    public void setKwhFhpLoad(BigDecimal kwhFhpLoad) {
        this.kwhFhpLoad = kwhFhpLoad;
    }

    public BigDecimal getKwhGenLoad() {
        return kwhGenLoad;
    }

    public void setKwhGenLoad(BigDecimal kwhGenLoad) {
        this.kwhGenLoad = kwhGenLoad;
    }

    public BigDecimal getSoOutGrid() {
        return soOutGrid;
    }

    public void setSoOutGrid(BigDecimal soOutGrid) {
        this.soOutGrid = soOutGrid;
    }

    public BigDecimal getSoChBat() {
        return soChBat;
    }

    public void setSoChBat(BigDecimal soChBat) {
        this.soChBat = soChBat;
    }

    public BigDecimal getGridChBat() {
        return gridChBat;
    }

    public void setGridChBat(BigDecimal gridChBat) {
        this.gridChBat = gridChBat;
    }

    public BigDecimal getBatOutGrid() {
        return batOutGrid;
    }

    public void setBatOutGrid(BigDecimal batOutGrid) {
        this.batOutGrid = batOutGrid;
    }

    public BigDecimal getKwhV2l() {
        return kwhV2l;
    }

    public void setKwhV2l(BigDecimal kwhV2l) {
        this.kwhV2l = kwhV2l;
    }

    public BigDecimal getpSun() {
        return pSun;
    }

    public void setpSun(BigDecimal pSun) {
        this.pSun = pSun;
    }

    public BigDecimal getpUti() {
        return pUti;
    }

    public void setpUti(BigDecimal pUti) {
        this.pUti = pUti;
    }

    public Integer getMode() {
        return mode;
    }

    public void setMode(Integer mode) {
        this.mode = mode;
    }

    public String getProtocolVer() {
        return protocolVer;
    }

    public void setProtocolVer(String protocolVer) {
        this.protocolVer = protocolVer;
    }

    public String getDeviceTime() {
        return deviceTime;
    }

    public void setDeviceTime(String deviceTime) {
        this.deviceTime = deviceTime;
    }
}
