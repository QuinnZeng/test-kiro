package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * 小时电量状态实体
 *
 * @author soren.huang
 */
public class HourElectricState implements Serializable {

    private String gatewayId;


    private String deviceDate;


    private String timeRange;


    private Integer maxMode;


    private BigDecimal maxKwhLoad;


    private BigDecimal prevKwhLoad;


    private BigDecimal maxKwhSun;


    private BigDecimal prevKwhSun;


    private BigDecimal kwhLoadDiff;


    private BigDecimal kwhSunDiff;

    private Long utcTime;

    private Long processTime;

    private BigDecimal soc;

    private BigDecimal tAmb;

    private BigDecimal sinHTemp;

    private BigDecimal sinLTemp;

    public HourElectricState() {
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getDeviceDate() {
        return deviceDate;
    }

    public void setDeviceDate(String deviceDate) {
        this.deviceDate = deviceDate;
    }

    public String getTimeRange() {
        return timeRange;
    }

    public void setTimeRange(String timeRange) {
        this.timeRange = timeRange;
    }

    public Integer getMaxMode() {
        return maxMode;
    }

    public void setMaxMode(Integer maxMode) {
        this.maxMode = maxMode;
    }

    public BigDecimal getMaxKwhLoad() {
        return maxKwhLoad;
    }

    public void setMaxKwhLoad(BigDecimal maxKwhLoad) {
        this.maxKwhLoad = maxKwhLoad;
    }

    public BigDecimal getPrevKwhLoad() {
        return prevKwhLoad;
    }

    public void setPrevKwhLoad(BigDecimal prevKwhLoad) {
        this.prevKwhLoad = prevKwhLoad;
    }

    public BigDecimal getMaxKwhSun() {
        return maxKwhSun;
    }

    public void setMaxKwhSun(BigDecimal maxKwhSun) {
        this.maxKwhSun = maxKwhSun;
    }

    public BigDecimal getPrevKwhSun() {
        return prevKwhSun;
    }

    public void setPrevKwhSun(BigDecimal prevKwhSun) {
        this.prevKwhSun = prevKwhSun;
    }

    public BigDecimal getKwhLoadDiff() {
        return kwhLoadDiff;
    }

    public void setKwhLoadDiff(BigDecimal kwhLoadDiff) {
        this.kwhLoadDiff = kwhLoadDiff;
    }

    public BigDecimal getKwhSunDiff() {
        return kwhSunDiff;
    }

    public void setKwhSunDiff(BigDecimal kwhSunDiff) {
        this.kwhSunDiff = kwhSunDiff;
    }

    public Long getUtcTime() {
        return utcTime;
    }

    public void setUtcTime(Long utcTime) {
        this.utcTime = utcTime;
    }

    public Long getProcessTime() {
        return processTime;
    }

    public void setProcessTime(Long processTime) {
        this.processTime = processTime;
    }

    public BigDecimal getSoc() {
        return soc;
    }

    public void setSoc(BigDecimal soc) {
        this.soc = soc;
    }

    public BigDecimal getTAmb() {
        return tAmb;
    }

    public void setTAmb(BigDecimal tAmb) {
        this.tAmb = tAmb;
    }

    public BigDecimal getSinHTemp() {
        return sinHTemp;
    }

    public void setSinHTemp(BigDecimal sinHTemp) {
        this.sinHTemp = sinHTemp;
    }

    public BigDecimal getSinLTemp() {
        return sinLTemp;
    }

    public void setSinLTemp(BigDecimal sinLTemp) {
        this.sinLTemp = sinLTemp;
    }

    @Override
    public String toString() {
        return "HourElectricState{" +
                "gatewayId='" + gatewayId + '\'' +
                ", deviceDate='" + deviceDate + '\'' +
                ", timeRange='" + timeRange + '\'' +
                ", maxMode=" + maxMode +
                ", maxKwhLoad=" + maxKwhLoad +
                ", prevKwhLoad=" + prevKwhLoad +
                ", maxKwhSun=" + maxKwhSun +
                ", prevKwhSun=" + prevKwhSun +
                ", kwhLoadDiff=" + kwhLoadDiff +
                ", kwhSunDiff=" + kwhSunDiff +
                ", utcTime=" + utcTime +
                ", processTime=" + processTime +
                ", soc=" + soc +
                ", tAmb=" + tAmb +
                ", sinHTemp=" + sinHTemp +
                ", sinLTemp=" + sinLTemp +
                '}';
    }
}