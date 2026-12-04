package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.math.BigDecimal;
import java.sql.Timestamp;

/**
 * 小时电量计算结果实体
 *
 * @author soren.huang
 */
public class HourElectricResult {

    @JSONField(name="gateway_id")
    private String gatewayId;

    private String dt;

    @JSONField(name="device_time")
    private String deviceTime;

    @JSONField(name="time_range")
    private String timeRange;

    private Integer mode;

    @JSONField(name="max_kwh_load")
    private BigDecimal maxKwhLoad;

    @JSONField(name="prev_kwh_load")
    private BigDecimal prevKwhLoad;

    @JSONField(name="max_kwh_sun")
    private BigDecimal maxKwhSun;

    @JSONField(name="prev_kwh_sun")
    private BigDecimal prevKwhSun;

    @JSONField(name="kwh_load")
    private BigDecimal kwhLoad;

    @JSONField(name="kwh_sun")
    private BigDecimal kwhSun;

    @JSONField(name="soc")
    private BigDecimal soc;

    @JSONField(name = "t_amb")
    private BigDecimal tAmb;

    @JSONField(name = "sin_h_temp")
    private BigDecimal sinHTemp;

    @JSONField(name = "sin_l_temp")
    private BigDecimal sinLTemp;

    /**
     * 生成时间
     */
    @JSONField(name="update_time", format = "yyyy-MM-dd HH:mm:ss")
    private Timestamp updateTime;

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getDt() {
        return dt;
    }

    public void setDt(String dt) {
        this.dt = dt;
    }

    public String getDeviceTime() {
        return deviceTime;
    }

    public void setDeviceTime(String deviceTime) {
        this.deviceTime = deviceTime;
    }

    public String getTimeRange() {
        return timeRange;
    }

    public void setTimeRange(String timeRange) {
        this.timeRange = timeRange;
    }

    public Integer getMode() {
        return mode;
    }

    public void setMode(Integer mode) {
        this.mode = mode;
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

    public BigDecimal getKwhLoad() {
        return kwhLoad;
    }

    public void setKwhLoad(BigDecimal kwhLoad) {
        this.kwhLoad = kwhLoad;
    }

    public BigDecimal getKwhSun() {
        return kwhSun;
    }

    public void setKwhSun(BigDecimal kwhSun) {
        this.kwhSun = kwhSun;
    }

    public Timestamp getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(Timestamp updateTime) {
        this.updateTime = updateTime;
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
        return "HourElectricResult{" +
                "gatewayId='" + gatewayId + '\'' +
                ", dt='" + dt + '\'' +
                ", deviceTime='" + deviceTime + '\'' +
                ", timeRange='" + timeRange + '\'' +
                ", mode=" + mode +
                ", maxKwhLoad=" + maxKwhLoad +
                ", prevKwhLoad=" + prevKwhLoad +
                ", maxKwhSun=" + maxKwhSun +
                ", prevKwhSun=" + prevKwhSun +
                ", kwhLoad=" + kwhLoad +
                ", kwhSun=" + kwhSun +
                ", soc=" + soc +
                ", tAmb=" + tAmb +
                ", sinHTemp=" + sinHTemp +
                ", sinLTemp=" + sinLTemp +
                ", updateTime=" + updateTime +
                '}';
    }
}
