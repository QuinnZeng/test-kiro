package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * 打平的201精简版实体
 *
 * @author soren.huang
 */
public class Flat201 implements Serializable {

    private String gatewayId;

    private String deviceTime;

    private BigDecimal kwhLoad;

    private BigDecimal kwhSun;

    private Integer mode;

    private String utcTime;

    private BigDecimal soc;

    @JSONField(name = "t_amb")
    private BigDecimal tAmb;

    private BigDecimal sinHTemp;

    private BigDecimal sinLTemp;

    public Flat201() {
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getDeviceTime() {
        return deviceTime;
    }

    public void setDeviceTime(String deviceTime) {
        this.deviceTime = deviceTime;
    }

    public BigDecimal getKwhSun() {
        return kwhSun;
    }

    public void setKwhSun(BigDecimal kwhSun) {
        this.kwhSun = kwhSun;
    }

    public Integer getMode() {
        return mode;
    }

    public void setMode(Integer mode) {
        this.mode = mode;
    }

    public String getUtcTime() {
        return utcTime;
    }

    public void setUtcTime(String utcTime) {
        this.utcTime = utcTime;
    }

    public BigDecimal getKwhLoad() {
        return kwhLoad;
    }

    public void setKwhLoad(BigDecimal kwhLoad) {
        this.kwhLoad = kwhLoad;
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
        return "Flat201{" +
                "gatewayId='" + gatewayId + '\'' +
                ", deviceTime='" + deviceTime + '\'' +
                ", kwhLoad=" + kwhLoad +
                ", kwhSun=" + kwhSun +
                ", mode=" + mode +
                ", utcTime='" + utcTime + '\'' +
                ", soc=" + soc +
                ", tAmb=" + tAmb +
                ", sinHTemp=" + sinHTemp +
                ", sinLTemp=" + sinLTemp +
                '}';
    }
}
