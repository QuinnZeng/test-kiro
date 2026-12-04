package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_101.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;
import java.sql.Timestamp;

/**
 * 设备101数据
 *
 * @author soren.huang
 */
public class Device101 implements Serializable {

    @JSONField(name = "gateway_id")
    private String gatewayId;

    @JSONField(name = "dt")
    private String dt;

    @JSONField(name = "login_utc_time", format = "yyyy-MM-dd HH:mm:ss")
    private Timestamp loginUtcTime;

    @JSONField(name = "login_ts")
    private Long loginTs;

    @JSONField(name = "time_stamp")
    private Long timeStamp;

    @JSONField(name = "utc_time", format = "yyyy-MM-dd HH:mm:ss")
    private Timestamp utcTime;

    @JSONField(name = "ibg_sn")
    private String ibgSn;

    @JSONField(name = "device_type")
    private Integer deviceType;

    @JSONField(name = "protocol_ver")
    private String protocolVer;

    @JSONField(name = "sys_hd_version")
    private Integer sysHdVersion;

    @JSONField(name = "device_ver")
    private Integer deviceVer;

    @JSONField(name = "data_table_ver")
    private Integer dataTableVer;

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

    public Timestamp getLoginUtcTime() {
        return loginUtcTime;
    }

    public void setLoginUtcTime(Timestamp loginUtcTime) {
        this.loginUtcTime = loginUtcTime;
    }

    public Long getLoginTs() {
        return loginTs;
    }

    public void setLoginTs(Long loginTs) {
        this.loginTs = loginTs;
    }

    public Long getTimeStamp() {
        return timeStamp;
    }

    public void setTimeStamp(Long timeStamp) {
        this.timeStamp = timeStamp;
    }

    public Timestamp getUtcTime() {
        return utcTime;
    }

    public void setUtcTime(Timestamp utcTime) {
        this.utcTime = utcTime;
    }

    public String getIbgSn() {
        return ibgSn;
    }

    public void setIbgSn(String ibgSn) {
        this.ibgSn = ibgSn;
    }

    public Integer getDeviceType() {
        return deviceType;
    }

    public void setDeviceType(Integer deviceType) {
        this.deviceType = deviceType;
    }

    public String getProtocolVer() {
        return protocolVer;
    }

    public void setProtocolVer(String protocolVer) {
        this.protocolVer = protocolVer;
    }

    public Integer getSysHdVersion() {
        return sysHdVersion;
    }

    public void setSysHdVersion(Integer sysHdVersion) {
        this.sysHdVersion = sysHdVersion;
    }

    public Integer getDeviceVer() {
        return deviceVer;
    }

    public void setDeviceVer(Integer deviceVer) {
        this.deviceVer = deviceVer;
    }

    public Integer getDataTableVer() {
        return dataTableVer;
    }

    public void setDataTableVer(Integer dataTableVer) {
        this.dataTableVer = dataTableVer;
    }

    @Override
    public String toString() {
        return "Device101{" +
                "gatewayId='" + gatewayId + '\'' +
                ", dt='" + dt + '\'' +
                ", loginUtcTime=" + loginUtcTime +
                ", loginTs=" + loginTs +
                ", timeStamp=" + timeStamp +
                ", utcTime=" + utcTime +
                ", ibgSn='" + ibgSn + '\'' +
                ", deviceType=" + deviceType +
                ", protocolVer='" + protocolVer + '\'' +
                ", sysHdVersion=" + sysHdVersion +
                ", deviceVer=" + deviceVer +
                ", dataTableVer=" + dataTableVer +
                '}';
    }
}
