package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;


import com.alibaba.fastjson.JSONObject;

import java.io.Serializable;
import java.util.Map;

/**
 * @author soren.huang
 * @description 网关协议版本DTO
 * @date 2026-07-08
 */

public class IotGatewayProtocoVerDTO implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 设备id
     */
    private String gatewayId;

    /**
     * 硬件版本号,待完成
     */
    private Integer sysHdVersion;

    /**
     * 协议编号
     */
    private String protocolVer;

    /**
     * aws 版本号*
     */
    private String awsVersion;

    /**
     * 时区
     */
    private String zoneInfo;

    /**
     * NEM光伏使用DSP内置电表使能,0:不使能 1：使能*
     */
    private Integer dspNemPvEn;

    /**
     * 设备激活时间UTC**
     */
    private String activeTime;



    /**
     * 网关名称(站点、可自定义)
     */
    private String name;
    /**
     * 激活状态(0未激活 1已激活)
     */
    private Integer activeStatus;

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getSysHdVersion() {
        return sysHdVersion;
    }

    public void setSysHdVersion(Integer sysHdVersion) {
        this.sysHdVersion = sysHdVersion;
    }

    public String getProtocolVer() {
        return protocolVer;
    }

    public void setProtocolVer(String protocolVer) {
        this.protocolVer = protocolVer;
    }

    public String getAwsVersion() {
        return awsVersion;
    }

    public void setAwsVersion(String awsVersion) {
        this.awsVersion = awsVersion;
    }

    public String getZoneInfo() {
        return zoneInfo;
    }

    public void setZoneInfo(String zoneInfo) {
        this.zoneInfo = zoneInfo;
    }

    public void setDspNemPvEn(Integer dspNemPvEn) {
        this.dspNemPvEn = dspNemPvEn;
    }

    public Integer getDspNemPvEn() {
        return dspNemPvEn;
    }

    public String getActiveTime() {
        return activeTime;
    }

    public void setActiveTime(String activeTime) {
        this.activeTime = activeTime;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Integer getActiveStatus() {
        return activeStatus;
    }

    public void setActiveStatus(Integer activeStatus) {
        this.activeStatus = activeStatus;
    }

    @Override
    public String toString() {
        return "IotGatewayProtocoVerDTO{" +
                "gatewayId='" + gatewayId + '\'' +
                ", sysHdVersion=" + sysHdVersion +
                ", protocolVer='" + protocolVer + '\'' +
                ", awsVersion='" + awsVersion + '\'' +
                ", zoneInfo='" + zoneInfo + '\'' +
                ", dspNemPvEn=" + dspNemPvEn +
                ", activeTime='" + activeTime + '\'' +
                ", name='" + name + '\'' +
                ", activeStatus=" + activeStatus +
                '}';
    }

    public static IotGatewayProtocoVerDTO of(Map<String, String> gateway) {
        IotGatewayProtocoVerDTO bean = new IotGatewayProtocoVerDTO();
        bean.setGatewayId(gateway.get("id"));
        bean.setSysHdVersion(gateway.get("sys_hd_version") == null? -1: Integer.parseInt(gateway.get("sys_hd_version")));
        bean.setProtocolVer(gateway.get("protocol_ver"));
        bean.setAwsVersion(gateway.get("aws_version"));
        bean.setZoneInfo(gateway.get("zone_info"));
        bean.setDspNemPvEn(gateway.get("dsp_nem_pv_en") == null? null: Integer.parseInt(gateway.get("dsp_nem_pv_en")));
        bean.setActiveTime(gateway.get("active_time"));
        bean.setName(gateway.get("name"));
        bean.setActiveStatus(Integer.parseInt(gateway.get("active_status")));
        return bean;
    }
}
