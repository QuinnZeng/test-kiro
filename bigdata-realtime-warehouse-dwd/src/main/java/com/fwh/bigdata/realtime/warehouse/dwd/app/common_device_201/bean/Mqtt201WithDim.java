package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;

import java.io.Serial;
import java.io.Serializable;
import java.util.Map;

/**
 * 扩展维度后的201数据实体
 *
 * @author soren.huang
 */
public class Mqtt201WithDim implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;
    private Mqtt mqtt;
    private String gatewayId;
    private Integer rtgMaxWh;
    private String zoneInfo;
    private Map<String, String> gateway;
    private Map<String, String> touSetting;
    private Map<String, String> eDispatch;
    private boolean repairFlag;
    private Integer cmdType;
    /** 209数据文件名（209数据特有） */
    private String usrRtFile;

    public Mqtt201WithDim() {
    }

    public Mqtt201WithDim(Mqtt mqtt, String gatewayId, Integer rtgMaxWh, String zoneInfo, Map<String, String> gateway,
                          Map<String, String> touSetting, Map<String, String> eDispatch, Integer cmdType) {
        this.mqtt = mqtt;
        this.gatewayId = gatewayId;
        this.rtgMaxWh = rtgMaxWh;
        this.zoneInfo = zoneInfo;
        this.gateway = gateway;
        this.touSetting = touSetting;
        this.eDispatch = eDispatch;
        this.repairFlag = false;
        this.cmdType = cmdType;
    }

    public Mqtt getMqtt() {
        return mqtt;
    }

    public void setMqtt(Mqtt mqtt) {
        this.mqtt = mqtt;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getRtgMaxWh() {
        return rtgMaxWh;
    }

    public void setRtgMaxWh(Integer rtgMaxWh) {
        this.rtgMaxWh = rtgMaxWh;
    }

    public String getZoneInfo() {
        return zoneInfo;
    }

    public void setZoneInfo(String zoneInfo) {
        this.zoneInfo = zoneInfo;
    }

    public Map<String, String> getGateway() {
        return gateway;
    }

    public void setGateway(Map<String, String> gateway) {
        this.gateway = gateway;
    }

    public Map<String, String> getTouSetting() {
        return touSetting;
    }

    public void setTouSetting(Map<String, String> touSetting) {
        this.touSetting = touSetting;
    }

    public Map<String, String> getEDispatch() {
        return eDispatch;
    }

    public void setEDispatch(Map<String, String> eDispatch) {
        this.eDispatch = eDispatch;
    }

    public boolean isRepairFlag() {
        return repairFlag;
    }

    public void setRepairFlag(boolean repairFlag) {
        this.repairFlag = repairFlag;
    }

    public Integer getCmdType() {
        return cmdType;
    }

    public void setCmdType(Integer cmdType) {
        this.cmdType = cmdType;
    }

    public String getUsrRtFile() {
        return usrRtFile;
    }

    public void setUsrRtFile(String usrRtFile) {
        this.usrRtFile = usrRtFile;
    }

    @Override
    public String toString() {
        return "Mqtt201WithDim{" +
                "mqtt=" + mqtt +
                ", gatewayId='" + gatewayId + '\'' +
                ", rtgMaxWh=" + rtgMaxWh +
                ", zoneInfo='" + zoneInfo + '\'' +
                ", gateway=" + gateway +
                ", touSetting=" + touSetting +
                ", eDispatch=" + eDispatch +
                ", repairFlag=" + repairFlag +
                ", cmdType=" + cmdType +
                ", usrRtFile='" + usrRtFile + '\'' +
                '}';
    }
}
