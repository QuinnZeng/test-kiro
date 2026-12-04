package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * 设备事件最新状态表（dwd_fleetview_device_event_latest_status_si）
 * <p>
 * 按 gateway_id 维护 6 组事件对（市电停电/恢复、EPO 停机/解除、风暴备电、固件升级、
 * 发电机投退、V2L 输出过载）的最新状态与时间戳，每台设备仅保留一条最新快照。
 */
public class DeviceEventLatestStatusBean implements Serializable {

    private static final long serialVersionUID = 1L;

    @JSONField(name = "gateway_id")
    private String gatewayId;

    @JSONField(name = "is_power_outage")
    private Integer isPowerOutage;
    @JSONField(name = "power_outage_time")
    private String powerOutageTime;
    @JSONField(name = "power_restore_time")
    private String powerRestoreTime;

    @JSONField(name = "is_epo")
    private Integer isEpo;
    @JSONField(name = "epo_start_time")
    private String epoStartTime;
    @JSONField(name = "epo_release_time")
    private String epoReleaseTime;

    @JSONField(name = "is_storm_backup")
    private Integer isStormBackup;
    @JSONField(name = "storm_start_time")
    private String stormStartTime;
    @JSONField(name = "storm_end_time")
    private String stormEndTime;

    @JSONField(name = "is_firmware_upgrade")
    private Integer isFirmwareUpgrade;
    @JSONField(name = "firmware_start_time")
    private String firmwareStartTime;
    @JSONField(name = "firmware_end_time")
    private String firmwareEndTime;

    @JSONField(name = "is_generator_started")
    private Integer isGeneratorStarted;
    @JSONField(name = "generator_start_time")
    private String generatorStartTime;
    @JSONField(name = "generator_stop_time")
    private String generatorStopTime;

    @JSONField(name = "is_v2l_overload")
    private Integer isV2lOverload;
    @JSONField(name = "v2l_overload_start_time")
    private String v2lOverloadStartTime;
    @JSONField(name = "v2l_overload_end_time")
    private String v2lOverloadEndTime;

    @JSONField(name = "process_time")
    private String processTime;

    public String getGatewayId() { return gatewayId; }
    public void setGatewayId(String gatewayId) { this.gatewayId = gatewayId; }

    public Integer getIsPowerOutage() { return isPowerOutage; }
    public void setIsPowerOutage(Integer isPowerOutage) { this.isPowerOutage = isPowerOutage; }

    public String getPowerOutageTime() { return powerOutageTime; }
    public void setPowerOutageTime(String powerOutageTime) { this.powerOutageTime = powerOutageTime; }

    public String getPowerRestoreTime() { return powerRestoreTime; }
    public void setPowerRestoreTime(String powerRestoreTime) { this.powerRestoreTime = powerRestoreTime; }

    public Integer getIsEpo() { return isEpo; }
    public void setIsEpo(Integer isEpo) { this.isEpo = isEpo; }

    public String getEpoStartTime() { return epoStartTime; }
    public void setEpoStartTime(String epoStartTime) { this.epoStartTime = epoStartTime; }

    public String getEpoReleaseTime() { return epoReleaseTime; }
    public void setEpoReleaseTime(String epoReleaseTime) { this.epoReleaseTime = epoReleaseTime; }

    public Integer getIsStormBackup() { return isStormBackup; }
    public void setIsStormBackup(Integer isStormBackup) { this.isStormBackup = isStormBackup; }

    public String getStormStartTime() { return stormStartTime; }
    public void setStormStartTime(String stormStartTime) { this.stormStartTime = stormStartTime; }

    public String getStormEndTime() { return stormEndTime; }
    public void setStormEndTime(String stormEndTime) { this.stormEndTime = stormEndTime; }

    public Integer getIsFirmwareUpgrade() { return isFirmwareUpgrade; }
    public void setIsFirmwareUpgrade(Integer isFirmwareUpgrade) { this.isFirmwareUpgrade = isFirmwareUpgrade; }

    public String getFirmwareStartTime() { return firmwareStartTime; }
    public void setFirmwareStartTime(String firmwareStartTime) { this.firmwareStartTime = firmwareStartTime; }

    public String getFirmwareEndTime() { return firmwareEndTime; }
    public void setFirmwareEndTime(String firmwareEndTime) { this.firmwareEndTime = firmwareEndTime; }

    public Integer getIsGeneratorStarted() { return isGeneratorStarted; }
    public void setIsGeneratorStarted(Integer isGeneratorStarted) { this.isGeneratorStarted = isGeneratorStarted; }

    public String getGeneratorStartTime() { return generatorStartTime; }
    public void setGeneratorStartTime(String generatorStartTime) { this.generatorStartTime = generatorStartTime; }

    public String getGeneratorStopTime() { return generatorStopTime; }
    public void setGeneratorStopTime(String generatorStopTime) { this.generatorStopTime = generatorStopTime; }

    public Integer getIsV2lOverload() { return isV2lOverload; }
    public void setIsV2lOverload(Integer isV2lOverload) { this.isV2lOverload = isV2lOverload; }

    public String getV2lOverloadStartTime() { return v2lOverloadStartTime; }
    public void setV2lOverloadStartTime(String v2lOverloadStartTime) { this.v2lOverloadStartTime = v2lOverloadStartTime; }

    public String getV2lOverloadEndTime() { return v2lOverloadEndTime; }
    public void setV2lOverloadEndTime(String v2lOverloadEndTime) { this.v2lOverloadEndTime = v2lOverloadEndTime; }

    public String getProcessTime() { return processTime; }
    public void setProcessTime(String processTime) { this.processTime = processTime; }
}
