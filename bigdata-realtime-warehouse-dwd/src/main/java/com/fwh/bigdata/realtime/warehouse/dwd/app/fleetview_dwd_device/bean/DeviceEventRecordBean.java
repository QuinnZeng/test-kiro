package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * 设备事件记录表（dwd_fleetview_device_event_record_si）
 * <p>
 * 每组事件对（开始/结束）输出一条记录，由 gateway_id + event_type + event_start_time 唯一标识，
 * 结束事件到达时通过 upsert 补全 event_end_time。
 */
public class DeviceEventRecordBean implements Serializable {

    private static final long serialVersionUID = 1L;

    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 事件类型：1=市电停电 2=EPO停机 3=风暴备电 4=固件升级 5=发电机投退 6=V2L输出过载 */
    @JSONField(name = "event_type")
    private Integer eventType;

    @JSONField(name = "event_start_time")
    private String eventStartTime;

    @JSONField(name = "event_end_time")
    private String eventEndTime;

    @JSONField(name = "process_time")
    private String processTime;

    public String getGatewayId() { return gatewayId; }
    public void setGatewayId(String gatewayId) { this.gatewayId = gatewayId; }

    public Integer getEventType() { return eventType; }
    public void setEventType(Integer eventType) { this.eventType = eventType; }

    public String getEventStartTime() { return eventStartTime; }
    public void setEventStartTime(String eventStartTime) { this.eventStartTime = eventStartTime; }

    public String getEventEndTime() { return eventEndTime; }
    public void setEventEndTime(String eventEndTime) { this.eventEndTime = eventEndTime; }

    public String getProcessTime() { return processTime; }
    public void setProcessTime(String processTime) { this.processTime = processTime; }
}
