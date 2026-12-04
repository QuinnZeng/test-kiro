package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean;

import java.io.Serializable;

/**
 * 当前活跃告警的状态记录（MapState value），用于告警恢复时回溯其产生时间。
 */
public class AlarmActiveRecord implements Serializable {

    private static final long serialVersionUID = 1L;

    private String alarmCode;
    /** 告警产生时间（设备本地时间） */
    private String startTime;
    /** 告警设备编号 */
    private String alarmEqSn;

    public AlarmActiveRecord() {
    }

    public AlarmActiveRecord(String alarmCode, String startTime, String alarmEqSn) {
        this.alarmCode = alarmCode;
        this.startTime = startTime;
        this.alarmEqSn = alarmEqSn;
    }

    public String getAlarmCode() { return alarmCode; }
    public void setAlarmCode(String alarmCode) { this.alarmCode = alarmCode; }

    public String getStartTime() { return startTime; }
    public void setStartTime(String startTime) { this.startTime = startTime; }

    public String getAlarmEqSn() { return alarmEqSn; }
    public void setAlarmEqSn(String alarmEqSn) { this.alarmEqSn = alarmEqSn; }
}
