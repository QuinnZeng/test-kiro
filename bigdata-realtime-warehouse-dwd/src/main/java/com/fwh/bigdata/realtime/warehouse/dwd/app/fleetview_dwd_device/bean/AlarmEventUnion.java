package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean;

import java.io.Serializable;
import java.util.List;

/**
 * 统一告警事件：214 当前告警集合快照与实时告警 CDC 两路数据流解析后的中间结构。
 * <p>
 * source=214 时表示由 214 报文 cur_alarm 数组展开而来的一条告警；
 * source=CDC 时表示 ods_hes_rds_iot_gateway_current_alarm_si 的一条 CDC 变更记录。
 */
public class AlarmEventUnion implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 来源标识："214" / "CDC" */
    private String source;
    /** 214 固定为 "snapshot"；CDC 为 c/u/d/r */
    private String op;
    private String gatewayId;
    /** 告警设备编号 */
    private String alarmEqSn;
    /** 告警编码（16 进制字符串，已完成进制转换） */
    private String alarmCode;
    /** 告警等级（数字：1/2/3） */
    private Integer levelNum;
    /** 告警产生时间（设备本地时间） */
    private String alarmTime;
    /** 设备上报本地时间（仅 214 有效） */
    private String deviceTime;
    /** UTC 处理时间 */
    private String processTime;
    /** 214 快照本次上报的全部告警编码（用于对比检测恢复） */
    private List<String> snapshotAlarmCodes;

    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }

    public String getOp() { return op; }
    public void setOp(String op) { this.op = op; }

    public String getGatewayId() { return gatewayId; }
    public void setGatewayId(String gatewayId) { this.gatewayId = gatewayId; }

    public String getAlarmEqSn() { return alarmEqSn; }
    public void setAlarmEqSn(String alarmEqSn) { this.alarmEqSn = alarmEqSn; }

    public String getAlarmCode() { return alarmCode; }
    public void setAlarmCode(String alarmCode) { this.alarmCode = alarmCode; }

    public Integer getLevelNum() { return levelNum; }
    public void setLevelNum(Integer levelNum) { this.levelNum = levelNum; }

    public String getAlarmTime() { return alarmTime; }
    public void setAlarmTime(String alarmTime) { this.alarmTime = alarmTime; }

    public String getDeviceTime() { return deviceTime; }
    public void setDeviceTime(String deviceTime) { this.deviceTime = deviceTime; }

    public String getProcessTime() { return processTime; }
    public void setProcessTime(String processTime) { this.processTime = processTime; }

    public List<String> getSnapshotAlarmCodes() { return snapshotAlarmCodes; }
    public void setSnapshotAlarmCodes(List<String> snapshotAlarmCodes) { this.snapshotAlarmCodes = snapshotAlarmCodes; }
}
