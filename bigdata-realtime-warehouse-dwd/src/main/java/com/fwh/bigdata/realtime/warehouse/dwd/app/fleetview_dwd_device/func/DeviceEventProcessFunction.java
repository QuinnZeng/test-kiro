package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean.DeviceEventLatestStatusBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean.DeviceEventRecordBean;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * 设备事件处理函数：按 gateway_id 维护 6 组事件对的最新状态，并输出事件记录。
 * <p>
 * 主输出：设备事件最新状态（{@link DeviceEventLatestStatusBean}，每次事件到达即输出一次最新快照）<br>
 * 侧输出：设备事件记录（{@link #EVENT_RECORD_TAG}，开始/结束事件配对后输出）
 */
public class DeviceEventProcessFunction extends KeyedProcessFunction<String, JSONObject, String> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DeviceEventProcessFunction.class);

    public static final OutputTag<String> EVENT_RECORD_TAG =
            new OutputTag<String>("event-record") {
                @Serial
                private static final long serialVersionUID = 1L;
            };

    /** 待配对开始时间 State TTL：7 天 */
    private static final long PENDING_START_TIME_TTL_MS = 7L * 24 * 60 * 60 * 1000;

    /** 309 event → {eventType, isStart(1=开始/0=结束)} */
    private static final Map<Integer, int[]> EVENT_PAIR_MAP = new HashMap<>();
    static {
        EVENT_PAIR_MAP.put(1, new int[]{1, 1});   // 市电停电 → 开始
        EVENT_PAIR_MAP.put(2, new int[]{1, 0});   // 市电恢复 → 结束
        EVENT_PAIR_MAP.put(6, new int[]{2, 1});   // EPO 停机 → 开始
        EVENT_PAIR_MAP.put(7, new int[]{2, 0});   // EPO 解除 → 结束
        EVENT_PAIR_MAP.put(10, new int[]{3, 1});  // 风暴备电开始
        EVENT_PAIR_MAP.put(11, new int[]{3, 0});  // 风暴备电结束
        EVENT_PAIR_MAP.put(12, new int[]{4, 1});  // 固件升级开始
        EVENT_PAIR_MAP.put(13, new int[]{4, 0});  // 固件升级结束
        EVENT_PAIR_MAP.put(22, new int[]{5, 1});  // 启动发电机
        EVENT_PAIR_MAP.put(23, new int[]{5, 0});  // 停止发电机
        EVENT_PAIR_MAP.put(41, new int[]{6, 1});  // V2L 过载告警
        EVENT_PAIR_MAP.put(42, new int[]{6, 0});  // V2L 过载退出
    }

    /** 每台设备的事件最新状态 */
    private transient ValueState<DeviceEventLatestStatusBean> latestStatusState;
    /** 每台设备各事件类型待配对的开始时间 */
    private transient MapState<Integer, String> pendingStartTimeState;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        latestStatusState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("device-event-latest-status",
                        TypeInformation.of(DeviceEventLatestStatusBean.class)));

        MapStateDescriptor<Integer, String> pendingDesc = new MapStateDescriptor<>(
                "device-event-pending-start-time",
                TypeInformation.of(Integer.class), TypeInformation.of(String.class));
        StateTtlConfig ttlConfig = StateTtlConfig
                .newBuilder(Duration.ofMillis(PENDING_START_TIME_TTL_MS))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .build();
        pendingDesc.enableTimeToLive(ttlConfig);
        pendingStartTimeState = getRuntimeContext().getMapState(pendingDesc);
    }

    @Override
    public void processElement(JSONObject value, Context ctx, Collector<String> out) throws Exception {
        Integer event = value.getInteger("event");
        String gatewayId = value.getString("gateway_id");
        String deviceTime = value.getString("device_time");
        String processTime = value.getString("process_time");

        int[] pair = EVENT_PAIR_MAP.get(event);
        if (pair == null) {
            return;
        }
        int eventType = pair[0];
        boolean isStart = pair[1] == 1;

        // 结束事件但状态中没有保存对应的开始事件：说明开始事件缺失（如作业重启、迟到过滤等），
        // 该结束事件无法配对，直接忽略，不更新最新状态也不输出事件记录
        String startTime = isStart ? null : pendingStartTimeState.get(eventType);
        if (!isStart && startTime == null) {
            LOG.warn("[DeviceEvent] 收到结束事件但状态中无匹配的开始事件，忽略: gatewayId={}, eventType={}", gatewayId, eventType);
            return;
        }

        // 1. 更新事件最新状态并输出快照
        DeviceEventLatestStatusBean status = latestStatusState.value();
        if (status == null) {
            status = new DeviceEventLatestStatusBean();
            status.setGatewayId(gatewayId);
        }
        updateLatestStatus(status, eventType, isStart, deviceTime, processTime);
        latestStatusState.update(status);
        out.collect(JSON.toJSONString(status));

        // 2. 输出事件记录（侧输出）
        DeviceEventRecordBean record = new DeviceEventRecordBean();
        record.setGatewayId(gatewayId);
        record.setEventType(eventType);
        record.setProcessTime(processTime);
        if (isStart) {
            record.setEventStartTime(deviceTime);
            pendingStartTimeState.put(eventType, deviceTime);
        } else {
            record.setEventStartTime(startTime);
            record.setEventEndTime(deviceTime);
            pendingStartTimeState.remove(eventType);
        }
        ctx.output(EVENT_RECORD_TAG, JSON.toJSONString(record));
    }

    /**
     * 根据事件类型更新最新状态中对应的标志位与时间字段
     */
    private void updateLatestStatus(DeviceEventLatestStatusBean status, int eventType, boolean isStart,
                                     String deviceTime, String processTime) {
        int flag = isStart ? 1 : 2;
        switch (eventType) {
            case 1:
                status.setIsPowerOutage(flag);
                if (isStart) {
                    status.setPowerOutageTime(deviceTime);
                } else {
                    status.setPowerRestoreTime(deviceTime);
                }
                break;
            case 2:
                status.setIsEpo(flag);
                if (isStart) {
                    status.setEpoStartTime(deviceTime);
                } else {
                    status.setEpoReleaseTime(deviceTime);
                }
                break;
            case 3:
                status.setIsStormBackup(flag);
                if (isStart) {
                    status.setStormStartTime(deviceTime);
                } else {
                    status.setStormEndTime(deviceTime);
                }
                break;
            case 4:
                status.setIsFirmwareUpgrade(flag);
                if (isStart) {
                    status.setFirmwareStartTime(deviceTime);
                } else {
                    status.setFirmwareEndTime(deviceTime);
                }
                break;
            case 5:
                status.setIsGeneratorStarted(flag);
                if (isStart) {
                    status.setGeneratorStartTime(deviceTime);
                } else {
                    status.setGeneratorStopTime(deviceTime);
                }
                break;
            case 6:
                status.setIsV2lOverload(flag);
                if (isStart) {
                    status.setV2lOverloadStartTime(deviceTime);
                } else {
                    status.setV2lOverloadEndTime(deviceTime);
                }
                break;
            default:
                break;
        }
        status.setProcessTime(processTime);
    }
}
