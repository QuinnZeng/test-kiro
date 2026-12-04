package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean.AlarmEventUnion;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * 解析 214 当前告警集合快照报文，展开 cur_alarm 数组为逐条 {@link AlarmEventUnion}。
 * <p>
 * cur_alarm 中的 alarmCode 为 10 进制整数，此处统一转换为 16 进制字符串，用于关联告警字典表。
 */
public class Parse214Function implements FlatMapFunction<Tuple2<String, String>, AlarmEventUnion> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(Parse214Function.class);

    /** 时间窗口下界（早于当前时间多少天忽略），可配置 */
    private final long pastLimitDays;
    /** 时间窗口上界（晚于当前时间多少天忽略），可配置 */
    private final long futureLimitDays;

    public Parse214Function() {
        this(DeviceTimeWindowFilter.DEFAULT_PAST_LIMIT_DAYS, DeviceTimeWindowFilter.DEFAULT_FUTURE_LIMIT_DAYS);
    }

    public Parse214Function(long pastLimitDays, long futureLimitDays) {
        this.pastLimitDays = pastLimitDays;
        this.futureLimitDays = futureLimitDays;
    }

    @Override
    public void flatMap(Tuple2<String, String> record, Collector<AlarmEventUnion> out) {
        String value = record.f1;
        if (value == null || value.isEmpty()) {
            return;
        }

        JSONObject json;
        try {
            json = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("[Parse214] JSON 解析失败，跳过: {}, error: {}", value, e.getMessage());
            return;
        }

        String gatewayId = json.getString("gateway_id");
        String deviceTime = json.getString("device_time");
        String processTime = json.getString("process_time");
        JSONArray curAlarm = json.getJSONArray("cur_alarm");

        if (gatewayId == null) {
            LOG.warn("[Parse214] gateway_id 缺失，跳过: {}", value);
            return;
        }
        // cur_alarm 为空数组或 NULL：当前无活跃告警，跳过该条数据（恢复由 CDC 流驱动）
        if (curAlarm == null || curAlarm.isEmpty()) {
            return;
        }

        // 按快照上报时间（device_time）校验，而非单条告警自身的产生时间：
        // 告警自身产生时间可能远早于当前时间（长期活跃告警），但只要快照本身是新鲜上报的就应正常处理；
        // 只有整条上报报文过旧/过未来（如 Kafka 重放的陈旧数据）才需要整体忽略。
        if (!DeviceTimeWindowFilter.isWithinValidRange(deviceTime, pastLimitDays, futureLimitDays)) {
            LOG.warn("[Parse214] 快照上报时间超出有效窗口，忽略: gatewayId={}, deviceTime={}", gatewayId, deviceTime);
            return;
        }

        // 收集本次快照全部告警编码（16 进制），供恢复检测对比使用
        List<String> allCodes = new ArrayList<>(curAlarm.size());
        for (int i = 0; i < curAlarm.size(); i++) {
            Integer alarmCodeDec = curAlarm.getJSONObject(i).getInteger("alarmCode");
            if (alarmCodeDec != null) {
                allCodes.add(Integer.toHexString(alarmCodeDec).toUpperCase());
            }
        }

        for (int i = 0; i < curAlarm.size(); i++) {
            JSONObject alarm = curAlarm.getJSONObject(i);
            Integer alarmCodeDec = alarm.getInteger("alarmCode");
            if (alarmCodeDec == null) {
                continue;
            }

            AlarmEventUnion event = new AlarmEventUnion();
            event.setSource("214");
            event.setOp("snapshot");
            event.setGatewayId(gatewayId);
            event.setAlarmEqSn(alarm.getString("alarmEqSn"));
            event.setAlarmCode(Integer.toHexString(alarmCodeDec).toUpperCase());
            event.setLevelNum(alarm.getInteger("level"));
            event.setAlarmTime(alarm.getString("time"));
            event.setDeviceTime(deviceTime);
            event.setProcessTime(processTime);
            event.setSnapshotAlarmCodes(allCodes);
            out.collect(event);
        }
    }
}
