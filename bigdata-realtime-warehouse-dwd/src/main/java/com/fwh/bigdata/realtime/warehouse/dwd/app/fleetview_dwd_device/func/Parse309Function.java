package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * 解析 309 设备事件推送报文，并过滤出 6 组事件对涉及的有效 event 值。
 * <p>
 * 输入: Tuple2(sourceName, message) —— 来自 {@code getLayeredKafkaSourceWithHeaderFilterAndSourceTag}
 * 输出: 解析后的 JSONObject（仅保留有效事件）
 */
public class Parse309Function implements FlatMapFunction<Tuple2<String, String>, JSONObject> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(Parse309Function.class);

    /** 6 组事件对涉及的有效 event 值 */
    private static final Set<Integer> VALID_EVENTS = new HashSet<>(Arrays.asList(
            1, 2, 6, 7, 10, 11, 12, 13, 22, 23, 41, 42));

    /** 时间窗口下界（早于当前时间多少天忽略），可配置 */
    private final long pastLimitDays;
    /** 时间窗口上界（晚于当前时间多少天忽略），可配置 */
    private final long futureLimitDays;

    public Parse309Function() {
        this(DeviceTimeWindowFilter.DEFAULT_PAST_LIMIT_DAYS, DeviceTimeWindowFilter.DEFAULT_FUTURE_LIMIT_DAYS);
    }

    public Parse309Function(long pastLimitDays, long futureLimitDays) {
        this.pastLimitDays = pastLimitDays;
        this.futureLimitDays = futureLimitDays;
    }

    @Override
    public void flatMap(Tuple2<String, String> record, Collector<JSONObject> out) {
        String value = record.f1;
        if (value == null || value.isEmpty()) {
            LOG.warn("[Parse309] 收到空消息，跳过");
            return;
        }

        JSONObject json;
        try {
            json = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("[Parse309] JSON 解析失败，跳过: {}, error: {}", value, e.getMessage());
            return;
        }

        String gatewayId = json.getString("gateway_id");
        Integer event = json.getInteger("event");
        if (gatewayId == null || event == null) {
            LOG.warn("[Parse309] 关键字段缺失(gateway_id/event)，跳过: {}", value);
            return;
        }

        // 非 6 组事件对涉及的事件，忽略（不更新状态）
        if (!VALID_EVENTS.contains(event)) {
            return;
        }

        // 设备时间早于当前时间 2 天或晚于当前时间 33 天，直接忽略
        String deviceTime = json.getString("device_time");
        if (!DeviceTimeWindowFilter.isWithinValidRange(deviceTime, pastLimitDays, futureLimitDays)) {
            LOG.warn("[Parse309] 设备时间超出有效窗口，忽略: gatewayId={}, deviceTime={}", gatewayId, deviceTime);
            return;
        }

        out.collect(json);
    }
}
