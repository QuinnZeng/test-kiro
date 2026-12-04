package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean.AlarmEventUnion;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.time.Instant;

/**
 * 解析实时告警 CDC 数据（ods_hes_rds_iot_gateway_current_alarm_si），
 * 提取 op + data 转换为统一的 {@link AlarmEventUnion}。
 * <p>
 * CDC 消息格式: {"op":"c/u/d/r", "data":{...}, "before":{...}}
 * <p>
 * CDC 数据不受 {@link DeviceTimeWindowFilter} 时间窗口限制：CDC 是业务库变更的实时同步，
 * 其 time/create_time 字段反映的是告警本身的产生时间而非本次变更的新鲜度，不能作为忽略依据。
 */
public class ParseCdcFunction implements FlatMapFunction<Tuple2<String, String>, AlarmEventUnion> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ParseCdcFunction.class);

    @Override
    public void flatMap(Tuple2<String, String> record, Collector<AlarmEventUnion> out) {
        String value = record.f1;
        if (value == null || value.isEmpty()) {
            LOG.warn("[ParseCdc] 收到空消息，跳过");
            return;
        }

        JSONObject cdc;
        try {
            cdc = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("[ParseCdc] CDC 解析失败，跳过: {}, error: {}", value, e.getMessage());
            return;
        }

        String op = cdc.getString("op");
        JSONObject data = cdc.getJSONObject("data");
        // delete 时 data 可能为空，取 before
        if (data == null || data.isEmpty()) {
            data = cdc.getJSONObject("before");
        }
        if (data == null) {
            LOG.warn("[ParseCdc] data/before 均为空，跳过: {}", value);
            return;
        }

        // is_duplicate=1 为重复数据，过滤
        Integer isDuplicate = data.getInteger("is_duplicate");
        if (isDuplicate != null && isDuplicate == 1) {
            return;
        }

        String gatewayId = data.getString("gateway_id");
        String alarmCode = data.getString("alarm_code");
        if (gatewayId == null || alarmCode == null) {
            LOG.warn("[ParseCdc] 关键字段缺失(gateway_id/alarm_code)，跳过: {}", value);
            return;
        }

        String alarmTime = data.getString("time");
        if (alarmTime == null) {
            alarmTime = data.getString("create_time");
        }

        AlarmEventUnion event = new AlarmEventUnion();
        event.setSource("CDC");
        event.setOp(op);
        event.setGatewayId(gatewayId);
        event.setAlarmEqSn(data.getString("alarm_eq_sn"));
        event.setAlarmCode(alarmCode); // 已是 16 进制字符串，无需转换
        event.setLevelNum(data.getInteger("level"));
        event.setAlarmTime(alarmTime);
        event.setProcessTime(Instant.now().toString());
        out.collect(event);
    }
}
