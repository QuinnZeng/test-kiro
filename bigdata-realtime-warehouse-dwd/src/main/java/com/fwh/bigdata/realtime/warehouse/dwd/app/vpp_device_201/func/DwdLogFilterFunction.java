package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_device_201.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 广播过滤函数：
 * 主流：bigdata_protocol_201_flat 数据（全部为 cmdType=201），筛选 gatewayId 在广播状态中的数据
 * 广播流：ods_hes_rds_program_device_unify_si 数据，缓存 gateway_id 到状态
 */
public class DwdLogFilterFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DwdLogFilterFunction.class);

    private final MapStateDescriptor<String, Boolean> gatewayStateDesc;

    public DwdLogFilterFunction(MapStateDescriptor<String, Boolean> gatewayStateDesc) {
        this.gatewayStateDesc = gatewayStateDesc;
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject logData = JSON.parseObject(value);
        if (logData == null) return;

        // 筛选 gatewayId 在广播状态中
        String gatewayId = logData.getString("gatewayId");
        if (gatewayId == null || gatewayId.isEmpty()) return;

        ReadOnlyBroadcastState<String, Boolean> broadcastState = ctx.getBroadcastState(gatewayStateDesc);
        Boolean exists = broadcastState.get(gatewayId);
        if (exists != null && exists) {
            logData.remove("deviceLocalTime");
            out.collect(logData.toJSONString());
        }
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        BroadcastState<String, Boolean> broadcastState = ctx.getBroadcastState(gatewayStateDesc);

        if ("d".equals(op)) {
            JSONObject before = message.getJSONObject("before");
            if (before != null) {
                String gatewayId = before.getString("gateway_id");
                if (gatewayId != null && !gatewayId.isEmpty()) {
                    broadcastState.remove(gatewayId);
                    LOG.info("移除 gateway_id: {}", gatewayId);
                }
            }
        } else {
            if (data != null) {
                String gatewayId = data.getString("gateway_id");
                if (gatewayId != null && !gatewayId.isEmpty()) {
                    broadcastState.put(gatewayId, true);
                }
            }
        }
    }
}
