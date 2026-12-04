package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 从不同 CDC topic 消息中提取触发 Tariff 重算的标识，emit 给下游 TariffRateProcessFunction。
 * <p>
 * emit 格式分两类：
 * <ul>
 *   <li>{@code "gatewayId|DIRECT"} — iot_tou_setting / iot_gateway_property_mode 变更，
 *       单设备直接变更，下游按 gatewayId 级别处理</li>
 *   <li>{@code "templateId|OLD"} 或 {@code "templateId|NEW"} — 模板相关表变更，
 *       下游按整个 template 批量处理该 template 下所有 gateway</li>
 * </ul>
 * <p>
 * 设计目标：不在此处反查 gateway_id，避免每条 CDC 消息都触发 StarRocks 查询；
 * 所有 StarRocks 查询集中在下游 {@link TariffRateProcessFunction} 的 onTimer 中批量完成。
 */
public class GatewayIdExtractFunction extends ProcessFunction<Tuple2<String, String>, String> {

    private static final Logger LOG = LoggerFactory.getLogger(GatewayIdExtractFunction.class);

    /** 直接路径标记：单 gateway 直接变更 */
    public static final String TYPE_DIRECT = "DIRECT";
    /** 旧模板路径标记 */
    public static final String TYPE_OLD = "OLD";
    /** 新模板路径标记 */
    public static final String TYPE_NEW = "NEW";

    public GatewayIdExtractFunction(EnvConfig envConfig) {
        // envConfig 暂不使用，保留构造参数保持接口兼容
    }

    @Override
    public void processElement(Tuple2<String, String> input, Context ctx, Collector<String> out) throws Exception {
        String topic = input.f0;
        String message = input.f1;

        try {
            JSONObject cdcData = JSON.parseObject(message);
            if (cdcData == null) {
                LOG.warn("[TARIFF-TRACE] topic={} 消息解析为 null，跳过", topic);
                return;
            }

            // [TRACE-1] 消息进入，打印 topic、op 和原始消息内容，确认消息是否到达及格式是否正确
            String opCheck = cdcData.getString("op");
            LOG.info("[TARIFF-TRACE][1-RECEIVED] topic={} op={} message={}", topic, opCheck, message);

            JSONObject data = extractDataFromCdc(cdcData);
            if (data == null) {
                // [TRACE-2] data 字段解析失败，打印消息结构帮助诊断
                LOG.warn("[TARIFF-TRACE][2-DATA-NULL] topic={} op={} 无法提取 data 字段, keys={}",
                        topic, opCheck, cdcData.keySet());
                return;
            }

            if (topic.contains("iot_tou_setting") || topic.contains("iot_gateway_property_mode")) {
                String op = cdcData.getString("op");
                if ("d".equals(op)) {
                    LOG.info("[TARIFF-TRACE][3-DELETE-SKIP] topic={} 收到 delete 操作，跳过重算", topic);
                    return;
                }
                String gatewayId = data.getString("gateway_id");
                // [TRACE-3] 打印 gateway_id，确认是否能正常提取
                LOG.info("[TARIFF-TRACE][3-GATEWAY] topic={} op={} gateway_id={}", topic, op, gatewayId);
                if (gatewayId != null && !gatewayId.isEmpty()) {
                    out.collect(gatewayId + "|" + TYPE_DIRECT);
                    LOG.info("[TARIFF-TRACE][4-EMIT] topic={} emit DIRECT gatewayId={}", topic, gatewayId);
                } else {
                    LOG.warn("[TARIFF-TRACE][3-GATEWAY-NULL] topic={} op={} gateway_id 为空，跳过", topic, op);
                }

            } else if (topic.contains("iot_tou_template_strategy_detail")
                    || topic.contains("iot_tou_new_template_strategy_detail")) {
                String strategyId = data.getString("strategy_id");
                if (strategyId == null || strategyId.isEmpty()) return;
                boolean isNew = topic.contains("new_template");
                emitTemplateIdByStrategyId(strategyId, isNew, out);

            } else if (topic.contains("iot_tou_template_strategy")
                    || topic.contains("iot_tou_new_template_strategy")) {
                String templateId = data.getString("template_id");
                if (templateId != null && !templateId.isEmpty()) {
                    boolean isNew = topic.contains("new_template");
                    out.collect(templateId + "|" + (isNew ? TYPE_NEW : TYPE_OLD));
                    LOG.debug("topic={} emit templateId={} isNew={}", topic, templateId, isNew);
                }

            } else if (topic.contains("iot_tou_new_template")) {
                String id = data.getString("id");
                if (id != null && !id.isEmpty()) {
                    out.collect(id + "|" + TYPE_NEW);
                    LOG.debug("topic={} emit new templateId={}", topic, id);
                }
            } else {
                // [TRACE-X] topic 不匹配任何已知规则
                LOG.warn("[TARIFF-TRACE][X-TOPIC-MISMATCH] topic={} 不匹配任何处理规则，跳过", topic);
            }
        } catch (Exception e) {
            LOG.warn("[TARIFF-TRACE][ERROR] 解析 CDC 消息失败, topic={}, error={}", topic, e.getMessage());
        }
    }

    /**
     * strategy_detail 变更路径：将 strategyId 透传给下游。
     */
    private void emitTemplateIdByStrategyId(String strategyId, boolean isNew, Collector<String> out) {
        String type = isNew ? "STRATEGY_NEW" : "STRATEGY_OLD";
        out.collect(strategyId + "|" + type);
        LOG.debug("emit strategyId={} type={}", strategyId, type);
    }

    private JSONObject extractDataFromCdc(JSONObject cdcData) {
        if (cdcData.containsKey("data") && cdcData.get("data") != null) {
            return cdcData.getJSONObject("data");
        }
        if (cdcData.containsKey("after") && cdcData.get("after") != null) {
            return cdcData.getJSONObject("after");
        }
        if (cdcData.containsKey("gateway_id") || cdcData.containsKey("id")) {
            return cdcData;
        }
        if (cdcData.containsKey("before") && cdcData.get("before") != null) {
            return cdcData.getJSONObject("before");
        }
        return null;
    }
}
