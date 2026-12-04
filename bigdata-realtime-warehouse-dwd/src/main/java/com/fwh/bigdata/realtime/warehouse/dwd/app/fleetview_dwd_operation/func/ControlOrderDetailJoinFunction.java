package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdControlOrderDetailBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimControlCallbackBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimControlOrderBean;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 控制工单明细关联处理函数
 * <p>
 * 消费 ods_hes_rds_iot_control_order_detail_si 的消息，关联:
 * <ul>
 *   <li>LEFT JOIN ods_hes_rds_iot_control_order_si (o) ON d.order_id = o.id [广播流]</li>
 *   <li>LEFT JOIN ods_hes_rds_iot_control_callback_updates_si (cb) ON d.gateway_id = cb.gateway_id [广播流，取最新]</li>
 * </ul>
 * <p>
 * 输出关联后的宽表数据，写入 dwd_operation_control_order_detail_si
 */
public class ControlOrderDetailJoinFunction 
        extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ControlOrderDetailJoinFunction.class);

    /** 控制工单主表广播状态描述符 */
    private final MapStateDescriptor<String, DimControlOrderBean> controlOrderStateDescriptor;

    /** 控制回调广播状态描述符 */
    private final MapStateDescriptor<String, DimControlCallbackBean> callbackStateDescriptor;

    /** 侧输出标签: 控制工单主表更新 (用于合并两个广播流) */
    public static final OutputTag<String> CONTROL_ORDER_TAG = 
            new OutputTag<String>("control-order-broadcast") {};

    /** 侧输出标签: 控制回调更新 (用于合并两个广播流) */
    public static final OutputTag<String> CALLBACK_TAG = 
            new OutputTag<String>("callback-broadcast") {};

    public ControlOrderDetailJoinFunction(
            MapStateDescriptor<String, DimControlOrderBean> controlOrderStateDescriptor,
            MapStateDescriptor<String, DimControlCallbackBean> callbackStateDescriptor) {
        this.controlOrderStateDescriptor = controlOrderStateDescriptor;
        this.callbackStateDescriptor = callbackStateDescriptor;
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            return;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse JSON message: {}", value, e);
            return;
        }

        if (message == null) {
            return;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            LOG.debug("Skipping message with empty data, op={}", op);
            return;
        }

        // 获取明细表字段
        Long id = data.getLong("id");
        String orderId = data.getString("order_id");
        String gatewayId = data.getString("gateway_id");
        String gatewayName = data.getString("gateway_name");
        Integer gatewayStatus = data.getInteger("gateway_status");
        Integer activatedStatus = data.getInteger("activated_status");
        String account = data.getString("account");
        String result = data.getString("result");
        String createTime = data.getString("create_time");

        LOG.debug("Processing control order detail, id={}, orderId={}, gatewayId={}", id, orderId, gatewayId);

        // 构建主键
        String detailPk = "control_" + id;

        // 删除操作: 直接构建删除消息
        if ("d".equals(op)) {
            JSONObject deleteResult = new JSONObject();
            deleteResult.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("detail_pk", detailPk);
            deleteResult.put("data", deleteData);
            out.collect(deleteResult.toJSONString());
            LOG.debug("Forwarding delete operation, detailPk={}", detailPk);
            return;
        }

        // ========== 1. 从广播状态查询控制工单主表 ==========
        Long companyId = null;
        if (orderId != null && !orderId.isEmpty()) {
            ReadOnlyBroadcastState<String, DimControlOrderBean> controlOrderState = 
                    ctx.getBroadcastState(controlOrderStateDescriptor);
            String orderCacheKey = DimControlOrderBean.buildCacheKey(orderId);
            DimControlOrderBean dimOrder = controlOrderState.get(orderCacheKey);

            if (dimOrder != null) {
                companyId = dimOrder.getCompanyId();
                LOG.debug("Joined control order dimension, orderId={}, companyId={}", orderId, companyId);
            } else {
                LOG.debug("Control order dimension not found in broadcast state, orderId={}", orderId);
            }
        }

        // ========== 2. 从广播状态查询控制回调 (取最新) ==========
        DimControlCallbackBean latestCallback = null;
        if (gatewayId != null && !gatewayId.isEmpty()) {
            ReadOnlyBroadcastState<String, DimControlCallbackBean> callbackState = 
                    ctx.getBroadcastState(callbackStateDescriptor);
            String callbackCacheKey = DimControlCallbackBean.buildCacheKey(gatewayId);
            latestCallback = callbackState.get(callbackCacheKey);

            if (latestCallback != null) {
                LOG.debug("Joined callback dimension, gatewayId={}, callbackId={}, creationTime={}", 
                        gatewayId, latestCallback.getId(), latestCallback.getCreationTime());
            } else {
                LOG.debug("Callback dimension not found in broadcast state, gatewayId={}", gatewayId);
            }
        }

        // ========== 3. 构建宽表数据 ==========
        DwdControlOrderDetailBean bean = new DwdControlOrderDetailBean();

        // 主键与来源标识
        bean.setDetailPk(detailPk);
        bean.setOrderSource("control");

        // 工单主表字段
        bean.setOrderId(orderId);
        bean.setCompanyId(companyId);

        // 明细表字段
        bean.setGatewayId(gatewayId);
        bean.setGatewayName(gatewayName);
        bean.setGatewayStatus(gatewayStatus);
        bean.setGatewayStatusDesc(DwdControlOrderDetailBean.computeGatewayStatusDesc(gatewayStatus));
        bean.setActivatedStatus(activatedStatus);
        bean.setAccount(account);
        bean.setResultJson(result);
        bean.setCreateTime(createTime);

        // 回调信息 (如果有)
        if (latestCallback != null) {
            bean.setCallbackId(latestCallback.getId());
            bean.setCallbackType(latestCallback.getType());
            bean.setCallbackCategory(DwdControlOrderDetailBean.computeCallbackCategory(latestCallback.getType()));
            bean.setCallbackResult(latestCallback.getResult());
            bean.setCallbackResultDesc(DwdControlOrderDetailBean.computeCallbackResultDesc(latestCallback.getResult()));
            bean.setCallbackStatus(latestCallback.getStatus());
            bean.setCallbackStatusDesc(DwdControlOrderDetailBean.computeCallbackStatusDesc(latestCallback.getStatus()));
            bean.setCallbackTime(latestCallback.getCreationTime());
        }

        // ========== 4. 输出结果 ==========
        JSONObject outputMsg = new JSONObject();
        outputMsg.put("op", op);
        outputMsg.put("data", bean.toJsonObject());
        out.collect(outputMsg.toJSONString());

        LOG.info("Successfully joined control order detail, detailPk={}, orderId={}, companyId={}, callbackId={}", 
                detailPk, orderId, companyId, latestCallback != null ? latestCallback.getId() : null);
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            return;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse broadcast JSON message: {}", value, e);
            return;
        }

        if (message == null) {
            return;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        String sourceType = message.getString("source_type"); // 标识广播来源

        if (data == null || data.isEmpty()) {
            return;
        }

        // 根据 source_type 处理不同的广播流
        if ("control_order".equals(sourceType)) {
            processControlOrderBroadcast(op, data, ctx);
        } else if ("callback".equals(sourceType)) {
            processCallbackBroadcast(op, data, ctx);
        } else {
            LOG.warn("Unknown broadcast source type: {}", sourceType);
        }
    }

    /**
     * 处理控制工单主表广播
     */
    private void processControlOrderBroadcast(String op, JSONObject data, Context ctx) throws Exception {
        String id = data.getString("id");
        if (id == null || id.isEmpty()) {
            return;
        }

        BroadcastState<String, DimControlOrderBean> broadcastState = 
                ctx.getBroadcastState(controlOrderStateDescriptor);
        String cacheKey = DimControlOrderBean.buildCacheKey(id);

        if ("d".equals(op)) {
            broadcastState.remove(cacheKey);
            LOG.info("Removed control order from broadcast state, id={}", id);
        } else {
            DimControlOrderBean bean = new DimControlOrderBean();
            bean.setId(id);
            bean.setCompanyId(data.getLong("company_id"));
            bean.setStatus(data.getInteger("status"));
            bean.setCreateTime(data.getString("create_time"));

            broadcastState.put(cacheKey, bean);
            LOG.info("Updated control order in broadcast state, id={}, companyId={}", id, bean.getCompanyId());
        }
    }

    /**
     * 处理控制回调广播
     * <p>
     * 特殊处理: 按 gateway_id 只保留 creation_time 最新的一条
     */
    private void processCallbackBroadcast(String op, JSONObject data, Context ctx) throws Exception {
        String gatewayId = data.getString("gateway_id");
        if (gatewayId == null || gatewayId.isEmpty()) {
            return;
        }

        BroadcastState<String, DimControlCallbackBean> broadcastState = 
                ctx.getBroadcastState(callbackStateDescriptor);
        String cacheKey = DimControlCallbackBean.buildCacheKey(gatewayId);

        if ("d".equals(op)) {
            // 删除操作: 直接删除 (实际场景中可能需要更复杂的处理)
            broadcastState.remove(cacheKey);
            LOG.info("Removed callback from broadcast state, gatewayId={}", gatewayId);
        } else {
            DimControlCallbackBean newBean = new DimControlCallbackBean();
            newBean.setId(data.getLong("id"));
            newBean.setGatewayId(gatewayId);
            newBean.setType(data.getString("type"));
            newBean.setResult(data.getInteger("result"));
            newBean.setStatus(data.getInteger("status"));
            newBean.setCreationTime(data.getString("creation_time"));

            // 检查是否已有更新的回调
            DimControlCallbackBean existingBean = broadcastState.get(cacheKey);
            if (existingBean == null) {
                broadcastState.put(cacheKey, newBean);
                LOG.info("Added callback to broadcast state, gatewayId={}, callbackId={}, creationTime={}", 
                        gatewayId, newBean.getId(), newBean.getCreationTime());
            } else {
                // 比较 creation_time，只保留最新的
                String existingTime = existingBean.getCreationTime();
                String newTime = newBean.getCreationTime();

                if (existingTime == null || (newTime != null && newTime.compareTo(existingTime) >= 0)) {
                    broadcastState.put(cacheKey, newBean);
                    LOG.info("Updated callback in broadcast state (newer), gatewayId={}, callbackId={}, creationTime={}", 
                            gatewayId, newBean.getId(), newBean.getCreationTime());
                } else {
                    LOG.debug("Skipping older callback, gatewayId={}, existingTime={}, newTime={}", 
                            gatewayId, existingTime, newTime);
                }
            }
        }
    }
}
