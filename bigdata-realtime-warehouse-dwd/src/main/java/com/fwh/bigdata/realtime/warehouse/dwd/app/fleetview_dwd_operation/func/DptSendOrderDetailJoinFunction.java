package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimDptSendOrderBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdDptSendOrderDetailBean;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DPT 下发工单明细关联处理函数
 * <p>
 * 消费 ods_hes_rds_dpt_send_order_detail_si 的消息，关联:
 * <ul>
 *   <li>LEFT JOIN ods_hes_rds_dpt_send_order_si (o) ON d.order_id = o.id [广播流]</li>
 * </ul>
 * <p>
 * 输出关联后的宽表数据，写入 dwd_operation_dpt_send_order_detail_si
 */
public class DptSendOrderDetailJoinFunction 
        extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DptSendOrderDetailJoinFunction.class);

    /** DPT 下发工单主表广播状态描述符 */
    private final MapStateDescriptor<String, DimDptSendOrderBean> dptSendOrderStateDescriptor;

    public DptSendOrderDetailJoinFunction(
            MapStateDescriptor<String, DimDptSendOrderBean> dptSendOrderStateDescriptor) {
        this.dptSendOrderStateDescriptor = dptSendOrderStateDescriptor;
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
        Long orderId = data.getLong("order_id");
        String gatewayId = data.getString("gateway_id");
        String fhpName = data.getString("fhp_name");
        Long dptInfoId = data.getLong("dpt_info_id");
        Integer sendStatus = data.getInteger("send_status");
        String reason = data.getString("reason");
        String sendTime = data.getString("send_time");
        String createTime = data.getString("create_time");

        LOG.debug("Processing DPT send order detail, id={}, orderId={}, gatewayId={}", id, orderId, gatewayId);

        // 删除操作: 直接构建删除消息
        if ("d".equals(op)) {
            JSONObject deleteResult = new JSONObject();
            deleteResult.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", id);
            deleteResult.put("data", deleteData);
            out.collect(deleteResult.toJSONString());
            LOG.debug("Forwarding delete operation, id={}", id);
            return;
        }

        // ========== 1. 从广播状态查询 DPT 下发工单主表 ==========
        String orderNo = null;
        Integer dptType = null;
        String dptVersion = null;
        String perVersion = null;
        String financierTag = null;
        String orderCreateTime = null;

        if (orderId != null) {
            ReadOnlyBroadcastState<String, DimDptSendOrderBean> dptSendOrderState = 
                    ctx.getBroadcastState(dptSendOrderStateDescriptor);
            String orderCacheKey = DimDptSendOrderBean.buildCacheKey(orderId);
            DimDptSendOrderBean dimOrder = dptSendOrderState.get(orderCacheKey);

            if (dimOrder != null) {
                orderNo = dimOrder.getOrderNo();
                dptType = dimOrder.getDptType();
                dptVersion = dimOrder.getDptVersion();
                perVersion = dimOrder.getPerVersion();
                financierTag = dimOrder.getFinancierTag();
                orderCreateTime = dimOrder.getCreateTime();
                LOG.debug("Joined DPT send order dimension, orderId={}, orderNo={}, dptType={}", 
                        orderId, orderNo, dptType);
            } else {
                LOG.debug("DPT send order dimension not found in broadcast state, orderId={}", orderId);
            }
        }

        // ========== 2. 构建宽表数据 ==========
        DwdDptSendOrderDetailBean bean = new DwdDptSendOrderDetailBean();

        // 明细主键信息
        bean.setId(id);
        bean.setOrderId(orderId);

        // 退化订单主表字段
        bean.setOrderNo(orderNo);
        bean.setDptType(dptType);
        bean.setDptTypeDesc(DwdDptSendOrderDetailBean.computeDptTypeDesc(dptType));
        bean.setDptVersion(dptVersion);
        bean.setPerVersion(perVersion);
        bean.setFinancierTag(financierTag);

        // 设备信息
        bean.setGatewayId(gatewayId);
        bean.setFhpName(fhpName);
        bean.setDptInfoId(dptInfoId);

        // 下发状态
        bean.setSendStatus(sendStatus);
        bean.setSendStatusDesc(DwdDptSendOrderDetailBean.computeSendStatusDesc(sendStatus));

        // 失败原因
        bean.setReason(reason);

        // 时间字段
        bean.setSendTime(sendTime);
        bean.setCreateTime(createTime);
        bean.setOrderCreateTime(orderCreateTime);

        // ========== 3. 输出结果 ==========
        JSONObject outputMsg = new JSONObject();
        outputMsg.put("op", op);
        outputMsg.put("data", bean.toJsonObject());
        out.collect(outputMsg.toJSONString());

        LOG.info("Successfully joined DPT send order detail, id={}, orderId={}, orderNo={}, sendStatus={}", 
                id, orderId, orderNo, sendStatus);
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

        if (data == null || data.isEmpty()) {
            return;
        }

        // 处理 DPT 下发工单主表广播
        processDptSendOrderBroadcast(op, data, ctx);
    }

    /**
     * 处理 DPT 下发工单主表广播
     */
    private void processDptSendOrderBroadcast(String op, JSONObject data, Context ctx) throws Exception {
        Long id = data.getLong("id");
        if (id == null) {
            return;
        }

        BroadcastState<String, DimDptSendOrderBean> broadcastState = 
                ctx.getBroadcastState(dptSendOrderStateDescriptor);
        String cacheKey = DimDptSendOrderBean.buildCacheKey(id);

        if ("d".equals(op)) {
            broadcastState.remove(cacheKey);
            LOG.info("Removed DPT send order from broadcast state, id={}", id);
        } else {
            DimDptSendOrderBean bean = new DimDptSendOrderBean();
            bean.setId(id);
            bean.setOrderNo(data.getString("order_no"));
            bean.setDptType(data.getInteger("dpt_type"));
            bean.setDptVersion(data.getString("dpt_version"));
            bean.setPerVersion(data.getString("per_version"));
            bean.setFinancierTag(data.getString("financier_tag"));
            bean.setCreateTime(data.getString("create_time"));

            broadcastState.put(cacheKey, bean);
            LOG.info("Updated DPT send order in broadcast state, id={}, orderNo={}, dptType={}", 
                    id, bean.getOrderNo(), bean.getDptType());
        }
    }
}
