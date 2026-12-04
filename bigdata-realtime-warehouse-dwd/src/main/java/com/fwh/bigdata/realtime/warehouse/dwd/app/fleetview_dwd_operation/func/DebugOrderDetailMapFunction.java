package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdControlOrderDetailBean;

import org.apache.flink.api.common.functions.MapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 调试工单明细转换函数
 * <p>
 * 将 ods_hes_rds_iot_debug_order_detail_si 的数据转换为 DWD 宽表格式
 * <p>
 * 调试工单特点:
 * <ul>
 *   <li>无 company_id (设为 null)</li>
 *   <li>无回调信息 (所有回调字段设为 null)</li>
 *   <li>主键前缀为 debug_</li>
 * </ul>
 */
public class DebugOrderDetailMapFunction implements MapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DebugOrderDetailMapFunction.class);

    @Override
    public String map(String value) throws Exception {
        if (value == null || value.isEmpty()) {
            return null;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse JSON message: {}", value, e);
            return null;
        }

        if (message == null) {
            return null;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            LOG.debug("Skipping message with empty data, op={}", op);
            return null;
        }

        // 获取明细表字段
        Long id = data.getLong("id");
        Long orderId = data.getLong("order_id");
        String gatewayId = data.getString("gateway_id");
        String gatewayName = data.getString("gateway_name");
        Integer gatewayStatus = data.getInteger("gateway_status");
        Integer activatedStatus = data.getInteger("activated_status");
        String account = data.getString("account");
        String result = data.getString("result");
        String createTime = data.getString("create_time");

        LOG.debug("Processing debug order detail, id={}, orderId={}, gatewayId={}", id, orderId, gatewayId);

        // 构建主键
        String detailPk = "debug_" + id;

        // 删除操作: 直接构建删除消息
        if ("d".equals(op)) {
            JSONObject deleteResult = new JSONObject();
            deleteResult.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("detail_pk", detailPk);
            deleteResult.put("data", deleteData);
            LOG.debug("Forwarding delete operation, detailPk={}", detailPk);
            return deleteResult.toJSONString();
        }

        // 构建宽表数据 (调试工单无回调信息)
        DwdControlOrderDetailBean bean = new DwdControlOrderDetailBean();

        // 主键与来源标识
        bean.setDetailPk(detailPk);
        bean.setOrderSource("debug");

        // 工单主表字段 (调试工单无 company_id)
        bean.setOrderId(String.valueOf(orderId));
        bean.setCompanyId(null);

        // 明细表字段
        bean.setGatewayId(gatewayId);
        bean.setGatewayName(gatewayName);
        bean.setGatewayStatus(gatewayStatus);
        bean.setGatewayStatusDesc(DwdControlOrderDetailBean.computeGatewayStatusDesc(gatewayStatus));
        bean.setActivatedStatus(activatedStatus);
        bean.setAccount(account);
        bean.setResultJson(result);
        bean.setCreateTime(createTime);

        // 回调信息全部为 null (调试工单无回调)
        bean.setCallbackId(null);
        bean.setCallbackType(null);
        bean.setCallbackCategory(null);
        bean.setCallbackResult(null);
        bean.setCallbackResultDesc(null);
        bean.setCallbackStatus(null);
        bean.setCallbackStatusDesc(null);
        bean.setCallbackTime(null);

        // 输出结果
        JSONObject outputMsg = new JSONObject();
        outputMsg.put("op", op);
        outputMsg.put("data", bean.toJsonObject());

        LOG.info("Successfully processed debug order detail, detailPk={}, orderId={}", detailPk, orderId);
        return outputMsg.toJSONString();
    }
}
