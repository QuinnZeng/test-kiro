package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimErrorCodeBean;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * DWD 固件订单明细关联处理函数
 * <p>
 * 消费 ods_hes_rds_iot_firmware_order_detail_si 的消息，关联:
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_hes_rds_iot_firmware_order_si (获取订单信息)</li>
 *   <li>广播流 Broadcast State: ods_hes_rds_error_code_dic_si (错误码字典)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从数据库加载 firmware_order 到本地缓存</li>
 *   <li>processElement(): 从本地缓存和广播状态查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，更新本地缓存或 Broadcast State</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_operation_firmware_order_detail_si
 */
public class DwdFirmwareOrderDetailJoinFunction 
        extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DwdFirmwareOrderDetailJoinFunction.class);

    private final EnvConfig envConfig;
    private final MapStateDescriptor<String, DimErrorCodeBean> errorCodeStateDescriptor;

    /** 维表本地缓存广播状态描述符（用于接收 FirmwareOrderDimBroadcastSource 的数据） */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("firmware-order-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: firmware_order (key=id, value={order_no, name, version, company_id}) */
    private transient Map<String, JSONObject> firmwareOrderLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public DwdFirmwareOrderDetailJoinFunction(
            EnvConfig envConfig,
            MapStateDescriptor<String, DimErrorCodeBean> errorCodeStateDescriptor) {
        this.envConfig = envConfig;
        this.errorCodeStateDescriptor = errorCodeStateDescriptor;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        firmwareOrderLocalCache = loadFirmwareOrderDataWithRetry();
        LOG.info("冷启动维表加载完成: firmware_order={} 行", firmwareOrderLocalCache.size());
    }

    /**
     * 冷启动加载 firmware_order 数据（带重试）
     */
    private Map<String, JSONObject> loadFirmwareOrderDataWithRetry() throws Exception {
        String sql = "SELECT id, order_no, name, version, company_id " +
                "FROM ods_hes_rds_iot_firmware_order_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            // 只保留需要的字段
                            JSONObject dim = new JSONObject();
                            dim.put("order_no", row.getString("order_no"));
                            dim.put("name", row.getString("name"));
                            dim.put("version", row.getString("version"));
                            dim.put("company_id", row.get("company_id"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 firmware_order 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 firmware_order 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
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

        // 删除操作直接透传
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            out.collect(result.toJSONString());
            LOG.debug("Forwarding delete operation, id={}", data.getLong("id"));
            return;
        }

        // 提取主表字段
        Long id = data.getLong("id");
        Long orderId = data.getLong("order_id");
        String gatewayId = data.getString("gateway_id");
        Integer gatewayStatus = data.getInteger("gateway_status");
        Integer result = data.getInteger("result");
        String errCode = data.getString("err_code");
        Integer optType = data.getInteger("opt_type");
        Integer releaseEnv = data.getInteger("release_env");
        String upgradeTime = data.getString("upgrade_time");
        String createTime = data.getString("create_time");
        String updateTime = data.getString("turnover_time");

        LOG.debug("Processing firmware order detail, id={}, orderId={}, errCode={}", id, orderId, errCode);

        // ========== 1. 本地缓存关联: firmware_order ==========
        JSONObject dimFirmwareOrder = orderId != null 
                ? firmwareOrderLocalCache.get(String.valueOf(orderId)) : null;
        
        String orderNo = null;
        String firmwareName = null;
        String firmwareVersion = null;
        Long companyId = null;

        if (dimFirmwareOrder != null) {
            orderNo = dimFirmwareOrder.getString("order_no");
            firmwareName = dimFirmwareOrder.getString("name");
            firmwareVersion = dimFirmwareOrder.getString("version");
            companyId = dimFirmwareOrder.getLong("company_id");
            LOG.debug("本地缓存关联 firmware_order: orderId={}, orderNo={}", orderId, orderNo);
        } else {
            LOG.warn("Firmware order dimension not found in local cache, orderId={}", orderId);
        }

        // ========== 2. 广播状态关联: error_code_dic ==========
        String errDesc = null;
        if (errCode != null && !errCode.isEmpty()) {
            ReadOnlyBroadcastState<String, DimErrorCodeBean> broadcastState = 
                    ctx.getBroadcastState(errorCodeStateDescriptor);
            // JOIN 条件: d.err_code = e.err_code AND e.type = 1
            String cacheKey = DimErrorCodeBean.buildCacheKey(errCode, 1);
            DimErrorCodeBean dimErrorCode = broadcastState.get(cacheKey);

            if (dimErrorCode != null) {
                errDesc = dimErrorCode.getErrMsgZh();
                LOG.debug("Joined error code dimension from broadcast, errCode={}, errDesc={}", 
                        errCode, errDesc);
            } else {
                LOG.debug("Error code dimension not found in broadcast state, errCode={}, type=1", errCode);
            }
        }

        // ========== 3. 计算派生字段 ==========
        String gatewayStatusDesc = computeGatewayStatusDesc(gatewayStatus);
        String resultDesc = computeResultDesc(result);

        // ========== 4. 构建宽表数据 ==========
        JSONObject joinedData = new JSONObject();

        // 主表字段
        joinedData.put("id", id);
        joinedData.put("order_id", orderId);
        joinedData.put("gateway_id", gatewayId);
        joinedData.put("gateway_status", gatewayStatus);
        joinedData.put("result", result);
        joinedData.put("err_code", errCode);
        joinedData.put("opt_type", optType);
        joinedData.put("release_env", releaseEnv);
        joinedData.put("upgrade_time", upgradeTime);
        joinedData.put("create_time", createTime);
        joinedData.put("update_time", updateTime);

        // 维度表字段 (firmware_order - 本地缓存)
        joinedData.put("order_no", orderNo);
        joinedData.put("firmware_name", firmwareName);
        joinedData.put("firmware_version", firmwareVersion);
        joinedData.put("company_id", companyId);

        // 维度表字段 (error_code_dic - 广播状态)
        joinedData.put("err_desc", errDesc);

        // 派生字段
        joinedData.put("gateway_status_desc", gatewayStatusDesc);
        joinedData.put("result_desc", resultDesc);

        // ========== 5. 输出结果 ==========
        JSONObject outputMsg = new JSONObject();
        outputMsg.put("op", op);
        outputMsg.put("data", joinedData);
        out.collect(outputMsg.toJSONString());

        LOG.debug("Successfully joined firmware order detail, id={}, orderId={}, orderNo={}, result={}", 
                id, orderId, orderNo, resultDesc);
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            return;
        }

        // 尝试解析为维表本地缓存广播数据
        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});
            
            if (newData != null && !newData.isEmpty()) {
                // 这是来自 FirmwareOrderDimBroadcastSource 的数据，更新本地缓存

                // 更新 firmware_order 本地缓存
                Map<String, JSONObject> newFirmwareOrderData = newData.get(FirmwareOrderDimBroadcastSource.TABLE_FIRMWARE_ORDER);
                if (newFirmwareOrderData != null && !newFirmwareOrderData.isEmpty()) {
                    firmwareOrderLocalCache = newFirmwareOrderData;
                    LOG.info("广播刷新 firmware_order 本地缓存: {} 行", newFirmwareOrderData.size());
                }
                return;
            }
        } catch (Exception e) {
            // 不是维表缓存数据，继续尝试解析为 error_code_dic 广播流
        }

        // 处理错误码字典的广播数据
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

        String errCode = data.getString("err_code");
        Integer type = data.getInteger("type");

        // 只处理 type = 1 (固件升级错误码)
        if (type == null || type != 1) {
            LOG.debug("Skipping error code with type != 1, errCode={}, type={}", errCode, type);
            return;
        }

        BroadcastState<String, DimErrorCodeBean> broadcastState = 
                ctx.getBroadcastState(errorCodeStateDescriptor);
        String cacheKey = DimErrorCodeBean.buildCacheKey(errCode, type);

        if ("d".equals(op)) {
            // 删除操作
            broadcastState.remove(cacheKey);
            LOG.info("Removed error code from broadcast state, errCode={}, type={}", errCode, type);
        } else {
            // 新增/更新操作
            DimErrorCodeBean errorCodeBean = new DimErrorCodeBean();
            errorCodeBean.setErrCode(errCode);
            errorCodeBean.setType(type);
            errorCodeBean.setErrMsgZh(data.getString("err_msg_zh"));
            errorCodeBean.setErrMsgEn(data.getString("err_msg_en"));

            broadcastState.put(cacheKey, errorCodeBean);
            LOG.debug("Updated error code in broadcast state, errCode={}, type={}, errMsgZh={}", 
                    errCode, type, errorCodeBean.getErrMsgZh());
        }
    }

    // ==================== 计算方法 ====================

    /**
     * 计算网关状态描述
     */
    private String computeGatewayStatusDesc(Integer gatewayStatus) {
        if (gatewayStatus == null) {
            return null;
        }
        switch (gatewayStatus) {
            case 0: return "离线";
            case 1: return "正常";
            case 2: return "告警";
            case 3: return "故障";
            default: return null;
        }
    }

    /**
     * 计算升级结果描述
     */
    private String computeResultDesc(Integer result) {
        if (result == null) {
            return "其他";
        }
        switch (result) {
            case 0: return "待升级";
            case 1: return "升级中";
            case 2: return "升级成功";
            case 3: return "升级失败";
            case 4: return "升级超时";
            default: return "其他";
        }
    }

    @Override
    public void close() throws Exception {
        if (firmwareOrderLocalCache != null) {
            firmwareOrderLocalCache.clear();
        }
    }
}
