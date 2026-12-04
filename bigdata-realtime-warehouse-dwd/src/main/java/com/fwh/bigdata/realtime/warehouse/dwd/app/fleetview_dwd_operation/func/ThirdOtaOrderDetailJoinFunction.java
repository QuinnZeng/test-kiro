package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdThirdOtaOrderDetailBean;

import org.apache.flink.api.common.state.MapStateDescriptor;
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
 * 第三方OTA订单明细关联处理函数
 * <p>
 * 消费 ods_hes_rds_iot_third_ota_order_detail_si 的消息，关联:
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_hes_rds_iot_third_ota_order_si (获取 firmware_type)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从数据库加载 third_ota_order 到本地缓存</li>
 *   <li>processElement(): 从本地缓存查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，替换本地缓存</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据，格式: {"op":"c/u/d", "data":{...}}
 */
public class ThirdOtaOrderDetailJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ThirdOtaOrderDetailJoinFunction.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存广播状态描述符（用于接收 ThirdOtaOrderDimBroadcastSource 的数据） */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("third-ota-order-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: third_ota_order (key=id, value={firmware_type}) */
    private transient Map<String, JSONObject> thirdOtaOrderLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public ThirdOtaOrderDetailJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        thirdOtaOrderLocalCache = loadThirdOtaOrderDataWithRetry();
        LOG.info("冷启动维表加载完成: third_ota_order={} 行", thirdOtaOrderLocalCache.size());
    }

    /**
     * 冷启动加载 third_ota_order 数据（带重试）
     */
    private Map<String, JSONObject> loadThirdOtaOrderDataWithRetry() throws Exception {
        String sql = "SELECT id, firmware_type FROM ods_hes_rds_iot_third_ota_order_si WHERE id IS NOT NULL";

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
                            dim.put("firmware_type", row.get("firmware_type"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 third_ota_order 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 third_ota_order 数据重试耗尽，使用空缓存启动");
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

        // 提取明细表字段
        Long id = data.getLong("id");
        Long orderId = data.getLong("order_id");
        String gatewayId = data.getString("gateway_id");
        String deviceSn = data.getString("device_sn");
        String initialVersion = data.getString("initial_version");
        String targetVersion = data.getString("target_version");
        Integer upgradeStatus = data.getInteger("upgrade_status");
        String upgradeStatusReason = data.getString("upgrade_status_reason");
        String createTime = data.getString("create_time");

        LOG.debug("Processing third OTA order detail, id={}, orderId={}, deviceSn={}", id, orderId, deviceSn);

        // 构建主键
        String detailPk = "third_ota_" + id;

        // 删除操作: 直接构建删除消息
        if ("d".equals(op)) {
            JSONObject deleteResult = new JSONObject();
            deleteResult.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("detail_pk", detailPk);
            deleteResult.put("data", deleteData);
            LOG.debug("Forwarding delete operation, detailPk={}", detailPk);
            out.collect(deleteResult.toJSONString());
            return;
        }

        // ========== 1. 本地缓存关联: third_ota_order ==========
        Integer firmwareType = null;
        if (orderId != null) {
            JSONObject dimOrder = thirdOtaOrderLocalCache.get(String.valueOf(orderId));
            if (dimOrder != null) {
                firmwareType = dimOrder.getInteger("firmware_type");
                LOG.debug("本地缓存关联 third_ota_order: orderId={}, firmwareType={}", orderId, firmwareType);
            } else {
                LOG.warn("Third OTA order dimension not found in local cache, orderId={}", orderId);
            }
        }

        // ========== 2. 构建宽表数据 ==========
        DwdThirdOtaOrderDetailBean bean = new DwdThirdOtaOrderDetailBean();

        // 主键与来源标识
        bean.setDetailPk(detailPk);
        bean.setOtaSource("third_ota");

        // 订单字段
        bean.setOrderId(orderId);
        bean.setGatewayId(gatewayId);
        bean.setDeviceSn(deviceSn);

        // 维度表字段
        bean.setDeviceType(firmwareType);
        bean.setDeviceTypeDesc(DwdThirdOtaOrderDetailBean.computeThirdOtaDeviceTypeDesc(firmwareType));

        // 版本信息
        bean.setCurrentVersion(initialVersion);
        bean.setTargetVersion(targetVersion);

        // 状态信息
        bean.setStatus(upgradeStatus != null ? String.valueOf(upgradeStatus) : null);
        bean.setStatusDesc(DwdThirdOtaOrderDetailBean.computeThirdOtaStatusDesc(upgradeStatus));

        // 错误码与时间
        bean.setErrorCode(upgradeStatusReason);
        bean.setCreateTime(createTime);

        // ========== 3. 输出结果 ==========
        JSONObject outputMsg = new JSONObject();
        outputMsg.put("op", op);
        outputMsg.put("data", bean.toJsonObject());

        LOG.debug("Successfully joined third OTA order detail, detailPk={}, orderId={}, firmwareType={}, status={}", 
                detailPk, orderId, firmwareType, bean.getStatusDesc());

        out.collect(outputMsg.toJSONString());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});
            
            if (newData == null) return;

            // 更新 third_ota_order 本地缓存
            Map<String, JSONObject> newOrderData = newData.get(ThirdOtaOrderDimBroadcastSource.TABLE_THIRD_OTA_ORDER);
            if (newOrderData != null && !newOrderData.isEmpty()) {
                thirdOtaOrderLocalCache = newOrderData;  // 直接替换整个缓存
                LOG.info("广播刷新 third_ota_order 本地缓存: {} 行", newOrderData.size());
            }
        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (thirdOtaOrderLocalCache != null) {
            thirdOtaOrderLocalCache.clear();
        }
    }
}
