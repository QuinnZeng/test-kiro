package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 消息明细合并 Job - 维表广播数据源
 * <p>
 * 定时从 StarRocks 加载以下维表全量数据并广播:
 * <ul>
 *   <li>ter_user: 用户信息 (共享)</li>
 *   <li>iot_gateway: 设备信息 (PushMessage 专用)</li>
 *   <li>message: 消息内容 (SystemMessage 专用)</li>
 * </ul>
 */
public class MessageDimBroadcastSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(MessageDimBroadcastSource.class);

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;

    /** 维表名称常量 */
    public static final String TABLE_TER_USER = "ter_user";
    public static final String TABLE_IOT_GATEWAY = "iot_gateway";
    public static final String TABLE_MESSAGE = "message";

    public MessageDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
        this.envConfig = envConfig;
        this.refreshIntervalMs = refreshIntervalMs;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        LOG.info("MessageDimBroadcastSource started, refresh interval: {}ms", refreshIntervalMs);

        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allData = new HashMap<>();

                // 1. 加载 ter_user
                Map<String, JSONObject> userData = loadTerUserData();
                if (!userData.isEmpty()) {
                    allData.put(TABLE_TER_USER, userData);
                }

                // 2. 加载 iot_gateway
                Map<String, JSONObject> gatewayData = loadGatewayData();
                if (!gatewayData.isEmpty()) {
                    allData.put(TABLE_IOT_GATEWAY, gatewayData);
                }

                // 3. 加载 message
                Map<String, JSONObject> messageData = loadMessageData();
                if (!messageData.isEmpty()) {
                    allData.put(TABLE_MESSAGE, messageData);
                }

                // 广播数据
                if (!allData.isEmpty()) {
                    String jsonData = JSON.toJSONString(allData);
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(jsonData);
                    }
                    LOG.info("Broadcast dimension data: ter_user={}, iot_gateway={}, message={}",
                            userData.size(), gatewayData.size(), messageData.size());
                }

            } catch (Exception e) {
                LOG.error("Failed to load dimension data", e);
            }

            // 等待下次刷新
            Thread.sleep(refreshIntervalMs);
        }
    }

    /**
     * 加载 ter_user 数据
     */
    private Map<String, JSONObject> loadTerUserData() {
        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    JSONObject dim = new JSONObject();
                    dim.put("account", row.getString("account"));
                    result.put(String.valueOf(id), dim);
                }
            }
            return result;
        } catch (Exception e) {
            LOG.error("Failed to load ter_user data", e);
            return new HashMap<>();
        }
    }

    /**
     * 加载 iot_gateway 数据
     */
    private Map<String, JSONObject> loadGatewayData() {
        String sql = "SELECT id, installer_id, installer_name FROM ods_hes_rds_iot_gateway_si WHERE id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    JSONObject dim = new JSONObject();
                    dim.put("installer_id", row.get("installer_id"));
                    dim.put("installer_name", row.getString("installer_name"));
                    result.put(String.valueOf(id), dim);
                }
            }
            return result;
        } catch (Exception e) {
            LOG.error("Failed to load iot_gateway data", e);
            return new HashMap<>();
        }
    }

    /**
     * 加载 message 数据
     */
    private Map<String, JSONObject> loadMessageData() {
        String sql = "SELECT id, msg_name, msg_title, msg_content, url, priority, allow_close, created_time, expire_time " +
                "FROM ods_hes_rds_message_si WHERE id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    JSONObject dim = new JSONObject();
                    dim.put("msg_name", row.getString("msg_name"));
                    dim.put("msg_title", row.getString("msg_title"));
                    dim.put("msg_content", row.getString("msg_content"));
                    dim.put("url", row.getString("url"));
                    dim.put("priority", row.get("priority"));
                    dim.put("allow_close", row.get("allow_close"));
                    dim.put("created_time", row.getString("created_time"));
                    dim.put("expire_time", row.getString("expire_time"));
                    result.put(String.valueOf(id), dim);
                }
            }
            return result;
        } catch (Exception e) {
            LOG.error("Failed to load message data", e);
            return new HashMap<>();
        }
    }

    @Override
    public void cancel() {
        running = false;
        LOG.info("MessageDimBroadcastSource cancelled");
    }
}
