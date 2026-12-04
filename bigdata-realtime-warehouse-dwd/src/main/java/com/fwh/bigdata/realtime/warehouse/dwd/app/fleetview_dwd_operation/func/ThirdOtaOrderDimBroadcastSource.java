package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.HashMap;
import java.util.Map;

/**
 * 【DWD 层】Third OTA Order 明细 - 维表定时全量刷新 Source
 * <p>
 * 定时从 StarRocks 查询以下维表数据，广播到下游：
 * <ul>
 *   <li>third_ota_order: 第三方OTA订单主表（获取 firmware_type）</li>
 * </ul>
 * <p>
 * 只查询实际使用的字段，减少内存占用。
 */
@SuppressWarnings("deprecation")
public class ThirdOtaOrderDimBroadcastSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ThirdOtaOrderDimBroadcastSource.class);

    /** 维表名常量 */
    public static final String TABLE_THIRD_OTA_ORDER = "third_ota_order";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;
    private transient Connection connection;

    /**
     * @param envConfig         环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒），建议 60000 ~ 300000
     */
    public ThirdOtaOrderDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
        this.envConfig = envConfig;
        this.refreshIntervalMs = refreshIntervalMs;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(),
                envConfig.getStarrocksUsername(),
                envConfig.getStarrocksPassword());
        LOG.info("ThirdOtaOrderDimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allTables = new HashMap<>();

                // 加载 third_ota_order 数据 (key=id, value={firmware_type})
                Map<String, JSONObject> thirdOtaOrderData = loadThirdOtaOrderData();
                allTables.put(TABLE_THIRD_OTA_ORDER, thirdOtaOrderData);

                // 序列化并发送
                String jsonStr = JSON.toJSONString(allTables);
                ctx.collect(jsonStr);

                LOG.info("维表广播刷新完成: third_ota_order={} 行, JSON 大小={}KB",
                        thirdOtaOrderData.size(), jsonStr.length() / 1024);

            } catch (Exception e) {
                LOG.error("维表广播刷新失败", e);
                reconnect();
            }

            // 等待下一次刷新 (可中断)
            long slept = 0;
            while (running && slept < refreshIntervalMs) {
                long chunk = Math.min(1000L, refreshIntervalMs - slept);
                Thread.sleep(chunk);
                slept += chunk;
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

    @Override
    public void close() throws Exception {
        running = false;
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }

    /**
     * 加载 third_ota_order 数据
     * <p>
     * 只加载需要用到的字段: firmware_type
     * <p>
     * 返回: Map&lt;id, JSONObject{firmware_type}&gt;
     */
    private Map<String, JSONObject> loadThirdOtaOrderData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT id, firmware_type FROM ods_hes_rds_iot_third_ota_order_si WHERE id IS NOT NULL";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                Long id = rs.getLong("id");
                if (rs.wasNull()) continue;

                // 只存需要用到的字段
                JSONObject dim = new JSONObject();
                dim.put("firmware_type", rs.getObject("firmware_type"));

                result.put(String.valueOf(id), dim);
            }
        } catch (Exception e) {
            LOG.error("加载 third_ota_order 数据失败: {}", e.getMessage());
        }
        return result;
    }

    private void reconnect() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
        } catch (Exception ignored) {}

        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(),
                    envConfig.getStarrocksUsername(),
                    envConfig.getStarrocksPassword());
            LOG.info("StarRocks JDBC 重连成功");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC 重连失败", e);
        }
    }
}
