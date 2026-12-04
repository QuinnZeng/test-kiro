package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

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
 * 【DWD 层】终端用户明细 - 维表定时全量刷新 Source
 * <p>
 * 定时从 StarRocks 查询以下维表数据，广播到下游：
 * <ul>
 *   <li>iot_gateway 聚合（按 account 分组，获取设备数、安装商、分销商信息）</li>
 *   <li>ter_app_deviceinfo 最新一条（按 email 分组，获取APP设备信息）</li>
 * </ul>
 * <p>
 * 只查询实际使用的字段，减少内存占用。
 */
@SuppressWarnings("deprecation")
public class UserDetailDimBroadcastSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(UserDetailDimBroadcastSource.class);

    /** 维表名常量 */
    public static final String TABLE_GATEWAY = "gateway";
    public static final String TABLE_APP_DEVICE = "app_device";

    /** 单表最大缓存条数 */
    public static final int MAX_CACHE_SIZE = 100_000;

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;
    private transient Connection connection;

    /**
     * @param envConfig         环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒），建议 60000 ~ 300000
     */
    public UserDetailDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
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
        LOG.info("UserDetailDimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                // 1. 加载 iot_gateway 聚合数据
                Map<String, JSONObject> gatewayData = loadGatewayAggData();
                LOG.info("加载 iot_gateway 数据完成: {} 行", gatewayData.size());

                // 2. 加载 ter_app_deviceinfo 最新数据
                Map<String, JSONObject> appDeviceData = loadAppDeviceLatestData();
                LOG.info("加载 ter_app_deviceinfo 数据完成: {} 行", appDeviceData.size());

                // 3. 分别发送 gateway 和 app_device 数据
                // 直接发送带标签的格式，避免在 Job 中二次封装导致 JSON 字符串嵌套
                // 3.1 发送 gateway 数据
                if (!gatewayData.isEmpty()) {
                    JSONObject gwWrapper = new JSONObject();
                    gwWrapper.put("table", TABLE_GATEWAY);
                    gwWrapper.put("data", gatewayData);
                    ctx.collect(gwWrapper.toJSONString());
                    LOG.info("广播 gateway 数据: {} 行", gatewayData.size());
                }

                // 3.2 发送 app_device 数据
                if (!appDeviceData.isEmpty()) {
                    JSONObject appWrapper = new JSONObject();
                    appWrapper.put("table", TABLE_APP_DEVICE);
                    appWrapper.put("data", appDeviceData);
                    ctx.collect(appWrapper.toJSONString());
                    LOG.info("广播 app_device 数据: {} 行", appDeviceData.size());
                }

                LOG.info("维表广播刷新完成: gateway={} 行, app_device={} 行",
                        gatewayData.size(), appDeviceData.size());

            } catch (Exception e) {
                LOG.error("维表广播刷新失败", e);
                reconnect();
            }

            // 等待下一次刷新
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
     * 加载 iot_gateway 聚合数据
     * <p>
     * SQL: SELECT account, COUNT(*) AS device_count, 
     *             MAX(installer_id) AS installer_id, MAX(installer_name) AS installer_name,
     *             MAX(distributor_id) AS distributor_id, MAX(distributor_name) AS distributor_name
     *      FROM ods_hes_rds_iot_gateway_si 
     *      WHERE account IS NOT NULL AND account != ''
     *      GROUP BY account
     *      LIMIT 100000
     * <p>
     * 返回: Map&lt;account, JSONObject{device_count, installer_id, installer_name, distributor_id, distributor_name}&gt;
     */
    private Map<String, JSONObject> loadGatewayAggData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT " +
                "account, " +
                "COUNT(*) AS device_count, " +
                "MAX(installer_id) AS installer_id, " +
                "MAX(installer_name) AS installer_name, " +
                "MAX(distributor_id) AS distributor_id, " +
                "MAX(distributor_name) AS distributor_name " +
                "FROM ods_hes_rds_iot_gateway_si " +
                "WHERE account IS NOT NULL AND account != '' " +
                "GROUP BY account " +
                "LIMIT " + MAX_CACHE_SIZE;

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String account = rs.getString("account");
                if (account == null || account.isEmpty()) continue;

                JSONObject dim = new JSONObject();
                dim.put("device_count", rs.getInt("device_count"));
                dim.put("installer_id", rs.getObject("installer_id"));
                dim.put("installer_name", rs.getString("installer_name"));
                dim.put("distributor_id", rs.getObject("distributor_id"));
                dim.put("distributor_name", rs.getString("distributor_name"));

                result.put(account, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 iot_gateway 聚合数据失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 加载 ter_app_deviceinfo 最新数据（每个 email 取 update_time 最大的一条）
     * <p>
     * SQL: SELECT email, software_version, opt_device, opt_system_version, update_time
     *      FROM (
     *          SELECT email, software_version, opt_device, opt_system_version, update_time,
     *                 ROW_NUMBER() OVER (PARTITION BY email ORDER BY update_time DESC) AS rn
     *          FROM ods_hes_rds_ter_app_deviceinfo_si
     *          WHERE email IS NOT NULL AND email != ''
     *      ) t WHERE rn = 1
     *      LIMIT 100000
     * <p>
     * 返回: Map&lt;email, JSONObject{software_version, opt_device, opt_system_version, update_time}&gt;
     */
    private Map<String, JSONObject> loadAppDeviceLatestData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT email, software_version, opt_device, opt_system_version, update_time " +
                "FROM ( " +
                "    SELECT email, software_version, opt_device, opt_system_version, update_time, " +
                "           ROW_NUMBER() OVER (PARTITION BY email ORDER BY update_time DESC) AS rn " +
                "    FROM ods_hes_rds_ter_app_deviceinfo_si " +
                "    WHERE email IS NOT NULL AND email != '' " +
                ") t WHERE rn = 1 " +
                "LIMIT " + MAX_CACHE_SIZE;

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String email = rs.getString("email");
                if (email == null || email.isEmpty()) continue;

                JSONObject dim = new JSONObject();
                dim.put("software_version", rs.getString("software_version"));
                dim.put("opt_device", rs.getString("opt_device"));
                dim.put("opt_system_version", rs.getString("opt_system_version"));
                dim.put("update_time", rs.getString("update_time"));

                result.put(email, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 ter_app_deviceinfo 最新数据失败: {}", e.getMessage());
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
