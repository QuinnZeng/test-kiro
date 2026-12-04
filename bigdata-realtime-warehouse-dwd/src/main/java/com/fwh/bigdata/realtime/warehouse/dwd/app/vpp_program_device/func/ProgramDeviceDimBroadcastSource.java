package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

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
 * VPP Program Device 维表定时全量刷新 Source
 * <p>
 * 定时从 StarRocks 查询以下维表数据，广播到下游：
 * <ul>
 *   <li>iot_gateway: 网关表（获取 zone_info, site, sys_hd_version 等）</li>
 *   <li>program_device_cap: 设备容量表（获取充放电功率、电池信息等）</li>
 * </ul>
 * <p>
 * 注意：program_unify 数据量小于 10K，保留在 JoinFunction 中冷启动预热。
 * <p>
 * 只查询实际使用的字段，减少内存占用。
 */
@SuppressWarnings("deprecation")
public class ProgramDeviceDimBroadcastSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ProgramDeviceDimBroadcastSource.class);

    /** 维表名常量 */
    public static final String TABLE_IOT_GATEWAY = "iot_gateway";
    public static final String TABLE_PROGRAM_DEVICE_CAP = "program_device_cap";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;
    private transient Connection connection;

    /**
     * @param envConfig         环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒），建议 60000 ~ 300000
     */
    public ProgramDeviceDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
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
        LOG.info("ProgramDeviceDimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allTables = new HashMap<>();

                // 1. 加载 iot_gateway 数据
                Map<String, JSONObject> gatewayData = loadGatewayData();
                allTables.put(TABLE_IOT_GATEWAY, gatewayData);

                // 2. 加载 program_device_cap 数据
                Map<String, JSONObject> capData = loadProgramDeviceCapData();
                allTables.put(TABLE_PROGRAM_DEVICE_CAP, capData);

                // 3. 序列化并发送
                String jsonStr = JSON.toJSONString(allTables);
                ctx.collect(jsonStr);

                LOG.info("维表广播刷新完成: iot_gateway={} 行, program_device_cap={} 行, JSON 大小={}KB",
                        gatewayData.size(), capData.size(), jsonStr.length() / 1024);

            } catch (Exception e) {
                LOG.error("维表广播刷新失败", e);
                reconnect();
            }

            // 等待下一次刷新（可中断）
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
     * 加载 iot_gateway 数据
     * <p>
     * 只加载需要用到的字段: zone_info, site, sys_hd_version, post_code, country, country_id,
     * province, province_id, longitude, latitude, on_line_time
     * <p>
     * 返回: Map&lt;id, JSONObject&gt;
     */
    private Map<String, JSONObject> loadGatewayData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT id, zone_info, site, sys_hd_version, post_code, country, country_id, " +
                "province, province_id, longitude, latitude, on_line_time " +
                "FROM ods_hes_rds_iot_gateway_si WHERE id IS NOT NULL";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String id = rs.getString("id");
                if (id == null || id.isEmpty()) continue;

                JSONObject dim = new JSONObject();
                dim.put("zone_info", rs.getString("zone_info"));
                dim.put("site", rs.getString("site"));
                dim.put("sys_hd_version", rs.getString("sys_hd_version"));
                dim.put("zip_code", rs.getString("post_code"));  // 注意：数据库字段是 post_code，输出字段是 zip_code
                dim.put("country", rs.getString("country"));
                dim.put("country_id", rs.getString("country_id"));
                dim.put("province", rs.getString("province"));
                dim.put("province_id", rs.getString("province_id"));
                dim.put("longitude", rs.getString("longitude"));
                dim.put("latitude", rs.getString("latitude"));
                dim.put("on_line_time", rs.getString("on_line_time"));

                result.put(id, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 iot_gateway 数据失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 加载 program_device_cap 数据
     * <p>
     * 只加载需要用到的字段: rtg_max_charge_rate_w, rtg_max_discharge_rate_w, rtg_max_wh,
     * battery_sn_list, battery_setting_discharge_list, battery_rated_cap_list
     * <p>
     * 注意：此表的关联键是 gateway_id，不是 id
     * <p>
     * 返回: Map&lt;gateway_id, JSONObject&gt;
     */
    private Map<String, JSONObject> loadProgramDeviceCapData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT gateway_id, rtg_max_charge_rate_w, rtg_max_discharge_rate_w, rtg_max_wh, " +
                "battery_sn_list, battery_setting_discharge_list, battery_rated_cap_list " +
                "FROM ods_hes_rds_program_device_cap_si WHERE gateway_id IS NOT NULL";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String gatewayId = rs.getString("gateway_id");
                if (gatewayId == null || gatewayId.isEmpty()) continue;

                JSONObject dim = new JSONObject();
                dim.put("rtg_max_charge_rate_w", rs.getString("rtg_max_charge_rate_w"));
                dim.put("rtg_max_discharge_rate_w", rs.getString("rtg_max_discharge_rate_w"));
                dim.put("rtg_max_wh", rs.getString("rtg_max_wh"));
                dim.put("battery_sn_list", rs.getString("battery_sn_list"));
                dim.put("battery_setting_discharge_list", rs.getString("battery_setting_discharge_list"));
                dim.put("battery_rated_cap_list", rs.getString("battery_rated_cap_list"));

                result.put(gatewayId, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 program_device_cap 数据失败: {}", e.getMessage());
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
