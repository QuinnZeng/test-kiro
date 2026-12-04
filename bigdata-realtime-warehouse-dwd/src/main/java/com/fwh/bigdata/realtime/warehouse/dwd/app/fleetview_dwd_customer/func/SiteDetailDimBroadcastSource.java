package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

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
 * 【DWD 层】客户站点明细 - 维表定时全量刷新 Source
 * <p>
 * 定时从 StarRocks 查询 site_address_info 维表数据，广播到下游。
 * <p>
 * 只查询实际使用的字段，减少内存占用：
 * <ul>
 *   <li>user_account (关联键)</li>
 *   <li>country</li>
 *   <li>province</li>
 *   <li>city</li>
 *   <li>complete_address</li>
 *   <li>post_code</li>
 * </ul>
 */
@SuppressWarnings("deprecation")
public class SiteDetailDimBroadcastSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(SiteDetailDimBroadcastSource.class);

    /** 维表名常量 */
    public static final String TABLE_ADDRESS_INFO = "address_info";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;
    private transient Connection connection;

    /**
     * @param envConfig         环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒），建议 60000 ~ 300000
     */
    public SiteDetailDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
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
        LOG.info("SiteDetailDimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allTables = new HashMap<>();

                // 加载 site_address_info 数据
                Map<String, JSONObject> addressInfoData = loadAddressInfoData();
                allTables.put(TABLE_ADDRESS_INFO, addressInfoData);

                // 序列化并发送
                String jsonStr = JSON.toJSONString(allTables);
                ctx.collect(jsonStr);

                LOG.info("维表广播刷新完成: address_info={} 行, JSON 大小={}KB",
                        addressInfoData.size(), jsonStr.length() / 1024);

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
     * 加载 site_address_info 数据
     * <p>
     * SQL: SELECT user_account, country, province, city, complete_address, post_code
     *      FROM ods_hes_rds_site_address_info_si
     *      WHERE user_account IS NOT NULL AND user_account != ''
     * <p>
     * 返回: Map&lt;user_account, JSONObject{country, province, city, complete_address, post_code}&gt;
     */
    private Map<String, JSONObject> loadAddressInfoData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT " +
                "user_account, " +
                "country, " +
                "province, " +
                "city, " +
                "complete_address, " +
                "post_code " +
                "FROM ods_hes_rds_site_address_info_si " +
                "WHERE user_account IS NOT NULL AND user_account != ''";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String userAccount = rs.getString("user_account");
                if (userAccount == null || userAccount.isEmpty()) continue;

                // 只存需要用到的字段
                JSONObject dim = new JSONObject();
                dim.put("country", rs.getString("country"));
                dim.put("province", rs.getString("province"));
                dim.put("city", rs.getString("city"));
                dim.put("complete_address", rs.getString("complete_address"));
                dim.put("post_code", rs.getString("post_code"));

                result.put(userAccount, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 site_address_info 数据失败: {}", e.getMessage());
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
