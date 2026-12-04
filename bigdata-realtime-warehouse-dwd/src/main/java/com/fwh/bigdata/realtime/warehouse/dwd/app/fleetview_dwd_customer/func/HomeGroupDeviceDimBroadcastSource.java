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
 * 【DWD 层】Home Group Device 明细 - 维表定时全量刷新 Source
 * <p>
 * 定时从 StarRocks 查询以下维表数据，广播到下游：
 * <ul>
 *   <li>ter_user: 用户表（获取 user_id）</li>
 *   <li>site_address_info: 地址表（获取 country, province, city）</li>
 * </ul>
 * <p>
 * 只查询实际使用的字段，减少内存占用。
 */
@SuppressWarnings("deprecation")
public class HomeGroupDeviceDimBroadcastSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(HomeGroupDeviceDimBroadcastSource.class);

    /** 维表名常量 */
    public static final String TABLE_TER_USER = "ter_user";
    public static final String TABLE_ADDRESS_INFO = "address_info";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;
    private transient Connection connection;

    /**
     * @param envConfig         环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒），建议 60000 ~ 300000
     */
    public HomeGroupDeviceDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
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
        LOG.info("HomeGroupDeviceDimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allTables = new HashMap<>();

                // 1. 加载 ter_user 数据 (key=account, value={id})
                Map<String, JSONObject> userData = loadTerUserData();
                allTables.put(TABLE_TER_USER, userData);

                // 2. 加载 site_address_info 数据 (key=user_account, value={country, province, city})
                Map<String, JSONObject> addressData = loadAddressInfoData();
                allTables.put(TABLE_ADDRESS_INFO, addressData);

                // 3. 序列化并发送
                String jsonStr = JSON.toJSONString(allTables);
                ctx.collect(jsonStr);

                LOG.info("维表广播刷新完成: ter_user={} 行, address_info={} 行, JSON 大小={}KB",
                        userData.size(), addressData.size(), jsonStr.length() / 1024);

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
     * 加载 ter_user 数据
     * <p>
     * SQL: SELECT account, id FROM ods_hes_rds_ter_user_si 
     *      WHERE account IS NOT NULL AND account != ''
     * <p>
     * 返回: Map&lt;account, JSONObject{id}&gt;
     */
    private Map<String, JSONObject> loadTerUserData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT account, id FROM ods_hes_rds_ter_user_si " +
                "WHERE account IS NOT NULL AND account != ''";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String account = rs.getString("account");
                if (account == null || account.isEmpty()) continue;

                // 只存需要用到的字段: id
                JSONObject dim = new JSONObject();
                dim.put("id", rs.getLong("id"));

                result.put(account, dim);
            }
        } catch (Exception e) {
            LOG.error("加载 ter_user 数据失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 加载 site_address_info 数据
     * <p>
     * SQL: SELECT user_account, country, province, city 
     *      FROM ods_hes_rds_site_address_info_si
     *      WHERE user_account IS NOT NULL AND user_account != ''
     * <p>
     * 返回: Map&lt;user_account, JSONObject{country, province, city}&gt;
     */
    private Map<String, JSONObject> loadAddressInfoData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT user_account, country, province, city " +
                "FROM ods_hes_rds_site_address_info_si " +
                "WHERE user_account IS NOT NULL AND user_account != ''";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String userAccount = rs.getString("user_account");
                if (userAccount == null || userAccount.isEmpty()) continue;

                // 只存需要用到的字段: country, province, city
                JSONObject dim = new JSONObject();
                dim.put("country", rs.getString("country"));
                dim.put("province", rs.getString("province"));
                dim.put("city", rs.getString("city"));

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
