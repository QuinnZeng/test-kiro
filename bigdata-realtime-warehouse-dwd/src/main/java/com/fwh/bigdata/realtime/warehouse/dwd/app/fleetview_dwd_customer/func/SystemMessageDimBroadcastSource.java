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
 * 【DWD 层】System Message 明细 - 维表定时全量刷新 Source
 * <p>
 * 定时从 StarRocks 查询以下维表数据，广播到下游：
 * <ul>
 *   <li>message: 消息表（获取消息内容）</li>
 *   <li>ter_user: 终端用户表（通过id获取account）</li>
 * </ul>
 * <p>
 * 只查询实际使用的字段，减少内存占用。
 */
@SuppressWarnings("deprecation")
public class SystemMessageDimBroadcastSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(SystemMessageDimBroadcastSource.class);

    /** 维表名常量 */
    public static final String TABLE_MESSAGE = "message";
    public static final String TABLE_TER_USER = "ter_user";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;
    private transient Connection connection;

    /**
     * @param envConfig         环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒），建议 60000 ~ 300000
     */
    public SystemMessageDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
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
        LOG.info("SystemMessageDimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allTables = new HashMap<>();

                // 1. 加载 message 数据 (key=id)
                Map<String, JSONObject> messageData = loadMessageData();
                allTables.put(TABLE_MESSAGE, messageData);

                // 2. 加载 ter_user 数据 (key=id, value={account})
                Map<String, JSONObject> userData = loadTerUserData();
                allTables.put(TABLE_TER_USER, userData);

                // 3. 序列化并发送
                String jsonStr = JSON.toJSONString(allTables);
                ctx.collect(jsonStr);

                LOG.info("维表广播刷新完成: message={} 行, ter_user={} 行, JSON 大小={}KB",
                        messageData.size(), userData.size(), jsonStr.length() / 1024);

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
     * 加载 message 数据
     * <p>
     * 只加载需要用到的字段: msg_name, msg_title, msg_content, url, priority, allow_close, created_time, expire_time
     * <p>
     * 返回: Map&lt;id, JSONObject&gt;
     */
    private Map<String, JSONObject> loadMessageData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT id, msg_name, msg_title, msg_content, url, priority, allow_close, created_time, expire_time " +
                "FROM ods_hes_rds_message_si WHERE id IS NOT NULL";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                Long id = rs.getLong("id");
                if (rs.wasNull()) continue;

                JSONObject dim = new JSONObject();
                dim.put("msg_name", rs.getString("msg_name"));
                dim.put("msg_title", rs.getString("msg_title"));
                dim.put("msg_content", rs.getString("msg_content"));
                dim.put("url", rs.getString("url"));
                dim.put("priority", rs.getObject("priority"));
                dim.put("allow_close", rs.getObject("allow_close"));
                dim.put("created_time", rs.getString("created_time"));
                dim.put("expire_time", rs.getString("expire_time"));

                result.put(String.valueOf(id), dim);
            }
        } catch (Exception e) {
            LOG.error("加载 message 数据失败: {}", e.getMessage());
        }
        return result;
    }

    /**
     * 加载 ter_user 数据
     * <p>
     * 只加载需要用到的字段: id -> account
     * <p>
     * 返回: Map&lt;id, JSONObject{account}&gt;
     */
    private Map<String, JSONObject> loadTerUserData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE id IS NOT NULL";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                Long id = rs.getLong("id");
                if (rs.wasNull()) continue;

                // 只存需要用到的字段: account
                JSONObject dim = new JSONObject();
                dim.put("account", rs.getString("account"));

                result.put(String.valueOf(id), dim);
            }
        } catch (Exception e) {
            LOG.error("加载 ter_user 数据失败: {}", e.getMessage());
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
