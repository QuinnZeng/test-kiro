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
 * 【DWD 层】Customer Feedback 明细 - 维表定时全量刷新 Source
 * <p>
 * 定时从 StarRocks 查询以下维表数据，广播到下游：
 * <ul>
 *   <li>ter_user: 用户表（通过id获取account）</li>
 *   <li>feedback_detail_count: 反馈详情数量统计（通过 feed_back_id 获取 count）</li>
 * </ul>
 * <p>
 * 只查询实际使用的字段，减少内存占用。
 */
@SuppressWarnings("deprecation")
public class FeedbackDimBroadcastSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(FeedbackDimBroadcastSource.class);

    /** 维表名常量 */
    public static final String TABLE_TER_USER = "ter_user";
    public static final String TABLE_FEEDBACK_DETAIL_COUNT = "feedback_detail_count";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;
    private transient Connection connection;

    /**
     * @param envConfig         环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒），建议 60000 ~ 300000
     */
    public FeedbackDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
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
        LOG.info("FeedbackDimBroadcastSource StarRocks JDBC 连接建立成功");
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allTables = new HashMap<>();

                // 1. 加载 ter_user 数据 (key=id, value={account})
                Map<String, JSONObject> userData = loadTerUserData();
                allTables.put(TABLE_TER_USER, userData);

                // 2. 加载 feedback_detail 计数数据 (key=feed_back_id, value={count})
                Map<String, JSONObject> feedbackCountData = loadFeedbackDetailCountData();
                allTables.put(TABLE_FEEDBACK_DETAIL_COUNT, feedbackCountData);

                // 3. 序列化并发送
                String jsonStr = JSON.toJSONString(allTables);
                ctx.collect(jsonStr);

                LOG.info("维表广播刷新完成: ter_user={} 行, feedback_detail_count={} 行, JSON 大小={}KB",
                        userData.size(), feedbackCountData.size(), jsonStr.length() / 1024);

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

    /**
     * 加载 feedback_detail 计数数据
     * <p>
     * 按 feed_back_id 分组统计数量
     * <p>
     * 返回: Map&lt;feed_back_id, JSONObject{count}&gt;
     */
    private Map<String, JSONObject> loadFeedbackDetailCountData() {
        Map<String, JSONObject> result = new HashMap<>();
        String sql = "SELECT feed_back_id, COUNT(*) AS cnt " +
                "FROM ods_hes_rds_ter_feedback_detail_si " +
                "WHERE feed_back_id IS NOT NULL " +
                "GROUP BY feed_back_id";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                Long feedBackId = rs.getLong("feed_back_id");
                if (rs.wasNull()) continue;

                JSONObject dim = new JSONObject();
                dim.put("count", rs.getInt("cnt"));

                result.put(String.valueOf(feedBackId), dim);
            }
        } catch (Exception e) {
            LOG.error("加载 feedback_detail_count 数据失败: {}", e.getMessage());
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
