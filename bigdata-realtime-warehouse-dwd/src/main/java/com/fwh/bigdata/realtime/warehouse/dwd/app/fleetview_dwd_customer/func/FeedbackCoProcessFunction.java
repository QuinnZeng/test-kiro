package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;

/**
 * DWD 客户反馈明细宽表 - 双流关联处理函数
 * <p>
 * 实现 detail_count 实时更新：
 * - 流1 (主流): ods_hes_rds_ter_feedback_si - 反馈主表
 * - 流2 (detail流): ods_hes_rds_ter_feedback_detail_si - 反馈详情表
 * <p>
 * 当任一流有数据变化时，立即重新计算并输出最新的宽表数据
 * <p>
 * State 设计:
 * - feedbackDataState: 缓存主表数据 (ValueState<String>)
 * - detailCountState: 缓存 detail 计数 (ValueState<Integer>)
 * <p>
 * 触发逻辑:
 * - 主流数据到达: 保存主表数据 + 查询当前 detailCount + 输出
 * - detail流数据到达: 更新 detailCount + 如果有主表数据则重新输出
 */
public class FeedbackCoProcessFunction 
        extends KeyedCoProcessFunction<Long, String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(FeedbackCoProcessFunction.class);

    private final EnvConfig envConfig;

    // Flink State: 缓存主表数据 (JSON 字符串)
    private transient ValueState<String> feedbackDataState;

    // Flink State: 缓存 detail 计数
    private transient ValueState<Integer> detailCountState;

    // JDBC 连接 (用于查询用户表)
    private transient Connection connection;

    // 用户表 LRU 缓存
    private static final int USER_CACHE_SIZE = 10000;
    private static final long USER_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, JSONObject> userCache;

    public FeedbackCoProcessFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化 State
        feedbackDataState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("feedbackData", Types.STRING));
        detailCountState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("detailCount", Types.INT));

        // 初始化 JDBC 连接
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(),
                envConfig.getStarrocksUsername(),
                envConfig.getStarrocksPassword());

        // 初始化用户缓存
        userCache = new LruCache<>(USER_CACHE_SIZE, USER_CACHE_TTL_MS);

        LOG.info("DwdCustomerFeedbackDetailCoProcessFunction initialized");
    }

    /**
     * 处理主流数据 (ter_feedback)
     */
    @Override
    public void processElement1(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null) return;

        Long feedbackId = ctx.getCurrentKey();

        // 删除操作: 清除 State 并透传删除消息
        if ("d".equals(op)) {
            feedbackDataState.clear();
            // 不清除 detailCountState，因为 detail 可能还存在
            
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            out.collect(result.toJSONString());
            LOG.debug("Feedback deleted: id={}", feedbackId);
            return;
        }

        // 保存主表数据到 State
        feedbackDataState.update(data.toJSONString());
        LOG.debug("Feedback data saved to state: id={}, op={}", feedbackId, op);

        // 获取当前 detailCount (优先使用 State，State 为空时查数据库)
        Integer detailCount = detailCountState.value();
        if (detailCount == null) {
            detailCount = queryDetailCountFromDb(feedbackId);
            detailCountState.update(detailCount);
            LOG.debug("Detail count initialized from DB: feedbackId={}, count={}", feedbackId, detailCount);
        }

        // 构建并输出宽表数据
        String output = buildAndOutput(data, op, detailCount);
        if (output != null) {
            out.collect(output);
        }
    }

    /**
     * 处理 detail 流数据 (ter_feedback_detail)
     * <p>
     * 重要: 当 State 过期后 detail 流先到达时，需要从 DB 查询当前计数。
     * <p>
     * 双写一致性说明:
     * RDS binlog 同时写入 StarRocks 和 Kafka，且 StarRocks Stream Load 通常更快，
     * 因此当 Kafka 消息到达时，DB 中大概率已经包含了这条变更。
     * 所以 State 过期后重新初始化时，直接使用 DB 查询结果，不再做增量计算。
     */
    @Override
    public void processElement2(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null) return;

        Long feedbackId = ctx.getCurrentKey();

        // 获取当前 detailCount
        Integer currentCount = detailCountState.value();
        
        int newCount;
        if (currentCount == null) {
            // ========== State 过期或首次到达 ==========
            // 直接从 DB 查询最新计数，不做增量计算
            // 原因: binlog 双写，DB 大概率已包含当前这条变更
            newCount = queryDetailCountFromDb(feedbackId);
            LOG.info("Detail count initialized from DB (State was null): feedbackId={}, op={}, count={}", 
                    feedbackId, op, newCount);
        } else {
            // ========== State 有效，做增量计算 ==========
            switch (op) {
                case "c": // 新增
                case "r": // 读取（快照）
                    newCount = currentCount + 1;
                    break;
                case "d": // 删除
                    newCount = Math.max(0, currentCount - 1);
                    break;
                case "u": // 更新 - 计数不变
                    newCount = currentCount;
                    break;
                default:
                    newCount = currentCount;
            }
            LOG.debug("Detail count updated incrementally: feedbackId={}, op={}, oldCount={}, newCount={}", 
                    feedbackId, op, currentCount, newCount);
        }

        // 更新 State
        detailCountState.update(newCount);

        // 如果主表数据存在，重新输出完整的宽表数据
        String feedbackDataJson = feedbackDataState.value();
        if (feedbackDataJson != null && !feedbackDataJson.isEmpty()) {
            JSONObject feedbackData = JSON.parseObject(feedbackDataJson);
            String output = buildAndOutput(feedbackData, "u", newCount);  // detail 变化算 update
            if (output != null) {
                out.collect(output);
                LOG.debug("Re-output feedback due to detail change: feedbackId={}, newDetailCount={}", 
                        feedbackId, newCount);
            }
        } else {
            // 主表数据不存在，可能是:
            // 1. detail 先于主表到达
            // 2. 主表 State 已过期
            // 此时不输出，等待主表数据到达时再输出完整宽表
            LOG.debug("Detail arrived but no feedback data in state: feedbackId={}, detailCount saved={}", 
                    feedbackId, newCount);
        }
    }

    /**
     * 构建宽表数据并输出
     */
    private String buildAndOutput(JSONObject feedbackData, String op, Integer detailCount) {
        try {
            Long userId = feedbackData.getLong("user_id");

            // 查询用户账号
            JSONObject dimUser = lookupUserById(userId);

            // 构建宽表数据
            JSONObject joinedData = new JSONObject();

            // 反馈基础信息
            joinedData.put("id", feedbackData.getLong("id"));
            joinedData.put("user_id", userId);

            // 用户账号（来自 ter_user 关联）
            joinedData.put("user_account", dimUser != null ? dimUser.getString("account") : null);

            // 反馈详细信息
            joinedData.put("nick_name", feedbackData.getString("nick_name"));
            joinedData.put("email", feedbackData.getString("email"));
            joinedData.put("contact_way", feedbackData.getString("contact_way"));
            joinedData.put("title", feedbackData.getString("title"));
            joinedData.put("content", feedbackData.getString("content"));

            // 状态信息
            Integer status = feedbackData.getInteger("status");
            joinedData.put("status", status);
            joinedData.put("status_desc", computeStatusDesc(status));

            // 反馈详情数量 (实时更新!)
            joinedData.put("detail_count", detailCount != null ? detailCount : 0);

            // 时间信息
            joinedData.put("creation_time", feedbackData.getString("creation_time"));
            joinedData.put("turnover_time", feedbackData.getString("turnover_time"));

            // 输出结果
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", joinedData);

            return result.toJSONString();

        } catch (Exception e) {
            LOG.error("Failed to build output: feedbackData={}, error={}", feedbackData, e.getMessage());
            return null;
        }
    }

    /**
     * 从数据库查询 detail count (用于 State 初始化)
     */
    private Integer queryDetailCountFromDb(Long feedbackId) {
        if (feedbackId == null) return 0;

        String sql = "SELECT COUNT(*) AS cnt FROM ods_hes_rds_ter_feedback_detail_si WHERE feed_back_id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setLong(1, feedbackId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return rs.getInt("cnt");
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query detail count from DB: feedbackId={}, error={}", feedbackId, e.getMessage());
            reconnect();
        }
        return 0;
    }

    /**
     * 查询用户信息（带缓存）
     */
    private JSONObject lookupUserById(Long userId) {
        if (userId == null) return null;

        String cacheKey = String.valueOf(userId);
        JSONObject cached = userCache.get(cacheKey);
        if (cached != null) {
            return cached;
        }

        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setLong(1, userId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getLong("id"));
                    dim.put("account", rs.getString("account"));
                    userCache.put(cacheKey, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query user: userId={}, error={}", userId, e.getMessage());
            reconnect();
        }
        return null;
    }

    /**
     * 计算状态描述
     */
    private String computeStatusDesc(Integer status) {
        if (status == null) return "状态null";
        switch (status) {
            case 0: return "待处理";
            case 1: return "处理中";
            case 2: return "已处理";
            case 3: return "已关闭";
            default: return "状态" + status;
        }
    }

    private void reconnect() {
        try {
            if (connection != null && !connection.isClosed()) connection.close();
        } catch (Exception ignored) {}
        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(),
                    envConfig.getStarrocksUsername(),
                    envConfig.getStarrocksPassword());
            LOG.info("StarRocks JDBC reconnected successfully");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC reconnection failed", e);
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
            LOG.info("StarRocks JDBC connection closed");
        }
    }
}
