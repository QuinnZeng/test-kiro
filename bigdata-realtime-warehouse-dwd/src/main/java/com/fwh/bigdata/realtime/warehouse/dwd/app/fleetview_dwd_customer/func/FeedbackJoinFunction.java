package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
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
 * DWD 客户反馈明细宽表关联处理函数
 * <p>
 * 消费 ods_hes_rds_ter_feedback_si 主流，关联维度表：
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_hes_rds_ter_user_si (获取用户账号)</li>
 *   <li>本地缓存 + 广播流触发: ods_hes_rds_ter_feedback_detail_si (统计反馈详情数量)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从数据库加载 ter_user 和 feedback_detail_count 到本地缓存</li>
 *   <li>processElement(): 从本地缓存查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，替换本地缓存</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_feedback_detail_si
 */
public class FeedbackJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(FeedbackJoinFunction.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存广播状态描述符（用于接收 FeedbackDimBroadcastSource 的数据） */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("feedback-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: ter_user (key=id, value={account}) */
    private transient Map<String, JSONObject> userLocalCache;

    /** 本地缓存: feedback_detail_count (key=feed_back_id, value={count}) */
    private transient Map<String, JSONObject> feedbackCountLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public FeedbackJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        userLocalCache = loadTerUserDataWithRetry();
        feedbackCountLocalCache = loadFeedbackDetailCountDataWithRetry();
        LOG.info("冷启动维表加载完成: ter_user={} 行, feedback_detail_count={} 行",
                userLocalCache.size(), feedbackCountLocalCache.size());
    }

    /**
     * 冷启动加载 ter_user 数据（带重试）
     */
    private Map<String, JSONObject> loadTerUserDataWithRetry() throws Exception {
        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            // 只保留需要的字段: account
                            JSONObject dim = new JSONObject();
                            dim.put("account", row.getString("account"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 ter_user 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 ter_user 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    /**
     * 冷启动加载 feedback_detail_count 数据（带重试）
     */
    private Map<String, JSONObject> loadFeedbackDetailCountDataWithRetry() throws Exception {
        String sql = "SELECT feed_back_id, COUNT(*) AS cnt " +
                "FROM ods_hes_rds_ter_feedback_detail_si " +
                "WHERE feed_back_id IS NOT NULL " +
                "GROUP BY feed_back_id";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long feedBackId = row.getLong("feed_back_id");
                        if (feedBackId != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("count", row.getInteger("cnt"));
                            result.put(String.valueOf(feedBackId), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 feedback_detail_count 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 feedback_detail_count 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        // 删除操作直接透传
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            out.collect(result.toJSONString());
            return;
        }

        LOG.debug("Processing feedback: id={}, user_id={}, op={}", 
                data.getLong("id"), data.getLong("user_id"), op);

        // 获取关联键
        Long feedbackId = data.getLong("id");
        Long userId = data.getLong("user_id");

        // ========== 1. 本地缓存关联: ter_user ==========
        JSONObject dimUser = userId != null 
                ? userLocalCache.get(String.valueOf(userId)) : null;

        // ========== 2. 本地缓存关联: feedback_detail_count ==========
        Integer detailCount = 0;
        if (feedbackId != null) {
            JSONObject dimCount = feedbackCountLocalCache.get(String.valueOf(feedbackId));
            if (dimCount != null) {
                detailCount = dimCount.getInteger("count");
                if (detailCount == null) detailCount = 0;
            }
        }

        // ========== 3. 构建宽表数据 ==========
        JSONObject joinedData = new JSONObject();

        // 反馈基础信息
        joinedData.put("id", feedbackId);
        joinedData.put("user_id", userId);
        
        // 用户账号（来自ter_user关联）
        joinedData.put("user_account", dimUser != null ? dimUser.getString("account") : null);
        
        // 反馈详细信息
        joinedData.put("nick_name", data.getString("nick_name"));
        joinedData.put("email", data.getString("email"));
        joinedData.put("contact_way", data.getString("contact_way"));
        joinedData.put("title", data.getString("title"));
        joinedData.put("content", data.getString("content"));
        
        // 状态信息
        Integer status = data.getInteger("status");
        joinedData.put("status", status);
        joinedData.put("status_desc", computeStatusDesc(status));
        
        // 反馈详情数量
        joinedData.put("detail_count", detailCount);
        
        // 时间信息
        joinedData.put("creation_time", data.getString("creation_time"));
        joinedData.put("turnover_time", data.getString("turnover_time"));

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        
        LOG.debug("Joined feedback detail: id={}, userId={}, userAccount={}, detailCount={}", 
                feedbackId, userId, 
                dimUser != null ? dimUser.getString("account") : null, 
                detailCount);

        out.collect(result.toJSONString());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});
            
            if (newData == null) return;

            // 更新 ter_user 本地缓存
            Map<String, JSONObject> newUserData = newData.get(FeedbackDimBroadcastSource.TABLE_TER_USER);
            if (newUserData != null && !newUserData.isEmpty()) {
                userLocalCache = newUserData;  // 直接替换整个缓存
                LOG.debug("广播刷新 ter_user 本地缓存: {} 行", newUserData.size());
            }

            // 更新 feedback_detail_count 本地缓存
            Map<String, JSONObject> newCountData = newData.get(FeedbackDimBroadcastSource.TABLE_FEEDBACK_DETAIL_COUNT);
            if (newCountData != null && !newCountData.isEmpty()) {
                feedbackCountLocalCache = newCountData;  // 直接替换整个缓存
                LOG.debug("广播刷新 feedback_detail_count 本地缓存: {} 行", newCountData.size());
            }

            LOG.info("本地缓存广播刷新完成: ter_user={} 行, feedback_detail_count={} 行",
                    userLocalCache.size(), feedbackCountLocalCache.size());
        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    // ==================== 计算方法 ====================

    /**
     * 计算状态描述
     * CASE status 
     *     WHEN 0 THEN '待处理' 
     *     WHEN 1 THEN '处理中' 
     *     WHEN 2 THEN '已处理' 
     *     WHEN 3 THEN '已关闭' 
     *     ELSE CONCAT('状态', status) 
     * END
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

    @Override
    public void close() throws Exception {
        if (userLocalCache != null) {
            userLocalCache.clear();
        }
        if (feedbackCountLocalCache != null) {
            feedbackCountLocalCache.clear();
        }
    }
}
