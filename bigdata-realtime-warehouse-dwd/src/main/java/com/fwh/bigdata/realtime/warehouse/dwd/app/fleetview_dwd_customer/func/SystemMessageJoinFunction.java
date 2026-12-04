package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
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
 * DWD 系统消息明细宽表关联处理函数
 * <p>
 * 消费 ods_hes_rds_message_user_si 主流，关联多个维度表：
 * <ul>
 *   <li>广播流 Broadcast State: ods_hes_rds_man_user_si (安装商用户, < 10K)</li>
 *   <li>本地缓存 + 广播流触发: ods_hes_rds_message_si (消息内容, > 100K)</li>
 *   <li>本地缓存 + 广播流触发: ods_hes_rds_ter_user_si (终端用户账号, > 100K)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从数据库加载 message, ter_user 到本地缓存</li>
 *   <li>processElement(): 从 Broadcast State 和本地缓存查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，根据类型更新本地缓存或 Broadcast State</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_system_message_detail_si
 */
public class SystemMessageJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(SystemMessageJoinFunction.class);

    private final EnvConfig envConfig;
    private final MapStateDescriptor<String, JSONObject> manUserStateDesc;

    /** 维表本地缓存广播状态描述符（用于接收 SystemMessageDimBroadcastSource 的数据） */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("system-message-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: message (key=id) */
    private transient Map<String, JSONObject> messageLocalCache;

    /** 本地缓存: ter_user (key=id, value={account}) */
    private transient Map<String, JSONObject> terUserLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public SystemMessageJoinFunction(
            EnvConfig envConfig,
            MapStateDescriptor<String, JSONObject> manUserStateDesc) {
        this.envConfig = envConfig;
        this.manUserStateDesc = manUserStateDesc;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        messageLocalCache = loadMessageDataWithRetry();
        terUserLocalCache = loadTerUserDataWithRetry();
        LOG.info("冷启动维表加载完成: message={} 行, ter_user={} 行",
                messageLocalCache.size(), terUserLocalCache.size());
    }

    /**
     * 冷启动加载 message 数据（带重试）
     */
    private Map<String, JSONObject> loadMessageDataWithRetry() throws Exception {
        String sql = "SELECT id, msg_name, msg_title, msg_content, url, priority, allow_close, created_time, expire_time " +
                "FROM ods_hes_rds_message_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            // 只保留需要的字段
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
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 message 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 message 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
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
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            out.collect(result.toJSONString());
            LOG.debug("Delete message_user record: id={}", data.getLong("id"));
            return;
        }

        Long muId = data.getLong("id");
        Long messageId = data.getLong("message_id");
        Long userId = data.getLong("user_id");
        Integer userType = data.getInteger("user_type");

        LOG.debug("Processing message_user: id={}, messageId={}, userId={}, userType={}, op={}",
                muId, messageId, userId, userType, op);

        // ========== 1. 本地缓存关联: message ==========
        JSONObject dimMessage = messageId != null 
                ? messageLocalCache.get(String.valueOf(messageId)) : null;

        // ========== 2. 用户账号关联 ==========
        String userAccount = null;
        if (userType != null && userId != null) {
            if (userType == 1) {
                // 终端用户: 本地缓存
                JSONObject dimTerUser = terUserLocalCache.get(String.valueOf(userId));
                userAccount = dimTerUser != null ? dimTerUser.getString("account") : null;
            } else if (userType == 2) {
                // 安装商用户: 广播流 Broadcast State
                ReadOnlyBroadcastState<String, JSONObject> manUserState = ctx.getBroadcastState(manUserStateDesc);
                JSONObject dimManUser = manUserState.get(String.valueOf(userId));
                userAccount = dimManUser != null ? dimManUser.getString("account") : null;
            }
        }

        // ========== 3. 构建宽表数据 ==========
        JSONObject joinedData = new JSONObject();

        // 主键和关联字段
        joinedData.put("id", muId);
        joinedData.put("message_id", messageId);
        joinedData.put("user_id", userId);
        joinedData.put("user_type", userType);
        joinedData.put("user_type_desc", computeUserTypeDesc(userType));
        joinedData.put("user_account", userAccount);
        joinedData.put("gateway_id", data.getLong("gateway_id"));

        // 阅读状态
        Integer readStatus = data.getInteger("read");
        joinedData.put("read_status", readStatus);
        joinedData.put("read_status_desc", computeReadStatusDesc(readStatus));

        // 关闭状态
        Integer closed = data.getInteger("closed");
        joinedData.put("closed", closed);
        joinedData.put("closed_desc", computeClosedDesc(closed));

        // 用户消息优先级和过期时间
        joinedData.put("priority", data.getInteger("priority"));
        joinedData.put("expire_time", data.getString("expire_time"));

        // 消息内容字段（退化）
        if (dimMessage != null) {
            joinedData.put("msg_name", dimMessage.getString("msg_name"));
            joinedData.put("msg_title", dimMessage.getString("msg_title"));
            joinedData.put("msg_content", dimMessage.getString("msg_content"));
            joinedData.put("url", dimMessage.getString("url"));
            joinedData.put("msg_priority", dimMessage.getInteger("priority"));
            Integer allowClose = dimMessage.getInteger("allow_close");
            joinedData.put("allow_close", allowClose);
            joinedData.put("allow_close_desc", computeAllowCloseDesc(allowClose));
            joinedData.put("msg_created_time", dimMessage.getString("created_time"));
            joinedData.put("msg_expire_time", dimMessage.getString("expire_time"));
        } else {
            joinedData.put("msg_name", null);
            joinedData.put("msg_title", null);
            joinedData.put("msg_content", null);
            joinedData.put("url", null);
            joinedData.put("msg_priority", null);
            joinedData.put("allow_close", null);
            joinedData.put("allow_close_desc", null);
            joinedData.put("msg_created_time", null);
            joinedData.put("msg_expire_time", null);
            LOG.warn("Message dimension not found: messageId={}", messageId);
        }

        // 时间字段
        String userCreatedTime = data.getString("created_time");
        joinedData.put("user_created_time", userCreatedTime);
        joinedData.put("user_updated_time", data.getString("updated_time"));
        joinedData.put("created_date", computeCreatedDate(userCreatedTime));

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        out.collect(result.toJSONString());

        LOG.debug("Joined system message detail: id={}, messageId={}, userAccount={}",
                muId, messageId, userAccount);
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        // 尝试解析为维表本地缓存广播数据
        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});
            
            if (newData != null && !newData.isEmpty()) {
                // 这是来自 SystemMessageDimBroadcastSource 的数据，更新本地缓存
                
                // 更新 message 本地缓存
                Map<String, JSONObject> newMessageData = newData.get(SystemMessageDimBroadcastSource.TABLE_MESSAGE);
                if (newMessageData != null && !newMessageData.isEmpty()) {
                    messageLocalCache = newMessageData;
                    LOG.debug("广播刷新 message 本地缓存: {} 行", newMessageData.size());
                }

                // 更新 ter_user 本地缓存
                Map<String, JSONObject> newUserData = newData.get(SystemMessageDimBroadcastSource.TABLE_TER_USER);
                if (newUserData != null && !newUserData.isEmpty()) {
                    terUserLocalCache = newUserData;
                    LOG.debug("广播刷新 ter_user 本地缓存: {} 行", newUserData.size());
                }

                LOG.info("本地缓存广播刷新完成: message={} 行, ter_user={} 行",
                        messageLocalCache.size(), terUserLocalCache.size());
                return;
            }
        } catch (Exception e) {
            // 不是维表缓存数据，继续尝试解析为 man_user 广播流
        }

        // 处理安装商用户表的广播数据，更新广播状态
        JSONObject message = JSON.parseObject(value);
        if (message == null) return;
        
        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null) return;

        String key = data.getString("id");
        if (key == null) return;

        BroadcastState<String, JSONObject> broadcastState = ctx.getBroadcastState(manUserStateDesc);

        if ("d".equals(op)) {
            broadcastState.remove(key);
            LOG.debug("Broadcast state removed: man_user id={}", key);
        } else {
            JSONObject dimData = new JSONObject();
            dimData.put("account", data.getString("account"));
            broadcastState.put(key, dimData);
            LOG.debug("Broadcast state updated: man_user id={}, account={}", key, data.getString("account"));
        }
    }

    // ==================== 计算方法 ====================

    private String computeUserTypeDesc(Integer userType) {
        if (userType == null) return "类型" + userType;
        switch (userType) {
            case 1: return "终端用户";
            case 2: return "安装商";
            default: return "类型" + userType;
        }
    }

    private String computeReadStatusDesc(Integer readStatus) {
        if (readStatus == null) return "状态" + readStatus;
        switch (readStatus) {
            case 0: return "未读";
            case 1: return "已读";
            default: return "状态" + readStatus;
        }
    }

    private String computeClosedDesc(Integer closed) {
        if (closed == null) return "状态" + closed;
        switch (closed) {
            case 0: return "未关闭";
            case 1: return "已关闭";
            default: return "状态" + closed;
        }
    }

    private String computeAllowCloseDesc(Integer allowClose) {
        if (allowClose == null) return null;
        switch (allowClose) {
            case 0: return "不允许";
            case 1: return "允许";
            default: return "状态" + allowClose;
        }
    }

    private String computeCreatedDate(String createdTime) {
        if (createdTime == null || createdTime.isEmpty()) return null;
        try {
            if (createdTime.length() >= 10) {
                return createdTime.substring(0, 10);
            }
            return createdTime;
        } catch (Exception e) {
            LOG.warn("Parse created_time failed: {}", createdTime);
            return null;
        }
    }

    @Override
    public void close() throws Exception {
        if (messageLocalCache != null) {
            messageLocalCache.clear();
        }
        if (terUserLocalCache != null) {
            terUserLocalCache.clear();
        }
    }
}
