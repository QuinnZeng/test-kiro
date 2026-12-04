package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;

/**
 * DWD 推送消息明细宽表关联处理函数
 * <p>
 * 消费 ods_hes_rds_ter_push_message_user_si 主流，关联多个维度表：
 * <ul>
 *   <li>广播流 Broadcast State: iot_event_classification (< 10K)</li>
 *   <li>LRU Cache + JDBC 点查: ter_push_message (~100万，数据量太大不适合全量加载)</li>
 *   <li>本地缓存 + 广播流触发: ter_user (> 100K)</li>
 *   <li>本地缓存 + 广播流触发: iot_gateway (> 100K)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从数据库加载 ter_user, iot_gateway 到本地缓存；初始化 LRU Cache</li>
 *   <li>processElement(): 从 Broadcast State、本地缓存、LRU Cache 查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，根据类型更新本地缓存或 Broadcast State</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_push_message_detail_si
 * <p>
 * 特殊处理: event_classification 的 JOIN 条件是 FIND_IN_SET(pm.event, ec.events_id) > 0
 */
public class PushMessageJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(PushMessageJoinFunction.class);

    private final EnvConfig envConfig;
    private final MapStateDescriptor<String, JSONObject> eventClassificationStateDesc;

    /** 维表本地缓存广播状态描述符（用于接收 PushMessageDimBroadcastSource 的数据） */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("push-message-dim-local-cache-state", Types.VOID, Types.STRING);

    /** LRU Cache: ter_push_message (数据量太大，使用 LRU + JDBC 点查) */
    private static final int PUSH_MESSAGE_CACHE_SIZE = 100000;
    private static final long PUSH_MESSAGE_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, JSONObject> pushMessageLruCache;
    private transient Connection connection;

    /** 本地缓存: ter_user (key=id, value={account}) */
    private transient Map<String, JSONObject> userLocalCache;

    /** 本地缓存: iot_gateway (key=id, value={installer_id, installer_name}) */
    private transient Map<String, JSONObject> gatewayLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public PushMessageJoinFunction(
            EnvConfig envConfig,
            MapStateDescriptor<String, JSONObject> eventClassificationStateDesc) {
        this.envConfig = envConfig;
        this.eventClassificationStateDesc = eventClassificationStateDesc;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化 JDBC 连接（用于 ter_push_message 点查）
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(),
                envConfig.getStarrocksUsername(),
                envConfig.getStarrocksPassword());
        
        // 初始化 LRU Cache（用于 ter_push_message）
        pushMessageLruCache = new LruCache<>(PUSH_MESSAGE_CACHE_SIZE, PUSH_MESSAGE_CACHE_TTL_MS);
        
        // 冷启动：从 StarRocks 加载 ter_user, iot_gateway 到本地缓存
        userLocalCache = loadTerUserDataWithRetry();
        gatewayLocalCache = loadGatewayDataWithRetry();
        
        LOG.info("冷启动维表加载完成: ter_user={} 行, iot_gateway={} 行, push_message 使用 LRU Cache (size={}, TTL={}ms)",
                userLocalCache.size(), gatewayLocalCache.size(), PUSH_MESSAGE_CACHE_SIZE, PUSH_MESSAGE_CACHE_TTL_MS);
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
     * 冷启动加载 iot_gateway 数据（带重试）
     */
    private Map<String, JSONObject> loadGatewayDataWithRetry() throws Exception {
        String sql = "SELECT id, installer_id, installer_name " +
                "FROM ods_hes_rds_iot_gateway_si WHERE id IS NOT NULL";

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
                            dim.put("installer_id", row.get("installer_id"));
                            dim.put("installer_name", row.getString("installer_name"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 iot_gateway 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 iot_gateway 数据重试耗尽，使用空缓存启动");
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

        LOG.debug("Processing push_message_user: id={}, push_message_id={}, user_id={}, op={}",
                data.getLong("id"), data.getLong("push_message_id"), data.getLong("user_id"), op);

        // 获取关联键
        Long id = data.getLong("id");
        Long pushMessageId = data.getLong("push_message_id");
        Long userId = data.getLong("user_id");

        // ========== 1. LRU Cache + JDBC 点查: ter_push_message ==========
        JSONObject dimPushMessage = lookupPushMessage(pushMessageId);

        // ========== 2. 本地缓存关联: ter_user ==========
        JSONObject dimUser = userId != null 
                ? userLocalCache.get(String.valueOf(userId)) : null;

        // ========== 3. 本地缓存关联: iot_gateway ==========
        String gatewayId = dimPushMessage != null ? dimPushMessage.getString("gateway_id") : null;
        JSONObject dimGateway = (gatewayId != null && !gatewayId.isEmpty())
                ? gatewayLocalCache.get(gatewayId) : null;

        // ========== 4. 广播流维度表关联: event_classification ==========
        String eventCode = dimPushMessage != null ? dimPushMessage.getString("event") : null;
        ReadOnlyBroadcastState<String, JSONObject> eventClassificationState = 
                ctx.getBroadcastState(eventClassificationStateDesc);
        JSONObject dimEventClassification = lookupEventClassificationByFindInSet(eventCode, eventClassificationState);

        // ========== 5. 构建宽表数据 ==========
        JSONObject joinedData = new JSONObject();

        // 关联表主键和状态
        joinedData.put("id", id);
        joinedData.put("push_message_id", pushMessageId);
        joinedData.put("user_id", userId);
        joinedData.put("user_account", dimUser != null ? dimUser.getString("account") : null);
        joinedData.put("manage_user_id", data.getLong("manage_user_id"));

        Integer readStatus = data.getInteger("read_status");
        joinedData.put("read_status", readStatus);
        joinedData.put("read_status_desc", computeReadStatusDesc(readStatus));

        Integer sendStatus = data.getInteger("status");
        joinedData.put("send_status", sendStatus);
        joinedData.put("send_status_desc", computeSendStatusDesc(sendStatus));

        Integer msgType = data.getInteger("type");
        joinedData.put("msg_type", msgType);
        joinedData.put("msg_type_desc", computeMsgTypeDesc(msgType));

        // 消息内容字段（来自 push_message）
        if (dimPushMessage != null) {
            String title = dimPushMessage.getString("title");
            joinedData.put("title", title != null && title.length() > 500 ? title.substring(0, 500) : title);
            joinedData.put("content", dimPushMessage.getString("content"));
            joinedData.put("notice", dimPushMessage.getString("notice"));
            joinedData.put("event", dimPushMessage.getString("event"));
            joinedData.put("alarm_code", dimPushMessage.getString("alarm_code"));

            Integer sendMode = dimPushMessage.getInteger("send_mode");
            joinedData.put("send_mode", sendMode);
            joinedData.put("send_mode_desc", computeSendModeDesc(sendMode));

            Integer receiveMode = dimPushMessage.getInteger("receive_mode");
            joinedData.put("receive_mode", receiveMode);
            joinedData.put("receive_mode_desc", computeReceiveModeDesc(receiveMode));

            Integer pushType = dimPushMessage.getInteger("push_type");
            joinedData.put("push_type", pushType);
            joinedData.put("push_type_desc", computePushTypeDesc(pushType));

            Integer msgOnlineType = dimPushMessage.getInteger("msg_type");
            joinedData.put("msg_online_type", msgOnlineType);
            joinedData.put("msg_online_type_desc", computeMsgOnlineTypeDesc(msgOnlineType));

            joinedData.put("gateway_id", dimPushMessage.getString("gateway_id"));
            joinedData.put("countrys", dimPushMessage.getString("countrys"));
            joinedData.put("provinces", dimPushMessage.getString("provinces"));
            joinedData.put("citys", dimPushMessage.getString("citys"));

            String creationTime = dimPushMessage.getString("creation_time");
            joinedData.put("creation_time", creationTime);
            joinedData.put("start_time", dimPushMessage.getString("start_time"));
            joinedData.put("creation_date", computeCreationDate(creationTime));
        } else {
            // push_message 不存在时，设置默认值
            joinedData.put("title", null);
            joinedData.put("content", null);
            joinedData.put("notice", null);
            joinedData.put("event", null);
            joinedData.put("alarm_code", null);
            joinedData.put("send_mode", null);
            joinedData.put("send_mode_desc", null);
            joinedData.put("receive_mode", null);
            joinedData.put("receive_mode_desc", null);
            joinedData.put("push_type", null);
            joinedData.put("push_type_desc", null);
            joinedData.put("msg_online_type", null);
            joinedData.put("msg_online_type_desc", null);
            joinedData.put("gateway_id", null);
            joinedData.put("countrys", null);
            joinedData.put("provinces", null);
            joinedData.put("citys", null);
            joinedData.put("creation_time", null);
            joinedData.put("start_time", null);
            joinedData.put("creation_date", null);
        }

        // 设备信息字段（来自 iot_gateway）
        if (dimGateway != null) {
            joinedData.put("installer_id", dimGateway.getInteger("installer_id"));
            joinedData.put("installer_name", dimGateway.getString("installer_name"));
        } else {
            joinedData.put("installer_id", null);
            joinedData.put("installer_name", null);
        }

        // 事件分类字段（来自 event_classification 广播流）
        if (dimEventClassification != null) {
            joinedData.put("event_classification_id", dimEventClassification.getLong("id"));
            joinedData.put("event_classification_zh", dimEventClassification.getString("name_zh"));
            joinedData.put("event_classification_en", dimEventClassification.getString("name_en"));
        } else {
            joinedData.put("event_classification_id", null);
            joinedData.put("event_classification_zh", null);
            joinedData.put("event_classification_en", null);
        }

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        out.collect(result.toJSONString());

        LOG.debug("Joined push_message_detail: id={}, push_message_id={}, user_id={}", id, pushMessageId, userId);
    }

    /**
     * 查询推送消息表（使用 LRU Cache + JDBC 点查）
     * <p>
     * ter_push_message 数据量接近 100 万，不适合全量加载到内存，
     * 因此使用 LRU Cache + JDBC 点查的方式。
     */
    private JSONObject lookupPushMessage(Long pushMessageId) {
        if (pushMessageId == null) return null;
        
        String cacheKey = String.valueOf(pushMessageId);
        JSONObject cached = pushMessageLruCache.get(cacheKey);
        if (cached != null) {
            LOG.debug("LRU Cache hit for push_message: id={}", pushMessageId);
            return cached;
        }

        String sql = "SELECT id, title, content, notice, event, alarm_code, send_mode, receive_mode, " +
                "push_type, msg_type, gateway_id, countrys, provinces, citys, creation_time, start_time " +
                "FROM ods_hes_rds_ter_push_message_si WHERE id = ?";
        
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setLong(1, pushMessageId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getLong("id"));
                    dim.put("title", rs.getString("title"));
                    dim.put("content", rs.getString("content"));
                    dim.put("notice", rs.getString("notice"));
                    dim.put("event", rs.getString("event"));
                    dim.put("alarm_code", rs.getString("alarm_code"));
                    dim.put("send_mode", rs.getObject("send_mode"));
                    dim.put("receive_mode", rs.getObject("receive_mode"));
                    dim.put("push_type", rs.getObject("push_type"));
                    dim.put("msg_type", rs.getObject("msg_type"));
                    dim.put("gateway_id", rs.getObject("gateway_id"));
                    dim.put("countrys", rs.getString("countrys"));
                    dim.put("provinces", rs.getString("provinces"));
                    dim.put("citys", rs.getString("citys"));
                    dim.put("creation_time", rs.getString("creation_time"));
                    dim.put("start_time", rs.getString("start_time"));
                    pushMessageLruCache.put(cacheKey, dim);
                    LOG.debug("JDBC query success for push_message: id={}", pushMessageId);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("查询 ter_push_message 失败, id={}, error={}", pushMessageId, e.getMessage());
            reconnect();
        }
        return null;
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        // 尝试解析为维表本地缓存广播数据
        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});
            
            if (newData != null && !newData.isEmpty()) {
                // 这是来自 PushMessageDimBroadcastSource 的数据，更新本地缓存

                // 更新 ter_user 本地缓存
                Map<String, JSONObject> newUserData = newData.get(PushMessageDimBroadcastSource.TABLE_TER_USER);
                if (newUserData != null && !newUserData.isEmpty()) {
                    userLocalCache = newUserData;
                    LOG.debug("广播刷新 ter_user 本地缓存: {} 行", newUserData.size());
                }

                // 更新 iot_gateway 本地缓存
                Map<String, JSONObject> newGatewayData = newData.get(PushMessageDimBroadcastSource.TABLE_IOT_GATEWAY);
                if (newGatewayData != null && !newGatewayData.isEmpty()) {
                    gatewayLocalCache = newGatewayData;
                    LOG.debug("广播刷新 iot_gateway 本地缓存: {} 行", newGatewayData.size());
                }

                LOG.info("本地缓存广播刷新完成: ter_user={} 行, iot_gateway={} 行",
                        userLocalCache.size(), gatewayLocalCache.size());
                return;
            }
        } catch (Exception e) {
            // 不是维表缓存数据，继续尝试解析为 event_classification
        }

        // 解析为 event_classification 广播流数据
        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null) return;

        // 使用 id 作为 key（因为后续需要遍历所有记录进行 FIND_IN_SET 匹配）
        String key = data.getString("id");
        if (key == null) return;

        if ("d".equals(op)) {
            ctx.getBroadcastState(eventClassificationStateDesc).remove(key);
            LOG.debug("Removed event_classification from broadcast state: id={}", key);
        } else {
            JSONObject dimData = new JSONObject();
            dimData.put("id", data.getLong("id"));
            dimData.put("name_zh", data.getString("name_zh"));
            dimData.put("name_en", data.getString("name_en"));
            dimData.put("events_id", data.getString("events_id"));
            ctx.getBroadcastState(eventClassificationStateDesc).put(key, dimData);
            LOG.debug("Updated event_classification in broadcast state: id={}, events_id={}", 
                    key, data.getString("events_id"));
        }
    }

    /**
     * 在广播状态中查找匹配的事件分类
     * 实现 FIND_IN_SET(pm.event, ec.events_id) > 0 逻辑
     */
    private JSONObject lookupEventClassificationByFindInSet(
            String eventCode, 
            ReadOnlyBroadcastState<String, JSONObject> state) throws Exception {
        if (eventCode == null || eventCode.isEmpty()) return null;

        for (Map.Entry<String, JSONObject> entry : state.immutableEntries()) {
            JSONObject ec = entry.getValue();
            String eventsId = ec.getString("events_id");
            if (eventsId != null && !eventsId.isEmpty()) {
                Set<String> eventSet = new HashSet<>(Arrays.asList(eventsId.split(",")));
                if (eventSet.contains(eventCode.trim())) {
                    LOG.debug("Found event_classification match: eventCode={}, classification_id={}", 
                            eventCode, ec.getLong("id"));
                    return ec;
                }
            }
        }
        LOG.debug("No event_classification match found for eventCode={}", eventCode);
        return null;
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
            LOG.info("StarRocks JDBC 重连成功");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC 重连失败", e);
        }
    }

    // ==================== 计算方法 ====================

    private String computeReadStatusDesc(Integer readStatus) {
        if (readStatus == null) return "状态" + readStatus;
        switch (readStatus) {
            case 0: return "未读";
            case 1: return "已读";
            default: return "状态" + readStatus;
        }
    }

    private String computeSendStatusDesc(Integer sendStatus) {
        if (sendStatus == null) return "状态" + sendStatus;
        switch (sendStatus) {
            case 0: return "未发送";
            case 1: return "已发送";
            case 2: return "发送失败";
            default: return "状态" + sendStatus;
        }
    }

    private String computeMsgTypeDesc(Integer msgType) {
        if (msgType == null) return "类型" + msgType;
        switch (msgType) {
            case 1: return "告警";
            case 2: return "后台推送";
            default: return "类型" + msgType;
        }
    }

    private String computeSendModeDesc(Integer sendMode) {
        if (sendMode == null) return "方式" + sendMode;
        switch (sendMode) {
            case 0: return "立即发送";
            case 1: return "定时发送";
            default: return "方式" + sendMode;
        }
    }

    private String computeReceiveModeDesc(Integer receiveMode) {
        if (receiveMode == null) return "方式" + receiveMode;
        switch (receiveMode) {
            case 0: return "按区域";
            case 1: return "按用户";
            default: return "方式" + receiveMode;
        }
    }

    private String computePushTypeDesc(Integer pushType) {
        if (pushType == null) return "类型" + pushType;
        switch (pushType) {
            case 1: return "终端用户";
            case 2: return "安装商";
            default: return "类型" + pushType;
        }
    }

    private String computeMsgOnlineTypeDesc(Integer msgOnlineType) {
        if (msgOnlineType == null) return "类型" + msgOnlineType;
        switch (msgOnlineType) {
            case 0: return "在线";
            case 1: return "离线";
            default: return "类型" + msgOnlineType;
        }
    }

    private String computeCreationDate(String creationTime) {
        if (creationTime == null || creationTime.isEmpty()) return null;
        try {
            if (creationTime.length() >= 10) {
                return creationTime.substring(0, 10);
            }
            return creationTime;
        } catch (Exception e) {
            LOG.warn("解析 creation_time 失败: {}", creationTime);
            return null;
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        if (userLocalCache != null) {
            userLocalCache.clear();
        }
        if (gatewayLocalCache != null) {
            gatewayLocalCache.clear();
        }
    }
}
