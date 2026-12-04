package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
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

import java.sql.*;
import java.util.*;

/**
 * 消息明细合并 Job - 统一关联处理函数
 * <p>
 * 整合原有 2 个 Job 的处理逻辑:
 * <ul>
 *   <li>PushMessageDetail - 推送消息明细</li>
 *   <li>SystemMessageDetail - 系统消息明细</li>
 * </ul>
 * <p>
 * 共享资源:
 * <ul>
 *   <li>ter_user 本地缓存 (共享)</li>
 *   <li>JDBC 连接 (push_message LRU 点查)</li>
 * </ul>
 */
public class MessageJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(MessageJoinFunction.class);

    private final EnvConfig envConfig;
    private final MapStateDescriptor<String, JSONObject> eventClassificationStateDesc;
    private final MapStateDescriptor<String, JSONObject> manUserStateDesc;

    /** 维表本地缓存广播状态描述符 */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("message-dim-local-cache-state", Types.VOID, Types.STRING);

    /** LRU Cache: ter_push_message */
    private static final int PUSH_MESSAGE_CACHE_SIZE = 100000;
    private static final long PUSH_MESSAGE_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, JSONObject> pushMessageLruCache;
    private transient Connection connection;

    /** 共享本地缓存: ter_user (key=id, value={account}) */
    private transient Map<String, JSONObject> userLocalCache;

    /** 本地缓存: iot_gateway (key=id, value={installer_id, installer_name}) */
    private transient Map<String, JSONObject> gatewayLocalCache;

    /** 本地缓存: message (key=id) */
    private transient Map<String, JSONObject> messageLocalCache;

    /** 冷启动配置 */
    private static final int COLD_START_MAX_RETRIES = 5;
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public MessageJoinFunction(
            EnvConfig envConfig,
            MapStateDescriptor<String, JSONObject> eventClassificationStateDesc,
            MapStateDescriptor<String, JSONObject> manUserStateDesc) {
        this.envConfig = envConfig;
        this.eventClassificationStateDesc = eventClassificationStateDesc;
        this.manUserStateDesc = manUserStateDesc;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化 JDBC 连接
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(),
                envConfig.getStarrocksUsername(),
                envConfig.getStarrocksPassword());
        
        // 初始化 LRU Cache
        pushMessageLruCache = new LruCache<>(PUSH_MESSAGE_CACHE_SIZE, PUSH_MESSAGE_CACHE_TTL_MS);
        
        // 冷启动加载维表
        userLocalCache = loadTerUserDataWithRetry();
        gatewayLocalCache = loadGatewayDataWithRetry();
        messageLocalCache = loadMessageDataWithRetry();
        
        LOG.info("冷启动维表加载完成: ter_user={}, iot_gateway={}, message={}",
                userLocalCache.size(), gatewayLocalCache.size(), messageLocalCache.size());
    }

    // =====================================================================
    // 冷启动加载方法
    // =====================================================================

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
                            JSONObject dim = new JSONObject();
                            dim.put("account", row.getString("account"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 ter_user 失败 (attempt {}/{})", attempt, COLD_START_MAX_RETRIES);
            }
            if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
        }
        return new HashMap<>();
    }

    private Map<String, JSONObject> loadGatewayDataWithRetry() throws Exception {
        String sql = "SELECT id, installer_id, installer_name FROM ods_hes_rds_iot_gateway_si WHERE id IS NOT NULL";
        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("installer_id", row.get("installer_id"));
                            dim.put("installer_name", row.getString("installer_name"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 iot_gateway 失败 (attempt {}/{})", attempt, COLD_START_MAX_RETRIES);
            }
            if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
        }
        return new HashMap<>();
    }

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
                            result.put(String.valueOf(id), row);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 message 失败 (attempt {}/{})", attempt, COLD_START_MAX_RETRIES);
            }
            if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
        }
        return new HashMap<>();
    }

    // =====================================================================
    // 主流处理
    // =====================================================================

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject wrapper = JSON.parseObject(value);
        if (wrapper == null) return;

        String mainType = wrapper.getString("_main_type");
        String mainData = wrapper.getString("_main_data");

        if (mainType == null || mainData == null) return;

        String result;
        switch (mainType) {
            case "push_message":
                result = processPushMessage(mainData, ctx);
                break;
            case "system_message":
                result = processSystemMessage(mainData, ctx);
                break;
            default:
                LOG.warn("Unknown main type: {}", mainType);
                return;
        }

        if (result != null) {
            // 添加消息类型标识，便于后续分流
            JSONObject resultObj = JSON.parseObject(result);
            resultObj.put("_msg_type", mainType);
            out.collect(resultObj.toJSONString());
        }
    }

    /**
     * 处理 PushMessage 主流
     */
    private String processPushMessage(String value, ReadOnlyContext ctx) throws Exception {
        JSONObject message = JSON.parseObject(value);
        if (message == null) return null;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return null;

        // 删除操作直接透传
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            return result.toJSONString();
        }

        Long id = data.getLong("id");
        Long pushMessageId = data.getLong("push_message_id");
        Long userId = data.getLong("user_id");

        // 1. LRU Cache: ter_push_message
        JSONObject dimPushMessage = lookupPushMessage(pushMessageId);

        // 2. 本地缓存: ter_user
        JSONObject dimUser = userId != null ? userLocalCache.get(String.valueOf(userId)) : null;

        // 3. 本地缓存: iot_gateway
        String gatewayId = dimPushMessage != null ? dimPushMessage.getString("gateway_id") : null;
        JSONObject dimGateway = (gatewayId != null && !gatewayId.isEmpty())
                ? gatewayLocalCache.get(gatewayId) : null;

        // 4. 广播状态: event_classification
        String eventCode = dimPushMessage != null ? dimPushMessage.getString("event") : null;
        ReadOnlyBroadcastState<String, JSONObject> eventClassificationState =
                ctx.getBroadcastState(eventClassificationStateDesc);
        JSONObject dimEventClassification = lookupEventClassificationByFindInSet(eventCode, eventClassificationState);

        // 构建宽表数据
        JSONObject joinedData = buildPushMessageJoinedData(data, dimPushMessage, dimUser, dimGateway, dimEventClassification);

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        return result.toJSONString();
    }

    /**
     * 处理 SystemMessage 主流
     */
    private String processSystemMessage(String value, ReadOnlyContext ctx) throws Exception {
        JSONObject message = JSON.parseObject(value);
        if (message == null) return null;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return null;

        // 删除操作
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            return result.toJSONString();
        }

        Long muId = data.getLong("id");
        Long messageId = data.getLong("message_id");
        Long userId = data.getLong("user_id");
        Integer userType = data.getInteger("user_type");

        // 1. 本地缓存: message
        JSONObject dimMessage = messageId != null ? messageLocalCache.get(String.valueOf(messageId)) : null;

        // 2. 用户账号关联
        String userAccount = null;
        if (userType != null && userId != null) {
            if (userType == 1) {
                // 终端用户: 本地缓存
                JSONObject dimTerUser = userLocalCache.get(String.valueOf(userId));
                userAccount = dimTerUser != null ? dimTerUser.getString("account") : null;
            } else if (userType == 2) {
                // 安装商用户: 广播状态
                ReadOnlyBroadcastState<String, JSONObject> manUserState = ctx.getBroadcastState(manUserStateDesc);
                JSONObject dimManUser = manUserState.get(String.valueOf(userId));
                userAccount = dimManUser != null ? dimManUser.getString("account") : null;
            }
        }

        // 构建宽表数据
        JSONObject joinedData = buildSystemMessageJoinedData(data, dimMessage, userAccount, userType);

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        return result.toJSONString();
    }

    // =====================================================================
    // 广播流处理
    // =====================================================================

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject wrapper = JSON.parseObject(value);
        if (wrapper == null) return;

        String broadcastType = wrapper.getString("_broadcast_type");
        String broadcastData = wrapper.getString("_broadcast_data");

        if (broadcastType == null || broadcastData == null) return;

        switch (broadcastType) {
            case "local_cache":
                processLocalCacheBroadcast(broadcastData);
                break;
            case "event_classification":
                processEventClassificationBroadcast(broadcastData, ctx);
                break;
            case "man_user":
                processManUserBroadcast(broadcastData, ctx);
                break;
            default:
                LOG.warn("Unknown broadcast type: {}", broadcastType);
        }
    }

    private void processLocalCacheBroadcast(String data) {
        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(data,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});

            if (newData == null) return;

            // 更新 ter_user
            Map<String, JSONObject> newUserData = newData.get(MessageDimBroadcastSource.TABLE_TER_USER);
            if (newUserData != null && !newUserData.isEmpty()) {
                userLocalCache = newUserData;
                LOG.debug("广播刷新 ter_user: {} 行", newUserData.size());
            }

            // 更新 iot_gateway
            Map<String, JSONObject> newGatewayData = newData.get(MessageDimBroadcastSource.TABLE_IOT_GATEWAY);
            if (newGatewayData != null && !newGatewayData.isEmpty()) {
                gatewayLocalCache = newGatewayData;
                LOG.debug("广播刷新 iot_gateway: {} 行", newGatewayData.size());
            }

            // 更新 message
            Map<String, JSONObject> newMessageData = newData.get(MessageDimBroadcastSource.TABLE_MESSAGE);
            if (newMessageData != null && !newMessageData.isEmpty()) {
                messageLocalCache = newMessageData;
                LOG.debug("广播刷新 message: {} 行", newMessageData.size());
            }

            LOG.info("本地缓存广播刷新完成: ter_user={}, iot_gateway={}, message={}",
                    userLocalCache.size(), gatewayLocalCache.size(), messageLocalCache.size());
        } catch (Exception e) {
            LOG.error("解析本地缓存广播数据失败", e);
        }
    }

    private void processEventClassificationBroadcast(String data, Context ctx) throws Exception {
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("id");
        if (key == null) return;

        BroadcastState<String, JSONObject> state = ctx.getBroadcastState(eventClassificationStateDesc);

        if ("d".equals(op)) {
            state.remove(key);
        } else {
            JSONObject dim = new JSONObject();
            dim.put("id", dimData.getLong("id"));
            dim.put("name_zh", dimData.getString("name_zh"));
            dim.put("name_en", dimData.getString("name_en"));
            dim.put("events_id", dimData.getString("events_id"));
            state.put(key, dim);
        }
    }

    private void processManUserBroadcast(String data, Context ctx) throws Exception {
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("id");
        if (key == null) return;

        BroadcastState<String, JSONObject> state = ctx.getBroadcastState(manUserStateDesc);

        if ("d".equals(op)) {
            state.remove(key);
        } else {
            JSONObject dim = new JSONObject();
            dim.put("account", dimData.getString("account"));
            state.put(key, dim);
        }
    }

    // =====================================================================
    // 辅助方法
    // =====================================================================

    private JSONObject lookupPushMessage(Long pushMessageId) {
        if (pushMessageId == null) return null;

        String cacheKey = String.valueOf(pushMessageId);
        JSONObject cached = pushMessageLruCache.get(cacheKey);
        if (cached != null) return cached;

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
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("查询 ter_push_message 失败, id={}", pushMessageId, e);
            reconnect();
        }
        return null;
    }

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
                    return ec;
                }
            }
        }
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

    // =====================================================================
    // 构建宽表数据
    // =====================================================================

    private JSONObject buildPushMessageJoinedData(
            JSONObject data, JSONObject dimPushMessage, JSONObject dimUser,
            JSONObject dimGateway, JSONObject dimEventClassification) {

        JSONObject joinedData = new JSONObject();

        joinedData.put("id", data.getLong("id"));
        joinedData.put("push_message_id", data.getLong("push_message_id"));
        joinedData.put("user_id", data.getLong("user_id"));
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
            joinedData.put("creation_date", computeDate(creationTime));
        } else {
            setNullPushMessageFields(joinedData);
        }

        if (dimGateway != null) {
            joinedData.put("installer_id", dimGateway.getInteger("installer_id"));
            joinedData.put("installer_name", dimGateway.getString("installer_name"));
        } else {
            joinedData.put("installer_id", null);
            joinedData.put("installer_name", null);
        }

        if (dimEventClassification != null) {
            joinedData.put("event_classification_id", dimEventClassification.getLong("id"));
            joinedData.put("event_classification_zh", dimEventClassification.getString("name_zh"));
            joinedData.put("event_classification_en", dimEventClassification.getString("name_en"));
        } else {
            joinedData.put("event_classification_id", null);
            joinedData.put("event_classification_zh", null);
            joinedData.put("event_classification_en", null);
        }

        return joinedData;
    }

    private void setNullPushMessageFields(JSONObject joinedData) {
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

    private JSONObject buildSystemMessageJoinedData(
            JSONObject data, JSONObject dimMessage, String userAccount, Integer userType) {

        JSONObject joinedData = new JSONObject();

        joinedData.put("id", data.getLong("id"));
        joinedData.put("message_id", data.getLong("message_id"));
        joinedData.put("user_id", data.getLong("user_id"));
        joinedData.put("user_type", userType);
        joinedData.put("user_type_desc", computeUserTypeDesc(userType));
        joinedData.put("user_account", userAccount);
        joinedData.put("gateway_id", data.getLong("gateway_id"));

        Integer readStatus = data.getInteger("read");
        joinedData.put("read_status", readStatus);
        joinedData.put("read_status_desc", computeReadStatusDesc(readStatus));

        Integer closed = data.getInteger("closed");
        joinedData.put("closed", closed);
        joinedData.put("closed_desc", computeClosedDesc(closed));

        joinedData.put("priority", data.getInteger("priority"));
        joinedData.put("expire_time", data.getString("expire_time"));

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
        }

        String userCreatedTime = data.getString("created_time");
        joinedData.put("user_created_time", userCreatedTime);
        joinedData.put("user_updated_time", data.getString("updated_time"));
        joinedData.put("created_date", computeDate(userCreatedTime));

        return joinedData;
    }

    // =====================================================================
    // 计算方法
    // =====================================================================

    private String computeReadStatusDesc(Integer status) {
        if (status == null) return null;
        switch (status) {
            case 0: return "未读";
            case 1: return "已读";
            default: return "状态" + status;
        }
    }

    private String computeSendStatusDesc(Integer status) {
        if (status == null) return null;
        switch (status) {
            case 0: return "未发送";
            case 1: return "已发送";
            case 2: return "发送失败";
            default: return "状态" + status;
        }
    }

    private String computeMsgTypeDesc(Integer type) {
        if (type == null) return null;
        switch (type) {
            case 1: return "告警";
            case 2: return "后台推送";
            default: return "类型" + type;
        }
    }

    private String computeSendModeDesc(Integer mode) {
        if (mode == null) return null;
        switch (mode) {
            case 0: return "立即发送";
            case 1: return "定时发送";
            default: return "方式" + mode;
        }
    }

    private String computeReceiveModeDesc(Integer mode) {
        if (mode == null) return null;
        switch (mode) {
            case 0: return "按区域";
            case 1: return "按用户";
            default: return "方式" + mode;
        }
    }

    private String computePushTypeDesc(Integer type) {
        if (type == null) return null;
        switch (type) {
            case 1: return "终端用户";
            case 2: return "安装商";
            default: return "类型" + type;
        }
    }

    private String computeMsgOnlineTypeDesc(Integer type) {
        if (type == null) return null;
        switch (type) {
            case 0: return "在线";
            case 1: return "离线";
            default: return "类型" + type;
        }
    }

    private String computeUserTypeDesc(Integer type) {
        if (type == null) return null;
        switch (type) {
            case 1: return "终端用户";
            case 2: return "安装商";
            default: return "类型" + type;
        }
    }

    private String computeClosedDesc(Integer closed) {
        if (closed == null) return null;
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

    private String computeDate(String timestamp) {
        if (timestamp == null || timestamp.length() < 10) return null;
        return timestamp.substring(0, 10);
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        if (userLocalCache != null) userLocalCache.clear();
        if (gatewayLocalCache != null) gatewayLocalCache.clear();
        if (messageLocalCache != null) messageLocalCache.clear();
    }
}
