package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.sql.*;

/**
 * DWD 客户域轻量级明细合并 - 统一处理函数
 * <p>
 * 整合原有 3 个 Job 的处理逻辑:
 * <ul>
 *   <li>FeedbackRecordDetail - 纯 ETL 转换</li>
 *   <li>ConsentRecordDetail - LRU 缓存 JOIN ter_user (通过 account 查 user_id)</li>
 *   <li>ActivityJoinDetail - LRU 缓存 JOIN ter_user (通过 account 查 user_id)</li>
 * </ul>
 * <p>
 * 共享资源:
 * <ul>
 *   <li>JDBC 连接 - 单一连接复用</li>
 *   <li>LRU 缓存 - 统一的 ter_user 缓存 (容量 20000，TTL 5 分钟)</li>
 * </ul>
 */
public class LightweightJoinFunction implements Serializable {

    private static final Logger LOG = LoggerFactory.getLogger(LightweightJoinFunction.class);

    private final EnvConfig envConfig;

    /** 共享 JDBC 连接 */
    private transient Connection connection;

    /** 共享 LRU 缓存: ter_user (key=account, value={id}) */
    private static final int USER_CACHE_SIZE = 20000;
    private static final long USER_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, JSONObject> userByAccountCache;

    /** 连接是否已初始化 */
    private transient boolean initialized = false;

    public LightweightJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    /**
     * 延迟初始化资源 (首次调用时执行)
     */
    private synchronized void ensureInitialized() {
        if (initialized) return;
        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(),
                    envConfig.getStarrocksUsername(),
                    envConfig.getStarrocksPassword());
            userByAccountCache = new LruCache<>(USER_CACHE_SIZE, USER_CACHE_TTL_MS);
            initialized = true;
            LOG.info("LightweightJoinFunction initialized: JDBC connected, LRU cache size={}, TTL={}ms",
                    USER_CACHE_SIZE, USER_CACHE_TTL_MS);
        } catch (Exception e) {
            LOG.error("Failed to initialize LightweightJoinFunction", e);
            throw new RuntimeException("Initialization failed", e);
        }
    }

    // =====================================================================
    // 1. FeedbackRecord 处理 - 纯 ETL 转换，无 JOIN
    // =====================================================================

    /**
     * 处理 ter_feedback_record 记录 (纯 ETL)
     */
    public String processFeedbackRecord(String value) {
        if (value == null || value.isEmpty()) return null;

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.error("Failed to parse feedback_record JSON: {}", value, e);
            return null;
        }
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

        // 构建宽表数据
        JSONObject joinedData = new JSONObject();
        joinedData.put("id", data.getLong("id"));
        joinedData.put("account", data.getString("account"));
        joinedData.put("user_name", data.getString("user_name"));
        joinedData.put("gateway_id", data.getString("gateway_id"));

        // source 字段及描述
        Integer source = data.getInteger("source");
        joinedData.put("source", source);
        joinedData.put("source_desc", computeSourceDesc(source));

        // function_module 字段及描述
        Integer functionModule = data.getInteger("function_module");
        joinedData.put("function_module", functionModule);
        joinedData.put("function_module_desc", computeFunctionModuleDesc(functionModule));

        // type 字段及描述
        Integer type = data.getInteger("type");
        joinedData.put("type", type);
        joinedData.put("type_desc", computeTypeDesc(type));

        // 其他字段
        joinedData.put("content", data.getString("content"));
        joinedData.put("score", data.getInteger("score"));
        joinedData.put("app_ver", data.getString("app_ver"));
        joinedData.put("feedback_time", data.getString("feedback_time"));
        joinedData.put("create_time", data.getString("create_time"));

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        return result.toJSONString();
    }

    // =====================================================================
    // 2. ConsentRecord 处理 - LRU JOIN ter_user
    // =====================================================================

    /**
     * 处理 consent_record 记录 (LRU JOIN)
     */
    public String processConsentRecord(String value) {
        if (value == null || value.isEmpty()) return null;
        ensureInitialized();

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.error("Failed to parse consent_record JSON: {}", value, e);
            return null;
        }
        if (message == null) return null;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return null;

        // 删除操作直接透传
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            return result.toJSONString();
        }

        // 维表关联: 按 account 查询 user_id
        String account = data.getString("account");
        Long userId = lookupUserIdByAccount(account);

        // 构建宽表数据
        JSONObject joinedData = new JSONObject();
        joinedData.put("id", data.getLong("id"));
        joinedData.put("user_id", userId);
        joinedData.put("account", account);
        joinedData.put("email", data.getString("email"));

        Integer userType = data.getInteger("user_type");
        joinedData.put("user_type", userType);
        joinedData.put("user_type_desc", computeUserTypeDescConsent(userType));

        joinedData.put("company", data.getString("company"));
        joinedData.put("policy_version", data.getString("policy_version"));
        joinedData.put("policy_country", data.getString("policy_country"));
        joinedData.put("policy_language", data.getString("policy_language"));

        String consentStatus = data.getString("consent_status");
        joinedData.put("consent_status", consentStatus);
        joinedData.put("consent_status_desc", computeConsentStatusDesc(consentStatus));

        String consentTime = data.getString("consent_time");
        joinedData.put("consent_time", consentTime);
        joinedData.put("consent_date", computeDateFromTimestamp(consentTime));

        joinedData.put("ip_address", data.getString("ip_address"));
        joinedData.put("country", data.getString("country"));
        joinedData.put("language", data.getString("language"));
        joinedData.put("create_time", data.getString("create_time"));

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        return result.toJSONString();
    }

    // =====================================================================
    // 3. ActivityRecord 处理 - LRU JOIN ter_user
    // =====================================================================

    /**
     * 处理活动参与记录 (NPS 或 Common)
     *
     * @param value          JSON 消息
     * @param activitySource "nps" 或 "common"
     */
    public String processActivityRecord(String value, String activitySource) {
        if (value == null || value.isEmpty()) return null;
        ensureInitialized();

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.error("Failed to parse activity JSON: {}", value, e);
            return null;
        }
        if (message == null) return null;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return null;

        Integer id = data.getInteger("id");
        String account = data.getString("account");

        // 删除操作
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("activity_pk", activitySource + "_" + id);
            result.put("data", deleteData);
            return result.toJSONString();
        }

        // 维表关联: 按 account 查询 user_id
        Long userId = lookupUserIdByAccount(account);

        // 构建宽表数据
        JSONObject joinedData = new JSONObject();
        joinedData.put("activity_pk", activitySource + "_" + id);
        joinedData.put("activity_source", activitySource);
        joinedData.put("activity_id", data.getInteger("activity_id"));
        joinedData.put("account", account);
        joinedData.put("user_id", userId != null ? userId.intValue() : null);
        joinedData.put("create_time", data.getString("create_time"));
        joinedData.put("update_time", data.getString("update_time"));

        if ("nps".equals(activitySource)) {
            // NPS 活动特有字段
            joinedData.put("activity_type", "NPS");
            Integer userType = data.getInteger("user_type");
            joinedData.put("user_type", userType);
            joinedData.put("user_type_desc", computeUserTypeDescNps(userType));
            joinedData.put("show_tip_flag", data.getInteger("show_tip_flag"));
            Integer joinFlag = data.getInteger("join_flag");
            joinedData.put("join_flag", joinFlag);
            joinedData.put("join_flag_desc", computeJoinFlagDesc(joinFlag));
            joinedData.put("app_push_flag", data.getInteger("app_push_flag"));
            joinedData.put("times_type", data.getInteger("times_type"));
            joinedData.put("msg_user_id", null);
        } else {
            // Common 活动特有字段
            joinedData.put("activity_type", data.getString("type"));
            joinedData.put("user_type", null);
            joinedData.put("user_type_desc", null);
            joinedData.put("show_tip_flag", data.getInteger("show_tip_flag"));
            joinedData.put("join_flag", null);
            joinedData.put("join_flag_desc", null);
            joinedData.put("app_push_flag", data.getInteger("app_push_flag"));
            joinedData.put("times_type", null);
            joinedData.put("msg_user_id", data.getLong("msg_user_id"));
        }

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        return result.toJSONString();
    }

    // =====================================================================
    // 共享维表查询方法
    // =====================================================================

    /**
     * 按 account 查询用户 ID (共享 LRU 缓存)
     */
    private Long lookupUserIdByAccount(String account) {
        if (account == null || account.isEmpty()) return null;

        // 1. 查缓存
        JSONObject cached = userByAccountCache.get(account);
        if (cached != null) {
            return cached.getLong("id");
        }

        // 2. 查数据库
        String sql = "SELECT id FROM ods_hes_rds_ter_user_si WHERE account = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, account);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    Long userId = rs.getLong("id");
                    JSONObject dim = new JSONObject();
                    dim.put("id", userId);
                    userByAccountCache.put(account, dim);
                    return userId;
                }
            }
        } catch (Exception e) {
            LOG.error("Query ter_user failed, account={}, error={}", account, e.getMessage());
            reconnect();
        }
        return null;
    }

    /**
     * JDBC 重连
     */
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
            LOG.info("StarRocks JDBC reconnected");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC reconnect failed", e);
        }
    }

    // =====================================================================
    // 计算方法 - FeedbackRecord
    // =====================================================================

    private String computeSourceDesc(Integer source) {
        if (source == null) return null;
        switch (source) {
            case 1: return "App";
            case 2: return "FleetView";
            default: return "来源" + source;
        }
    }

    private String computeFunctionModuleDesc(Integer functionModule) {
        if (functionModule == null) return null;
        switch (functionModule) {
            case 1: return "首页";
            case 2: return "能源管理";
            case 3: return "设备设置";
            case 4: return "个人中心";
            default: return "模块" + functionModule;
        }
    }

    private String computeTypeDesc(Integer type) {
        if (type == null) return null;
        switch (type) {
            case 1: return "功能建议";
            case 2: return "问题反馈";
            case 3: return "投诉";
            case 4: return "其他";
            default: return "类型" + type;
        }
    }

    // =====================================================================
    // 计算方法 - ConsentRecord
    // =====================================================================

    private String computeUserTypeDescConsent(Integer userType) {
        if (userType == null) return null;
        switch (userType) {
            case 1: return "终端用户";
            case 2: return "安装商";
            case 3: return "管理员";
            default: return "类型" + userType;
        }
    }

    private String computeConsentStatusDesc(String consentStatus) {
        if (consentStatus == null) return null;
        switch (consentStatus) {
            case "Agree": return "同意";
            case "Reject": return "拒绝";
            default: return consentStatus;
        }
    }

    private String computeDateFromTimestamp(String timestamp) {
        if (timestamp == null || timestamp.length() < 10) return null;
        return timestamp.substring(0, 10);
    }

    // =====================================================================
    // 计算方法 - ActivityRecord
    // =====================================================================

    private String computeUserTypeDescNps(Integer userType) {
        if (userType == null) return null;
        switch (userType) {
            case 88: return "终端用户";
            case 99: return "安装商";
            default: return "类型" + userType;
        }
    }

    private String computeJoinFlagDesc(Integer joinFlag) {
        if (joinFlag == null) return null;
        switch (joinFlag) {
            case 0: return "未参与";
            case 1: return "已参与";
            default: return "状态" + joinFlag;
        }
    }
}
