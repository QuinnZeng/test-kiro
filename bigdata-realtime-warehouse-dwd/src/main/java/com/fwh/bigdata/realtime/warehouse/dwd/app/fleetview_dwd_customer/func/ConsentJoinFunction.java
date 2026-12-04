package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean.DwdCustomerConsentRecordDetailBean;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;

/**
 * DWD 隐私政策同意记录明细表关联处理函数
 * <p>
 * 消费 ods_hes_rds_consent_record_si 主流，关联维度表：
 * - 维度查询: ods_hes_rds_ter_user_si (> 100K) - 按 account 获取 user_id
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_consent_record_detail_si
 * <p>
 * 缓存策略: LRU缓存，容量 10000，TTL 5 分钟
 */
public class ConsentJoinFunction extends RichMapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ConsentJoinFunction.class);

    private final EnvConfig envConfig;

    /** JDBC 连接 */
    private transient Connection connection;

    /** 用户维表 LRU 缓存（容量 10000，TTL 5 分钟）
     *  key: account (String)
     *  value: user_id (Long)
     */
    private static final int DIM_CACHE_SIZE = 10000;
    private static final long DIM_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, Long> userIdByAccountCache;

    public ConsentJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // 初始化 JDBC 连接
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(),
                envConfig.getStarrocksUsername(),
                envConfig.getStarrocksPassword());
        // 初始化 LRU 缓存
        userIdByAccountCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        LOG.info("DwdCustomerConsentRecordDetailJoinFunction initialized, StarRocks JDBC connected, cache size: {}, TTL: {}ms",
                DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
    }

    @Override
    public String map(String value) throws Exception {
        if (value == null || value.isEmpty()) {
            return null;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse JSON message: {}", value, e);
            return null;
        }

        if (message == null) {
            return null;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            LOG.debug("Skipping message with empty data: op={}", op);
            return null;
        }

        // 删除操作直接透传（只需主键）
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            LOG.debug("Processing DELETE message: id={}", data.getLong("id"));
            return result.toJSONString();
        }

        // ========== 提取主表字段 ==========
        Long id = data.getLong("id");
        String account = data.getString("account");
        String email = data.getString("email");
        Integer userType = data.getInteger("user_type");
        String company = data.getString("company");
        String policyVersion = data.getString("policy_version");
        String policyCountry = data.getString("policy_country");
        String policyLanguage = data.getString("policy_language");
        String consentStatus = data.getString("consent_status");
        String consentTime = data.getString("consent_time");
        String ipAddress = data.getString("ip_address");
        String country = data.getString("country");
        String language = data.getString("language");
        String createTime = data.getString("create_time");

        LOG.debug("Processing consent_record: id={}, account={}, userType={}, consentStatus={}, op={}",
                id, account, userType, consentStatus, op);

        // ========== 维表关联: 按 account 查询 user_id ==========
        Long userId = lookupUserIdByAccount(account);

        // ========== 构建宽表数据 ==========
        DwdCustomerConsentRecordDetailBean bean = new DwdCustomerConsentRecordDetailBean();

        // 主键与关联字段
        bean.setId(id);
        bean.setUserId(userId);
        bean.setAccount(account);
        bean.setEmail(email);

        // 用户类型字段
        bean.setUserType(userType);
        bean.setCompany(company);

        // 政策信息字段
        bean.setPolicyVersion(policyVersion);
        bean.setPolicyCountry(policyCountry);
        bean.setPolicyLanguage(policyLanguage);

        // 同意状态字段
        bean.setConsentStatus(consentStatus);
        bean.setConsentTime(consentTime);

        // 其他信息字段
        bean.setIpAddress(ipAddress);
        bean.setCountry(country);
        bean.setLanguage(language);

        // 时间戳字段
        bean.setCreateTime(createTime);

        // 计算派生字段
        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, userId={}, account={}, userTypeDesc={}, consentStatusDesc={}, consentDate={}",
                bean.getId(), bean.getUserId(), bean.getAccount(),
                bean.getUserTypeDesc(), bean.getConsentStatusDesc(), bean.getConsentDate());

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());
        return result.toJSONString();
    }

    /**
     * 按 account 查询用户ID（带 LRU 缓存）
     * SELECT id FROM ods_hes_rds_ter_user_si WHERE account = ?
     */
    private Long lookupUserIdByAccount(String account) {
        if (account == null || account.isEmpty()) {
            LOG.debug("account is null or empty, skipping dimension lookup");
            return null;
        }

        // 1. 先查缓存
        Long cached = userIdByAccountCache.get(account);
        if (cached != null) {
            LOG.debug("Cache hit for account={}, userId={}", account, cached);
            return cached;
        }

        // 2. 缓存未命中，查询 StarRocks
        String sql = "SELECT id FROM ods_hes_rds_ter_user_si WHERE account = ?";
        long startTime = System.currentTimeMillis();

        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, account);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    Long userId = rs.getLong("id");
                    // 写入缓存
                    userIdByAccountCache.put(account, userId);
                    long elapsed = System.currentTimeMillis() - startTime;
                    LOG.debug("Dimension query success: account={}, userId={}, elapsed={}ms",
                            account, userId, elapsed);
                    return userId;
                } else {
                    long elapsed = System.currentTimeMillis() - startTime;
                    LOG.warn("Dimension lookup miss: account={} not found in ter_user, elapsed={}ms",
                            account, elapsed);
                    return null;
                }
            }
        } catch (Exception e) {
            long elapsed = System.currentTimeMillis() - startTime;
            LOG.error("Dimension query failed: account={}, elapsed={}ms, error={}",
                    account, elapsed, e.getMessage());
            reconnect();
            return null;
        }
    }

    /**
     * JDBC 重连
     */
    private void reconnect() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
        } catch (Exception ignored) {
        }
        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(),
                    envConfig.getStarrocksUsername(),
                    envConfig.getStarrocksPassword());
            LOG.info("StarRocks JDBC reconnected successfully");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC reconnect failed", e);
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
            LOG.info("StarRocks JDBC connection closed");
        }
        super.close();
    }
}
