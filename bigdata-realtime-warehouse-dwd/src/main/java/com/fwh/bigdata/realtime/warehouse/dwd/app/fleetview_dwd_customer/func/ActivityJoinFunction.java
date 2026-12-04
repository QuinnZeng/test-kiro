package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean.DwdCustomerActivityJoinDetailBean;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;

/**
 * DWD 活动参与记录明细宽表关联处理函数
 * <p>
 * 处理 NPS 活动参与记录和通用活动参与记录的维度表关联
 * <p>
 * 维度查询: ter_user (> 100K) - 通过 account 查询 user_id
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_activity_join_detail_si
 */
public class ActivityJoinFunction extends RichMapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ActivityJoinFunction.class);

    private final EnvConfig envConfig;
    private final String activitySource;

    private transient Connection connection;

    // 维度表 LRU 缓存（容量 10000，TTL 5 分钟）
    private static final int DIM_CACHE_SIZE = 10000;
    private static final long DIM_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, JSONObject> userCache;

    /**
     * 构造函数
     *
     * @param envConfig      环境配置
     * @param activitySource 活动来源: "nps" 或 "common"
     */
    public ActivityJoinFunction(EnvConfig envConfig, String activitySource) {
        this.envConfig = envConfig;
        this.activitySource = activitySource;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(),
                envConfig.getStarrocksUsername(),
                envConfig.getStarrocksPassword());
        userCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        LOG.info("StarRocks JDBC connection established, dimension cache initialized, activitySource={}", activitySource);
    }

    @Override
    public String map(String value) throws Exception {
        if (value == null || value.isEmpty()) {
            return null;
        }

        JSONObject message = JSON.parseObject(value);
        if (message == null) {
            return null;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) {
            return null;
        }

        // 获取源数据字段
        Integer id = data.getInteger("id");
        String account = data.getString("account");

        LOG.debug("Processing {} activity record: id={}, account={}, op={}",
                activitySource, id, account, op);

        // 删除操作: 构建最小数据输出
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("activity_pk", activitySource + "_" + id);
            result.put("data", deleteData);
            return result.toJSONString();
        }

        // ========== 维度表查询关联 ==========
        // 查询用户表 (ter_user) - 通过 account 获取 user_id
        JSONObject dimUser = lookupUserByAccount(account);

        // ========== 构建宽表数据 ==========
        DwdCustomerActivityJoinDetailBean bean = new DwdCustomerActivityJoinDetailBean();

        // 主键和来源标识
        bean.setActivityPk(activitySource + "_" + id);
        bean.setActivitySource(activitySource);
        bean.setActivityId(data.getInteger("activity_id"));

        // 用户信息
        bean.setAccount(account);
        if (dimUser != null) {
            bean.setUserId(dimUser.getInteger("id"));
        }

        // 时间字段
        bean.setCreateTime(data.getString("create_time"));
        bean.setUpdateTime(data.getString("update_time"));

        // 根据活动来源设置不同字段
        if ("nps".equals(activitySource)) {
            // NPS 活动特有字段
            bean.setActivityType("NPS");

            Integer userType = data.getInteger("user_type");
            bean.setUserType(userType);
            bean.setUserTypeDesc(computeUserTypeDesc(userType));

            bean.setShowTipFlag(data.getInteger("show_tip_flag"));

            Integer joinFlag = data.getInteger("join_flag");
            bean.setJoinFlag(joinFlag);
            bean.setJoinFlagDesc(computeJoinFlagDesc(joinFlag));

            bean.setAppPushFlag(data.getInteger("app_push_flag"));
            bean.setTimesType(data.getInteger("times_type"));

            // 通用活动特有字段设为 null
            bean.setMsgUserId(null);

        } else {
            // 通用活动特有字段
            bean.setActivityType(data.getString("type"));

            // NPS 活动特有字段设为 null
            bean.setUserType(null);
            bean.setUserTypeDesc(null);
            bean.setJoinFlag(null);
            bean.setJoinFlagDesc(null);
            bean.setTimesType(null);

            bean.setShowTipFlag(data.getInteger("show_tip_flag"));
            bean.setAppPushFlag(data.getInteger("app_push_flag"));
            bean.setMsgUserId(data.getLong("msg_user_id"));
        }

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());

        LOG.debug("Joined {} activity record: activityPk={}, userId={}, account={}",
                activitySource, bean.getActivityPk(), bean.getUserId(), bean.getAccount());

        return result.toJSONString();
    }

    // ==================== 维度查询方法 ====================

    /**
     * 通过 account 查询用户表（带缓存）
     */
    private JSONObject lookupUserByAccount(String account) {
        if (account == null || account.isEmpty()) {
            return null;
        }

        String cacheKey = "account:" + account;
        JSONObject cached = userCache.get(cacheKey);
        if (cached != null) {
            LOG.debug("User cache hit: account={}", account);
            return cached;
        }

        long startTime = System.currentTimeMillis();
        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE account = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, account);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getInt("id"));
                    dim.put("account", rs.getString("account"));
                    userCache.put(cacheKey, dim);
                    long latency = System.currentTimeMillis() - startTime;
                    LOG.debug("User dimension query success: account={}, userId={}, latency={}ms",
                            account, dim.getInteger("id"), latency);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query ter_user, account={}, error={}", account, e.getMessage());
            reconnect();
        }

        long latency = System.currentTimeMillis() - startTime;
        LOG.debug("User dimension query no result: account={}, latency={}ms", account, latency);
        return null;
    }

    // ==================== 计算方法 ====================

    /**
     * 计算用户类型描述 (NPS活动)
     */
    private String computeUserTypeDesc(Integer userType) {
        if (userType == null) {
            return null;
        }
        switch (userType) {
            case 88:
                return "终端用户";
            case 99:
                return "安装商";
            default:
                return "类型" + userType;
        }
    }

    /**
     * 计算参与标识描述 (NPS活动)
     */
    private String computeJoinFlagDesc(Integer joinFlag) {
        if (joinFlag == null) {
            return null;
        }
        switch (joinFlag) {
            case 0:
                return "未参与";
            case 1:
                return "已参与";
            default:
                return "状态" + joinFlag;
        }
    }

    /**
     * 重新连接数据库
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
            LOG.info("StarRocks JDBC reconnection successful");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC reconnection failed", e);
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
    }
}
