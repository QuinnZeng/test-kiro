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
import java.util.concurrent.ConcurrentHashMap;

/**
 * DWD Home Group Device 明细宽表关联处理函数
 * <p>
 * 消费 ods_hes_rds_iot_home_group_device_si 主流，关联多个维度表：
 * - 本地缓存: iot_home_group (群组信息，冷启动加载 + Kafka CDC 更新)
 * - 本地缓存: ter_user (用户信息，冷启动加载 + 定时广播刷新)
 * - 本地缓存: site_address_info (地址信息，冷启动加载 + 定时广播刷新)
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_home_group_device_detail_si
 */
public class HomeGroupDeviceJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(HomeGroupDeviceJoinFunction.class);

    private final EnvConfig envConfig;

    /** 统一广播状态描述符 */
    public static final MapStateDescriptor<String, String> UNIFIED_BROADCAST_STATE_DESC =
            new MapStateDescriptor<>("unified-broadcast-state", Types.STRING, Types.STRING);

    /** 本地缓存: iot_home_group (key=id, value={group_name, user_account, installer_id, installer_name, site_id, address, time_zone}) */
    private transient Map<String, JSONObject> homeGroupLocalCache;
    
    /** 本地缓存: ter_user (key=account, value={id}) */
    private transient Map<String, JSONObject> userLocalCache;
    
    /** 本地缓存: site_address_info (key=user_account, value={country, province, city}) */
    private transient Map<String, JSONObject> addressLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;
    /** 单表最大缓存条数 */
    private static final int MAX_CACHE_SIZE = 100_000;

    public HomeGroupDeviceJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化本地缓存
        homeGroupLocalCache = new ConcurrentHashMap<>();
        userLocalCache = new ConcurrentHashMap<>();
        addressLocalCache = new ConcurrentHashMap<>();
        
        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        try {
            loadHomeGroupData();
        } catch (Exception e) {
            LOG.error("冷启动加载 home_group 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            Map<String, JSONObject> userData = loadTerUserDataWithRetry();
            if (userData != null) {
                userLocalCache = new ConcurrentHashMap<>(userData);
            }
        } catch (Exception e) {
            LOG.error("冷启动加载 ter_user 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            Map<String, JSONObject> addressData = loadAddressInfoDataWithRetry();
            if (addressData != null) {
                addressLocalCache = new ConcurrentHashMap<>(addressData);
            }
        } catch (Exception e) {
            LOG.error("冷启动加载 address_info 数据异常: {}", e.getMessage(), e);
        }
        
        LOG.info("冷启动维表加载完成: home_group={} 行, ter_user={} 行, address_info={} 行",
                homeGroupLocalCache.size(), userLocalCache.size(), addressLocalCache.size());
    }

    /**
     * 冷启动加载 iot_home_group 数据
     */
    private void loadHomeGroupData() {
        String sql = "SELECT id, group_name, user_account, installer_id, installer_name, " +
                "site_id, address, time_zone FROM ods_hes_rds_iot_home_group_si " +
                "LIMIT " + MAX_CACHE_SIZE;
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                String id = row.getString("id");
                if (id != null) {
                    JSONObject dim = new JSONObject();
                    dim.put("group_name", row.getString("group_name"));
                    dim.put("user_account", row.getString("user_account"));
                    dim.put("installer_id", row.getInteger("installer_id"));
                    dim.put("installer_name", row.getString("installer_name"));
                    dim.put("site_id", row.getInteger("site_id"));
                    dim.put("address", row.getString("address"));
                    dim.put("time_zone", row.getFloat("time_zone"));
                    homeGroupLocalCache.put(id, dim);
                }
            }
        } catch (Exception e) {
            LOG.warn("冷启动加载 home_group 数据失败: {}", e.getMessage());
        }
    }

    /**
     * 冷启动加载 ter_user 数据（带重试）
     */
    private Map<String, JSONObject> loadTerUserDataWithRetry() throws Exception {
        String sql = "SELECT account, id FROM ods_hes_rds_ter_user_si " +
                "WHERE account IS NOT NULL AND account != '' " +
                "LIMIT " + MAX_CACHE_SIZE;

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        String account = row.getString("account");
                        if (account != null && !account.isEmpty()) {
                            JSONObject dim = new JSONObject();
                            dim.put("id", row.getLong("id"));
                            result.put(account, dim);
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
        return new HashMap<>();
    }

    /**
     * 冷启动加载 site_address_info 数据（带重试）
     */
    private Map<String, JSONObject> loadAddressInfoDataWithRetry() throws Exception {
        String sql = "SELECT user_account, country, province, city " +
                "FROM ods_hes_rds_site_address_info_si " +
                "WHERE user_account IS NOT NULL AND user_account != '' " +
                "LIMIT " + MAX_CACHE_SIZE;

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        String userAccount = row.getString("user_account");
                        if (userAccount != null && !userAccount.isEmpty()) {
                            JSONObject dim = new JSONObject();
                            dim.put("country", row.getString("country"));
                            dim.put("province", row.getString("province"));
                            dim.put("city", row.getString("city"));
                            result.put(userAccount, dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 site_address_info 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        return new HashMap<>();
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        try {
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
                deleteData.put("id", data.getInteger("id"));
                result.put("data", deleteData);
                out.collect(result.toJSONString());
                return;
            }

            // 获取主流关联键
            Integer id = data.getInteger("id");
            Integer groupId = data.getInteger("group_id");
            String account = data.getString("account");
            String gatewayId = data.getString("gateway_id");

            // ========== 1. 本地缓存关联：iot_home_group ==========
            JSONObject dimHomeGroup = (groupId != null && homeGroupLocalCache != null) 
                    ? homeGroupLocalCache.get(String.valueOf(groupId)) : null;

            String groupName = null;
            String userAccount = null;
            Integer installerId = null;
            String installerName = null;
            Integer siteId = null;
            String address = null;
            Float timeZone = null;

            if (dimHomeGroup != null) {
                groupName = dimHomeGroup.getString("group_name");
                userAccount = dimHomeGroup.getString("user_account");
                installerId = dimHomeGroup.getInteger("installer_id");
                installerName = dimHomeGroup.getString("installer_name");
                siteId = dimHomeGroup.getInteger("site_id");
                address = dimHomeGroup.getString("address");
                timeZone = dimHomeGroup.getFloat("time_zone");
            }

            // ========== 2. 本地缓存关联：ter_user (获取 user_id) ==========
            Long userId = null;
            if (userAccount != null && !userAccount.isEmpty() && userLocalCache != null) {
                JSONObject dimUser = userLocalCache.get(userAccount);
                if (dimUser != null) {
                    userId = dimUser.getLong("id");
                }
            }

            // ========== 3. 本地缓存关联：site_address_info (获取地址信息) ==========
            String country = null;
            String province = null;
            String city = null;
            if (userAccount != null && !userAccount.isEmpty() && addressLocalCache != null) {
                JSONObject dimAddress = addressLocalCache.get(userAccount);
                if (dimAddress != null) {
                    country = dimAddress.getString("country");
                    province = dimAddress.getString("province");
                    city = dimAddress.getString("city");
                }
            }

            // ========== 4. 构建宽表数据 ==========
            JSONObject joinedData = new JSONObject();
            joinedData.put("id", id);
            joinedData.put("group_id", groupId);
            joinedData.put("group_name", groupName);
            joinedData.put("account", account);
            joinedData.put("user_account", userAccount);
            joinedData.put("user_id", userId);
            joinedData.put("gateway_id", gatewayId);
            joinedData.put("installer_id", installerId);
            joinedData.put("installer_name", installerName);
            joinedData.put("site_id", siteId);
            joinedData.put("country", country);
            joinedData.put("province", province);
            joinedData.put("city", city);
            joinedData.put("address", address);
            joinedData.put("time_zone", timeZone);

            // 输出结果
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", joinedData);
            out.collect(result.toJSONString());
            
        } catch (Exception e) {
            LOG.error("processElement 处理异常: {}", e.getMessage(), e);
            throw e;
        }
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        try {
            JSONObject wrapper = JSON.parseObject(value);
            if (wrapper == null) return;

            String broadcastType = wrapper.getString("_broadcast_type");
            String broadcastData = wrapper.getString("_broadcast_data");

            if (broadcastType == null || broadcastData == null) return;

            switch (broadcastType) {
                case "home_group":
                    processHomeGroupBroadcast(broadcastData);
                    break;
                case "local_cache":
                    processLocalCacheBroadcast(broadcastData);
                    break;
                default:
                    LOG.warn("Unknown broadcast type: {}", broadcastType);
            }
        } catch (Exception e) {
            LOG.error("processBroadcastElement 处理异常: {}", e.getMessage(), e);
        }
    }

    private void processHomeGroupBroadcast(String data) {
        if (homeGroupLocalCache == null) {
            homeGroupLocalCache = new ConcurrentHashMap<>();
        }
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;
        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("id");
        if (key == null) return;

        if ("d".equals(op)) {
            homeGroupLocalCache.remove(key);
        } else {
            JSONObject dim = new JSONObject();
            dim.put("group_name", dimData.getString("group_name"));
            dim.put("user_account", dimData.getString("user_account"));
            dim.put("installer_id", dimData.getInteger("installer_id"));
            dim.put("installer_name", dimData.getString("installer_name"));
            dim.put("site_id", dimData.getInteger("site_id"));
            dim.put("address", dimData.getString("address"));
            dim.put("time_zone", dimData.getFloat("time_zone"));
            homeGroupLocalCache.put(key, dim);
        }
    }

    private void processLocalCacheBroadcast(String data) {
        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(data,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});
            
            if (newData == null) return;

            // 更新 ter_user 本地缓存
            Map<String, JSONObject> newUserData = newData.get(HomeGroupDeviceDimBroadcastSource.TABLE_TER_USER);
            if (newUserData != null && !newUserData.isEmpty()) {
                userLocalCache = new ConcurrentHashMap<>(newUserData);
                LOG.info("广播刷新 ter_user 本地缓存: {} 行", newUserData.size());
            }

            // 更新 site_address_info 本地缓存
            Map<String, JSONObject> newAddressData = newData.get(HomeGroupDeviceDimBroadcastSource.TABLE_ADDRESS_INFO);
            if (newAddressData != null && !newAddressData.isEmpty()) {
                addressLocalCache = new ConcurrentHashMap<>(newAddressData);
                LOG.info("广播刷新 address_info 本地缓存: {} 行", newAddressData.size());
            }

            LOG.info("本地缓存广播刷新完成: ter_user={} 行, address_info={} 行",
                    userLocalCache != null ? userLocalCache.size() : 0, 
                    addressLocalCache != null ? addressLocalCache.size() : 0);
        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage(), e);
        }
    }

    @Override
    public void close() throws Exception {
        if (homeGroupLocalCache != null) homeGroupLocalCache.clear();
        if (userLocalCache != null) userLocalCache.clear();
        if (addressLocalCache != null) addressLocalCache.clear();
    }
}
