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
 * 设置明细合并 Job - 统一关联处理函数
 * <p>
 * 整合原有 2 个 Job 的处理逻辑:
 * <ul>
 *   <li>UserPushSettingDetail - 用户推送设置明细</li>
 *   <li>HomeGroupDeviceDetail - Home Group Device 明细</li>
 * </ul>
 * <p>
 * 共享资源:
 * <ul>
 *   <li>ter_user 本地缓存 (共享)</li>
 * </ul>
 */
public class SettingJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(SettingJoinFunction.class);

    private final EnvConfig envConfig;

    /** 统一广播状态描述符 */
    public static final MapStateDescriptor<String, String> UNIFIED_BROADCAST_STATE_DESC =
            new MapStateDescriptor<>("setting-unified-broadcast-state", Types.STRING, Types.STRING);

    /** 共享本地缓存: ter_user_by_id (key=id, value={account}) */
    private transient Map<String, JSONObject> userByIdLocalCache;

    /** 共享本地缓存: ter_user_by_account (key=account, value={id}) */
    private transient Map<String, JSONObject> userByAccountLocalCache;

    /** 本地缓存: site_address_info (key=user_account, value={country, province, city}) */
    private transient Map<String, JSONObject> addressLocalCache;

    /** 本地缓存: iot_home_group (key=id, value={...}) */
    private transient Map<String, JSONObject> homeGroupLocalCache;

    /** 冷启动配置 */
    private static final int COLD_START_MAX_RETRIES = 5;
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;
    private static final int MAX_CACHE_SIZE = 100_000;

    public SettingJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化本地缓存
        userByIdLocalCache = new ConcurrentHashMap<>();
        userByAccountLocalCache = new ConcurrentHashMap<>();
        addressLocalCache = new ConcurrentHashMap<>();
        homeGroupLocalCache = new ConcurrentHashMap<>();

        // 冷启动加载维表
        try {
            loadTerUserDataWithRetry();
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

        try {
            loadHomeGroupData();
        } catch (Exception e) {
            LOG.error("冷启动加载 home_group 数据异常: {}", e.getMessage(), e);
        }

        LOG.info("冷启动维表加载完成: ter_user_by_id={}, ter_user_by_account={}, address_info={}, home_group={}",
                userByIdLocalCache.size(), userByAccountLocalCache.size(),
                addressLocalCache.size(), homeGroupLocalCache.size());
    }

    // =====================================================================
    // 冷启动加载方法
    // =====================================================================

    private void loadTerUserDataWithRetry() throws Exception {
        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE id IS NOT NULL LIMIT " + MAX_CACHE_SIZE;
        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        String account = row.getString("account");
                        if (id != null) {
                            JSONObject dimById = new JSONObject();
                            dimById.put("account", account);
                            userByIdLocalCache.put(String.valueOf(id), dimById);
                        }
                        if (account != null && !account.isEmpty()) {
                            JSONObject dimByAccount = new JSONObject();
                            dimByAccount.put("id", id);
                            userByAccountLocalCache.put(account, dimByAccount);
                        }
                    }
                    return;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 ter_user 失败 (attempt {}/{})", attempt, COLD_START_MAX_RETRIES);
            }
            if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
        }
    }

    private Map<String, JSONObject> loadAddressInfoDataWithRetry() throws Exception {
        String sql = "SELECT user_account, country, province, city FROM ods_hes_rds_site_address_info_si " +
                "WHERE user_account IS NOT NULL AND user_account != '' LIMIT " + MAX_CACHE_SIZE;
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
                LOG.warn("冷启动加载 address_info 失败 (attempt {}/{})", attempt, COLD_START_MAX_RETRIES);
            }
            if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
        }
        return new HashMap<>();
    }

    private void loadHomeGroupData() {
        String sql = "SELECT id, group_name, user_account, installer_id, installer_name, " +
                "site_id, address, time_zone FROM ods_hes_rds_iot_home_group_si LIMIT " + MAX_CACHE_SIZE;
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
            case "push_setting":
                result = processPushSetting(mainData);
                break;
            case "home_group_device":
                result = processHomeGroupDevice(mainData);
                break;
            default:
                LOG.warn("Unknown main type: {}", mainType);
                return;
        }

        if (result != null) {
            JSONObject resultObj = JSON.parseObject(result);
            resultObj.put("_msg_type", mainType);
            out.collect(resultObj.toJSONString());
        }
    }

    /**
     * 处理 PushSetting 主流
     */
    private String processPushSetting(String value) {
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

        Long id = data.getLong("id");
        Long userId = data.getLong("user_id");
        String classificationsId = data.getString("classifications_id");

        // 本地缓存关联: ter_user_by_id
        String userAccount = null;
        if (userId != null) {
            JSONObject dimUser = userByIdLocalCache.get(String.valueOf(userId));
            if (dimUser != null) {
                userAccount = dimUser.getString("account");
            }
        }

        // 构建宽表数据
        JSONObject joinedData = new JSONObject();
        joinedData.put("id", id);
        joinedData.put("user_id", userId);
        joinedData.put("user_account", userAccount);
        joinedData.put("classifications_id", classificationsId);

        // 计算订阅分类数量
        int subscribedCount = 0;
        if (classificationsId != null && !classificationsId.isEmpty()) {
            subscribedCount = classificationsId.split(",").length;
        }
        joinedData.put("subscribed_count", subscribedCount);

        joinedData.put("block_time", data.getString("block_time"));
        joinedData.put("week_date", data.getString("week_date"));

        Integer blockTimeFlag = data.getInteger("block_time_flag");
        joinedData.put("block_time_flag", blockTimeFlag);
        joinedData.put("block_time_flag_desc", computeBlockTimeFlagDesc(blockTimeFlag));

        joinedData.put("create_time", data.getString("create_time"));
        joinedData.put("update_time", data.getString("update_time"));

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        return result.toJSONString();
    }

    /**
     * 处理 HomeGroupDevice 主流
     */
    private String processHomeGroupDevice(String value) {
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
            deleteData.put("id", data.getInteger("id"));
            result.put("data", deleteData);
            return result.toJSONString();
        }

        Integer id = data.getInteger("id");
        Integer groupId = data.getInteger("group_id");
        String account = data.getString("account");
        String gatewayId = data.getString("gateway_id");

        // 1. 本地缓存关联: iot_home_group
        JSONObject dimHomeGroup = groupId != null ? homeGroupLocalCache.get(String.valueOf(groupId)) : null;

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

        // 2. 本地缓存关联: ter_user_by_account (获取 user_id)
        Long userId = null;
        if (userAccount != null && !userAccount.isEmpty()) {
            JSONObject dimUser = userByAccountLocalCache.get(userAccount);
            if (dimUser != null) {
                userId = dimUser.getLong("id");
            }
        }

        // 3. 本地缓存关联: site_address_info
        String country = null;
        String province = null;
        String city = null;
        if (userAccount != null && !userAccount.isEmpty()) {
            JSONObject dimAddress = addressLocalCache.get(userAccount);
            if (dimAddress != null) {
                country = dimAddress.getString("country");
                province = dimAddress.getString("province");
                city = dimAddress.getString("city");
            }
        }

        // 构建宽表数据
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
            case "home_group":
                processHomeGroupBroadcast(broadcastData);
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

            // 更新 ter_user_by_id
            Map<String, JSONObject> newUserByIdData = newData.get(SettingDimBroadcastSource.TABLE_TER_USER_BY_ID);
            if (newUserByIdData != null && !newUserByIdData.isEmpty()) {
                userByIdLocalCache = new ConcurrentHashMap<>(newUserByIdData);
                LOG.debug("广播刷新 ter_user_by_id: {} 行", newUserByIdData.size());
            }

            // 更新 ter_user_by_account
            Map<String, JSONObject> newUserByAccountData = newData.get(SettingDimBroadcastSource.TABLE_TER_USER_BY_ACCOUNT);
            if (newUserByAccountData != null && !newUserByAccountData.isEmpty()) {
                userByAccountLocalCache = new ConcurrentHashMap<>(newUserByAccountData);
                LOG.debug("广播刷新 ter_user_by_account: {} 行", newUserByAccountData.size());
            }

            // 更新 site_address_info
            Map<String, JSONObject> newAddressData = newData.get(SettingDimBroadcastSource.TABLE_ADDRESS_INFO);
            if (newAddressData != null && !newAddressData.isEmpty()) {
                addressLocalCache = new ConcurrentHashMap<>(newAddressData);
                LOG.debug("广播刷新 address_info: {} 行", newAddressData.size());
            }

            LOG.info("本地缓存广播刷新完成: ter_user_by_id={}, ter_user_by_account={}, address_info={}",
                    userByIdLocalCache.size(), userByAccountLocalCache.size(), addressLocalCache.size());
        } catch (Exception e) {
            LOG.error("解析本地缓存广播数据失败", e);
        }
    }

    private void processHomeGroupBroadcast(String data) {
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

    // =====================================================================
    // 计算方法
    // =====================================================================

    private String computeBlockTimeFlagDesc(Integer blockTimeFlag) {
        if (blockTimeFlag == null) return null;
        switch (blockTimeFlag) {
            case 0: return "关闭";
            case 1: return "开启";
            default: return "状态" + blockTimeFlag;
        }
    }

    @Override
    public void close() throws Exception {
        if (userByIdLocalCache != null) userByIdLocalCache.clear();
        if (userByAccountLocalCache != null) userByAccountLocalCache.clear();
        if (addressLocalCache != null) addressLocalCache.clear();
        if (homeGroupLocalCache != null) homeGroupLocalCache.clear();
    }
}
