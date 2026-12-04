package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.api.common.state.MapStateDescriptor;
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
 * 统一的用户关联处理函数
 * <p>
 * 将所有广播流合并处理，使用本地缓存存储维表数据
 */
public class UnifiedUserJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(UnifiedUserJoinFunction.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存 */
    private transient Map<String, JSONObject> countriesCache;      // key: country_id
    private transient Map<String, JSONObject> demoCache;           // key: account
    private transient Map<String, JSONObject> configCache;         // key: account
    private transient Map<String, JSONObject> globalConfigCache;   // key: user_id
    private transient Map<String, JSONObject> fcmCache;            // key: ter_user_id
    private transient Map<String, JSONObject> gatewayCache;        // key: account
    private transient Map<String, JSONObject> appDeviceCache;      // key: email/account

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;
    /** 单表最大缓存条数 */
    private static final int MAX_CACHE_SIZE = 100_000;

    public UnifiedUserJoinFunction(EnvConfig envConfig, MapStateDescriptor<String, String> broadcastStateDesc) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 初始化本地缓存 (必须先初始化，确保不为 null)
        countriesCache = new ConcurrentHashMap<>();
        demoCache = new ConcurrentHashMap<>();
        configCache = new ConcurrentHashMap<>();
        globalConfigCache = new ConcurrentHashMap<>();
        fcmCache = new ConcurrentHashMap<>();
        gatewayCache = new ConcurrentHashMap<>();
        appDeviceCache = new ConcurrentHashMap<>();

        // 冷启动: 从 StarRocks 加载维表数据 (每个加载方法独立 try-catch，确保不会中断其他加载)
        try {
            loadCountriesData();
        } catch (Exception e) {
            LOG.error("冷启动加载 countries 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            loadDemoData();
        } catch (Exception e) {
            LOG.error("冷启动加载 demo 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            loadConfigData();
        } catch (Exception e) {
            LOG.error("冷启动加载 config 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            loadGlobalConfigData();
        } catch (Exception e) {
            LOG.error("冷启动加载 global_config 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            loadFcmData();
        } catch (Exception e) {
            LOG.error("冷启动加载 fcm 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            Map<String, JSONObject> gwData = loadGatewayDataWithRetry();
            if (gwData != null) {
                gatewayCache = new ConcurrentHashMap<>(gwData);
            }
        } catch (Exception e) {
            LOG.error("冷启动加载 gateway 数据异常: {}", e.getMessage(), e);
        }
        
        try {
            Map<String, JSONObject> appData = loadAppDeviceDataWithRetry();
            if (appData != null) {
                appDeviceCache = new ConcurrentHashMap<>(appData);
            }
        } catch (Exception e) {
            LOG.error("冷启动加载 app_device 数据异常: {}", e.getMessage(), e);
        }

        LOG.info("冷启动维表加载完成: countries={}, demo={}, config={}, globalConfig={}, fcm={}, gateway={}, appDevice={}",
                countriesCache.size(), demoCache.size(), configCache.size(),
                globalConfigCache.size(), fcmCache.size(), gatewayCache.size(), appDeviceCache.size());
    }

    private void loadCountriesData() {
        try {
            String sql = "SELECT id, country_en, country_zh, country_code FROM ods_hes_rds_world_countries_si";
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                String key = row.getString("id");
                if (key != null) {
                    countriesCache.put(key, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("冷启动加载 countries 数据失败: {}", e.getMessage());
        }
    }

    private void loadDemoData() {
        try {
            String sql = "SELECT account FROM ods_hes_rds_ter_app_demo_si";
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                String key = row.getString("account");
                if (key != null) {
                    demoCache.put(key, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("冷启动加载 demo 数据失败: {}", e.getMessage());
        }
    }

    private void loadConfigData() {
        try {
            String sql = "SELECT account, benefit_show_flag, enable_recommend_code, recommend_code, " +
                    "welcome_introduction, instructions_solutions, smart_question_number, " +
                    "bill_recognition_number, feedback_price_flag, first_login_time " +
                    "FROM ods_hes_rds_ter_user_configuration_si";
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                String key = row.getString("account");
                if (key != null) {
                    configCache.put(key, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("冷启动加载 config 数据失败: {}", e.getMessage());
        }
    }

    private void loadGlobalConfigData() {
        try {
            String sql = "SELECT user_id, entrance, tip FROM ods_hes_rds_app_user_global_config_si";
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                String key = row.getString("user_id");
                if (key != null) {
                    globalConfigCache.put(key, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("冷启动加载 global_config 数据失败: {}", e.getMessage());
        }
    }

    private void loadFcmData() {
        try {
            String sql = "SELECT ter_user_id, COUNT(*) AS fcm_count, " +
                    "MAX(lang) AS latest_lang FROM ods_hes_rds_ter_user_fcm_si " +
                    "WHERE ter_user_id IS NOT NULL GROUP BY ter_user_id";
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                String key = row.getString("ter_user_id");
                if (key != null) {
                    fcmCache.put(key, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("冷启动加载 fcm 数据失败: {}", e.getMessage());
        }
    }

    private Map<String, JSONObject> loadGatewayDataWithRetry() throws Exception {
        String sql = "SELECT " +
                "account, " +
                "COUNT(*) AS device_count, " +
                "MAX(installer_id) AS installer_id, " +
                "MAX(installer_name) AS installer_name, " +
                "MAX(distributor_id) AS distributor_id, " +
                "MAX(distributor_name) AS distributor_name " +
                "FROM ods_hes_rds_iot_gateway_si " +
                "WHERE account IS NOT NULL AND account != '' " +
                "GROUP BY account " +
                "LIMIT " + MAX_CACHE_SIZE;

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(Math.min(rows.size(), MAX_CACHE_SIZE) * 2);
                    for (JSONObject row : rows) {
                        String account = row.getString("account");
                        if (account != null && !account.isEmpty()) {
                            result.put(account, row);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 gateway 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        return new HashMap<>();
    }

    private Map<String, JSONObject> loadAppDeviceDataWithRetry() throws Exception {
        String sql = "SELECT email, software_version, opt_device, opt_system_version, update_time " +
                "FROM ( " +
                "    SELECT email, software_version, opt_device, opt_system_version, update_time, " +
                "           ROW_NUMBER() OVER (PARTITION BY email ORDER BY update_time DESC) AS rn " +
                "    FROM ods_hes_rds_ter_app_deviceinfo_si " +
                "    WHERE email IS NOT NULL AND email != '' " +
                ") t WHERE rn = 1 " +
                "LIMIT " + MAX_CACHE_SIZE;

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(Math.min(rows.size(), MAX_CACHE_SIZE) * 2);
                    for (JSONObject row : rows) {
                        String email = row.getString("email");
                        if (email != null && !email.isEmpty()) {
                            result.put(email, row);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 app_device 数据失败 (attempt {}/{}): {}",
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
                result.put("data", data);
                out.collect(result.toJSONString());
            return;
        }

        // 过滤非启用用户 (WHERE u.status = 1)
        Integer status = data.getInteger("status");
        if (status == null || status != 1) {
            LOG.debug("跳过非启用用户: id={}, status={}", data.getLong("id"), status);
            return;
        }

        // 获取关联键
        Long userId = data.getLong("id");
        String account = data.getString("account");
        Integer countryId = data.getInteger("country_id");

        // ========== 从本地缓存获取维表数据 (添加 null 保护) ==========
        JSONObject dimCountry = (countryId != null && countriesCache != null) 
                ? countriesCache.get(String.valueOf(countryId)) : null;
        JSONObject dimDemo = (account != null && demoCache != null) 
                ? demoCache.get(account) : null;
        JSONObject dimConfig = (account != null && configCache != null) 
                ? configCache.get(account) : null;
        JSONObject dimGlobalConfig = (userId != null && globalConfigCache != null) 
                ? globalConfigCache.get(String.valueOf(userId)) : null;
        JSONObject dimFcm = (userId != null && fcmCache != null) 
                ? fcmCache.get(String.valueOf(userId)) : null;
        JSONObject dimGateway = (account != null && gatewayCache != null) 
                ? gatewayCache.get(account) : null;
        JSONObject dimAppDevice = (account != null && appDeviceCache != null) 
                ? appDeviceCache.get(account) : null;

        // ========== 构建宽表数据 ==========
        JSONObject joinedData = new JSONObject();

        // 用户基础信息
        joinedData.put("user_id", userId);
        joinedData.put("account", account);
        joinedData.put("nickname", data.getString("nickname"));
        joinedData.put("user_name", data.getString("user_name"));
        joinedData.put("contact_number", data.getString("contact_number"));
        joinedData.put("first_name", data.getString("first_name"));
        joinedData.put("last_name", data.getString("last_name"));

        // 地理位置信息
        joinedData.put("country_id", countryId);
        String userCountry = data.getString("country");
        String countryEn = dimCountry != null ? dimCountry.getString("country_en") : null;
        joinedData.put("country", userCountry != null && !userCountry.isEmpty() ? userCountry : countryEn);
        joinedData.put("country_zh", dimCountry != null ? dimCountry.getString("country_zh") : null);
        joinedData.put("country_code", dimCountry != null ? dimCountry.getString("country_code") : null);
        joinedData.put("province", data.getString("province"));
        joinedData.put("city", data.getString("city"));
        joinedData.put("region", data.getString("region"));
        joinedData.put("zip_code", data.getString("zip_code"));

        // 状态与活跃信息
        joinedData.put("status", status);
        joinedData.put("status_desc", computeStatusDesc(status));
        String registrationTime = data.getString("registration_time");
        joinedData.put("registration_time", registrationTime);
        String loginFinallyTime = data.getString("login_finally_time");
        joinedData.put("login_finally_time", loginFinallyTime);
        joinedData.put("login_count", data.getInteger("login_count"));
        joinedData.put("register_date", computeRegisterDate(registrationTime));

        // 设备与安装商信息
        if (dimGateway != null) {
            Integer deviceCount = dimGateway.getInteger("device_count");
            joinedData.put("device_count", deviceCount != null ? deviceCount : 0);
            joinedData.put("installer_id", dimGateway.getInteger("installer_id"));
            joinedData.put("installer_name", dimGateway.getString("installer_name"));
            joinedData.put("distributor_id", dimGateway.getInteger("distributor_id"));
            joinedData.put("distributor_name", dimGateway.getString("distributor_name"));
        } else {
            joinedData.put("device_count", 0);
            joinedData.put("installer_id", null);
            joinedData.put("installer_name", null);
            joinedData.put("distributor_id", null);
            joinedData.put("distributor_name", null);
        }

        // APP设备信息
        if (dimAppDevice != null) {
            joinedData.put("app_version", dimAppDevice.getString("software_version"));
            joinedData.put("device_type", dimAppDevice.getString("opt_device"));
            joinedData.put("os_version", dimAppDevice.getString("opt_system_version"));
            joinedData.put("app_last_active_time", dimAppDevice.getString("update_time"));
        } else {
            joinedData.put("app_version", null);
            joinedData.put("device_type", null);
            joinedData.put("os_version", null);
            joinedData.put("app_last_active_time", null);
        }

        // Demo用户标记
        boolean isDemo = dimDemo != null;
        joinedData.put("is_demo", isDemo ? 1 : 0);
        joinedData.put("is_demo_desc", isDemo ? "Demo" : "正式");

        // 其他标记字段
        joinedData.put("survey_flag", data.getInteger("survey_flag"));
        joinedData.put("survey_time", data.getString("survey_time"));
        joinedData.put("warn_flag", data.getInteger("warn_flag"));
        joinedData.put("vpp_banner_dismissed", data.getInteger("vpp_banner_dismissed"));
        joinedData.put("creation_time", data.getString("creation_time"));
        joinedData.put("turnover_time", data.getString("turnover_time"));

        // 用户配置信息
        Integer benefitShowFlag = dimConfig != null ? dimConfig.getInteger("benefit_show_flag") : null;
        joinedData.put("benefit_show_flag", benefitShowFlag);
        joinedData.put("benefit_show_desc", computeBenefitShowDesc(benefitShowFlag));
        joinedData.put("enable_recommend_code", dimConfig != null ? dimConfig.getInteger("enable_recommend_code") : null);
        String recommendCode = dimConfig != null ? dimConfig.getString("recommend_code") : null;
        joinedData.put("recommend_code", recommendCode);
        joinedData.put("has_recommend_code", (recommendCode != null && !recommendCode.isEmpty()) ? 1 : 0);
        joinedData.put("welcome_introduction", dimConfig != null ? dimConfig.getInteger("welcome_introduction") : null);
        joinedData.put("instructions_solutions", dimConfig != null ? dimConfig.getInteger("instructions_solutions") : null);
        String smartQuestionNumber = dimConfig != null ? dimConfig.getString("smart_question_number") : null;
        joinedData.put("smart_question_count", computeCommaCount(smartQuestionNumber));
        String billRecognitionNumber = dimConfig != null ? dimConfig.getString("bill_recognition_number") : null;
        joinedData.put("bill_recognition_count", computeCommaCount(billRecognitionNumber));
        joinedData.put("feedback_price_flag", dimConfig != null ? dimConfig.getInteger("feedback_price_flag") : null);

        // APP全局配置
        joinedData.put("entrance_config", dimGlobalConfig != null ? dimGlobalConfig.getString("entrance") : null);
        joinedData.put("tip_config", dimGlobalConfig != null ? dimGlobalConfig.getString("tip") : null);

        // FCM推送信息
        if (dimFcm != null) {
            Integer fcmCount = dimFcm.getInteger("fcm_count");
            joinedData.put("fcm_token_count", fcmCount != null ? fcmCount : 0);
            joinedData.put("latest_fcm_lang", dimFcm.getString("latest_lang"));
        } else {
            joinedData.put("fcm_token_count", 0);
            joinedData.put("latest_fcm_lang", null);
        }
        joinedData.put("config_first_login_time", dimConfig != null ? dimConfig.getString("first_login_time") : null);

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        out.collect(result.toJSONString());
        
        } catch (Exception e) {
            LOG.error("processElement 处理异常: value={}, error={}", 
                    value != null ? value.substring(0, Math.min(500, value.length())) : "null", 
                    e.getMessage(), e);
            throw e;  // 重新抛出异常，让 Flink 知道处理失败
        }
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            LOG.warn("收到空的广播消息");
            return;
        }

        JSONObject wrapper = JSON.parseObject(value);
        if (wrapper == null) {
            LOG.warn("广播消息解析失败: {}", value.substring(0, Math.min(200, value.length())));
            return;
        }

        String broadcastType = wrapper.getString("_broadcast_type");
        String broadcastData = wrapper.getString("_broadcast_data");

        if (broadcastType == null) {
            LOG.warn("广播消息缺少 _broadcast_type");
            return;
        }
        
        if (broadcastData == null) {
            LOG.warn("广播消息缺少 _broadcast_data, type={}", broadcastType);
            return;
        }

        LOG.debug("收到广播消息: type={}, dataLen={}", broadcastType, broadcastData.length());

        switch (broadcastType) {
            case "countries":
                processCountriesBroadcast(broadcastData);
                break;
            case "demo":
                processDemoBroadcast(broadcastData);
                break;
            case "config":
                processConfigBroadcast(broadcastData);
                break;
            case "global_config":
                processGlobalConfigBroadcast(broadcastData);
                break;
            case "fcm":
                processFcmBroadcast(broadcastData);
                break;
            case "local_cache":
                processLocalCacheBroadcast(broadcastData);
                break;
            default:
                LOG.warn("Unknown broadcast type: {}", broadcastType);
        }
    }

    private void processCountriesBroadcast(String data) {
        if (countriesCache == null) {
            countriesCache = new ConcurrentHashMap<>();
        }
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;
        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("id");
        if (key == null) return;

        if ("d".equals(op)) {
            countriesCache.remove(key);
        } else {
            countriesCache.put(key, dimData);
        }
    }

    private void processDemoBroadcast(String data) {
        if (demoCache == null) {
            demoCache = new ConcurrentHashMap<>();
        }
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;
        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("account");
        if (key == null) return;

        if ("d".equals(op)) {
            demoCache.remove(key);
        } else {
            demoCache.put(key, dimData);
        }
    }

    private void processConfigBroadcast(String data) {
        if (configCache == null) {
            configCache = new ConcurrentHashMap<>();
        }
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;
        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("account");
        if (key == null) return;

        if ("d".equals(op)) {
            configCache.remove(key);
        } else {
            configCache.put(key, dimData);
        }
    }

    private void processGlobalConfigBroadcast(String data) {
        if (globalConfigCache == null) {
            globalConfigCache = new ConcurrentHashMap<>();
        }
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;
        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("user_id");
        if (key == null) return;

        if ("d".equals(op)) {
            globalConfigCache.remove(key);
        } else {
            globalConfigCache.put(key, dimData);
        }
    }

    private void processFcmBroadcast(String data) {
        if (fcmCache == null) {
            fcmCache = new ConcurrentHashMap<>();
        }
        JSONObject message = JSON.parseObject(data);
        if (message == null) return;
        String op = message.getString("op");
        JSONObject dimData = message.getJSONObject("data");
        if (dimData == null) return;

        String key = dimData.getString("ter_user_id");
        if (key == null) return;

        if ("d".equals(op)) {
            fcmCache.remove(key);
        } else {
            JSONObject fcmData = new JSONObject();
            fcmData.put("fcm_count", dimData.getInteger("fcm_count"));
            fcmData.put("latest_lang", dimData.getString("lang"));
            fcmCache.put(key, fcmData);
        }
    }

    private void processLocalCacheBroadcast(String data) {
        try {
            // data 是 _broadcast_data 的值，它本身是一个 JSON 字符串
            // 格式: {"table": "gateway/app_device", "data": {...}}
            JSONObject wrapper = JSON.parseObject(data);
            if (wrapper == null) {
                LOG.warn("本地缓存广播数据解析失败: data is null, raw={}", 
                        data != null ? data.substring(0, Math.min(200, data.length())) : "null");
                return;
            }

            String table = wrapper.getString("table");
            JSONObject tableData = wrapper.getJSONObject("data");
            
            if (table == null) {
                LOG.warn("本地缓存广播数据格式错误: table is null");
                return;
            }
            
            if (tableData == null) {
                LOG.warn("本地缓存广播数据格式错误: data is null for table={}", table);
                return;
            }

            LOG.info("处理本地缓存广播: table={}, dataSize={}", table, tableData.size());

            // 根据 table 类型更新对应的缓存
            if (UserDetailDimBroadcastSource.TABLE_GATEWAY.equals(table)) {
                Map<String, JSONObject> newGatewayData = new ConcurrentHashMap<>(tableData.size() * 2);
                for (Map.Entry<String, Object> entry : tableData.entrySet()) {
                    if (entry.getValue() instanceof JSONObject) {
                        newGatewayData.put(entry.getKey(), (JSONObject) entry.getValue());
                    }
                }
                if (!newGatewayData.isEmpty()) {
                    gatewayCache = newGatewayData;
                    LOG.info("广播刷新 gateway 本地缓存完成: {} 行", newGatewayData.size());
                }
            } else if (UserDetailDimBroadcastSource.TABLE_APP_DEVICE.equals(table)) {
                Map<String, JSONObject> newAppDeviceData = new ConcurrentHashMap<>(tableData.size() * 2);
                for (Map.Entry<String, Object> entry : tableData.entrySet()) {
                    if (entry.getValue() instanceof JSONObject) {
                        newAppDeviceData.put(entry.getKey(), (JSONObject) entry.getValue());
                    }
                }
                if (!newAppDeviceData.isEmpty()) {
                    appDeviceCache = newAppDeviceData;
                    LOG.info("广播刷新 app_device 本地缓存完成: {} 行", newAppDeviceData.size());
                }
            } else {
                LOG.warn("未知的本地缓存表类型: {}", table);
            }

        } catch (Exception e) {
            LOG.error("解析广播缓存数据异常: {}", e.getMessage(), e);
        }
    }

    // ==================== 计算方法 ====================

    private String computeStatusDesc(Integer status) {
        if (status == null) return "状态" + status;
        switch (status) {
            case 0: return "禁用";
            case 1: return "启用";
            default: return "状态" + status;
        }
    }

    private String computeBenefitShowDesc(Integer benefitShowFlag) {
        if (benefitShowFlag == null) return null;
        switch (benefitShowFlag) {
            case 0: return "关闭";
            case 1: return "开启";
            default: return null;
        }
    }

    private String computeRegisterDate(String registrationTime) {
        if (registrationTime == null || registrationTime.isEmpty()) return null;
        try {
            if (registrationTime.length() >= 10) {
                return registrationTime.substring(0, 10);
            }
            return registrationTime;
        } catch (Exception e) {
            return null;
        }
    }

    private Integer computeCommaCount(String str) {
        if (str == null || str.isEmpty()) return 0;
        int count = 1;
        for (char c : str.toCharArray()) {
            if (c == ',') count++;
        }
        return count;
    }

    @Override
    public void close() throws Exception {
        if (countriesCache != null) countriesCache.clear();
        if (demoCache != null) demoCache.clear();
        if (configCache != null) configCache.clear();
        if (globalConfigCache != null) globalConfigCache.clear();
        if (fcmCache != null) fcmCache.clear();
        if (gatewayCache != null) gatewayCache.clear();
        if (appDeviceCache != null) appDeviceCache.clear();
    }
}
