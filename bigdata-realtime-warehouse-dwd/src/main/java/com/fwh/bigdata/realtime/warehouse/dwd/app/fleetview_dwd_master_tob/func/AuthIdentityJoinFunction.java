package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean.DwdAuthIdentityDetailBean;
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
 * DWD 身份明细表关联处理函数
 * <p>
 * 消费 bigdata_ods_master (source_name = authorization.identity) 主流，关联维度表：
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_account_si (< 10K) - 获取账号信息(email, name)</li>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_tenant_si (< 10K) - 获取租户名称</li>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_application_si (< 10K) - 获取应用信息(name, code)</li>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_identity_extension_si (< 10K) - 获取扩展信息(avatar, job_number, title)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从 StarRocks 加载所有维表到本地缓存</li>
 *   <li>processElement(): 从本地缓存查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，替换本地缓存</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_auth_identity_detail_si
 */
public class AuthIdentityJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthIdentityJoinFunction.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存广播状态描述符 */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("auth-identity-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: account (key=id, value={email, first_name, last_name}) */
    private transient Map<String, JSONObject> accountLocalCache;

    /** 本地缓存: tenant (key=id, value={tenant_name}) */
    private transient Map<String, JSONObject> tenantLocalCache;

    /** 本地缓存: application (key=id, value={app_name, app_code}) */
    private transient Map<String, JSONObject> applicationLocalCache;

    /** 本地缓存: identity_extension (key=identity_id, value={avatar, job_number, title}) */
    private transient Map<String, JSONObject> extensionLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public AuthIdentityJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载所有维表数据到本地缓存
        accountLocalCache = loadAccountDataWithRetry();
        tenantLocalCache = loadTenantDataWithRetry();
        applicationLocalCache = loadApplicationDataWithRetry();
        extensionLocalCache = loadExtensionDataWithRetry();

        LOG.info("冷启动维表加载完成: account={} 行, tenant={} 行, application={} 行, identity_extension={} 行",
                accountLocalCache.size(), tenantLocalCache.size(), 
                applicationLocalCache.size(), extensionLocalCache.size());
    }

    // ==================== 冷启动加载方法 ====================

    /**
     * 冷启动加载账号表数据（带重试）
     */
    private Map<String, JSONObject> loadAccountDataWithRetry() throws Exception {
        String sql = "SELECT id, email, first_name, last_name FROM ods_auth_rds_account_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("email", row.getString("email"));
                            dim.put("first_name", row.getString("first_name"));
                            dim.put("last_name", row.getString("last_name"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 account 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 account 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    /**
     * 冷启动加载租户表数据（带重试）
     */
    private Map<String, JSONObject> loadTenantDataWithRetry() throws Exception {
        String sql = "SELECT id, tenant_name FROM ods_auth_rds_tenant_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("tenant_name", row.getString("tenant_name"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 tenant 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 tenant 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    /**
     * 冷启动加载应用表数据（带重试）
     */
    private Map<String, JSONObject> loadApplicationDataWithRetry() throws Exception {
        String sql = "SELECT id, app_name, app_code FROM ods_auth_rds_application_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("app_name", row.getString("app_name"));
                            dim.put("app_code", row.getString("app_code"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 application 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 application 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    /**
     * 冷启动加载身份扩展表数据（带重试）
     */
    private Map<String, JSONObject> loadExtensionDataWithRetry() throws Exception {
        String sql = "SELECT identity_id, avatar, job_number, title " +
                     "FROM ods_auth_rds_identity_extension_si WHERE identity_id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long identityId = row.getLong("identity_id");
                        if (identityId != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("avatar", row.getString("avatar"));
                            dim.put("job_number", row.getString("job_number"));
                            dim.put("title", row.getString("title"));
                            result.put(String.valueOf(identityId), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 identity_extension 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 identity_extension 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    // ==================== 主流处理 ====================

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            return;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse JSON message: {}", value, e);
            return;
        }

        if (message == null) {
            return;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            LOG.debug("Skipping message with empty data: op={}", op);
            return;
        }

        // 删除操作直接透传（只需主键）
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            LOG.debug("Processing DELETE message: id={}", data.getLong("id"));
            out.collect(result.toJSONString());
            return;
        }

        // ========== 提取主表字段 ==========
        Long id = data.getLong("id");
        Long accountId = data.getLong("account_id");
        Long tenantId = data.getLong("tenant_id");
        Long appId = data.getLong("app_id");

        LOG.debug("Processing identity record: id={}, accountId={}, tenantId={}, appId={}, op={}", 
                id, accountId, tenantId, appId, op);

        // ========== 本地缓存关联: account ==========
        String accountEmail = null;
        String accountName = null;
        if (accountId != null) {
            JSONObject dimAccount = accountLocalCache.get(String.valueOf(accountId));
            if (dimAccount != null) {
                accountEmail = dimAccount.getString("email");
                String firstName = dimAccount.getString("first_name");
                String lastName = dimAccount.getString("last_name");
                // CONCAT(first_name, ' ', last_name)
                if (firstName != null || lastName != null) {
                    StringBuilder sb = new StringBuilder();
                    if (firstName != null) sb.append(firstName);
                    if (firstName != null && lastName != null) sb.append(" ");
                    if (lastName != null) sb.append(lastName);
                    accountName = sb.toString();
                }
                LOG.debug("Local cache lookup account: accountId={}, email={}, name={}", 
                        accountId, accountEmail, accountName);
            } else {
                LOG.debug("No account found in local cache for accountId={}", accountId);
            }
        }

        // ========== 本地缓存关联: tenant ==========
        String tenantName = null;
        if (tenantId != null) {
            JSONObject dimTenant = tenantLocalCache.get(String.valueOf(tenantId));
            if (dimTenant != null) {
                tenantName = dimTenant.getString("tenant_name");
                LOG.debug("Local cache lookup tenant: tenantId={}, tenantName={}", tenantId, tenantName);
            } else {
                LOG.debug("No tenant found in local cache for tenantId={}", tenantId);
            }
        }

        // ========== 本地缓存关联: application ==========
        String appName = null;
        String appCode = null;
        if (appId != null) {
            JSONObject dimApp = applicationLocalCache.get(String.valueOf(appId));
            if (dimApp != null) {
                appName = dimApp.getString("app_name");
                appCode = dimApp.getString("app_code");
                LOG.debug("Local cache lookup application: appId={}, appName={}, appCode={}", 
                        appId, appName, appCode);
            } else {
                LOG.debug("No application found in local cache for appId={}", appId);
            }
        }

        // ========== 本地缓存关联: identity_extension ==========
        String avatar = null;
        String jobNumber = null;
        String title = null;
        if (id != null) {
            JSONObject dimExtension = extensionLocalCache.get(String.valueOf(id));
            if (dimExtension != null) {
                avatar = dimExtension.getString("avatar");
                jobNumber = dimExtension.getString("job_number");
                title = dimExtension.getString("title");
                LOG.debug("Local cache lookup extension: identityId={}, avatar={}, jobNumber={}", 
                        id, avatar, jobNumber);
            } else {
                LOG.debug("No extension found in local cache for identityId={}", id);
            }
        }

        // ========== 构建宽表数据 ==========
        DwdAuthIdentityDetailBean bean = new DwdAuthIdentityDetailBean();

        // 主键与基础字段
        bean.setId(id);
        bean.setAccountId(accountId);

        // 账号关联字段
        bean.setAccountEmail(accountEmail);
        bean.setAccountName(accountName);

        // 租户关联字段
        bean.setTenantId(tenantId);
        bean.setTenantName(tenantName);

        // 应用关联字段
        bean.setAppId(appId);
        bean.setAppName(appName);
        bean.setAppCode(appCode);

        // 身份信息字段
        bean.setIdentityName(data.getString("identity_name"));
        bean.setIdentityType(data.getString("identity_type"));
        bean.setRequiresAuthorization(data.getInteger("requires_authorization"));
        bean.setStatus(data.getString("status"));

        // 扩展信息字段
        bean.setAvatar(avatar);
        bean.setJobNumber(jobNumber);
        bean.setTitle(title);

        // 时间戳字段
        bean.setCreatedTime(data.getString("created_time"));
        bean.setUpdatedTime(data.getString("updated_time"));

        // 计算派生字段
        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, accountName={}, tenantName={}, appName={}, identityTypeDesc={}",
                bean.getId(), bean.getAccountName(), bean.getTenantName(), 
                bean.getAppName(), bean.getIdentityTypeDesc());

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());
        out.collect(result.toJSONString());
    }

    // ==================== 广播流处理 ====================

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});

            if (newData == null) return;

            // 更新 account 本地缓存
            Map<String, JSONObject> newAccountData = newData.get(AuthIdentityDimBroadcastSource.TABLE_ACCOUNT);
            if (newAccountData != null && !newAccountData.isEmpty()) {
                accountLocalCache = newAccountData;
                LOG.info("广播刷新 account 本地缓存: {} 行", newAccountData.size());
            }

            // 更新 tenant 本地缓存
            Map<String, JSONObject> newTenantData = newData.get(AuthIdentityDimBroadcastSource.TABLE_TENANT);
            if (newTenantData != null && !newTenantData.isEmpty()) {
                tenantLocalCache = newTenantData;
                LOG.info("广播刷新 tenant 本地缓存: {} 行", newTenantData.size());
            }

            // 更新 application 本地缓存
            Map<String, JSONObject> newApplicationData = newData.get(AuthIdentityDimBroadcastSource.TABLE_APPLICATION);
            if (newApplicationData != null && !newApplicationData.isEmpty()) {
                applicationLocalCache = newApplicationData;
                LOG.info("广播刷新 application 本地缓存: {} 行", newApplicationData.size());
            }

            // 更新 identity_extension 本地缓存
            Map<String, JSONObject> newExtensionData = newData.get(AuthIdentityDimBroadcastSource.TABLE_IDENTITY_EXTENSION);
            if (newExtensionData != null && !newExtensionData.isEmpty()) {
                extensionLocalCache = newExtensionData;
                LOG.info("广播刷新 identity_extension 本地缓存: {} 行", newExtensionData.size());
            }

        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (accountLocalCache != null) {
            accountLocalCache.clear();
        }
        if (tenantLocalCache != null) {
            tenantLocalCache.clear();
        }
        if (applicationLocalCache != null) {
            applicationLocalCache.clear();
        }
        if (extensionLocalCache != null) {
            extensionLocalCache.clear();
        }
    }
}
