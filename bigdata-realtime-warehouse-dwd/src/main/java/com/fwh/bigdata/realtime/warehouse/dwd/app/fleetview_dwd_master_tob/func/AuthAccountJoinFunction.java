package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean.DwdAuthAccountDetailBean;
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
 * DWD 账号明细表关联处理函数
 * <p>
 * 消费 bigdata_ods_master (source_name = authentication.account) 主流，关联维度表：
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_tenant_si (< 10K) - 获取租户名称</li>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_account_extension_si (< 10K) - 获取扩展信息</li>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_account_security_si (< 10K) - 获取安全信息</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从 StarRocks 加载所有维表到本地缓存</li>
 *   <li>processElement(): 从本地缓存查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，替换本地缓存</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_auth_account_detail_si
 */
public class AuthAccountJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthAccountJoinFunction.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存广播状态描述符 */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("auth-account-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: tenant (key=id, value={tenant_name}) */
    private transient Map<String, JSONObject> tenantLocalCache;

    /** 本地缓存: account_extension (key=account_id:tenant_id, value={display_name, title, address}) */
    private transient Map<String, JSONObject> extensionLocalCache;

    /** 本地缓存: account_security (key=account_id, value={mfa_enabled, password_error_cnt, ...}) */
    private transient Map<String, JSONObject> securityLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public AuthAccountJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载所有维表数据到本地缓存
        tenantLocalCache = loadTenantDataWithRetry();
        extensionLocalCache = loadExtensionDataWithRetry();
        securityLocalCache = loadSecurityDataWithRetry();

        LOG.info("冷启动维表加载完成: tenant={} 行, account_extension={} 行, account_security={} 行",
                tenantLocalCache.size(), extensionLocalCache.size(), securityLocalCache.size());
    }

    // ==================== 冷启动加载方法 ====================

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
     * 冷启动加载账号扩展表数据（带重试）
     */
    private Map<String, JSONObject> loadExtensionDataWithRetry() throws Exception {
        String sql = "SELECT account_id, tenant_id, display_name, title, address " +
                     "FROM ods_auth_rds_account_extension_si WHERE account_id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long accountId = row.getLong("account_id");
                        Long tenantId = row.getLong("tenant_id");
                        if (accountId != null) {
                            // 使用 account_id:tenant_id 作为复合键
                            String key = accountId + ":" + (tenantId != null ? tenantId : "");
                            JSONObject dim = new JSONObject();
                            dim.put("display_name", row.getString("display_name"));
                            dim.put("title", row.getString("title"));
                            dim.put("address", row.getString("address"));
                            result.put(key, dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 account_extension 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 account_extension 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    /**
     * 冷启动加载账号安全表数据（带重试）
     */
    private Map<String, JSONObject> loadSecurityDataWithRetry() throws Exception {
        String sql = "SELECT account_id, mfa_enabled, password_error_cnt, locked_until, " +
                     "password_expires_at, activated_at " +
                     "FROM ods_auth_rds_account_security_si WHERE account_id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long accountId = row.getLong("account_id");
                        if (accountId != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("mfa_enabled", row.getInteger("mfa_enabled"));
                            dim.put("password_error_cnt", row.getInteger("password_error_cnt"));
                            dim.put("locked_until", row.getString("locked_until"));
                            dim.put("password_expires_at", row.getString("password_expires_at"));
                            dim.put("activated_at", row.getString("activated_at"));
                            result.put(String.valueOf(accountId), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 account_security 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 account_security 数据重试耗尽，使用空缓存启动");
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
        Long tenantId = data.getLong("tenant_id");

        LOG.debug("Processing account record: id={}, tenantId={}, op={}", id, tenantId, op);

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

        // ========== 本地缓存关联: account_extension ==========
        String displayName = null;
        String title = null;
        String address = null;
        if (id != null) {
            // 使用 account_id:tenant_id 作为复合键
            String extensionKey = id + ":" + (tenantId != null ? tenantId : "");
            JSONObject dimExtension = extensionLocalCache.get(extensionKey);
            if (dimExtension != null) {
                displayName = dimExtension.getString("display_name");
                title = dimExtension.getString("title");
                address = dimExtension.getString("address");
                LOG.debug("Local cache lookup extension: key={}, displayName={}", extensionKey, displayName);
            } else {
                LOG.debug("No extension found in local cache for key={}", extensionKey);
            }
        }

        // ========== 本地缓存关联: account_security ==========
        Integer mfaEnabled = null;
        Integer passwordErrorCnt = null;
        String lockedUntil = null;
        String passwordExpiresAt = null;
        String activatedAt = null;
        if (id != null) {
            JSONObject dimSecurity = securityLocalCache.get(String.valueOf(id));
            if (dimSecurity != null) {
                mfaEnabled = dimSecurity.getInteger("mfa_enabled");
                passwordErrorCnt = dimSecurity.getInteger("password_error_cnt");
                lockedUntil = dimSecurity.getString("locked_until");
                passwordExpiresAt = dimSecurity.getString("password_expires_at");
                activatedAt = dimSecurity.getString("activated_at");
                LOG.debug("Local cache lookup security: accountId={}, mfaEnabled={}", id, mfaEnabled);
            } else {
                LOG.debug("No security found in local cache for accountId={}", id);
            }
        }

        // ========== 构建宽表数据 ==========
        DwdAuthAccountDetailBean bean = new DwdAuthAccountDetailBean();

        // 主键与基础字段
        bean.setId(id);
        bean.setFirstName(data.getString("first_name"));
        bean.setLastName(data.getString("last_name"));
        bean.setEmail(data.getString("email"));
        bean.setPhone(data.getString("phone"));
        bean.setAccountType(data.getString("account_type"));
        bean.setStatus(data.getString("status"));
        bean.setRegisterSource(data.getString("register_source"));

        // 租户关联字段
        bean.setTenantId(tenantId);
        bean.setTenantName(tenantName);

        // 分组字段
        bean.setGroupId(data.getLong("group_id"));

        // 扩展信息字段
        bean.setDisplayName(displayName);
        bean.setTitle(title);
        bean.setAddress(address);

        // 安全信息字段
        bean.setMfaEnabled(mfaEnabled);
        bean.setPasswordErrorCnt(passwordErrorCnt);
        bean.setLockedUntil(lockedUntil);
        bean.setPasswordExpiresAt(passwordExpiresAt);
        bean.setActivatedAt(activatedAt);

        // 时间戳字段
        bean.setLastLoginTime(data.getString("last_login_time"));
        bean.setCreatedTime(data.getString("created_time"));
        bean.setUpdatedTime(data.getString("updated_time"));

        // 计算派生字段
        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, fullName={}, tenantName={}, accountTypeDesc={}",
                bean.getId(), bean.getFullName(), bean.getTenantName(), bean.getAccountTypeDesc());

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

            // 更新 tenant 本地缓存
            Map<String, JSONObject> newTenantData = newData.get(AuthAccountDimBroadcastSource.TABLE_TENANT);
            if (newTenantData != null && !newTenantData.isEmpty()) {
                tenantLocalCache = newTenantData;
                LOG.info("广播刷新 tenant 本地缓存: {} 行", newTenantData.size());
            }

            // 更新 account_extension 本地缓存
            Map<String, JSONObject> newExtensionData = newData.get(AuthAccountDimBroadcastSource.TABLE_ACCOUNT_EXTENSION);
            if (newExtensionData != null && !newExtensionData.isEmpty()) {
                extensionLocalCache = newExtensionData;
                LOG.info("广播刷新 account_extension 本地缓存: {} 行", newExtensionData.size());
            }

            // 更新 account_security 本地缓存
            Map<String, JSONObject> newSecurityData = newData.get(AuthAccountDimBroadcastSource.TABLE_ACCOUNT_SECURITY);
            if (newSecurityData != null && !newSecurityData.isEmpty()) {
                securityLocalCache = newSecurityData;
                LOG.info("广播刷新 account_security 本地缓存: {} 行", newSecurityData.size());
            }

        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (tenantLocalCache != null) {
            tenantLocalCache.clear();
        }
        if (extensionLocalCache != null) {
            extensionLocalCache.clear();
        }
        if (securityLocalCache != null) {
            securityLocalCache.clear();
        }
    }
}
