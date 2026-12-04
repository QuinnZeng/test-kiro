package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean.DwdAuthAuditLogDetailBean;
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
 * DWD 审计日志明细表关联处理函数
 * <p>
 * 消费 bigdata_ods_master (source_name = authorization.audit_log) 主流，关联维度表：
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_tenant_si (< 10K) - 获取租户名称</li>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_account_si (< 10K) - 获取账号信息</li>
 * </ul>
 */
public class AuthAuditLogJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthAuditLogJoinFunction.class);

    private final EnvConfig envConfig;

    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("auth-audit-log-dim-local-cache-state", Types.VOID, Types.STRING);

    private transient Map<String, JSONObject> tenantLocalCache;
    private transient Map<String, JSONObject> accountLocalCache;

    private static final int COLD_START_MAX_RETRIES = 5;
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public AuthAuditLogJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        tenantLocalCache = loadTenantDataWithRetry();
        accountLocalCache = loadAccountDataWithRetry();

        LOG.info("冷启动维表加载完成: tenant={} 行, account={} 行",
                tenantLocalCache.size(), accountLocalCache.size());
    }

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

        // 删除操作直接透传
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

        Long id = data.getLong("id");
        Long tenantId = data.getLong("tenant_id");
        Long accountId = data.getLong("account_id");

        LOG.debug("Processing audit log record: id={}, tenantId={}, accountId={}, op={}", 
                id, tenantId, accountId, op);

        // 关联 tenant
        String tenantName = null;
        if (tenantId != null) {
            JSONObject dimTenant = tenantLocalCache.get(String.valueOf(tenantId));
            if (dimTenant != null) {
                tenantName = dimTenant.getString("tenant_name");
                LOG.debug("Local cache lookup tenant: tenantId={}, tenantName={}", tenantId, tenantName);
            }
        }

        // 关联 account
        String accountEmail = null;
        String accountName = null;
        if (accountId != null) {
            JSONObject dimAccount = accountLocalCache.get(String.valueOf(accountId));
            if (dimAccount != null) {
                accountEmail = dimAccount.getString("email");
                String firstName = dimAccount.getString("first_name");
                String lastName = dimAccount.getString("last_name");
                if (firstName != null || lastName != null) {
                    StringBuilder sb = new StringBuilder();
                    if (firstName != null) sb.append(firstName);
                    if (firstName != null && lastName != null) sb.append(" ");
                    if (lastName != null) sb.append(lastName);
                    accountName = sb.toString();
                }
                LOG.debug("Local cache lookup account: accountId={}, email={}, name={}", 
                        accountId, accountEmail, accountName);
            }
        }

        // 构建宽表数据
        DwdAuthAuditLogDetailBean bean = new DwdAuthAuditLogDetailBean();

        bean.setId(id);
        bean.setTenantId(tenantId);
        bean.setTenantName(tenantName);
        bean.setAccountId(accountId);
        bean.setAccountEmail(accountEmail);
        bean.setAccountName(accountName);
        bean.setIdentityId(data.getLong("identity_id"));
        bean.setGroupId(data.getLong("group_id"));
        bean.setOperationType(data.getString("operation_type"));
        bean.setOperationDesc(data.getString("operation_desc"));
        bean.setResourceType(data.getString("resource_type"));
        bean.setResourceId(data.getString("resource_id"));
        bean.setIpAddress(data.getString("ip_address"));
        bean.setUserAgent(data.getString("user_agent"));
        bean.setStatus(data.getString("status"));
        bean.setErrorMessage(data.getString("error_message"));
        bean.setCreatedTime(data.getString("created_time"));

        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, accountName={}, tenantName={}, operationTypeDesc={}, statusDesc={}",
                bean.getId(), bean.getAccountName(), bean.getTenantName(), 
                bean.getOperationTypeDesc(), bean.getStatusDesc());

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());
        out.collect(result.toJSONString());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});

            if (newData == null) return;

            Map<String, JSONObject> newTenantData = newData.get(AuthAuditLogDimBroadcastSource.TABLE_TENANT);
            if (newTenantData != null && !newTenantData.isEmpty()) {
                tenantLocalCache = newTenantData;
                LOG.info("广播刷新 tenant 本地缓存: {} 行", newTenantData.size());
            }

            Map<String, JSONObject> newAccountData = newData.get(AuthAuditLogDimBroadcastSource.TABLE_ACCOUNT);
            if (newAccountData != null && !newAccountData.isEmpty()) {
                accountLocalCache = newAccountData;
                LOG.info("广播刷新 account 本地缓存: {} 行", newAccountData.size());
            }

        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (tenantLocalCache != null) tenantLocalCache.clear();
        if (accountLocalCache != null) accountLocalCache.clear();
    }
}
