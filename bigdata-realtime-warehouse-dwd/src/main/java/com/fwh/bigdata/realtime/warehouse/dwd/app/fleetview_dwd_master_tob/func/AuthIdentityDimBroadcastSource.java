package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 维度表广播数据源
 * <p>
 * 定时从 StarRocks 加载维表数据，通过广播流分发到所有并行任务，刷新本地缓存。
 * <p>
 * 维度表:
 * <ul>
 *   <li>ods_auth_rds_account_si: 账号表 (< 10K)</li>
 *   <li>ods_auth_rds_tenant_si: 租户表 (< 10K)</li>
 *   <li>ods_auth_rds_application_si: 应用表 (< 10K)</li>
 *   <li>ods_auth_rds_identity_extension_si: 身份扩展表 (< 10K)</li>
 * </ul>
 */
public class AuthIdentityDimBroadcastSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthIdentityDimBroadcastSource.class);

    /** 维表名称常量 */
    public static final String TABLE_ACCOUNT = "account";
    public static final String TABLE_TENANT = "tenant";
    public static final String TABLE_APPLICATION = "application";
    public static final String TABLE_IDENTITY_EXTENSION = "identity_extension";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;
    private volatile boolean running = true;

    /**
     * 构造函数
     * @param envConfig 环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒）
     */
    public AuthIdentityDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
        this.envConfig = envConfig;
        this.refreshIntervalMs = refreshIntervalMs;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        LOG.info("维表广播源启动, refreshInterval={}ms", refreshIntervalMs);

        while (running) {
            try {
                // 加载所有维表数据
                Map<String, Map<String, JSONObject>> allDimData = new HashMap<>();

                // 加载账号表
                Map<String, JSONObject> accountData = loadAccountData();
                if (accountData != null && !accountData.isEmpty()) {
                    allDimData.put(TABLE_ACCOUNT, accountData);
                    LOG.debug("加载 account 维表: {} 行", accountData.size());
                }

                // 加载租户表
                Map<String, JSONObject> tenantData = loadTenantData();
                if (tenantData != null && !tenantData.isEmpty()) {
                    allDimData.put(TABLE_TENANT, tenantData);
                    LOG.debug("加载 tenant 维表: {} 行", tenantData.size());
                }

                // 加载应用表
                Map<String, JSONObject> applicationData = loadApplicationData();
                if (applicationData != null && !applicationData.isEmpty()) {
                    allDimData.put(TABLE_APPLICATION, applicationData);
                    LOG.debug("加载 application 维表: {} 行", applicationData.size());
                }

                // 加载身份扩展表
                Map<String, JSONObject> extensionData = loadIdentityExtensionData();
                if (extensionData != null && !extensionData.isEmpty()) {
                    allDimData.put(TABLE_IDENTITY_EXTENSION, extensionData);
                    LOG.debug("加载 identity_extension 维表: {} 行", extensionData.size());
                }

                // 广播维表数据
                if (!allDimData.isEmpty()) {
                    String json = JSON.toJSONString(allDimData);
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(json);
                    }
                    LOG.info("广播维表数据: account={} 行, tenant={} 行, application={} 行, identity_extension={} 行",
                            accountData != null ? accountData.size() : 0,
                            tenantData != null ? tenantData.size() : 0,
                            applicationData != null ? applicationData.size() : 0,
                            extensionData != null ? extensionData.size() : 0);
                }

                // 等待下次刷新
                Thread.sleep(refreshIntervalMs);

            } catch (InterruptedException e) {
                LOG.info("维表广播源被中断");
                break;
            } catch (Exception e) {
                LOG.error("加载维表数据失败", e);
                // 发生错误时等待一段时间后重试
                Thread.sleep(Math.min(refreshIntervalMs, 30000));
            }
        }

        LOG.info("维表广播源停止");
    }

    /**
     * 加载账号表数据
     * SELECT id, email, first_name, last_name FROM ods_auth_rds_account_si WHERE id IS NOT NULL
     */
    private Map<String, JSONObject> loadAccountData() {
        String sql = "SELECT id, email, first_name, last_name FROM ods_auth_rds_account_si WHERE id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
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
        } catch (Exception e) {
            LOG.error("加载 account 维表失败: {}", e.getMessage());
            return null;
        }
    }

    /**
     * 加载租户表数据
     * SELECT id, tenant_name FROM ods_auth_rds_tenant_si WHERE id IS NOT NULL
     */
    private Map<String, JSONObject> loadTenantData() {
        String sql = "SELECT id, tenant_name FROM ods_auth_rds_tenant_si WHERE id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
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
        } catch (Exception e) {
            LOG.error("加载 tenant 维表失败: {}", e.getMessage());
            return null;
        }
    }

    /**
     * 加载应用表数据
     * SELECT id, app_name, app_code FROM ods_auth_rds_application_si WHERE id IS NOT NULL
     */
    private Map<String, JSONObject> loadApplicationData() {
        String sql = "SELECT id, app_name, app_code FROM ods_auth_rds_application_si WHERE id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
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
        } catch (Exception e) {
            LOG.error("加载 application 维表失败: {}", e.getMessage());
            return null;
        }
    }

    /**
     * 加载身份扩展表数据
     * SELECT identity_id, avatar, job_number, title 
     * FROM ods_auth_rds_identity_extension_si WHERE identity_id IS NOT NULL
     */
    private Map<String, JSONObject> loadIdentityExtensionData() {
        String sql = "SELECT identity_id, avatar, job_number, title " +
                     "FROM ods_auth_rds_identity_extension_si WHERE identity_id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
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
        } catch (Exception e) {
            LOG.error("加载 identity_extension 维表失败: {}", e.getMessage());
            return null;
        }
    }

    @Override
    public void cancel() {
        running = false;
    }
}
