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
 *   <li>ods_auth_rds_tenant_si: 租户表 (< 10K)</li>
 *   <li>ods_auth_rds_account_extension_si: 账号扩展表 (< 10K)</li>
 *   <li>ods_auth_rds_account_security_si: 账号安全表 (< 10K)</li>
 * </ul>
 */
public class AuthAccountDimBroadcastSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthAccountDimBroadcastSource.class);

    /** 维表名称常量 */
    public static final String TABLE_TENANT = "tenant";
    public static final String TABLE_ACCOUNT_EXTENSION = "account_extension";
    public static final String TABLE_ACCOUNT_SECURITY = "account_security";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;
    private volatile boolean running = true;

    /**
     * 构造函数
     * @param envConfig 环境配置
     * @param refreshIntervalMs 刷新间隔（毫秒）
     */
    public AuthAccountDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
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

                // 加载租户表
                Map<String, JSONObject> tenantData = loadTenantData();
                if (tenantData != null && !tenantData.isEmpty()) {
                    allDimData.put(TABLE_TENANT, tenantData);
                    LOG.debug("加载 tenant 维表: {} 行", tenantData.size());
                }

                // 加载账号扩展表
                Map<String, JSONObject> extensionData = loadAccountExtensionData();
                if (extensionData != null && !extensionData.isEmpty()) {
                    allDimData.put(TABLE_ACCOUNT_EXTENSION, extensionData);
                    LOG.debug("加载 account_extension 维表: {} 行", extensionData.size());
                }

                // 加载账号安全表
                Map<String, JSONObject> securityData = loadAccountSecurityData();
                if (securityData != null && !securityData.isEmpty()) {
                    allDimData.put(TABLE_ACCOUNT_SECURITY, securityData);
                    LOG.debug("加载 account_security 维表: {} 行", securityData.size());
                }

                // 广播维表数据
                if (!allDimData.isEmpty()) {
                    String json = JSON.toJSONString(allDimData);
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(json);
                    }
                    LOG.info("广播维表数据: tenant={} 行, account_extension={} 行, account_security={} 行",
                            tenantData != null ? tenantData.size() : 0,
                            extensionData != null ? extensionData.size() : 0,
                            securityData != null ? securityData.size() : 0);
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
     * 加载账号扩展表数据
     * SELECT account_id, tenant_id, display_name, title, address 
     * FROM ods_auth_rds_account_extension_si WHERE account_id IS NOT NULL
     * <p>
     * 注意: 使用 account_id + tenant_id 作为复合键
     */
    private Map<String, JSONObject> loadAccountExtensionData() {
        String sql = "SELECT account_id, tenant_id, display_name, title, address " +
                     "FROM ods_auth_rds_account_extension_si WHERE account_id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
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
        } catch (Exception e) {
            LOG.error("加载 account_extension 维表失败: {}", e.getMessage());
            return null;
        }
    }

    /**
     * 加载账号安全表数据
     * SELECT account_id, mfa_enabled, password_error_cnt, locked_until, 
     *        password_expires_at, activated_at 
     * FROM ods_auth_rds_account_security_si WHERE account_id IS NOT NULL
     */
    private Map<String, JSONObject> loadAccountSecurityData() {
        String sql = "SELECT account_id, mfa_enabled, password_error_cnt, locked_until, " +
                     "password_expires_at, activated_at " +
                     "FROM ods_auth_rds_account_security_si WHERE account_id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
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
        } catch (Exception e) {
            LOG.error("加载 account_security 维表失败: {}", e.getMessage());
            return null;
        }
    }

    @Override
    public void cancel() {
        running = false;
    }
}
