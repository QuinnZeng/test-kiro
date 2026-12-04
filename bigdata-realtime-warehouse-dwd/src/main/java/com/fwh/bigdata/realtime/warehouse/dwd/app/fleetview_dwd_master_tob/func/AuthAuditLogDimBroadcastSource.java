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
 *   <li>ods_auth_rds_account_si: 账号表 (< 10K)</li>
 * </ul>
 */
public class AuthAuditLogDimBroadcastSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthAuditLogDimBroadcastSource.class);

    /** 维表名称常量 */
    public static final String TABLE_TENANT = "tenant";
    public static final String TABLE_ACCOUNT = "account";

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;
    private volatile boolean running = true;

    public AuthAuditLogDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
        this.envConfig = envConfig;
        this.refreshIntervalMs = refreshIntervalMs;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        LOG.info("维表广播源启动, refreshInterval={}ms", refreshIntervalMs);

        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allDimData = new HashMap<>();

                // 加载租户表
                Map<String, JSONObject> tenantData = loadTenantData();
                if (tenantData != null && !tenantData.isEmpty()) {
                    allDimData.put(TABLE_TENANT, tenantData);
                    LOG.debug("加载 tenant 维表: {} 行", tenantData.size());
                }

                // 加载账号表
                Map<String, JSONObject> accountData = loadAccountData();
                if (accountData != null && !accountData.isEmpty()) {
                    allDimData.put(TABLE_ACCOUNT, accountData);
                    LOG.debug("加载 account 维表: {} 行", accountData.size());
                }

                // 广播维表数据
                if (!allDimData.isEmpty()) {
                    String json = JSON.toJSONString(allDimData);
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(json);
                    }
                    LOG.info("广播维表数据: tenant={} 行, account={} 行",
                            tenantData != null ? tenantData.size() : 0,
                            accountData != null ? accountData.size() : 0);
                }

                Thread.sleep(refreshIntervalMs);

            } catch (InterruptedException e) {
                LOG.info("维表广播源被中断");
                break;
            } catch (Exception e) {
                LOG.error("加载维表数据失败", e);
                Thread.sleep(Math.min(refreshIntervalMs, 30000));
            }
        }

        LOG.info("维表广播源停止");
    }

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

    @Override
    public void cancel() {
        running = false;
    }
}
