package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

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
 * 设置明细合并 Job - 维表广播数据源
 * <p>
 * 定时从 StarRocks 加载以下维表全量数据并广播:
 * <ul>
 *   <li>ter_user: 用户信息 (共享, key=id -> account; key=account -> id)</li>
 *   <li>site_address_info: 地址信息 (HomeGroupDevice 专用)</li>
 * </ul>
 */
public class SettingDimBroadcastSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(SettingDimBroadcastSource.class);

    private final EnvConfig envConfig;
    private final long refreshIntervalMs;

    private volatile boolean running = true;

    /** 维表名称常量 */
    public static final String TABLE_TER_USER_BY_ID = "ter_user_by_id";
    public static final String TABLE_TER_USER_BY_ACCOUNT = "ter_user_by_account";
    public static final String TABLE_ADDRESS_INFO = "site_address_info";

    /** 单表最大缓存条数 */
    private static final int MAX_CACHE_SIZE = 100_000;

    public SettingDimBroadcastSource(EnvConfig envConfig, long refreshIntervalMs) {
        this.envConfig = envConfig;
        this.refreshIntervalMs = refreshIntervalMs;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        LOG.info("SettingDimBroadcastSource started, refresh interval: {}ms", refreshIntervalMs);

        while (running) {
            try {
                Map<String, Map<String, JSONObject>> allData = new HashMap<>();

                // 1. 加载 ter_user (双向索引)
                Map<String, JSONObject> userByIdData = new HashMap<>();
                Map<String, JSONObject> userByAccountData = new HashMap<>();
                loadTerUserData(userByIdData, userByAccountData);
                if (!userByIdData.isEmpty()) {
                    allData.put(TABLE_TER_USER_BY_ID, userByIdData);
                }
                if (!userByAccountData.isEmpty()) {
                    allData.put(TABLE_TER_USER_BY_ACCOUNT, userByAccountData);
                }

                // 2. 加载 site_address_info
                Map<String, JSONObject> addressData = loadAddressInfoData();
                if (!addressData.isEmpty()) {
                    allData.put(TABLE_ADDRESS_INFO, addressData);
                }

                // 广播数据
                if (!allData.isEmpty()) {
                    String jsonData = JSON.toJSONString(allData);
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(jsonData);
                    }
                    LOG.info("Broadcast dimension data: ter_user_by_id={}, ter_user_by_account={}, address_info={}",
                            userByIdData.size(), userByAccountData.size(), addressData.size());
                }

            } catch (Exception e) {
                LOG.error("Failed to load dimension data", e);
            }

            // 等待下次刷新
            Thread.sleep(refreshIntervalMs);
        }
    }

    /**
     * 加载 ter_user 数据 (双向索引)
     */
    private void loadTerUserData(Map<String, JSONObject> byId, Map<String, JSONObject> byAccount) {
        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE id IS NOT NULL LIMIT " + MAX_CACHE_SIZE;
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                String account = row.getString("account");
                if (id != null) {
                    // by id: 用于 PushSetting (通过 user_id 查 account)
                    JSONObject dimById = new JSONObject();
                    dimById.put("account", account);
                    byId.put(String.valueOf(id), dimById);
                }
                if (account != null && !account.isEmpty()) {
                    // by account: 用于 HomeGroupDevice (通过 account 查 user_id)
                    JSONObject dimByAccount = new JSONObject();
                    dimByAccount.put("id", id);
                    byAccount.put(account, dimByAccount);
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to load ter_user data", e);
        }
    }

    /**
     * 加载 site_address_info 数据
     */
    private Map<String, JSONObject> loadAddressInfoData() {
        String sql = "SELECT user_account, country, province, city FROM ods_hes_rds_site_address_info_si " +
                "WHERE user_account IS NOT NULL AND user_account != '' LIMIT " + MAX_CACHE_SIZE;
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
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
        } catch (Exception e) {
            LOG.error("Failed to load site_address_info data", e);
            return new HashMap<>();
        }
    }

    @Override
    public void cancel() {
        running = false;
        LOG.info("SettingDimBroadcastSource cancelled");
    }
}
