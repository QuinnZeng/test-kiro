package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean.DwdCustomerUserPushSettingDetailBean;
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
 * DWD 用户推送设置明细表关联处理函数
 * <p>
 * 消费 ods_hes_rds_iot_event_user_si 主流，关联维度表：
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_hes_rds_ter_user_si (> 100K) - 获取用户账号</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从数据库加载 ter_user 到本地缓存</li>
 *   <li>processElement(): 从本地缓存查找用户账号进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，替换本地缓存</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_user_push_setting_detail_si
 */
public class PushSettingJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(PushSettingJoinFunction.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存广播状态描述符（用于接收 PushSettingDimBroadcastSource 的数据） */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("push-setting-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: ter_user (key=id, value={account}) */
    private transient Map<String, JSONObject> userLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public PushSettingJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        userLocalCache = loadTerUserDataWithRetry();
        LOG.info("冷启动维表加载完成: ter_user={} 行", userLocalCache.size());
    }

    /**
     * 冷启动加载 ter_user 数据（带重试）
     */
    private Map<String, JSONObject> loadTerUserDataWithRetry() throws Exception {
        String sql = "SELECT id, account FROM ods_hes_rds_ter_user_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            // 只保留需要的字段: account
                            JSONObject dim = new JSONObject();
                            dim.put("account", row.getString("account"));
                            result.put(String.valueOf(id), dim);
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
        LOG.warn("冷启动加载 ter_user 数据重试耗尽，使用空缓存启动");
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
        Long userId = data.getLong("user_id");
        String classificationsId = data.getString("classifications_id");
        String blockTime = data.getString("block_time");
        String weekDate = data.getString("week_date");
        Integer blockTimeFlag = data.getInteger("block_time_flag");
        String createTime = data.getString("create_time");
        String updateTime = data.getString("update_time");

        LOG.debug("Processing event_user record: id={}, userId={}, classificationsId={}, blockTimeFlag={}, op={}",
                id, userId, classificationsId, blockTimeFlag, op);

        // ========== 本地缓存关联: ter_user ==========
        String userAccount = null;
        if (userId != null) {
            JSONObject dimUser = userLocalCache.get(String.valueOf(userId));
            if (dimUser != null) {
                userAccount = dimUser.getString("account");
                LOG.debug("Local cache lookup ter_user: userId={}, userAccount={}", userId, userAccount);
            } else {
                LOG.debug("No user found in local cache for userId={}", userId);
            }
        }

        // ========== 构建宽表数据 ==========
        DwdCustomerUserPushSettingDetailBean bean = new DwdCustomerUserPushSettingDetailBean();

        // 主键与关联字段
        bean.setId(id);
        bean.setUserId(userId);
        bean.setUserAccount(userAccount);

        // 推送设置字段
        bean.setClassificationsId(classificationsId);
        bean.setBlockTime(blockTime);
        bean.setWeekDate(weekDate);
        bean.setBlockTimeFlag(blockTimeFlag);

        // 时间戳字段
        bean.setCreateTime(createTime);
        bean.setUpdateTime(updateTime);

        // 计算派生字段
        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, userId={}, userAccount={}, subscribedCount={}, blockTimeFlagDesc={}",
                bean.getId(), bean.getUserId(), bean.getUserAccount(), 
                bean.getSubscribedCount(), bean.getBlockTimeFlagDesc());

        // 输出结果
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

            // 更新 ter_user 本地缓存
            Map<String, JSONObject> newUserData = newData.get(PushSettingDimBroadcastSource.TABLE_TER_USER);
            if (newUserData != null && !newUserData.isEmpty()) {
                userLocalCache = newUserData;  // 直接替换整个缓存
                LOG.info("广播刷新 ter_user 本地缓存: {} 行", newUserData.size());
            }
        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (userLocalCache != null) {
            userLocalCache.clear();
        }
    }
}
