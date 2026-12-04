package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean.DwdAuthResourceDetailBean;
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
 * DWD 资源明细表关联处理函数
 * <p>
 * 消费 bigdata_ods_master (source_name = authorization.resource) 主流，关联维度表：
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_application_si (< 10K) - 获取应用信息(name, code)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>open(): 冷启动从 StarRocks 加载所有维表到本地缓存</li>
 *   <li>processElement(): 从本地缓存查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，替换本地缓存</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_auth_resource_detail_si
 */
public class AuthResourceJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthResourceJoinFunction.class);

    private final EnvConfig envConfig;

    /** 维表本地缓存广播状态描述符 */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("auth-resource-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: application (key=id, value={app_name, app_code}) */
    private transient Map<String, JSONObject> applicationLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public AuthResourceJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载所有维表数据到本地缓存
        applicationLocalCache = loadApplicationDataWithRetry();

        LOG.info("冷启动维表加载完成: application={} 行", applicationLocalCache.size());
    }

    // ==================== 冷启动加载方法 ====================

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
        Long appId = data.getLong("app_id");

        LOG.debug("Processing resource record: id={}, appId={}, op={}", id, appId, op);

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

        // ========== 构建宽表数据 ==========
        DwdAuthResourceDetailBean bean = new DwdAuthResourceDetailBean();

        // 主键
        bean.setId(id);

        // 应用关联字段
        bean.setAppId(appId);
        bean.setAppName(appName);
        bean.setAppCode(appCode);

        // 资源基础信息字段
        bean.setParentId(data.getLong("parent_id"));
        bean.setResourceName(data.getString("resource_name"));
        bean.setResourceCode(data.getString("resource_code"));
        bean.setDescription(data.getString("description"));
        bean.setIcon(data.getString("icon"));
        bean.setComponentPath(data.getString("component_path"));

        // 资源类型字段
        bean.setResourceType(data.getString("resource_type"));

        // URL与HTTP配置字段
        bean.setResourceUrl(data.getString("resource_url"));
        bean.setHttpMethod(data.getString("http_method"));

        // 平台类型字段
        bean.setPlatformType(data.getString("platform_type"));

        // 可见性与状态字段
        bean.setIsPublic(data.getInteger("is_public"));
        bean.setVisible(data.getInteger("visible"));
        bean.setStatus(data.getString("status"));

        // 服务与来源字段
        bean.setServiceName(data.getString("service_name"));
        bean.setSource(data.getString("source"));

        // 排序字段
        bean.setSortOrder(data.getInteger("sort_order"));

        // 时间戳字段
        bean.setCreatedTime(data.getString("created_time"));
        bean.setUpdatedTime(data.getString("updated_time"));

        // 计算派生字段
        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, resourceName={}, appName={}, resourceTypeDesc={}, statusDesc={}",
                bean.getId(), bean.getResourceName(), bean.getAppName(), 
                bean.getResourceTypeDesc(), bean.getStatusDesc());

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

            // 更新 application 本地缓存
            Map<String, JSONObject> newApplicationData = newData.get(AuthResourceDimBroadcastSource.TABLE_APPLICATION);
            if (newApplicationData != null && !newApplicationData.isEmpty()) {
                applicationLocalCache = newApplicationData;
                LOG.info("广播刷新 application 本地缓存: {} 行", newApplicationData.size());
            }

        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (applicationLocalCache != null) {
            applicationLocalCache.clear();
        }
    }
}
