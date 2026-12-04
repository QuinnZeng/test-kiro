package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean.DwdAuthGroupDetailBean;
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
 * DWD 组织明细表关联处理函数
 * <p>
 * 消费 bigdata_ods_master (source_name = authorization.group) 主流，关联维度表：
 * <ul>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_tenant_si (< 10K) - 获取租户名称</li>
 *   <li>本地缓存 + 广播流触发: ods_auth_rds_group_si (< 10K) - 获取父组织名称（自关联）</li>
 * </ul>
 */
public class AuthGroupJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(AuthGroupJoinFunction.class);

    private final EnvConfig envConfig;

    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("auth-group-dim-local-cache-state", Types.VOID, Types.STRING);

    private transient Map<String, JSONObject> tenantLocalCache;
    private transient Map<String, JSONObject> groupLocalCache;

    private static final int COLD_START_MAX_RETRIES = 5;
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    public AuthGroupJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        tenantLocalCache = loadTenantDataWithRetry();
        groupLocalCache = loadGroupDataWithRetry();

        LOG.info("冷启动维表加载完成: tenant={} 行, group={} 行",
                tenantLocalCache.size(), groupLocalCache.size());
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

    private Map<String, JSONObject> loadGroupDataWithRetry() throws Exception {
        String sql = "SELECT id, group_name FROM ods_auth_rds_group_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        Long id = row.getLong("id");
                        if (id != null) {
                            JSONObject dim = new JSONObject();
                            dim.put("group_name", row.getString("group_name"));
                            result.put(String.valueOf(id), dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 group 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 group 数据重试耗尽，使用空缓存启动");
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
        Long parentId = data.getLong("parent_id");

        LOG.debug("Processing group record: id={}, tenantId={}, parentId={}, op={}", 
                id, tenantId, parentId, op);

        // 关联 tenant
        String tenantName = null;
        if (tenantId != null) {
            JSONObject dimTenant = tenantLocalCache.get(String.valueOf(tenantId));
            if (dimTenant != null) {
                tenantName = dimTenant.getString("tenant_name");
                LOG.debug("Local cache lookup tenant: tenantId={}, tenantName={}", tenantId, tenantName);
            }
        }

        // 关联父组织（自关联）
        String parentName = null;
        if (parentId != null) {
            JSONObject dimGroup = groupLocalCache.get(String.valueOf(parentId));
            if (dimGroup != null) {
                parentName = dimGroup.getString("group_name");
                LOG.debug("Local cache lookup parent group: parentId={}, parentName={}", parentId, parentName);
            }
        }

        // 构建宽表数据
        DwdAuthGroupDetailBean bean = new DwdAuthGroupDetailBean();

        bean.setId(id);
        bean.setTenantId(tenantId);
        bean.setTenantName(tenantName);
        bean.setParentId(parentId);
        bean.setParentName(parentName);
        bean.setGroupName(data.getString("group_name"));
        bean.setGroupCode(data.getString("group_code"));
        bean.setGroupType(data.getString("group_type"));
        bean.setDescription(data.getString("description"));
        bean.setLevel(data.getInteger("level"));
        bean.setPath(data.getString("path"));
        bean.setSortOrder(data.getInteger("sort_order"));
        bean.setSourcePlatform(data.getString("source_platform"));
        bean.setNodeDataScope(data.getString("node_data_scope"));
        bean.setDeleted(data.getInteger("deleted"));
        bean.setCreatedTime(data.getString("created_time"));
        bean.setUpdatedTime(data.getString("updated_time"));

        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, groupName={}, tenantName={}, parentName={}, groupTypeDesc={}, sourcePlatformDesc={}, nodeDataScopeDesc={}",
                bean.getId(), bean.getGroupName(), bean.getTenantName(), bean.getParentName(),
                bean.getGroupTypeDesc(), bean.getSourcePlatformDesc(), bean.getNodeDataScopeDesc());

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

            Map<String, JSONObject> newTenantData = newData.get(AuthGroupDimBroadcastSource.TABLE_TENANT);
            if (newTenantData != null && !newTenantData.isEmpty()) {
                tenantLocalCache = newTenantData;
                LOG.info("广播刷新 tenant 本地缓存: {} 行", newTenantData.size());
            }

            Map<String, JSONObject> newGroupData = newData.get(AuthGroupDimBroadcastSource.TABLE_GROUP);
            if (newGroupData != null && !newGroupData.isEmpty()) {
                groupLocalCache = newGroupData;
                LOG.info("广播刷新 group 本地缓存: {} 行", newGroupData.size());
            }

        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (tenantLocalCache != null) tenantLocalCache.clear();
        if (groupLocalCache != null) groupLocalCache.clear();
    }
}
