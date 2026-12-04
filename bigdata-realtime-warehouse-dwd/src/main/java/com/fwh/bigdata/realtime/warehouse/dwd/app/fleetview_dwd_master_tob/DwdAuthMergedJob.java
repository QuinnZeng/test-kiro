package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;

// 复用原有的各个 JoinFunction 和 BroadcastSource
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthAccountDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthAccountJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.TenantTransformFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthRoleDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthRoleJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthGroupDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthGroupJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthIdentityDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthIdentityJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthResourceDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthResourceJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthLoginLogDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthLoginLogJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthAuditLogDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthAuditLogJoinFunction;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 认证域合并作业
 * <p>
 * 合并以下 8 个原始 Auth Job:
 * <ol>
 *   <li>DwdAuthAccountDetailJob - 账号明细 → dwd_auth_account_detail_si</li>
 *   <li>DwdAuthTenantDetailJob - 租户明细 → dwd_auth_tenant_detail_si</li>
 *   <li>DwdAuthRoleDetailJob - 角色明细 → dwd_auth_role_detail_si</li>
 *   <li>DwdAuthGroupDetailJob - 组织明细 → dwd_auth_group_detail_si</li>
 *   <li>DwdAuthIdentityDetailJob - 身份明细 → dwd_auth_identity_detail_si</li>
 *   <li>DwdAuthResourceDetailJob - 资源明细 → dwd_auth_resource_detail_si</li>
 *   <li>DwdAuthLoginLogDetailJob - 登录日志明细 → dwd_auth_login_log_detail_si</li>
 *   <li>DwdAuthAuditLogDetailJob - 审计日志明细 → dwd_auth_audit_log_detail_si</li>
 * </ol>
 * <p>
 * <h3>合并收益</h3>
 * <ul>
 *   <li>减少 Yarn Application 数量: 8 → 1</li>
 *   <li>共享 tenant, application 等维表的本地缓存</li>
 *   <li>统一运维管理，简化部署流程</li>
 *   <li>节省集群资源（JobManager 内存等）</li>
 * </ul>
 * <p>
 * <h3>数据源</h3>
 * <ul>
 *   <li>Kafka Topic: bigdata_ods_master</li>
 *   <li>Header 过滤:
 *     <ul>
 *       <li>subject = master</li>
 *       <li>source_name = authentication.account / authorization.tenant / authorization.role / ...</li>
 *     </ul>
 *   </li>
 * </ul>
 * <p>
 * <h3>输出</h3>
 * <ul>
 *   <li>StarRocks: dwd_auth_*_si 系列表</li>
 *   <li>Kafka: bigdata_dwd_master (Header: source_name = fwh_bigdata.dwd_auth_*_si)</li>
 * </ul>
 */
public class DwdAuthMergedJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdAuthMergedJob.class);

    // ==================== Consumer Group IDs ====================
    private static final String GROUP_ID_ACCOUNT = "dwd_auth_merged_account_0001";
    private static final String GROUP_ID_TENANT = "dwd_auth_merged_tenant_0001";
    private static final String GROUP_ID_ROLE = "dwd_auth_merged_role_0001";
    private static final String GROUP_ID_GROUP = "dwd_auth_merged_group_0001";
    private static final String GROUP_ID_IDENTITY = "dwd_auth_merged_identity_0001";
    private static final String GROUP_ID_RESOURCE = "dwd_auth_merged_resource_0001";
    private static final String GROUP_ID_LOGIN_LOG = "dwd_auth_merged_login_log_0001";
    private static final String GROUP_ID_AUDIT_LOG = "dwd_auth_merged_audit_log_0001";

    // ==================== ODS Source Names ====================
    private static final String ODS_SOURCE_ACCOUNT = "authentication.account";
    private static final String ODS_SOURCE_TENANT = "authorization.tenant";
    private static final String ODS_SOURCE_ROLE = "authorization.role";
    private static final String ODS_SOURCE_GROUP = "authorization.group";
    private static final String ODS_SOURCE_IDENTITY = "authorization.identity";
    private static final String ODS_SOURCE_RESOURCE = "authorization.resource";
    private static final String ODS_SOURCE_LOGIN_LOG = "authorization.login_log";
    private static final String ODS_SOURCE_AUDIT_LOG = "authorization.audit_log";

    // ==================== Sink Table Names ====================
    private static final String SINK_ACCOUNT_DETAIL = "dwd_auth_account_detail_si";
    private static final String SINK_TENANT_DETAIL = "dwd_auth_tenant_detail_si";
    private static final String SINK_ROLE_DETAIL = "dwd_auth_role_detail_si";
    private static final String SINK_GROUP_DETAIL = "dwd_auth_group_detail_si";
    private static final String SINK_IDENTITY_DETAIL = "dwd_auth_identity_detail_si";
    private static final String SINK_RESOURCE_DETAIL = "dwd_auth_resource_detail_si";
    private static final String SINK_LOGIN_LOG_DETAIL = "dwd_auth_login_log_detail_si";
    private static final String SINK_AUDIT_LOG_DETAIL = "dwd_auth_audit_log_detail_si";

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdAuthMergedJob().start("DWD-Auth-Merged", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("========================================");
        LOG.info("启动 DWD 认证域合并作业");
        LOG.info("合并了以下8个原始Job:");
        LOG.info("  1. Account -> {}", SINK_ACCOUNT_DETAIL);
        LOG.info("  2. Tenant -> {}", SINK_TENANT_DETAIL);
        LOG.info("  3. Role -> {}", SINK_ROLE_DETAIL);
        LOG.info("  4. Group -> {}", SINK_GROUP_DETAIL);
        LOG.info("  5. Identity -> {}", SINK_IDENTITY_DETAIL);
        LOG.info("  6. Resource -> {}", SINK_RESOURCE_DETAIL);
        LOG.info("  7. LoginLog -> {}", SINK_LOGIN_LOG_DETAIL);
        LOG.info("  8. AuditLog -> {}", SINK_AUDIT_LOG_DETAIL);
        LOG.info("========================================");

        // ========== 分支1: 账号明细 (需要 JOIN 维表) ==========
        processAccountDetail(env, envConfig);

        // ========== 分支2: 租户明细 (纯 ETL 转换，无 JOIN) ==========
        processTenantDetail(env, envConfig);

        // ========== 分支3: 角色明细 (需要 JOIN 维表) ==========
        processRoleDetail(env, envConfig);

        // ========== 分支4: 组织明细 (需要 JOIN 维表) ==========
        processGroupDetail(env, envConfig);

        // ========== 分支5: 身份明细 (需要 JOIN 维表) ==========
        processIdentityDetail(env, envConfig);

        // ========== 分支6: 资源明细 (需要 JOIN 维表) ==========
        processResourceDetail(env, envConfig);

        // ========== 分支7: 登录日志明细 (需要 JOIN 维表) ==========
        processLoginLogDetail(env, envConfig);

        // ========== 分支8: 审计日志明细 (需要 JOIN 维表) ==========
        processAuditLogDetail(env, envConfig);

        LOG.info("DWD 认证域合并作业配置完成，共8个输出分支");
    }

    // ==================== 分支1: 账号明细 ====================
    private void processAccountDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [1/8] Processing Account Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthAccountDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("Account-DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthAccountJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_ACCOUNT, ODS_SOURCE_ACCOUNT),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-Account");

        // JOIN 处理
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthAccountJoinFunction(envConfig))
                .name("Join-AccountDetail");

        toSink(joinedStream, envConfig, SINK_ACCOUNT_DETAIL);
        LOG.info("Account Detail -> {}", SINK_ACCOUNT_DETAIL);
    }

    // ==================== 分支2: 租户明细 ====================
    private void processTenantDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [2/8] Processing Tenant Detail ===");

        // 主流 (无需广播流，纯 ETL 转换)
        DataStreamSource<String> sourceStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_TENANT, ODS_SOURCE_TENANT),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-Tenant");

        // 数据转换
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new TenantTransformFunction())
                .filter(value -> value != null)
                .name("Transform-TenantDetail");

        toSink(transformedStream, envConfig, SINK_TENANT_DETAIL);
        LOG.info("Tenant Detail -> {}", SINK_TENANT_DETAIL);
    }

    // ==================== 分支3: 角色明细 ====================
    private void processRoleDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [3/8] Processing Role Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthRoleDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("Role-DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthRoleJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_ROLE, ODS_SOURCE_ROLE),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-Role");

        // JOIN 处理
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthRoleJoinFunction(envConfig))
                .name("Join-RoleDetail");

        toSink(joinedStream, envConfig, SINK_ROLE_DETAIL);
        LOG.info("Role Detail -> {}", SINK_ROLE_DETAIL);
    }

    // ==================== 分支4: 组织明细 ====================
    private void processGroupDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [4/8] Processing Group Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthGroupDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("Group-DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthGroupJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_GROUP, ODS_SOURCE_GROUP),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-Group");

        // JOIN 处理
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthGroupJoinFunction(envConfig))
                .name("Join-GroupDetail");

        toSink(joinedStream, envConfig, SINK_GROUP_DETAIL);
        LOG.info("Group Detail -> {}", SINK_GROUP_DETAIL);
    }

    // ==================== 分支5: 身份明细 ====================
    private void processIdentityDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [5/8] Processing Identity Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthIdentityDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("Identity-DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthIdentityJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_IDENTITY, ODS_SOURCE_IDENTITY),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-Identity");

        // JOIN 处理
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthIdentityJoinFunction(envConfig))
                .name("Join-IdentityDetail");

        toSink(joinedStream, envConfig, SINK_IDENTITY_DETAIL);
        LOG.info("Identity Detail -> {}", SINK_IDENTITY_DETAIL);
    }

    // ==================== 分支6: 资源明细 ====================
    private void processResourceDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [6/8] Processing Resource Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthResourceDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("Resource-DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthResourceJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_RESOURCE, ODS_SOURCE_RESOURCE),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-Resource");

        // JOIN 处理
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthResourceJoinFunction(envConfig))
                .name("Join-ResourceDetail");

        toSink(joinedStream, envConfig, SINK_RESOURCE_DETAIL);
        LOG.info("Resource Detail -> {}", SINK_RESOURCE_DETAIL);
    }

    // ==================== 分支7: 登录日志明细 ====================
    private void processLoginLogDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [7/8] Processing Login Log Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthLoginLogDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("LoginLog-DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthLoginLogJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_LOGIN_LOG, ODS_SOURCE_LOGIN_LOG),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-LoginLog");

        // JOIN 处理
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthLoginLogJoinFunction(envConfig))
                .name("Join-LoginLogDetail");

        toSink(joinedStream, envConfig, SINK_LOGIN_LOG_DETAIL);
        LOG.info("Login Log Detail -> {}", SINK_LOGIN_LOG_DETAIL);
    }

    // ==================== 分支8: 审计日志明细 ====================
    private void processAuditLogDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [8/8] Processing Audit Log Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthAuditLogDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("AuditLog-DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthAuditLogJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_AUDIT_LOG, ODS_SOURCE_AUDIT_LOG),
                WatermarkStrategy.noWatermarks(), "Kafka-ODS-AuditLog");

        // JOIN 处理
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthAuditLogJoinFunction(envConfig))
                .name("Join-AuditLogDetail");

        toSink(joinedStream, envConfig, SINK_AUDIT_LOG_DETAIL);
        LOG.info("Audit Log Detail -> {}", SINK_AUDIT_LOG_DETAIL);
    }

    // ==================== 工具方法 ====================

    /**
     * 统一的 Sink 输出方法
     * <p>
     * 同时写入 StarRocks 和 Kafka DWD Master Topic
     */
    private void toSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        // 过滤空值
        DataStream<String> filteredStream = stream
                .filter(value -> value != null)
                .name("Filter-Null-" + tableName);

        // 写入 StarRocks (Stream Load with delete support)
        filteredStream
                .map(new ToStreamLoadMapFunction())
                .filter(value -> value != null)
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-" + tableName);

        // 写入 Kafka DWD Master Topic (带 Header)
        filteredStream
                .sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForMaster(envConfig, tableName))
                .name("Kafka-DWD-" + tableName);
    }

    /**
     * Stream Load 格式转换
     * <p>
     * 将 {"op":"c/u/d", "data":{...}} 格式转换为 StarRocks Stream Load 格式，
     * 通过 __op 列支持 PRIMARY_KEY 表的 upsert + delete
     */
    private static class ToStreamLoadMapFunction implements MapFunction<String, String> {
        @Override
        public String map(String value) throws Exception {
            if (value == null || value.isEmpty()) {
                return null;
            }
            JSONObject message = JSON.parseObject(value);
            if (message == null) {
                return null;
            }
            String op = message.getString("op");
            JSONObject data = message.getJSONObject("data");
            if (data == null) {
                data = new JSONObject();
            }
            // __op: 0=upsert, 1=delete
            data.put("__op", "d".equals(op) ? 1 : 0);
            return data.toJSONString();
        }
    }
}
