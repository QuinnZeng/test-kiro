package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;

// 复用原有的各个 Function
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.UserDetailDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.UnifiedUserJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SiteDetailDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SiteJoinFunction;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 客户域核心合并作业
 * <p>
 * 合并以下 2 个原始 Job:
 * <ol>
 *   <li>DwdCustomerUserDetailJob - 终端用户明细 → dwd_customer_user_detail_si</li>
 *   <li>DwdCustomerSiteDetailJob - 客户站点明细 → dwd_customer_site_detail_si</li>
 * </ol>
 * <p>
 * <h3>合并收益</h3>
 * <ul>
 *   <li>减少 Yarn Application 数量: 2 → 1</li>
 *   <li>共享 site_address_info 维表本地缓存</li>
 *   <li>统一运维管理</li>
 * </ul>
 * <p>
 * <h3>复杂度说明</h3>
 * 这两个Job都是复杂度较高的Job，涉及多表关联:
 * <ul>
 *   <li>UserDetail: 关联 countries, gateway, deviceinfo, demo, config, global_config, fcm 等维表</li>
 *   <li>SiteDetail: 关联 site_address_info 维表，同时处理正式站点和预创建站点两个流</li>
 * </ul>
 */
public class DwdCustomerCoreMergedJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerCoreMergedJob.class);

    // ==================== Consumer Group IDs ====================
    // 分支1: 终端用户明细
    private static final String GROUP_ID_USER = "dwd_cust_core_merged_user_0001";
    private static final String GROUP_ID_COUNTRIES = "dwd_cust_core_merged_countries_0001";
    private static final String GROUP_ID_DEMO = "dwd_cust_core_merged_demo_0001";
    private static final String GROUP_ID_CONFIG = "dwd_cust_core_merged_config_0001";
    private static final String GROUP_ID_GLOBAL_CONFIG = "dwd_cust_core_merged_global_config_0001";
    private static final String GROUP_ID_FCM = "dwd_cust_core_merged_fcm_0001";
    
    // 分支2: 客户站点明细
    private static final String GROUP_ID_FORMAL_SITE = "dwd_cust_core_merged_formal_site_0001";
    private static final String GROUP_ID_PRE_CREATED_SITE = "dwd_cust_core_merged_pre_created_site_0001";

    // ==================== ODS Source Names ====================
    // 用户相关
    private static final String ODS_TER_USER = "home_energy_storage_server.ter_user";
    private static final String ODS_COUNTRIES = "home_energy_storage_server.world_countries";
    private static final String ODS_DEMO = "home_energy_storage_server.ter_app_demo";
    private static final String ODS_CONFIG = "home_energy_storage_server.ter_user_configuration";
    private static final String ODS_GLOBAL_CONFIG = "home_energy_storage_server.app_user_global_config";
    private static final String ODS_FCM = "home_energy_storage_server.ter_user_fcm";
    
    // 站点相关
    private static final String ODS_FORMAL_SITE = "home_energy_storage_server.iot_site";
    private static final String ODS_PRE_CREATED_SITE = "home_energy_storage_server.iot_pre_created_site";

    // ==================== Sink Table Names ====================
    private static final String SINK_USER_DETAIL = "dwd_customer_user_detail_si";
    private static final String SINK_SITE_DETAIL = "dwd_customer_site_detail_si";

    // ==================== Broadcast State Descriptors ====================
    private static final MapStateDescriptor<String, String> UNIFIED_USER_BROADCAST_STATE_DESC =
            new MapStateDescriptor<>("unifiedUserBroadcastState", Types.STRING, Types.STRING);

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerCoreMergedJob().start("DWD-Customer-Core-Merged", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("========================================");
        LOG.info("启动 DWD 客户域核心合并作业");
        LOG.info("合并了以下2个原始Job:");
        LOG.info("  1. UserDetail -> {}", SINK_USER_DETAIL);
        LOG.info("  2. SiteDetail -> {}", SINK_SITE_DETAIL);
        LOG.info("========================================");

        // ========== 分支1: 终端用户明细 ==========
        processUserDetail(env, envConfig);

        // ========== 分支2: 客户站点明细 ==========
        processSiteDetail(env, envConfig);

        LOG.info("DWD 客户域核心合并作业配置完成，共2个输出分支");
    }

    // ==================== 分支1: 终端用户明细 ====================
    private void processUserDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [1/2] Processing User Detail ===");

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_USER, ODS_TER_USER),
                WatermarkStrategy.noWatermarks(), "Kafka-TerUser-Main");

        // 创建本地缓存维表广播流 (iot_gateway + ter_app_deviceinfo)
        @SuppressWarnings("deprecation")
        DataStream<String> dimLocalCacheStream = env
                .addSource(new UserDetailDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS))
                .name("User-Dim-LocalCache-Source")
                .setParallelism(1);

        // 为每个广播流添加类型标识
        DataStream<String> taggedCountries = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_COUNTRIES, ODS_COUNTRIES),
                WatermarkStrategy.noWatermarks(), "Kafka-Countries")
                .map(value -> tagBroadcastMessage("countries", value))
                .setParallelism(1);

        DataStream<String> taggedDemo = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_DEMO, ODS_DEMO),
                WatermarkStrategy.noWatermarks(), "Kafka-Demo")
                .map(value -> tagBroadcastMessage("demo", value))
                .setParallelism(1);

        DataStream<String> taggedConfig = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_CONFIG, ODS_CONFIG),
                WatermarkStrategy.noWatermarks(), "Kafka-Config")
                .map(value -> tagBroadcastMessage("config", value))
                .setParallelism(1);

        DataStream<String> taggedGlobalConfig = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_GLOBAL_CONFIG, ODS_GLOBAL_CONFIG),
                WatermarkStrategy.noWatermarks(), "Kafka-GlobalConfig")
                .map(value -> tagBroadcastMessage("global_config", value))
                .setParallelism(1);

        DataStream<String> taggedFcm = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_FCM, ODS_FCM),
                WatermarkStrategy.noWatermarks(), "Kafka-FCM")
                .map(value -> tagBroadcastMessage("fcm", value))
                .setParallelism(1);

        // 将本地缓存广播流也添加标识
        DataStream<String> taggedLocalCache = dimLocalCacheStream
                .map(value -> tagBroadcastMessage("local_cache", value))
                .setParallelism(1);

        // 合并所有广播流
        DataStream<String> mergedBroadcastStream = taggedCountries
                .union(taggedDemo, taggedConfig, taggedGlobalConfig, taggedFcm, taggedLocalCache);

        BroadcastStream<String> unifiedBroadcast = mergedBroadcastStream.broadcast(UNIFIED_USER_BROADCAST_STATE_DESC);

        // 主流 connect 合并后的广播流
        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(unifiedBroadcast)
                .process(new UnifiedUserJoinFunction(envConfig, UNIFIED_USER_BROADCAST_STATE_DESC))
                .name("Join-UserDetail")
                .filter(value -> value != null && !value.isEmpty())
                .name("Filter-UserDetail");

        toSink(resultStream, envConfig, SINK_USER_DETAIL);
        LOG.info("User Detail -> {}", SINK_USER_DETAIL);
    }

    // ==================== 分支2: 客户站点明细 ====================
    private void processSiteDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [2/2] Processing Site Detail ===");

        // 创建维表广播流 (本地缓存 + 广播流触发)
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimBroadcastSource = env.addSource(
                new SiteDetailDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimBroadcastSource.setParallelism(1);
        dimBroadcastSource.name("Site-DimBroadcast-SiteAddressInfo");

        BroadcastStream<String> dimLocalCacheBroadcast = 
                dimBroadcastSource.broadcast(SiteJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 正式站点流
        DataStreamSource<String> formalSiteStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_FORMAL_SITE, ODS_FORMAL_SITE),
                WatermarkStrategy.noWatermarks(), "Kafka-FormalSite");

        // 预创建站点流
        DataStreamSource<String> preCreatedSiteStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_PRE_CREATED_SITE, ODS_PRE_CREATED_SITE),
                WatermarkStrategy.noWatermarks(), "Kafka-PreCreatedSite");

        // 正式站点数据处理 (连接广播流，JOIN 地址维表)
        SingleOutputStreamOperator<String> formalSiteJoined = formalSiteStream
                .connect(dimLocalCacheBroadcast)
                .process(new SiteJoinFunction(envConfig, "formal"))
                .name("Join-FormalSite")
                .filter(value -> value != null)
                .name("Filter-Null-FormalSite");

        // 预创建站点数据处理 (连接广播流，JOIN 地址维表)
        SingleOutputStreamOperator<String> preCreatedSiteJoined = preCreatedSiteStream
                .connect(dimLocalCacheBroadcast)
                .process(new SiteJoinFunction(envConfig, "pre_created"))
                .name("Join-PreCreatedSite")
                .filter(value -> value != null)
                .name("Filter-Null-PreCreatedSite");

        // UNION ALL: 合并两个流
        DataStream<String> unionStream = formalSiteJoined.union(preCreatedSiteJoined);
        LOG.info("Formal site and pre-created site streams merged (UNION ALL)");

        toSink(unionStream, envConfig, SINK_SITE_DETAIL);
        LOG.info("Site Detail -> {}", SINK_SITE_DETAIL);
    }

    // ==================== 工具方法 ====================

    /**
     * 为广播消息添加类型标识
     */
    private static String tagBroadcastMessage(String type, String value) {
        JSONObject wrapper = new JSONObject();
        wrapper.put("_broadcast_type", type);
        wrapper.put("_broadcast_data", value);
        return wrapper.toJSONString();
    }

    /**
     * 统一的 Sink 输出方法
     */
    private void toSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        // 写入 StarRocks
        stream.map(new ToStreamLoadMapFunction())
                .filter(value -> value != null)
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-" + tableName);

        // 写入 Kafka DWD
        stream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, tableName))
                .name("Kafka-DWD-" + tableName);
    }

    /**
     * Stream Load 格式转换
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
            if (data == null) data = new JSONObject();
            data.put("__op", "d".equals(op) ? 1 : 0);
            return data.toJSONString();
        }
    }
}
