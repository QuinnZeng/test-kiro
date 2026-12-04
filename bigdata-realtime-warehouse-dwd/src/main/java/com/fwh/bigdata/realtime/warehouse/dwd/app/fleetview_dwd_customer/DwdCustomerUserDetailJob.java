package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.UserDetailDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.UnifiedUserJoinFunction;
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
 * DWD 层终端用户明细宽表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_ter_user_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_user_detail_si
 * SELECT 
 *     u.id AS user_id, u.account, u.nickname, u.user_name, u.contact_number, u.first_name, u.last_name,
 *     u.country_id, COALESCE(u.country, c.country_en) AS country, c.country_zh, c.country_code,
 *     u.province, u.city, u.region, u.zip_code,
 *     u.status, CASE status ... END AS status_desc,
 *     u.registration_time, u.login_finally_time, u.login_count,
 *     DATE(u.registration_time) AS register_date,
 *     COALESCE(gw.device_count, 0) AS device_count, gw.installer_id, gw.installer_name, ...
 *     app.software_version AS app_version, app.opt_device AS device_type, ...
 *     CASE WHEN demo.account IS NOT NULL THEN 1 ELSE 0 END AS is_demo, ...
 *     cfg.benefit_show_flag, ...
 *     glb.entrance AS entrance_config, glb.tip AS tip_config,
 *     COALESCE(fcm.fcm_count, 0) AS fcm_token_count, fcm.latest_lang AS latest_fcm_lang, ...
 * FROM ods_hes_rds_ter_user_si u
 * LEFT JOIN ods_hes_rds_world_countries_si c ON u.country_id = c.id
 * LEFT JOIN (SELECT ... FROM ods_hes_rds_iot_gateway_si GROUP BY account) gw ON u.account = gw.account
 * LEFT JOIN (SELECT ... ROW_NUMBER() OVER ... FROM ods_hes_rds_ter_app_deviceinfo_si) app ON u.account = app.email
 * LEFT JOIN ods_hes_rds_ter_app_demo_si demo ON u.account = demo.account
 * LEFT JOIN ods_hes_rds_ter_user_configuration_si cfg ON u.account = cfg.account
 * LEFT JOIN ods_hes_rds_app_user_global_config_si glb ON u.id = glb.user_id
 * LEFT JOIN (SELECT ... FROM ods_hes_rds_ter_user_fcm_si GROUP BY ter_user_id) fcm ON u.id = fcm.ter_user_id
 * WHERE u.status = 1;
 * </pre>
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_world_countries_si (< 10K): 广播流
 * - ods_hes_rds_iot_gateway_si (> 100K): 本地缓存 + 广播流触发 (聚合)
 * - ods_hes_rds_ter_app_deviceinfo_si (> 100K): 本地缓存 + 广播流触发 (取最新)
 * - ods_hes_rds_ter_app_demo_si (< 10K): 广播流
 * - ods_hes_rds_ter_user_configuration_si (< 10K): 广播流
 * - ods_hes_rds_app_user_global_config_si (< 10K): 广播流
 * - ods_hes_rds_ter_user_fcm_si (< 10K): 广播流 (预聚合)
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerUserDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerUserDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_user_detail_group_0001";

    /** 广播流消费者组 */
    private static final String GROUP_ID_COUNTRIES = "dwd_customer_user_detail_countries_group_0001";
    private static final String GROUP_ID_DEMO = "dwd_customer_user_detail_demo_group_0001";
    private static final String GROUP_ID_CONFIG = "dwd_customer_user_detail_config_group_0001";
    private static final String GROUP_ID_GLOBAL_CONFIG = "dwd_customer_user_detail_global_config_group_0001";
    private static final String GROUP_ID_FCM = "dwd_customer_user_detail_fcm_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_MAIN = "home_energy_storage_server.ter_user";
    private static final String ODS_SOURCE_COUNTRIES = "home_energy_storage_server.world_countries";
    private static final String ODS_SOURCE_DEMO = "home_energy_storage_server.ter_app_demo";
    private static final String ODS_SOURCE_CONFIG = "home_energy_storage_server.ter_user_configuration";
    private static final String ODS_SOURCE_GLOBAL_CONFIG = "home_energy_storage_server.app_user_global_config";
    private static final String ODS_SOURCE_FCM = "home_energy_storage_server.ter_user_fcm";

    /** 本地缓存广播流刷新间隔（毫秒），默认 2 分钟 */
    private static final long DIM_LOCAL_CACHE_REFRESH_INTERVAL_MS = 2 * 60 * 1000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerUserDetailJob().start("DWD-Customer-User-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_user_detail_si");

        LOG.info("Starting DWD Customer User Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_MAIN);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating main stream Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_MAIN),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Main");

        // ========== 2. 创建本地缓存维表广播流 (iot_gateway + ter_app_deviceinfo) ==========
        LOG.info("Creating dim local cache broadcast source, refreshInterval={}ms", DIM_LOCAL_CACHE_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStream<String> dimLocalCacheStream = env
                .addSource(new UserDetailDimBroadcastSource(envConfig, DIM_LOCAL_CACHE_REFRESH_INTERVAL_MS))
                .name("Dim-LocalCache-Source")
                .setParallelism(1);

        // ========== 3. 合并所有广播流，统一处理 ==========
        // 将所有广播流合并为一个，然后与主流 connect
        // 每条广播消息带上类型标识，在 UserJoinFunction 中统一处理
        
        // 为每个广播流添加类型标识
        DataStream<String> taggedCountries = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_COUNTRIES,
                        ODS_SOURCE_COUNTRIES),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Countries")
                .map(value -> tagBroadcastMessage("countries", value))
                .setParallelism(1);

        DataStream<String> taggedDemo = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_DEMO,
                        ODS_SOURCE_DEMO),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Demo")
                .map(value -> tagBroadcastMessage("demo", value))
                .setParallelism(1);

        DataStream<String> taggedConfig = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_CONFIG,
                        ODS_SOURCE_CONFIG),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Config")
                .map(value -> tagBroadcastMessage("config", value))
                .setParallelism(1);

        DataStream<String> taggedGlobalConfig = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_GLOBAL_CONFIG,
                        ODS_SOURCE_GLOBAL_CONFIG),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-GlobalConfig")
                .map(value -> tagBroadcastMessage("global_config", value))
                .setParallelism(1);

        DataStream<String> taggedFcm = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_FCM,
                        ODS_SOURCE_FCM),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-FCM")
                .map(value -> tagBroadcastMessage("fcm", value))
                .setParallelism(1);

        // 将本地缓存广播流也添加标识
        DataStream<String> taggedLocalCache = dimLocalCacheStream
                .map(value -> tagBroadcastMessage("local_cache", value))
                .setParallelism(1);

        // 合并所有广播流
        DataStream<String> mergedBroadcastStream = taggedCountries
                .union(taggedDemo, taggedConfig, taggedGlobalConfig, taggedFcm, taggedLocalCache);

        // 使用统一的广播状态描述符
        MapStateDescriptor<String, String> UNIFIED_BROADCAST_STATE_DESC =
                new MapStateDescriptor<>("unifiedBroadcastState", Types.STRING, Types.STRING);

        BroadcastStream<String> unifiedBroadcast = mergedBroadcastStream.broadcast(UNIFIED_BROADCAST_STATE_DESC);

        // 主流 connect 合并后的广播流
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(unifiedBroadcast)
                .process(new UnifiedUserJoinFunction(envConfig, UNIFIED_BROADCAST_STATE_DESC))
                .name("DWD-Join-CustomerUserDetail");

        // ========== 4. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 5. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer User Detail Job configured successfully");
    }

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
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     */
    private void toStreamLoadSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        stream
                .filter(value -> value != null && !value.isEmpty())
                .name("Filter-Null-" + tableName)
                .map((MapFunction<String, String>) value -> {
                        JSONObject message = JSON.parseObject(value);
                        if (message == null) {
                            // 解析失败，返回 null
                            LOG.warn("Failed to parse message: {}", value);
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
                    })
                .filter(value -> value != null)  // 过滤掉解析失败的记录
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-Sink-" + tableName);
    }

}
