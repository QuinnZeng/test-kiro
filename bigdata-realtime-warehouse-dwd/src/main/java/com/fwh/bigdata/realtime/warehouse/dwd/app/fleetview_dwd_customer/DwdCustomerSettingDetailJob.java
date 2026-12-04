package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SettingDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SettingJoinFunction;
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
 * DWD 客户域设置明细合并作业
 * <p>
 * 合并原有 2 个独立 Job:
 * <ul>
 *   <li>DwdCustomerUserPushSettingDetailJob - 用户推送设置明细</li>
 *   <li>DwdCustomerHomeGroupDeviceDetailJob - Home Group Device 明细</li>
 * </ul>
 * <p>
 * 合并理由:
 * <ol>
 *   <li>都是用户设置/配置相关</li>
 *   <li>共同依赖 ter_user 维表，可复用本地缓存</li>
 *   <li>都使用本地缓存 + 广播流刷新模式</li>
 *   <li>数据量相对较小</li>
 * </ol>
 * <p>
 * 维表关联策略:
 * <ul>
 *   <li>ter_user: 共享本地缓存 + 广播流刷新</li>
 *   <li>site_address_info: 本地缓存 + 广播流刷新 (HomeGroupDevice 专用)</li>
 *   <li>iot_home_group: 本地缓存 + Kafka CDC 更新 (HomeGroupDevice 专用)</li>
 * </ul>
 * <p>
 * 输出目标表:
 * <ul>
 *   <li>dwd_customer_user_push_setting_detail_si</li>
 *   <li>dwd_customer_home_group_device_detail_si</li>
 * </ul>
 */
public class DwdCustomerSettingDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerSettingDetailJob.class);

    // ============== Consumer Group IDs ==============
    private static final String GROUP_ID_PUSH_SETTING = "dwd_customer_setting_push_setting_group_0001";
    private static final String GROUP_ID_HOME_GROUP_DEVICE = "dwd_customer_setting_home_group_device_group_0001";
    private static final String GROUP_ID_HOME_GROUP = "dwd_customer_setting_home_group_group_0001";

    // ============== ODS Source Names ==============
    private static final String ODS_SOURCE_EVENT_USER = "home_energy_storage_server.iot_event_user";
    private static final String ODS_SOURCE_HOME_GROUP_DEVICE = "home_energy_storage_server.iot_home_group_device";
    private static final String ODS_SOURCE_HOME_GROUP = "home_energy_storage_server.iot_home_group";

    // ============== Sink Table Names ==============
    private static final String SINK_TABLE_PUSH_SETTING = "dwd_customer_user_push_setting_detail_si";
    private static final String SINK_TABLE_HOME_GROUP_DEVICE = "dwd_customer_home_group_device_detail_si";

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerSettingDetailJob().start("DWD-Customer-Setting-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting DWD Customer Setting Detail Job (merged)");
        LOG.info("Merged Jobs: UserPushSettingDetail, HomeGroupDeviceDetail");

        // ========== 1. 创建共享的维表广播流 (ter_user, site_address_info) ==========
        LOG.info("Creating shared dimension broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new SettingDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        // ========== 2. 创建 iot_home_group CDC 广播流 ==========
        LOG.info("Creating iot_home_group CDC broadcast stream");
        DataStream<String> homeGroupStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_HOME_GROUP,
                        ODS_SOURCE_HOME_GROUP),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HomeGroup")
                .map(value -> tagBroadcastMessage("home_group", value))
                .setParallelism(1);

        // ========== 3. 合并广播流 ==========
        DataStream<String> taggedLocalCache = dimRefreshStream
                .map(value -> tagBroadcastMessage("local_cache", value))
                .setParallelism(1);

        DataStream<String> mergedBroadcastStream = homeGroupStream.union(taggedLocalCache);

        BroadcastStream<String> unifiedBroadcast = mergedBroadcastStream
                .broadcast(SettingJoinFunction.UNIFIED_BROADCAST_STATE_DESC);

        // ========== 4. 创建 PushSetting 主流 ==========
        LOG.info("Creating PushSetting main stream");
        DataStreamSource<String> pushSettingStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_PUSH_SETTING,
                        ODS_SOURCE_EVENT_USER),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-EventUser");

        // ========== 5. 创建 HomeGroupDevice 主流 ==========
        LOG.info("Creating HomeGroupDevice main stream");
        DataStreamSource<String> homeGroupDeviceStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_HOME_GROUP_DEVICE,
                        ODS_SOURCE_HOME_GROUP_DEVICE),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HomeGroupDevice");

        // ========== 6. 为主流添加类型标识并合并 ==========
        DataStream<String> taggedPushSetting = pushSettingStream
                .map(value -> tagMainMessage("push_setting", value));
        DataStream<String> taggedHomeGroupDevice = homeGroupDeviceStream
                .map(value -> tagMainMessage("home_group_device", value));

        DataStream<String> mergedMainStream = taggedPushSetting.union(taggedHomeGroupDevice);

        // ========== 7. 主流 connect 广播流，统一处理 ==========
        SingleOutputStreamOperator<String> processedStream = mergedMainStream
                .connect(unifiedBroadcast)
                .process(new SettingJoinFunction(envConfig))
                .name("DWD-Join-SettingDetail");

        // ========== 8. 按消息类型分流输出 ==========
        // PushSetting 输出
        SingleOutputStreamOperator<String> pushSettingResult = processedStream
                .filter(value -> {
                    if (value == null) return false;
                    JSONObject msg = JSON.parseObject(value);
                    return "push_setting".equals(msg.getString("_msg_type"));
                })
                .map(value -> {
                    JSONObject msg = JSON.parseObject(value);
                    msg.remove("_msg_type");
                    return msg.toJSONString();
                })
                .name("Filter-PushSetting");

        toStreamLoadSink(pushSettingResult, envConfig, SINK_TABLE_PUSH_SETTING);
        pushSettingResult.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, SINK_TABLE_PUSH_SETTING))
                .name("Kafka-DWD-" + SINK_TABLE_PUSH_SETTING);

        // HomeGroupDevice 输出
        SingleOutputStreamOperator<String> homeGroupDeviceResult = processedStream
                .filter(value -> {
                    if (value == null) return false;
                    JSONObject msg = JSON.parseObject(value);
                    return "home_group_device".equals(msg.getString("_msg_type"));
                })
                .map(value -> {
                    JSONObject msg = JSON.parseObject(value);
                    msg.remove("_msg_type");
                    return msg.toJSONString();
                })
                .name("Filter-HomeGroupDevice");

        toStreamLoadSink(homeGroupDeviceResult, envConfig, SINK_TABLE_HOME_GROUP_DEVICE);
        homeGroupDeviceResult.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, SINK_TABLE_HOME_GROUP_DEVICE))
                .name("Kafka-DWD-" + SINK_TABLE_HOME_GROUP_DEVICE);

        LOG.info("DWD Customer Setting Detail Job configured successfully");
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
     * 为主流消息添加类型标识
     */
    private static String tagMainMessage(String type, String value) {
        JSONObject wrapper = new JSONObject();
        wrapper.put("_main_type", type);
        wrapper.put("_main_data", value);
        return wrapper.toJSONString();
    }

    /**
     * 将 {"op":"c/u/d", "data":{...}} 格式数据转换为 Stream Load 格式并写入 StarRocks
     */
    private void toStreamLoadSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        stream
                .filter(value -> value != null)
                .name("Filter-Null-" + tableName)
                .map(new MapFunction<String, String>() {
                    @Override
                    public String map(String value) throws Exception {
                        JSONObject message = JSON.parseObject(value);
                        String op = message.getString("op");
                        JSONObject data = message.getJSONObject("data");
                        if (data == null) {
                            data = new JSONObject();
                        }
                        // __op: 0=upsert, 1=delete
                        data.put("__op", "d".equals(op) ? 1 : 0);
                        return data.toJSONString();
                    }
                })
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-Sink-" + tableName);
    }
}
