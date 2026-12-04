package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;

// 复用原有的各个 Function
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushMessageDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushMessageJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SystemMessageDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SystemMessageJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushSettingDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushSettingJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.HomeGroupDeviceDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.HomeGroupDeviceJoinFunction;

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
 * DWD 客户域消息设置合并作业
 * <p>
 * 合并以下 4 个原始 Job:
 * <ol>
 *   <li>DwdCustomerPushMessageDetailJob - 推送消息明细 → dwd_customer_push_message_detail_si</li>
 *   <li>DwdCustomerSystemMessageDetailJob - 系统消息明细 → dwd_customer_system_message_detail_si</li>
 *   <li>DwdCustomerUserPushSettingDetailJob - 用户推送设置明细 → dwd_customer_user_push_setting_detail_si</li>
 *   <li>DwdCustomerHomeGroupDeviceDetailJob - 家庭组设备明细 → dwd_customer_home_group_device_detail_si</li>
 * </ol>
 * <p>
 * <h3>合并收益</h3>
 * <ul>
 *   <li>减少 Yarn Application 数量: 4 → 1</li>
 *   <li>共享 ter_user 维表本地缓存</li>
 *   <li>统一运维管理</li>
 * </ul>
 */
public class DwdCustomerMessageSettingMergedJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerMessageSettingMergedJob.class);

    // ==================== Consumer Group IDs ====================
    // 分支1: 推送消息明细
    private static final String GROUP_ID_PUSH_MESSAGE = "dwd_cust_msg_merged_push_message_0001";
    private static final String GROUP_ID_PUSH_EVENT_CLASSIFICATION = "dwd_cust_msg_merged_push_event_classification_0001";
    
    // 分支2: 系统消息明细
    private static final String GROUP_ID_SYSTEM_MESSAGE = "dwd_cust_msg_merged_system_message_0001";
    private static final String GROUP_ID_SYSTEM_MAN_USER = "dwd_cust_msg_merged_system_man_user_0001";
    
    // 分支3: 用户推送设置明细
    private static final String GROUP_ID_PUSH_SETTING = "dwd_cust_msg_merged_push_setting_0001";
    
    // 分支4: 家庭组设备明细
    private static final String GROUP_ID_HOME_GROUP_DEVICE = "dwd_cust_msg_merged_home_group_device_0001";
    private static final String GROUP_ID_HOME_GROUP_BC = "dwd_cust_msg_merged_home_group_bc_0001";

    // ==================== ODS Source Names ====================
    private static final String ODS_PUSH_MESSAGE_USER = "home_energy_storage_server.ter_push_message_user";
    private static final String ODS_EVENT_CLASSIFICATION = "home_energy_storage_server.iot_event_classification";
    private static final String ODS_MESSAGE_USER = "home_energy_storage_server.message_user";
    private static final String ODS_MAN_USER = "home_energy_storage_server.man_user";
    private static final String ODS_EVENT_USER = "home_energy_storage_server.iot_event_user";
    private static final String ODS_HOME_GROUP_DEVICE = "home_energy_storage_server.iot_home_group_device";
    private static final String ODS_HOME_GROUP = "home_energy_storage_server.iot_home_group";

    // ==================== Sink Table Names ====================
    private static final String SINK_PUSH_MESSAGE = "dwd_customer_push_message_detail_si";
    private static final String SINK_SYSTEM_MESSAGE = "dwd_customer_system_message_detail_si";
    private static final String SINK_PUSH_SETTING = "dwd_customer_user_push_setting_detail_si";
    private static final String SINK_HOME_GROUP_DEVICE = "dwd_customer_home_group_device_detail_si";

    // ==================== Broadcast State Descriptors ====================
    private static final MapStateDescriptor<String, JSONObject> EVENT_CLASSIFICATION_STATE_DESC =
            new MapStateDescriptor<>("eventClassificationBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    
    private static final MapStateDescriptor<String, JSONObject> MAN_USER_STATE_DESC =
            new MapStateDescriptor<>("manUserBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerMessageSettingMergedJob().start("DWD-Customer-Message-Setting-Merged", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("========================================");
        LOG.info("启动 DWD 客户域消息设置合并作业");
        LOG.info("合并了以下4个原始Job:");
        LOG.info("  1. PushMessageDetail      -> {}", SINK_PUSH_MESSAGE);
        LOG.info("  2. SystemMessageDetail    -> {}", SINK_SYSTEM_MESSAGE);
        LOG.info("  3. UserPushSettingDetail  -> {}", SINK_PUSH_SETTING);
        LOG.info("  4. HomeGroupDeviceDetail  -> {}", SINK_HOME_GROUP_DEVICE);
        LOG.info("========================================");

        // ========== 分支1: 推送消息明细 ==========
        processPushMessageDetail(env, envConfig);

        // ========== 分支2: 系统消息明细 ==========
        processSystemMessageDetail(env, envConfig);

        // ========== 分支3: 用户推送设置明细 ==========
        processUserPushSettingDetail(env, envConfig);

        // ========== 分支4: 家庭组设备明细 ==========
        processHomeGroupDeviceDetail(env, envConfig);

        LOG.info("DWD 客户域消息设置合并作业配置完成，共4个输出分支");
    }

    // ==================== 分支1: 推送消息明细 ====================
    private void processPushMessageDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [1/4] Processing Push Message Detail ===");

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_PUSH_MESSAGE, ODS_PUSH_MESSAGE_USER),
                WatermarkStrategy.noWatermarks(), "Kafka-PushMessageUser");

        // 广播流: 事件分类表
        DataStreamSource<String> eventClassificationStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_PUSH_EVENT_CLASSIFICATION, ODS_EVENT_CLASSIFICATION),
                WatermarkStrategy.noWatermarks(), "Kafka-EventClassification");

        // 维表缓存刷新广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new PushMessageDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1).name("PushMessage-DimRefresh-Source");

        // 合并广播流
        DataStream<String> combinedBroadcastStream = eventClassificationStream
                .map(value -> value).setParallelism(1)
                .union(dimRefreshStream);

        BroadcastStream<String> broadcastStream = combinedBroadcastStream
                .broadcast(EVENT_CLASSIFICATION_STATE_DESC, PushMessageJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流 connect 广播流
        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(broadcastStream)
                .process(new PushMessageJoinFunction(envConfig, EVENT_CLASSIFICATION_STATE_DESC))
                .name("Join-PushMessage")
                .filter(value -> value != null)
                .name("Filter-PushMessage");

        toSink(resultStream, envConfig, SINK_PUSH_MESSAGE);
        LOG.info("Push Message Detail -> {}", SINK_PUSH_MESSAGE);
    }

    // ==================== 分支2: 系统消息明细 ====================
    private void processSystemMessageDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [2/4] Processing System Message Detail ===");

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_SYSTEM_MESSAGE, ODS_MESSAGE_USER),
                WatermarkStrategy.noWatermarks(), "Kafka-MessageUser");

        // 广播流: 安装商用户表
        DataStreamSource<String> manUserStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_SYSTEM_MAN_USER, ODS_MAN_USER),
                WatermarkStrategy.noWatermarks(), "Kafka-ManUser-System");

        // 维表缓存刷新广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new SystemMessageDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1).name("SystemMessage-DimRefresh-Source");

        // 合并广播流
        DataStream<String> combinedBroadcastStream = manUserStream
                .map(value -> value).setParallelism(1)
                .union(dimRefreshStream);

        BroadcastStream<String> broadcastStream = combinedBroadcastStream
                .broadcast(MAN_USER_STATE_DESC, SystemMessageJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流 connect 广播流
        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(broadcastStream)
                .process(new SystemMessageJoinFunction(envConfig, MAN_USER_STATE_DESC))
                .name("Join-SystemMessage")
                .filter(value -> value != null)
                .name("Filter-SystemMessage");

        toSink(resultStream, envConfig, SINK_SYSTEM_MESSAGE);
        LOG.info("System Message Detail -> {}", SINK_SYSTEM_MESSAGE);
    }

    // ==================== 分支3: 用户推送设置明细 ====================
    private void processUserPushSettingDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [3/4] Processing User Push Setting Detail ===");

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_PUSH_SETTING, ODS_EVENT_USER),
                WatermarkStrategy.noWatermarks(), "Kafka-EventUser");

        // 维表缓存刷新广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new PushSettingDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1).name("PushSetting-DimRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(PushSettingJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流 connect 广播流
        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(broadcastStream)
                .process(new PushSettingJoinFunction(envConfig))
                .name("Join-PushSetting")
                .filter(value -> value != null)
                .name("Filter-PushSetting");

        toSink(resultStream, envConfig, SINK_PUSH_SETTING);
        LOG.info("User Push Setting Detail -> {}", SINK_PUSH_SETTING);
    }

    // ==================== 分支4: 家庭组设备明细 ====================
    private void processHomeGroupDeviceDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [4/4] Processing Home Group Device Detail ===");

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_HOME_GROUP_DEVICE, ODS_HOME_GROUP_DEVICE),
                WatermarkStrategy.noWatermarks(), "Kafka-HomeGroupDevice");

        // 广播流: home_group CDC
        DataStream<String> taggedHomeGroup = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_HOME_GROUP_BC, ODS_HOME_GROUP),
                WatermarkStrategy.noWatermarks(), "Kafka-HomeGroup-BC")
                .map(value -> tagBroadcastMessage("home_group", value))
                .setParallelism(1);

        // 维表定时广播流
        @SuppressWarnings("deprecation")
        DataStream<String> taggedLocalCache = env.addSource(
                new HomeGroupDeviceDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS))
                .setParallelism(1)
                .name("HomeGroupDevice-DimRefresh-Source")
                .map(value -> tagBroadcastMessage("local_cache", value))
                .setParallelism(1);

        // 合并广播流
        DataStream<String> mergedBroadcastStream = taggedHomeGroup.union(taggedLocalCache);

        BroadcastStream<String> unifiedBroadcast = mergedBroadcastStream
                .broadcast(HomeGroupDeviceJoinFunction.UNIFIED_BROADCAST_STATE_DESC);

        // 主流 connect 广播流
        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(unifiedBroadcast)
                .process(new HomeGroupDeviceJoinFunction(envConfig))
                .name("Join-HomeGroupDevice")
                .filter(value -> value != null && !value.isEmpty())
                .name("Filter-HomeGroupDevice");

        toSink(resultStream, envConfig, SINK_HOME_GROUP_DEVICE);
        LOG.info("Home Group Device Detail -> {}", SINK_HOME_GROUP_DEVICE);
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
            JSONObject message = JSON.parseObject(value);
            String op = message.getString("op");
            JSONObject data = message.getJSONObject("data");
            if (data == null) data = new JSONObject();
            data.put("__op", "d".equals(op) ? 1 : 0);
            return data.toJSONString();
        }
    }
}
