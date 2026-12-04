package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.MessageDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.MessageJoinFunction;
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
 * DWD 客户域消息明细合并作业
 * <p>
 * 合并原有 2 个独立 Job:
 * <ul>
 *   <li>DwdCustomerPushMessageDetailJob - 推送消息明细</li>
 *   <li>DwdCustomerSystemMessageDetailJob - 系统消息明细</li>
 * </ul>
 * <p>
 * 合并理由:
 * <ol>
 *   <li>业务相关性高：都是用户消息通知场景</li>
 *   <li>共同依赖 ter_user 维表，可复用本地缓存</li>
 *   <li>数据量级相近，处理模式相似（都是广播流+本地缓存）</li>
 * </ol>
 * <p>
 * 维表关联策略:
 * <ul>
 *   <li>ter_user: 共享本地缓存 + 广播流刷新</li>
 *   <li>iot_gateway: 本地缓存 + 广播流刷新 (PushMessage 专用)</li>
 *   <li>ter_push_message: LRU 缓存 + JDBC 点查 (PushMessage 专用)</li>
 *   <li>iot_event_classification: 广播流 Broadcast State (PushMessage 专用)</li>
 *   <li>man_user: 广播流 Broadcast State (SystemMessage 专用)</li>
 *   <li>message: 本地缓存 + 广播流刷新 (SystemMessage 专用)</li>
 * </ul>
 * <p>
 * 输出目标表:
 * <ul>
 *   <li>dwd_customer_push_message_detail_si</li>
 *   <li>dwd_customer_system_message_detail_si</li>
 * </ul>
 */
public class DwdCustomerMessageDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerMessageDetailJob.class);

    // ============== Consumer Group IDs ==============
    // PushMessage 主流
    private static final String GROUP_ID_PUSH_MESSAGE_MAIN = "dwd_customer_message_push_main_group_0001";
    // PushMessage 广播流
    private static final String GROUP_ID_EVENT_CLASSIFICATION = "dwd_customer_message_event_classification_group_0001";
    // SystemMessage 主流
    private static final String GROUP_ID_SYSTEM_MESSAGE_MAIN = "dwd_customer_message_system_main_group_0001";
    // SystemMessage 广播流
    private static final String GROUP_ID_MAN_USER = "dwd_customer_message_man_user_group_0001";

    // ============== ODS Source Names ==============
    private static final String ODS_SOURCE_PUSH_MESSAGE_USER = "home_energy_storage_server.ter_push_message_user";
    private static final String ODS_SOURCE_EVENT_CLASSIFICATION = "home_energy_storage_server.iot_event_classification";
    private static final String ODS_SOURCE_MESSAGE_USER = "home_energy_storage_server.message_user";
    private static final String ODS_SOURCE_MAN_USER = "home_energy_storage_server.man_user";

    // ============== Sink Table Names ==============
    private static final String SINK_TABLE_PUSH_MESSAGE = "dwd_customer_push_message_detail_si";
    private static final String SINK_TABLE_SYSTEM_MESSAGE = "dwd_customer_system_message_detail_si";

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    /** 广播状态描述符 - 事件分类表 */
    private static final MapStateDescriptor<String, JSONObject> EVENT_CLASSIFICATION_STATE_DESC =
            new MapStateDescriptor<>("eventClassificationBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    /** 广播状态描述符 - 安装商用户表 */
    private static final MapStateDescriptor<String, JSONObject> MAN_USER_STATE_DESC =
            new MapStateDescriptor<>("manUserBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    public static void main(String[] args) throws Exception {
        new DwdCustomerMessageDetailJob().start("DWD-Customer-Message-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting DWD Customer Message Detail Job (merged)");
        LOG.info("Merged Jobs: PushMessageDetail, SystemMessageDetail");

        // ========== 1. 创建共享的维表广播流 ==========
        LOG.info("Creating shared dimension broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new MessageDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        // ========== 2. 创建 event_classification 广播流 (PushMessage 专用) ==========
        LOG.info("Creating event_classification broadcast stream");
        DataStreamSource<String> eventClassificationStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_EVENT_CLASSIFICATION,
                        ODS_SOURCE_EVENT_CLASSIFICATION),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-EventClassification");

        // ========== 3. 创建 man_user 广播流 (SystemMessage 专用) ==========
        LOG.info("Creating man_user broadcast stream");
        DataStreamSource<String> manUserStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_MAN_USER,
                        ODS_SOURCE_MAN_USER),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-ManUser");

        // ========== 4. 为广播流添加类型标识并合并 ==========
        DataStream<String> taggedEventClassification = eventClassificationStream
                .map(value -> tagBroadcastMessage("event_classification", value))
                .setParallelism(1);

        DataStream<String> taggedManUser = manUserStream
                .map(value -> tagBroadcastMessage("man_user", value))
                .setParallelism(1);

        DataStream<String> taggedLocalCache = dimRefreshStream
                .map(value -> tagBroadcastMessage("local_cache", value))
                .setParallelism(1);

        // 合并所有广播流
        DataStream<String> mergedBroadcastStream = taggedEventClassification
                .union(taggedManUser, taggedLocalCache);

        BroadcastStream<String> unifiedBroadcast = mergedBroadcastStream
                .broadcast(EVENT_CLASSIFICATION_STATE_DESC, MAN_USER_STATE_DESC, 
                        MessageJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 5. 创建 PushMessage 主流 ==========
        LOG.info("Creating PushMessage main stream");
        DataStreamSource<String> pushMessageMainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_PUSH_MESSAGE_MAIN,
                        ODS_SOURCE_PUSH_MESSAGE_USER),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-PushMessageUser");

        // ========== 6. 创建 SystemMessage 主流 ==========
        LOG.info("Creating SystemMessage main stream");
        DataStreamSource<String> systemMessageMainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_SYSTEM_MESSAGE_MAIN,
                        ODS_SOURCE_MESSAGE_USER),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-MessageUser");

        // ========== 7. 为主流添加类型标识并合并 ==========
        DataStream<String> taggedPushMessage = pushMessageMainStream
                .map(value -> tagMainMessage("push_message", value));
        DataStream<String> taggedSystemMessage = systemMessageMainStream
                .map(value -> tagMainMessage("system_message", value));

        DataStream<String> mergedMainStream = taggedPushMessage.union(taggedSystemMessage);

        // ========== 8. 主流 connect 广播流，统一处理 ==========
        SingleOutputStreamOperator<String> processedStream = mergedMainStream
                .connect(unifiedBroadcast)
                .process(new MessageJoinFunction(envConfig, EVENT_CLASSIFICATION_STATE_DESC, MAN_USER_STATE_DESC))
                .name("DWD-Join-MessageDetail");

        // ========== 9. 按消息类型分流输出 ==========
        // PushMessage 输出
        SingleOutputStreamOperator<String> pushMessageResult = processedStream
                .filter(value -> {
                    if (value == null) return false;
                    JSONObject msg = JSON.parseObject(value);
                    return "push_message".equals(msg.getString("_msg_type"));
                })
                .map(value -> {
                    JSONObject msg = JSON.parseObject(value);
                    msg.remove("_msg_type");
                    return msg.toJSONString();
                })
                .name("Filter-PushMessage");

        toStreamLoadSink(pushMessageResult, envConfig, SINK_TABLE_PUSH_MESSAGE);
        pushMessageResult.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, SINK_TABLE_PUSH_MESSAGE))
                .name("Kafka-DWD-" + SINK_TABLE_PUSH_MESSAGE);

        // SystemMessage 输出
        SingleOutputStreamOperator<String> systemMessageResult = processedStream
                .filter(value -> {
                    if (value == null) return false;
                    JSONObject msg = JSON.parseObject(value);
                    return "system_message".equals(msg.getString("_msg_type"));
                })
                .map(value -> {
                    JSONObject msg = JSON.parseObject(value);
                    msg.remove("_msg_type");
                    return msg.toJSONString();
                })
                .name("Filter-SystemMessage");

        toStreamLoadSink(systemMessageResult, envConfig, SINK_TABLE_SYSTEM_MESSAGE);
        systemMessageResult.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, SINK_TABLE_SYSTEM_MESSAGE))
                .name("Kafka-DWD-" + SINK_TABLE_SYSTEM_MESSAGE);

        LOG.info("DWD Customer Message Detail Job configured successfully");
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
