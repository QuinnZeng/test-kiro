package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushMessageDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushMessageJoinFunction;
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
 * DWD 层推送消息明细宽表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_ter_push_message_user_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_push_message_detail_si
 * SELECT 
 *     pmu.id, pmu.push_message_id, pmu.user_id, u.account AS user_account,
 *     pmu.manage_user_id, pmu.read_status, read_status_desc,
 *     pmu.status AS send_status, send_status_desc,
 *     pmu.type AS msg_type, msg_type_desc,
 *     -- 消息内容字段（来自 push_message）
 *     SUBSTRING(pm.title, 1, 500) AS title, pm.content, pm.notice, pm.event, pm.alarm_code,
 *     pm.send_mode, send_mode_desc, pm.receive_mode, receive_mode_desc,
 *     pm.push_type, push_type_desc, pm.msg_type AS msg_online_type, msg_online_type_desc,
 *     -- 设备信息字段（来自 iot_gateway）
 *     pm.gateway_id, g.installer_id, g.installer_name,
 *     -- 事件分类字段（来自 event_classification）
 *     ec.id AS event_classification_id, ec.name_zh, ec.name_en,
 *     -- 地理位置字段
 *     pm.countrys, pm.provinces, pm.citys,
 *     -- 时间字段
 *     pm.creation_time, pm.start_time, DATE(pm.creation_time) AS creation_date
 * FROM ods_hes_rds_ter_push_message_user_si pmu
 * LEFT JOIN ods_hes_rds_ter_push_message_si pm ON pmu.push_message_id = pm.id
 * LEFT JOIN ods_hes_rds_ter_user_si u ON pmu.user_id = u.id
 * LEFT JOIN ods_hes_rds_iot_gateway_si g ON pm.gateway_id = g.id
 * LEFT JOIN ods_hes_rds_iot_event_classification_si ec ON FIND_IN_SET(pm.event, ec.events_id) > 0;
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_iot_event_classification_si (< 10K): 广播流 Broadcast State</li>
 *   <li>ods_hes_rds_ter_push_message_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 *   <li>ods_hes_rds_ter_user_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 *   <li>ods_hes_rds_iot_gateway_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerPushMessageDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerPushMessageDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_push_message_detail_group_0001";

    /** 广播流消费者组 */
    private static final String GROUP_ID_EVENT_CLASSIFICATION = "dwd_customer_push_message_detail_event_classification_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_MAIN = "home_energy_storage_server.ter_push_message_user";
    private static final String ODS_SOURCE_EVENT_CLASSIFICATION = "home_energy_storage_server.iot_event_classification";

    /** 广播状态描述符 - 事件分类表 */
    private static final MapStateDescriptor<String, JSONObject> EVENT_CLASSIFICATION_STATE_DESC =
            new MapStateDescriptor<>("eventClassificationBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerPushMessageDetailJob().start("DWD-Customer-Push-Message-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_push_message_detail_si");

        LOG.info("Starting DWD Customer Push Message Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_MAIN);
        LOG.info("ODS Source (event_classification): {}", ODS_SOURCE_EVENT_CLASSIFICATION);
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

        // ========== 2. 创建广播流 (事件分类表 < 10K, 从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating broadcast stream for event_classification, groupId={}", GROUP_ID_EVENT_CLASSIFICATION);
        DataStreamSource<String> eventClassificationStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_EVENT_CLASSIFICATION,
                        ODS_SOURCE_EVENT_CLASSIFICATION),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-EventClassification");

        // ========== 3. 创建维表缓存刷新广播流 ==========
        LOG.info("Creating dimension cache refresh broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new PushMessageDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        // ========== 4. 合并两个广播流 ==========
        // 事件分类广播流 + 维表缓存刷新广播流
        DataStream<String> combinedBroadcastStream = eventClassificationStream
                .map(value -> value).setParallelism(1)
                .union(dimRefreshStream);

        BroadcastStream<String> broadcastStream = combinedBroadcastStream
                .broadcast(EVENT_CLASSIFICATION_STATE_DESC, PushMessageJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 5. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new PushMessageJoinFunction(
                        envConfig,
                        EVENT_CLASSIFICATION_STATE_DESC))
                .name("DWD-Join-CustomerPushMessageDetail");

        // ========== 6. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 7. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Push Message Detail Job configured successfully");
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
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
