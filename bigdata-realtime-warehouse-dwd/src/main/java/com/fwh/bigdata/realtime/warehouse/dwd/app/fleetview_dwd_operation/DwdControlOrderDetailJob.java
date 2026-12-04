package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.ControlOrderDetailJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimControlCallbackBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimControlOrderBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.DebugOrderDetailMapFunction;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层控制/调试工单明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则:
 * - 主流1: {"subject": "operation", "project": "fv2.0", 
 *           "source_name": "home_energy_storage_server.iot_control_order_detail", "layer": "ods"}
 * - 主流2: {"subject": "operation", "project": "fv2.0", 
 *           "source_name": "home_energy_storage_server.iot_debug_order_detail", "layer": "ods"}
 * - 广播流1: {"subject": "operation", "project": "fv2.0", 
 *             "source_name": "home_energy_storage_server.iot_control_order", "layer": "ods"}
 * - 广播流2: {"subject": "operation", "project": "fv2.0", 
 *             "source_name": "home_energy_storage_server.iot_control_callback_updates", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_control_order_detail_si
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_control_order_detail_si")
 * <p>
 * SQL 逻辑:
 * <pre>
 * -- 控制工单部分
 * SELECT CONCAT('control_', d.id) AS detail_pk, 'control' AS order_source,
 *        d.order_id, o.company_id, d.gateway_id, d.gateway_name, d.gateway_status,
 *        CASE d.gateway_status ... END AS gateway_status_desc,
 *        d.activated_status, d.account, d.result AS result_json,
 *        -- 控制回调信息
 *        cb.id AS callback_id, cb.type AS callback_type,
 *        CASE WHEN cb.type LIKE 'SELECT%' THEN 'SELECT' ... END AS callback_category,
 *        cb.result AS callback_result, CASE cb.result ... END AS callback_result_desc,
 *        cb.status AS callback_status, CASE cb.status ... END AS callback_status_desc,
 *        cb.creation_time AS callback_time, d.create_time
 * FROM ods_hes_rds_iot_control_order_detail_si d
 * LEFT JOIN ods_hes_rds_iot_control_order_si o ON d.order_id = o.id
 * LEFT JOIN (SELECT ..., ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY creation_time DESC) AS rn
 *            FROM ods_hes_rds_iot_control_callback_updates_si) cb
 *   ON d.gateway_id = cb.gateway_id AND cb.rn = 1
 *
 * UNION ALL
 *
 * -- 调试工单部分 (无回调信息)
 * SELECT CONCAT('debug_', d.id) AS detail_pk, 'debug' AS order_source,
 *        CAST(d.order_id AS CHAR) AS order_id, NULL AS company_id, ...
 * FROM ods_hes_rds_iot_debug_order_detail_si d
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_iot_control_order_si (&lt; 10K): 广播流</li>
 *   <li>ods_hes_rds_iot_control_callback_updates_si (&lt; 10K): 广播流，按 gateway_id 取最新</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdControlOrderDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdControlOrderDetailJob.class);

    // ==================== Consumer Group IDs ====================

    /** 控制工单明细主流消费者组 */
    private static final String GROUP_ID_CONTROL_DETAIL = "dwd_control_order_detail_control_group_0001";

    /** 调试工单明细主流消费者组 */
    private static final String GROUP_ID_DEBUG_DETAIL = "dwd_control_order_detail_debug_group_0001";

    /** 控制工单主表广播流消费者组 */
    private static final String GROUP_ID_CONTROL_ORDER = "dwd_control_order_detail_order_broadcast_group_0001";

    /** 控制回调广播流消费者组 */
    private static final String GROUP_ID_CALLBACK = "dwd_control_order_detail_callback_broadcast_group_0001";

    // ==================== RDS Source Names ====================

    /** ODS 层 RDS 数据源名称 (主流1 - iot_control_order_detail) */
    private static final String RDS_SOURCE_NAME_CONTROL_DETAIL = "home_energy_storage_server.iot_control_order_detail";

    /** ODS 层 RDS 数据源名称 (主流2 - iot_debug_order_detail) */
    private static final String RDS_SOURCE_NAME_DEBUG_DETAIL = "home_energy_storage_server.iot_debug_order_detail";

    /** ODS 层 RDS 数据源名称 (广播流1 - iot_control_order) */
    private static final String RDS_SOURCE_NAME_CONTROL_ORDER = "home_energy_storage_server.iot_control_order";

    /** ODS 层 RDS 数据源名称 (广播流2 - iot_control_callback_updates) */
    private static final String RDS_SOURCE_NAME_CALLBACK = "home_energy_storage_server.iot_control_callback_updates";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_control_order_detail_si";

    // ==================== Broadcast State Descriptors ====================

    /** 控制工单主表广播状态描述符 */
    private static final MapStateDescriptor<String, DimControlOrderBean> CONTROL_ORDER_STATE_DESCRIPTOR =
            new MapStateDescriptor<>("controlOrderBroadcastState", Types.STRING, Types.POJO(DimControlOrderBean.class));

    /** 控制回调广播状态描述符 */
    private static final MapStateDescriptor<String, DimControlCallbackBean> CALLBACK_STATE_DESCRIPTOR =
            new MapStateDescriptor<>("callbackBroadcastState", Types.STRING, Types.POJO(DimControlCallbackBean.class));

    public static void main(String[] args) throws Exception {
        new DwdControlOrderDetailJob().start("DWD-Control-Order-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名（支持覆盖）
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Control Order Detail Job");
        LOG.info("ODS Source (control detail): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_CONTROL_DETAIL);
        LOG.info("ODS Source (debug detail): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_DEBUG_DETAIL);
        LOG.info("ODS Source (control order broadcast): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_CONTROL_ORDER);
        LOG.info("ODS Source (callback broadcast): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_CALLBACK);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建控制工单明细主流 (统一 ODS topic + Header 过滤) ==========
        LOG.info("Creating control detail main stream with Header filter, groupId={}", GROUP_ID_CONTROL_DETAIL);
        KafkaSource<String> controlDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_CONTROL_DETAIL, RDS_SOURCE_NAME_CONTROL_DETAIL);
        DataStreamSource<String> controlDetailStream = env.fromSource(
                controlDetailSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_CONTROL_DETAIL);

        // ========== 2. 创建调试工单明细主流 (统一 ODS topic + Header 过滤) ==========
        LOG.info("Creating debug detail main stream with Header filter, groupId={}", GROUP_ID_DEBUG_DETAIL);
        KafkaSource<String> debugDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_DEBUG_DETAIL, RDS_SOURCE_NAME_DEBUG_DETAIL);
        DataStreamSource<String> debugDetailStream = env.fromSource(
                debugDetailSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_DEBUG_DETAIL);

        // ========== 3. 创建广播流 (控制工单主表 + 控制回调) ==========
        // 3.1 控制工单主表广播流 (统一 ODS topic + Header 过滤)
        LOG.info("Creating control order broadcast stream with Header filter, groupId={}", GROUP_ID_CONTROL_ORDER);
        KafkaSource<String> controlOrderSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_CONTROL_ORDER, RDS_SOURCE_NAME_CONTROL_ORDER);
        DataStreamSource<String> controlOrderStream = env.fromSource(
                controlOrderSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_CONTROL_ORDER);

        // 3.2 控制回调广播流 (统一 ODS topic + Header 过滤)
        LOG.info("Creating callback broadcast stream with Header filter, groupId={}", GROUP_ID_CALLBACK);
        KafkaSource<String> callbackSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_CALLBACK, RDS_SOURCE_NAME_CALLBACK);
        DataStreamSource<String> callbackStream = env.fromSource(
                callbackSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_CALLBACK);

        // ========== 4. 合并两个广播流并添加 source_type 标识 ==========
        // 4.1 给控制工单主表流添加标识
        SingleOutputStreamOperator<String> taggedControlOrderStream = controlOrderStream
                .map(new AddSourceTypeMapFunction("control_order"))
                .name("Tag-ControlOrder");

        // 4.2 给回调流添加标识
        SingleOutputStreamOperator<String> taggedCallbackStream = callbackStream
                .map(new AddSourceTypeMapFunction("callback"))
                .name("Tag-Callback");

        // 4.3 Union 两个广播流
        DataStream<String> mergedBroadcastStream = taggedControlOrderStream.union(taggedCallbackStream);

        // ⚠️ 关键: 广播流必须使用 setParallelism(1) 确保数据一致性
        BroadcastStream<String> broadcastStream = mergedBroadcastStream
                .map(value -> value)
                .setParallelism(1)
                .broadcast(CONTROL_ORDER_STATE_DESCRIPTOR, CALLBACK_STATE_DESCRIPTOR);

        LOG.info("Merged broadcast stream created with parallelism=1");

        // ========== 5. 控制工单明细主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> controlJoinedStream = controlDetailStream
                .connect(broadcastStream)
                .process(new ControlOrderDetailJoinFunction(
                        CONTROL_ORDER_STATE_DESCRIPTOR, CALLBACK_STATE_DESCRIPTOR))
                .filter(value -> value != null)
                .name("DWD-Join-ControlOrderDetail");

        // ========== 6. 调试工单明细直接 Map 处理 (无 JOIN) ==========
        SingleOutputStreamOperator<String> debugMappedStream = debugDetailStream
                .map(new DebugOrderDetailMapFunction())
                .filter(new FilterFunction<String>() {
                    @Override
                    public boolean filter(String value) throws Exception {
                        return value != null && !value.isEmpty();
                    }
                })
                .name("DWD-Map-DebugOrderDetail");

        // ========== 7. UNION ALL 两个流 ==========
        DataStream<String> unionStream = controlJoinedStream.union(debugMappedStream);
        LOG.info("Control and Debug streams union completed");

        // ========== 8. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(unionStream, envConfig, sinkTable);

        // ========== 9. 写入 Kafka 统一 DWD topic (带 Header) ==========
        unionStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Control Order Detail Job configured successfully");
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     * <p>
     * 通过 __op 列支持 PRIMARY_KEY 表的 upsert + delete：
     * - op=d → __op=1（删除）
     * - 其他 → __op=0（upsert）
     */
    private void toStreamLoadSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        stream.map(new MapFunction<String, String>() {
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
        }).name("ToStreamLoad-" + tableName)
          .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
          .name("StarRocks-" + tableName);
    }

    /**
     * 为广播流数据添加 source_type 标识的 MapFunction
     */
    private static class AddSourceTypeMapFunction implements MapFunction<String, String> {
        private final String sourceType;

        public AddSourceTypeMapFunction(String sourceType) {
            this.sourceType = sourceType;
        }

        @Override
        public String map(String value) throws Exception {
            if (value == null || value.isEmpty()) {
                return value;
            }
            try {
                JSONObject json = JSON.parseObject(value);
                json.put("source_type", sourceType);
                return json.toJSONString();
            } catch (Exception e) {
                return value;
            }
        }
    }
}
