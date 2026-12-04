package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;

// 复用原有的各个 ProcessFunction
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimControlCallbackBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimControlOrderBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.ControlOrderDetailJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.DebugOrderDetailMapFunction;

import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimErrorCodeBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.DwdFirmwareOrderDetailJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.FirmwareOrderDimBroadcastSource;

import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimDptSendOrderBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.DptSendOrderDetailJoinFunction;

import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.AhubOrderDetailMapFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.ThirdOtaOrderDetailJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.ThirdOtaOrderDimBroadcastSource;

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
 * DWD 层运维域工单明细合并作业
 * <p>
 * 合并以下4个独立Job:
 * <ol>
 *   <li>DwdControlOrderDetailJob (控制/调试工单) → dwd_operation_control_order_detail_si</li>
 *   <li>DwdFirmwareOrderDetailJob (固件升级工单) → dwd_operation_firmware_order_detail_si</li>
 *   <li>DwdDptSendOrderDetailJob (DPT下发工单) → dwd_operation_dpt_send_order_detail_si</li>
 *   <li>DwdThirdOtaOrderDetailJob (第三方OTA+Ahub) → dwd_operation_third_ota_order_detail_si</li>
 * </ol>
 * <p>
 * 注意: DwdFaultRecordingDetailJob (故障录波) 保持独立运行
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * <p>
 * 主流数据源 (6个):
 * <ul>
 *   <li>home_energy_storage_server.iot_control_order_detail (控制工单明细)</li>
 *   <li>home_energy_storage_server.iot_debug_order_detail (调试工单明细)</li>
 *   <li>home_energy_storage_server.iot_firmware_order_detail (固件订单明细)</li>
 *   <li>home_energy_storage_server.dpt_send_order_detail (DPT下发明细)</li>
 *   <li>home_energy_storage_server.iot_third_ota_order_detail (第三方OTA明细)</li>
 *   <li>home_energy_storage_server.iot_firmware_order_ahub (Ahub升级)</li>
 * </ul>
 * <p>
 * 广播流/维度表 (5个):
 * <ul>
 *   <li>home_energy_storage_server.iot_control_order (控制工单主表) - 广播流</li>
 *   <li>home_energy_storage_server.iot_control_callback_updates (控制回调) - 广播流</li>
 *   <li>home_energy_storage_server.error_code_dic (错误码字典) - 广播流</li>
 *   <li>ods_hes_rds_iot_firmware_order_si (固件订单主表) - 本地缓存+定时刷新</li>
 *   <li>home_energy_storage_server.dpt_send_order (DPT主表) - 广播流</li>
 *   <li>ods_hes_rds_iot_third_ota_order_si (第三方OTA主表) - 本地缓存+定时刷新</li>
 * </ul>
 * <p>
 * 输出: 4个独立的 StarRocks 表 + 4个 Kafka DWD 输出
 */
public class DwdOperationOrderDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdOperationOrderDetailJob.class);

    // ==================== Consumer Group IDs ====================
    // 控制/调试工单
    private static final String GROUP_ID_CONTROL_DETAIL = "dwd_op_order_detail_control_group_0001";
    private static final String GROUP_ID_DEBUG_DETAIL = "dwd_op_order_detail_debug_group_0001";
    private static final String GROUP_ID_CONTROL_ORDER_BC = "dwd_op_order_detail_control_order_bc_group_0001";
    private static final String GROUP_ID_CALLBACK_BC = "dwd_op_order_detail_callback_bc_group_0001";
    
    // 固件升级工单
    private static final String GROUP_ID_FIRMWARE_DETAIL = "dwd_op_order_detail_firmware_group_0001";
    private static final String GROUP_ID_ERROR_CODE_BC = "dwd_op_order_detail_error_code_bc_group_0001";
    
    // DPT下发工单
    private static final String GROUP_ID_DPT_DETAIL = "dwd_op_order_detail_dpt_group_0001";
    private static final String GROUP_ID_DPT_ORDER_BC = "dwd_op_order_detail_dpt_order_bc_group_0001";
    
    // 第三方OTA + Ahub
    private static final String GROUP_ID_THIRD_OTA_DETAIL = "dwd_op_order_detail_third_ota_group_0001";
    private static final String GROUP_ID_AHUB = "dwd_op_order_detail_ahub_group_0001";

    // ==================== RDS Source Names ====================
    // 主流
    private static final String SRC_CONTROL_DETAIL = "home_energy_storage_server.iot_control_order_detail";
    private static final String SRC_DEBUG_DETAIL = "home_energy_storage_server.iot_debug_order_detail";
    private static final String SRC_FIRMWARE_DETAIL = "home_energy_storage_server.iot_firmware_order_detail";
    private static final String SRC_DPT_DETAIL = "home_energy_storage_server.dpt_send_order_detail";
    private static final String SRC_THIRD_OTA_DETAIL = "home_energy_storage_server.iot_third_ota_order_detail";
    private static final String SRC_AHUB = "home_energy_storage_server.iot_firmware_order_ahub";
    
    // 广播流
    private static final String SRC_CONTROL_ORDER = "home_energy_storage_server.iot_control_order";
    private static final String SRC_CALLBACK = "home_energy_storage_server.iot_control_callback_updates";
    private static final String SRC_ERROR_CODE = "home_energy_storage_server.error_code_dic";
    private static final String SRC_DPT_ORDER = "home_energy_storage_server.dpt_send_order";

    // ==================== Sink Table Names ====================
    private static final String SINK_CONTROL_ORDER_DETAIL = "dwd_operation_control_order_detail_si";
    private static final String SINK_FIRMWARE_ORDER_DETAIL = "dwd_operation_firmware_order_detail_si";
    private static final String SINK_DPT_SEND_ORDER_DETAIL = "dwd_operation_dpt_send_order_detail_si";
    private static final String SINK_THIRD_OTA_ORDER_DETAIL = "dwd_operation_third_ota_order_detail_si";

    // ==================== Broadcast State Descriptors ====================
    private static final MapStateDescriptor<String, DimControlOrderBean> CONTROL_ORDER_STATE_DESC =
            new MapStateDescriptor<>("controlOrderBroadcastState", Types.STRING, Types.POJO(DimControlOrderBean.class));
    
    private static final MapStateDescriptor<String, DimControlCallbackBean> CALLBACK_STATE_DESC =
            new MapStateDescriptor<>("callbackBroadcastState", Types.STRING, Types.POJO(DimControlCallbackBean.class));
    
    private static final MapStateDescriptor<String, DimErrorCodeBean> ERROR_CODE_STATE_DESC =
            new MapStateDescriptor<>("errorCodeBroadcastState", Types.STRING, Types.POJO(DimErrorCodeBean.class));
    
    private static final MapStateDescriptor<String, DimDptSendOrderBean> DPT_ORDER_STATE_DESC =
            new MapStateDescriptor<>("dptSendOrderBroadcastState", Types.STRING, Types.POJO(DimDptSendOrderBean.class));

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdOperationOrderDetailJob().start("DWD-Operation-Order-Detail-Merged", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting DWD Operation Order Detail Merged Job");
        LOG.info("This job merges 4 original jobs: Control, Firmware, DPT, ThirdOTA");
        LOG.info("Note: DwdFaultRecordingDetailJob remains independent");

        // ========== 1. 控制/调试工单处理 ==========
        processControlOrderDetail(env, envConfig);
        
        // ========== 2. 固件升级工单处理 ==========
        processFirmwareOrderDetail(env, envConfig);
        
        // ========== 3. DPT下发工单处理 ==========
        processDptSendOrderDetail(env, envConfig);
        
        // ========== 4. 第三方OTA+Ahub处理 ==========
        processThirdOtaOrderDetail(env, envConfig);

        LOG.info("DWD Operation Order Detail Merged Job configured successfully with 4 sink tables");
    }

    // ==================== 1. 控制/调试工单处理 ====================
    private void processControlOrderDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Setting up Control/Debug Order Detail processing ===");

        // 1.1 创建控制工单明细主流
        KafkaSource<String> controlDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_CONTROL_DETAIL, SRC_CONTROL_DETAIL);
        DataStreamSource<String> controlDetailStream = env.fromSource(
                controlDetailSource, WatermarkStrategy.noWatermarks(), "Kafka-Control-Detail");

        // 1.2 创建调试工单明细主流
        KafkaSource<String> debugDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_DEBUG_DETAIL, SRC_DEBUG_DETAIL);
        DataStreamSource<String> debugDetailStream = env.fromSource(
                debugDetailSource, WatermarkStrategy.noWatermarks(), "Kafka-Debug-Detail");

        // 1.3 创建控制工单主表广播流
        KafkaSource<String> controlOrderSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_CONTROL_ORDER_BC, SRC_CONTROL_ORDER);
        DataStreamSource<String> controlOrderStream = env.fromSource(
                controlOrderSource, WatermarkStrategy.noWatermarks(), "Kafka-Control-Order-BC");

        // 1.4 创建控制回调广播流
        KafkaSource<String> callbackSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_CALLBACK_BC, SRC_CALLBACK);
        DataStreamSource<String> callbackStream = env.fromSource(
                callbackSource, WatermarkStrategy.noWatermarks(), "Kafka-Callback-BC");

        // 1.5 合并两个广播流并添加 source_type 标识
        SingleOutputStreamOperator<String> taggedControlOrderStream = controlOrderStream
                .map(new AddSourceTypeMapFunction("control_order")).name("Tag-ControlOrder");
        SingleOutputStreamOperator<String> taggedCallbackStream = callbackStream
                .map(new AddSourceTypeMapFunction("callback")).name("Tag-Callback");
        
        DataStream<String> mergedControlBroadcast = taggedControlOrderStream.union(taggedCallbackStream);
        BroadcastStream<String> controlBroadcastStream = mergedControlBroadcast
                .map(v -> v).setParallelism(1)
                .broadcast(CONTROL_ORDER_STATE_DESC, CALLBACK_STATE_DESC);

        // 1.6 控制工单明细 JOIN 处理
        SingleOutputStreamOperator<String> controlJoinedStream = controlDetailStream
                .connect(controlBroadcastStream)
                .process(new ControlOrderDetailJoinFunction(CONTROL_ORDER_STATE_DESC, CALLBACK_STATE_DESC))
                .filter(v -> v != null).name("Control-Join");

        // 1.7 调试工单明细 Map 处理
        SingleOutputStreamOperator<String> debugMappedStream = debugDetailStream
                .map(new DebugOrderDetailMapFunction())
                .filter(v -> v != null && !v.isEmpty()).name("Debug-Map");

        // 1.8 UNION ALL 并输出
        DataStream<String> controlUnionStream = controlJoinedStream.union(debugMappedStream);
        toSink(controlUnionStream, envConfig, SINK_CONTROL_ORDER_DETAIL);
        
        LOG.info("Control/Debug Order Detail processing configured -> {}", SINK_CONTROL_ORDER_DETAIL);
    }

    // ==================== 2. 固件升级工单处理 ====================
    private void processFirmwareOrderDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Setting up Firmware Order Detail processing ===");

        // 2.1 创建固件订单明细主流
        KafkaSource<String> firmwareDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_FIRMWARE_DETAIL, SRC_FIRMWARE_DETAIL);
        DataStreamSource<String> firmwareDetailStream = env.fromSource(
                firmwareDetailSource, WatermarkStrategy.noWatermarks(), "Kafka-Firmware-Detail");

        // 2.2 创建错误码字典广播流
        KafkaSource<String> errorCodeSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_ERROR_CODE_BC, SRC_ERROR_CODE);
        DataStreamSource<String> errorCodeStream = env.fromSource(
                errorCodeSource, WatermarkStrategy.noWatermarks(), "Kafka-ErrorCode-BC");

        // 2.3 创建维表缓存刷新广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> firmwareDimRefreshStream = env.addSource(
                new FirmwareOrderDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        firmwareDimRefreshStream.setParallelism(1).name("FirmwareDimRefresh-Source");

        // 2.4 合并两个广播流
        DataStream<String> combinedFirmwareBroadcast = errorCodeStream
                .map(v -> v).setParallelism(1)
                .union(firmwareDimRefreshStream);
        BroadcastStream<String> firmwareBroadcastStream = combinedFirmwareBroadcast
                .broadcast(ERROR_CODE_STATE_DESC, DwdFirmwareOrderDetailJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 2.5 固件订单明细 JOIN 处理
        SingleOutputStreamOperator<String> firmwareJoinedStream = firmwareDetailStream
                .connect(firmwareBroadcastStream)
                .process(new DwdFirmwareOrderDetailJoinFunction(envConfig, ERROR_CODE_STATE_DESC))
                .filter(v -> v != null).name("Firmware-Join");

        // 2.6 输出
        toSink(firmwareJoinedStream, envConfig, SINK_FIRMWARE_ORDER_DETAIL);
        
        LOG.info("Firmware Order Detail processing configured -> {}", SINK_FIRMWARE_ORDER_DETAIL);
    }

    // ==================== 3. DPT下发工单处理 ====================
    private void processDptSendOrderDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Setting up DPT Send Order Detail processing ===");

        // 3.1 创建DPT下发明细主流
        KafkaSource<String> dptDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_DPT_DETAIL, SRC_DPT_DETAIL);
        DataStreamSource<String> dptDetailStream = env.fromSource(
                dptDetailSource, WatermarkStrategy.noWatermarks(), "Kafka-DPT-Detail");

        // 3.2 创建DPT主表广播流
        KafkaSource<String> dptOrderSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_DPT_ORDER_BC, SRC_DPT_ORDER);
        DataStreamSource<String> dptOrderStream = env.fromSource(
                dptOrderSource, WatermarkStrategy.noWatermarks(), "Kafka-DPT-Order-BC");

        BroadcastStream<String> dptBroadcastStream = dptOrderStream
                .map(v -> v).setParallelism(1)
                .broadcast(DPT_ORDER_STATE_DESC);

        // 3.3 DPT明细 JOIN 处理
        SingleOutputStreamOperator<String> dptJoinedStream = dptDetailStream
                .connect(dptBroadcastStream)
                .process(new DptSendOrderDetailJoinFunction(DPT_ORDER_STATE_DESC))
                .filter(v -> v != null).name("DPT-Join");

        // 3.4 输出
        toSink(dptJoinedStream, envConfig, SINK_DPT_SEND_ORDER_DETAIL);
        
        LOG.info("DPT Send Order Detail processing configured -> {}", SINK_DPT_SEND_ORDER_DETAIL);
    }

    // ==================== 4. 第三方OTA+Ahub处理 ====================
    private void processThirdOtaOrderDetail(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Setting up Third OTA + Ahub Order Detail processing ===");

        // 5.1 创建第三方OTA明细主流
        KafkaSource<String> thirdOtaDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_THIRD_OTA_DETAIL, SRC_THIRD_OTA_DETAIL);
        DataStreamSource<String> thirdOtaDetailStream = env.fromSource(
                thirdOtaDetailSource, WatermarkStrategy.noWatermarks(), "Kafka-ThirdOTA-Detail");

        // 5.2 创建Ahub主流
        KafkaSource<String> ahubSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_AHUB, SRC_AHUB);
        DataStreamSource<String> ahubStream = env.fromSource(
                ahubSource, WatermarkStrategy.noWatermarks(), "Kafka-Ahub");

        // 5.3 创建维表缓存刷新广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> thirdOtaDimRefreshStream = env.addSource(
                new ThirdOtaOrderDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        thirdOtaDimRefreshStream.setParallelism(1).name("ThirdOtaDimRefresh-Source");

        BroadcastStream<String> thirdOtaBroadcastStream = thirdOtaDimRefreshStream
                .broadcast(ThirdOtaOrderDetailJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 5.4 第三方OTA明细 JOIN 处理
        SingleOutputStreamOperator<String> thirdOtaJoinedStream = thirdOtaDetailStream
                .connect(thirdOtaBroadcastStream)
                .process(new ThirdOtaOrderDetailJoinFunction(envConfig))
                .filter(v -> v != null && !v.isEmpty()).name("ThirdOTA-Join");

        // 5.5 Ahub 直接 Map 处理
        SingleOutputStreamOperator<String> ahubMappedStream = ahubStream
                .map(new AhubOrderDetailMapFunction())
                .filter(v -> v != null && !v.isEmpty()).name("Ahub-Map");

        // 5.6 UNION ALL 并输出
        DataStream<String> thirdOtaUnionStream = thirdOtaJoinedStream.union(ahubMappedStream);
        toSink(thirdOtaUnionStream, envConfig, SINK_THIRD_OTA_ORDER_DETAIL);
        
        LOG.info("Third OTA + Ahub Order Detail processing configured -> {}", SINK_THIRD_OTA_ORDER_DETAIL);
    }

    // ==================== 通用 Sink 方法 ====================
    /**
     * 输出到 StarRocks 和 Kafka
     */
    private void toSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        // 写入 StarRocks (Stream Load with delete support)
        stream.map(new ToStreamLoadMapFunction())
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-" + tableName);

        // 写入 Kafka 统一 DWD topic (带 Header)
        stream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, tableName))
                .name("Kafka-DWD-" + tableName);
    }

    // ==================== 辅助 MapFunction ====================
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
            if (value == null || value.isEmpty()) return value;
            try {
                JSONObject json = JSON.parseObject(value);
                json.put("source_type", sourceType);
                return json.toJSONString();
            } catch (Exception e) {
                return value;
            }
        }
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式
     */
    private static class ToStreamLoadMapFunction implements MapFunction<String, String> {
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
    }
}
