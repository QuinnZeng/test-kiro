package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimFaultRecordingInformationBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.FaultRecordingDetailJoinFunction;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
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
 * DWD 层故障录波明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则:
 * - 主流: {"subject": "operation", "project": "fv2.0", 
 *          "source_name": "home_energy_storage_server.fault_recording_sub", "layer": "ods"}
 * - 广播流: {"subject": "operation", "project": "fv2.0", 
 *            "source_name": "home_energy_storage_server.fault_recording_information", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_fault_recording_detail_si
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_fault_recording_detail_si")
 * <p>
 * SQL 逻辑:
 * <pre>
 * SELECT sub.id, fri.gateway_id, fri.device_type,
 *        CASE fri.device_type WHEN 0 THEN 'aPower' WHEN 1 THEN 'aGate' END AS device_type_desc,
 *        sub.failure_time AS record_time, sub.event_trigger_source AS trigger_code,
 *        fri.wave_status AS device_wave_status,
 *        CASE fri.wave_status WHEN 0 THEN '不使能' WHEN 1 THEN '使能' END AS device_wave_status_desc,
 *        sub.sampling_count AS channel_count, sub.index_name, sub.create_time
 * FROM ods_hes_rds_fault_recording_sub_si sub
 * LEFT JOIN ods_hes_rds_fault_recording_information_si fri ON sub.fault_id = fri.id
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_fault_recording_information_si (&lt; 10K): 广播流</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdFaultRecordingDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdFaultRecordingDetailJob.class);

    // ==================== Consumer Group IDs ====================

    /** 故障录波子表主流消费者组 */
    private static final String GROUP_ID_FAULT_RECORDING_SUB = "dwd_fault_recording_detail_sub_group_0001";

    /** 故障录波信息表广播流消费者组 */
    private static final String GROUP_ID_FAULT_RECORDING_INFO = "dwd_fault_recording_detail_info_broadcast_group_0001";

    // ==================== RDS Source Names ====================

    /** ODS 层 RDS 数据源名称 (主流 - fault_recording_sub) */
    private static final String RDS_SOURCE_NAME_SUB = "home_energy_storage_server.fault_recording_sub";

    /** ODS 层 RDS 数据源名称 (广播流 - fault_recording_information) */
    private static final String RDS_SOURCE_NAME_INFO = "home_energy_storage_server.fault_recording_information";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_fault_recording_detail_si";

    // ==================== Broadcast State Descriptors ====================

    /** 故障录波信息表广播状态描述符 */
    private static final MapStateDescriptor<String, DimFaultRecordingInformationBean> FAULT_RECORDING_INFO_STATE_DESCRIPTOR =
            new MapStateDescriptor<>("faultRecordingInfoBroadcastState", Types.STRING, Types.POJO(DimFaultRecordingInformationBean.class));

    public static void main(String[] args) throws Exception {
        new DwdFaultRecordingDetailJob().start("DWD-Fault-Recording-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名（支持覆盖）
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Fault Recording Detail Job");
        LOG.info("ODS Source (main): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_SUB);
        LOG.info("ODS Source (broadcast): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_INFO);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建故障录波子表主流 (统一 ODS topic + Header 过滤) ==========
        LOG.info("Creating fault recording sub main stream with Header filter, groupId={}", GROUP_ID_FAULT_RECORDING_SUB);
        KafkaSource<String> faultRecordingSubSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_FAULT_RECORDING_SUB, RDS_SOURCE_NAME_SUB);
        DataStreamSource<String> faultRecordingSubStream = env.fromSource(
                faultRecordingSubSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_SUB);

        // ========== 2. 创建故障录波信息表广播流 (统一 ODS topic + Header 过滤) ==========
        LOG.info("Creating fault recording info broadcast stream with Header filter, groupId={}", GROUP_ID_FAULT_RECORDING_INFO);
        KafkaSource<String> faultRecordingInfoSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_FAULT_RECORDING_INFO, RDS_SOURCE_NAME_INFO);
        DataStreamSource<String> faultRecordingInfoStream = env.fromSource(
                faultRecordingInfoSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_INFO);

        // ⚠️ 关键: 广播流必须使用 setParallelism(1) 确保数据一致性
        BroadcastStream<String> broadcastStream = faultRecordingInfoStream
                .map(value -> value)
                .setParallelism(1)
                .broadcast(FAULT_RECORDING_INFO_STATE_DESCRIPTOR);

        LOG.info("Fault recording info broadcast stream created with parallelism=1");

        // ========== 3. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = faultRecordingSubStream
                .connect(broadcastStream)
                .process(new FaultRecordingDetailJoinFunction(FAULT_RECORDING_INFO_STATE_DESCRIPTOR))
                .filter(value -> value != null)
                .name("DWD-Join-FaultRecordingDetail");

        LOG.info("Fault recording detail join stream configured successfully");

        // ========== 4. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 5. 写入 Kafka 统一 DWD topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Fault Recording Detail Job configured successfully");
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
}
