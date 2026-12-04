package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimDptSendOrderBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.DptSendOrderDetailJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层 DPT 下发工单明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则:
 * - 主流: {"subject": "operation", "project": "fv2.0", 
 *          "source_name": "home_energy_storage_server.dpt_send_order_detail", "layer": "ods"}
 * - 广播流: {"subject": "operation", "project": "fv2.0", 
 *            "source_name": "home_energy_storage_server.dpt_send_order", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_dpt_send_order_detail_si
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_dpt_send_order_detail_si")
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_operation_dpt_send_order_detail_si
 * SELECT d.id, d.order_id, o.order_no, o.dpt_type, 
 *        CASE o.dpt_type WHEN 0 THEN 'Modbus' ... END AS dpt_type_desc,
 *        o.dpt_version, o.per_version, o.financier_tag,
 *        d.gateway_id, d.fhp_name, d.dpt_info_id,
 *        d.send_status, CASE d.send_status ... END AS send_status_desc,
 *        d.reason, d.send_time, d.create_time, o.create_time AS order_create_time
 * FROM ods_hes_rds_dpt_send_order_detail_si d
 * LEFT JOIN ods_hes_rds_dpt_send_order_si o ON d.order_id = o.id
 * </pre>
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_dpt_send_order_si (< 10K): 广播流
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdDptSendOrderDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdDptSendOrderDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_operation_dpt_send_order_detail_group_0001";

    /** 广播流消费者组 (DPT 下发工单主表) */
    private static final String GROUP_ID_DPT_SEND_ORDER = "dwd_operation_dpt_send_order_detail_dpt_order_group_0001";

    /** ODS 层 RDS 数据源名称 (主流 - dpt_send_order_detail) */
    private static final String RDS_SOURCE_NAME_DETAIL = "home_energy_storage_server.dpt_send_order_detail";

    /** ODS 层 RDS 数据源名称 (广播流 - dpt_send_order) */
    private static final String RDS_SOURCE_NAME_ORDER = "home_energy_storage_server.dpt_send_order";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_dpt_send_order_detail_si";

    /** DPT 下发工单主表广播状态描述符 */
    private static final MapStateDescriptor<String, DimDptSendOrderBean> DPT_SEND_ORDER_STATE_DESCRIPTOR =
            new MapStateDescriptor<>("dptSendOrderBroadcastState", Types.STRING, Types.POJO(DimDptSendOrderBean.class));

    public static void main(String[] args) throws Exception {
        new DwdDptSendOrderDetailJob().start("DWD-Dpt-Send-Order-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名（支持覆盖）
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD DPT Send Order Detail Job");
        LOG.info("ODS Source (main): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_DETAIL);
        LOG.info("ODS Source (broadcast): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_ORDER);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (统一 ODS topic + Header 过滤 - DPT 下发工单明细) ==========
        LOG.info("Creating main stream Kafka Source with Header filter, groupId={}", GROUP_ID);
        KafkaSource<String> mainKafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID, RDS_SOURCE_NAME_DETAIL);
        DataStreamSource<String> mainStream = env.fromSource(
                mainKafkaSource, WatermarkStrategy.noWatermarks(), 
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_DETAIL);

        // ========== 2. 创建广播流 Kafka Source (统一 ODS topic + Header 过滤 - DPT 下发工单主表) ==========
        // ⚠️ 关键: 广播流必须使用 setParallelism(1) 确保数据一致性
        LOG.info("Creating broadcast stream Kafka Source with Header filter, groupId={}", GROUP_ID_DPT_SEND_ORDER);
        KafkaSource<String> dptOrderKafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_DPT_SEND_ORDER, RDS_SOURCE_NAME_ORDER);
        DataStreamSource<String> dptOrderStream = env.fromSource(
                dptOrderKafkaSource, WatermarkStrategy.noWatermarks(), 
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_ORDER);

        // 广播流: 先 map 设置并行度为1，再 broadcast
        BroadcastStream<String> dptOrderBroadcast = dptOrderStream
                .map(value -> value)
                .setParallelism(1)                 // 单线程确保数据一致性
                .broadcast(DPT_SEND_ORDER_STATE_DESCRIPTOR);

        LOG.info("Broadcast stream created with parallelism=1");

        // ========== 3. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(dptOrderBroadcast)
                .process(new DptSendOrderDetailJoinFunction(DPT_SEND_ORDER_STATE_DESCRIPTOR))
                .filter(value -> value != null)
                .name("DWD-Join-DptSendOrderDetail");

        // ========== 4. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 5. 写入 Kafka 统一 DWD topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD DPT Send Order Detail Job configured successfully");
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
