package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimErrorCodeBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.DwdFirmwareOrderDetailJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.FirmwareOrderDimBroadcastSource;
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
 * DWD 层固件订单明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则:
 * - 主流: {"subject": "operation", "project": "fv2.0", 
 *          "source_name": "home_energy_storage_server.iot_firmware_order_detail", "layer": "ods"}
 * - 广播流: {"subject": "operation", "project": "fv2.0", 
 *            "source_name": "home_energy_storage_server.error_code_dic", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_firmware_order_detail_si
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_firmware_order_detail_si")
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_operation_firmware_order_detail_si
 * SELECT d.id, d.order_id, o.order_no, o.name AS firmware_name, o.version AS firmware_version,
 *        o.company_id, d.gateway_id, d.gateway_status,
 *        CASE d.gateway_status ... END AS gateway_status_desc,
 *        d.result, CASE d.result ... END AS result_desc,
 *        d.err_code, e.err_msg_zh AS err_desc,
 *        d.opt_type, d.release_env, d.upgrade_time, d.create_time,
 *        d.turnover_time AS update_time
 * FROM ods_hes_rds_iot_firmware_order_detail_si d
 * LEFT JOIN ods_hes_rds_iot_firmware_order_si o ON d.order_id = o.id
 * LEFT JOIN ods_hes_rds_error_code_dic_si e ON d.err_code = e.err_code AND e.type = 1
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_iot_firmware_order_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 *   <li>ods_hes_rds_error_code_dic_si (< 10K): 广播流 Broadcast State</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdFirmwareOrderDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdFirmwareOrderDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_operation_firmware_order_detail_group_0001";

    /** 错误码字典广播流消费者组 */
    private static final String GROUP_ID_ERROR_CODE = "dwd_operation_firmware_order_detail_error_code_group_0001";

    // ==================== RDS Source Names ====================

    /** ODS 层 RDS 数据源名称 (主流 - iot_firmware_order_detail) */
    private static final String RDS_SOURCE_NAME_DETAIL = "home_energy_storage_server.iot_firmware_order_detail";

    /** ODS 层 RDS 数据源名称 (广播流 - error_code_dic) */
    private static final String RDS_SOURCE_NAME_ERROR_CODE = "home_energy_storage_server.error_code_dic";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_firmware_order_detail_si";

    /** 错误码字典广播状态描述符 */
    private static final MapStateDescriptor<String, DimErrorCodeBean> ERROR_CODE_STATE_DESCRIPTOR =
            new MapStateDescriptor<>("errorCodeBroadcastState", Types.STRING, Types.POJO(DimErrorCodeBean.class));

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdFirmwareOrderDetailJob().start("DWD-Firmware-Order-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名（支持覆盖）
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Firmware Order Detail Job");
        LOG.info("ODS Source (main): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_DETAIL);
        LOG.info("ODS Source (broadcast): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_ERROR_CODE);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (统一 ODS topic + Header 过滤 - 固件订单明细) ==========
        LOG.info("Creating main stream Kafka Source with Header filter, groupId={}", GROUP_ID);
        KafkaSource<String> mainKafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID, RDS_SOURCE_NAME_DETAIL);
        DataStreamSource<String> mainStream = env.fromSource(
                mainKafkaSource, WatermarkStrategy.noWatermarks(), 
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_DETAIL);

        // ========== 2. 创建广播流 Kafka Source (统一 ODS topic + Header 过滤 - 错误码字典) ==========
        LOG.info("Creating broadcast stream Kafka Source with Header filter, groupId={}", GROUP_ID_ERROR_CODE);
        KafkaSource<String> errorCodeKafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_ERROR_CODE, RDS_SOURCE_NAME_ERROR_CODE);
        DataStreamSource<String> errorCodeStream = env.fromSource(
                errorCodeKafkaSource, WatermarkStrategy.noWatermarks(), 
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_ERROR_CODE);

        // ========== 3. 创建维表缓存刷新广播流 ==========
        LOG.info("Creating dimension cache refresh broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new FirmwareOrderDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        // ========== 4. 合并两个广播流 ==========
        // 错误码广播流 + 维表缓存刷新广播流
        DataStream<String> combinedBroadcastStream = errorCodeStream
                .map(value -> value).setParallelism(1)
                .union(dimRefreshStream);

        BroadcastStream<String> broadcastStream = combinedBroadcastStream
                .broadcast(ERROR_CODE_STATE_DESCRIPTOR, DwdFirmwareOrderDetailJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        LOG.info("Broadcast stream created with parallelism=1");

        // ========== 5. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new DwdFirmwareOrderDetailJoinFunction(envConfig, ERROR_CODE_STATE_DESCRIPTOR))
                .filter(value -> value != null)
                .name("DWD-Join-FirmwareOrderDetail");

        // ========== 6. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 7. 写入 Kafka 统一 DWD topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Firmware Order Detail Job configured successfully");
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
                .name("StarRocks-" + tableName);
    }
}
