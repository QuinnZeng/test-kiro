package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.CtTestDetailTransformFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 【DWD 层】CT 测试明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则: {"subject": "operation", "project": "fv2.0",
 *                  "source_name": "home_energy_storage_server.ct_test_report", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_ct_test_detail_si (一条 CT 测试记录一行)
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_ct_test_detail_si")
 * <p>
 * 下游: DWS 层 dws_operation_ct_test_agg_dd_si 从本表的 Kafka 流按日聚合。
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_operation_ct_test_detail_si
 * SELECT
 *     id, gateway_id, snno,
 *     opt, CASE opt WHEN 0 THEN 'CT查询和初检' WHEN 1 THEN 'CT单检' WHEN 2 THEN 'CT全检' END AS opt_desc,
 *     result, CASE result WHEN 0 THEN '下发成功' WHEN 1 THEN '无法检测' END AS result_desc,
 *     CASE WHEN result = 0 THEN 1 ELSE 0 END AS is_pass,
 *     CASE WHEN result = 1 THEN 1 ELSE 0 END AS is_fail,
 *     err_str, fast_check_ret, test_summary, del_flag,
 *     DATE(create_time) AS stat_date, create_time, update_time
 * FROM ods_hes_rds_ct_test_report_si
 * </pre>
 * <p>
 * 说明: 明细层保留 del_flag 原值，不做过滤；del_flag 过滤在 DWS 聚合时进行。
 * ODS 物理删除 (op=d) 同步删除本表对应记录。
 * <p>
 * 部署说明: 生产环境由运维域纯 ETL 合并作业 DwdOperationEtlDetailJob (分支4) 承载，
 * 本独立作业仅用于单独调试，不要与合并作业同时运行。
 */
public class DwdOperationCtTestDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdOperationCtTestDetailJob.class);

    /** 消费者组 */
    private static final String GROUP_ID = "dwd_operation_ct_test_detail_group_0001";

    /** ODS 层 RDS 数据源名称 (Header source_name 过滤) */
    private static final String RDS_SOURCE_NAME = "home_energy_storage_server.ct_test_report";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_ct_test_detail_si";

    public static void main(String[] args) throws Exception {
        new DwdOperationCtTestDetailJob().start("DWD-Operation-CT-Test-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Operation CT Test Detail Job");
        LOG.info("ODS Source: bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. Kafka Source (统一 ODS topic + Header 过滤) ==========
        KafkaSource<String> kafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID, RDS_SOURCE_NAME);
        DataStreamSource<String> sourceStream = env.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME);

        // ========== 2. 数据转换: CDC JSON -> DWD 标准格式 ==========
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new CtTestDetailTransformFunction())
                .filter(value -> value != null)
                .name("Transform-CtTest");

        // ========== 3. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(transformedStream, envConfig, sinkTable);

        // ========== 4. 写入 Kafka 统一 DWD topic (带 Header) ==========
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Operation CT Test Detail Job configured successfully");
    }

    /**
     * 转换为 Stream Load 格式写入 StarRocks，通过 __op 列支持 PRIMARY KEY 表的 upsert + delete。
     */
    private void toStreamLoadSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        stream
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
                }).name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-" + tableName);
    }
}
