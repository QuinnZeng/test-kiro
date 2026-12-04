package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 【DWD 层】设备分享明细作业
 * <p>
 * 数据源: 统一 ODS 客户域 Kafka topic (bigdata_ods_customer)，通过 Header 过滤
 * Header 过滤规则: {"subject": "customer", "project": "fv2.0",
 *                  "source_name": "home_energy_storage_server.iot_gateway_share", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_customer_share_detail_si (一条分享关系一行)
 * - Kafka topic: bigdata_dwd_customer (Header: source_name = "fwh_bigdata.dwd_customer_share_detail_si")
 * <p>
 * 下游: DWS 层 dws_customer_share_agg_si 从本表的 Kafka 流按分享状态聚合。
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_share_detail_si
 * SELECT
 *     id, sharer, receiver, device_no,
 *     status,
 *     CASE status WHEN 0 THEN '待确认' WHEN 1 THEN '已同意' WHEN 2 THEN '已拒绝'
 *                 ELSE CONCAT('状态', status) END AS status_desc,
 *     create_time, update_time
 * FROM ods_hes_rds_iot_gateway_share_si
 * </pre>
 * <p>
 * 说明: status_desc 的翻译口径与原 DWS 分享聚合作业保持一致，DWS 直接复用本字段做聚合维度。
 * ODS 物理删除 (op=d) 同步删除本表对应记录。
 */
public class DwdCustomerShareDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerShareDetailJob.class);

    /** 消费者组 */
    private static final String GROUP_ID = "dwd_customer_share_detail_group_0001";

    /** ODS 层数据源名称 (Header source_name 过滤) */
    private static final String ODS_SOURCE_NAME = "home_energy_storage_server.iot_gateway_share";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_customer_share_detail_si";

    public static void main(String[] args) throws Exception {
        new DwdCustomerShareDetailJob().start("DWD-Customer-Share-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Customer Share Detail Job");
        LOG.info("ODS Source: bigdata_ods_customer with Header filter: source_name={}", ODS_SOURCE_NAME);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. Kafka Source (统一 ODS 客户域 topic + Header 过滤) ==========
        DataStreamSource<String> sourceStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_NAME),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-" + ODS_SOURCE_NAME);

        // ========== 2. 数据转换: CDC JSON -> DWD 标准格式 ==========
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new ShareTransformFunction())
                .filter(value -> value != null)
                .name("Transform-CustomerShare");

        // ========== 3. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(transformedStream, envConfig, sinkTable);

        // ========== 4. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Share Detail Job configured successfully");
    }

    /**
     * 设备分享数据转换函数
     * <p>
     * 输入: CDC JSON 格式 {"op":"c/u/d", "data":{...}, "before":{...}}
     * 输出: DWD 标准格式 {"op":"...", "data":{...}, "before":{...}}
     */
    private static class ShareTransformFunction implements MapFunction<String, String> {

        private static final Logger LOG = LoggerFactory.getLogger(ShareTransformFunction.class);

        @Override
        public String map(String value) throws Exception {
            try {
                JSONObject cdcJson = JSON.parseObject(value);
                String op = cdcJson.getString("op");
                JSONObject before = cdcJson.getJSONObject("before");

                // INSERT/UPDATE 取 data, DELETE 取 before
                JSONObject data;
                if ("d".equals(op)) {
                    data = before;
                } else {
                    data = cdcJson.getJSONObject("data");
                    if (data == null) {
                        data = cdcJson.getJSONObject("after");
                    }
                }

                if (data == null) {
                    LOG.warn("CDC message has no data, op={}, raw={}", op, value);
                    return null;
                }

                return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, buildDetail(data), before);

            } catch (Exception e) {
                LOG.error("Failed to transform iot_gateway_share data, raw={}", value, e);
                return null;
            }
        }

        private static JSONObject buildDetail(JSONObject data) {
            Integer status = data.getInteger("status");

            JSONObject detail = new JSONObject(true);
            detail.put("id", data.getLong("id"));
            detail.put("sharer", data.getString("sharer"));
            detail.put("receiver", data.getString("receiver"));
            detail.put("device_no", data.getString("device_no"));
            detail.put("status", status);
            detail.put("status_desc", statusDesc(status));
            detail.put("create_time", data.getString("create_time"));
            detail.put("update_time", data.getString("update_time"));
            return detail;
        }

        /** 与原 DWS 分享聚合作业的状态翻译口径保持一致 */
        private static String statusDesc(Integer status) {
            if (status == null) {
                return "未知状态";
            }
            switch (status) {
                case 0: return "待确认";
                case 1: return "已同意";
                case 2: return "已拒绝";
                default: return "状态" + status;
            }
        }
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
