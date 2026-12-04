package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.FeedbackRecordMapFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层客户反馈记录明细表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_ter_feedback_record_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_feedback_record_detail_si
 * SELECT 
 *     r.id, r.account, r.user_name, r.gateway_id,
 *     r.source, CASE r.source WHEN 1 THEN 'App' WHEN 2 THEN 'FleetView' ELSE CONCAT('来源', r.source) END AS source_desc,
 *     r.function_module, CASE r.function_module WHEN 1 THEN '首页' WHEN 2 THEN '能源管理' WHEN 3 THEN '设备设置' WHEN 4 THEN '个人中心' ELSE CONCAT('模块', r.function_module) END AS function_module_desc,
 *     r.type, CASE r.type WHEN 1 THEN '功能建议' WHEN 2 THEN '问题反馈' WHEN 3 THEN '投诉' WHEN 4 THEN '其他' ELSE CONCAT('类型', r.type) END AS type_desc,
 *     r.score, r.app_ver,
 *     r.feedback_time, r.create_time
 * FROM ods_hes_rds_ter_feedback_record_si r;
 * </pre>
 * <p>
 * 特点:
 * - 纯 ETL 转换，无 JOIN 操作
 * - 字段映射 + CASE WHEN 转换
 * - 支持 insert/update/delete 操作透传
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerFeedbackRecordDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerFeedbackRecordDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_feedback_record_detail_group_0001";

    /** ODS 层数据源名称 (home_energy_storage_server.ter_feedback_record) */
    private static final String ODS_SOURCE_NAME = "home_energy_storage_server.ter_feedback_record";

    public static void main(String[] args) throws Exception {
        new DwdCustomerFeedbackRecordDetailJob().start("DWD-Customer-Feedback-Record-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_feedback_record_detail_si");

        LOG.info("Starting DWD Customer Feedback Record Detail Job");
        LOG.info("ODS Source: {}", ODS_SOURCE_NAME);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建 Kafka Source (从统一 ODS 客户域 topic 消费，使用 header 过滤) ==========
        LOG.info("Creating Kafka Source from unified ODS customer topic, groupId={}", GROUP_ID);
        DataStreamSource<String> sourceStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_NAME),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-" + ODS_SOURCE_NAME);

        // ========== 2. ETL 转换 ==========
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new FeedbackRecordMapFunction())
                .name("DWD-Map-CustomerFeedbackRecordDetail")
                .filter(value -> value != null)
                .name("Filter-Null");

        // ========== 3. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(transformedStream, envConfig, sinkTable);

        // ========== 4. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Feedback Record Detail Job configured successfully");
    }

    /**
     * 将 MapFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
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
                })
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-Sink-" + tableName);
    }
}
