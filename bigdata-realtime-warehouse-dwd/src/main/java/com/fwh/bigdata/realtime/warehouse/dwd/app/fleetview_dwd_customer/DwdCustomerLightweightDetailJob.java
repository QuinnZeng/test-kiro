package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.LightweightJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * DWD 客户域轻量级明细合并作业
 * <p>
 * 合并原有 3 个独立 Job:
 * <ul>
 *   <li>DwdCustomerFeedbackRecordDetailJob - 纯 ETL 转换，无 JOIN</li>
 *   <li>DwdCustomerConsentRecordDetailJob - LRU 缓存 JOIN ter_user</li>
 *   <li>DwdCustomerActivityJoinDetailJob - LRU 缓存 JOIN ter_user</li>
 * </ul>
 * <p>
 * 合并理由:
 * <ol>
 *   <li>都是低频、低数据量场景</li>
 *   <li>ConsentRecordDetail 和 ActivityJoinDetail 共同依赖 ter_user 维表，可共享 LRU 缓存</li>
 *   <li>FeedbackRecordDetail 是纯 ETL，无额外资源消耗</li>
 * </ol>
 * <p>
 * 输出目标表:
 * <ul>
 *   <li>dwd_customer_feedback_record_detail_si</li>
 *   <li>dwd_customer_consent_record_detail_si</li>
 *   <li>dwd_customer_activity_join_detail_si</li>
 * </ul>
 */
public class DwdCustomerLightweightDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerLightweightDetailJob.class);

    // ============== Consumer Group IDs ==============
    private static final String GROUP_ID_FEEDBACK_RECORD = "dwd_customer_lightweight_feedback_record_group_0001";
    private static final String GROUP_ID_CONSENT_RECORD = "dwd_customer_lightweight_consent_record_group_0001";
    private static final String GROUP_ID_ACTIVITY_NPS = "dwd_customer_lightweight_activity_nps_group_0001";
    private static final String GROUP_ID_ACTIVITY_COMMON = "dwd_customer_lightweight_activity_common_group_0001";

    // ============== ODS Source Names ==============
    private static final String ODS_SOURCE_FEEDBACK_RECORD = "home_energy_storage_server.ter_feedback_record";
    private static final String ODS_SOURCE_CONSENT_RECORD = "home_energy_storage_server.consent_record";
    private static final String ODS_SOURCE_NPS_ACTIVITY = "home_energy_storage_server.nps_activity_join_record";
    private static final String ODS_SOURCE_COMMON_ACTIVITY = "home_energy_storage_server.common_activity_join_record";

    // ============== Sink Table Names ==============
    private static final String SINK_TABLE_FEEDBACK_RECORD = "dwd_customer_feedback_record_detail_si";
    private static final String SINK_TABLE_CONSENT_RECORD = "dwd_customer_consent_record_detail_si";
    private static final String SINK_TABLE_ACTIVITY_JOIN = "dwd_customer_activity_join_detail_si";

    public static void main(String[] args) throws Exception {
        new DwdCustomerLightweightDetailJob().start("DWD-Customer-Lightweight-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting DWD Customer Lightweight Detail Job (merged)");
        LOG.info("Merged Jobs: FeedbackRecordDetail, ConsentRecordDetail, ActivityJoinDetail");

        // ========== 1. 创建共享的 JoinFunction (含共享 LRU 缓存) ==========
        LightweightJoinFunction joinFunction = new LightweightJoinFunction(envConfig);

        // ========== 2. 处理 feedback_record 流 (纯 ETL，无 JOIN) ==========
        LOG.info("Setting up stream: {}", ODS_SOURCE_FEEDBACK_RECORD);
        DataStreamSource<String> feedbackRecordStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_FEEDBACK_RECORD,
                        ODS_SOURCE_FEEDBACK_RECORD),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-FeedbackRecord");

        SingleOutputStreamOperator<String> feedbackRecordResult = feedbackRecordStream
                .map(joinFunction::processFeedbackRecord)
                .name("Transform-FeedbackRecord")
                .filter(Objects::nonNull)
                .name("Filter-Null-FeedbackRecord");

        // 写入 StarRocks
        toStreamLoadSink(feedbackRecordResult, envConfig, SINK_TABLE_FEEDBACK_RECORD);
        // 写入 Kafka DWD
        feedbackRecordResult.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, SINK_TABLE_FEEDBACK_RECORD))
                .name("Kafka-DWD-" + SINK_TABLE_FEEDBACK_RECORD);

        // ========== 3. 处理 consent_record 流 (LRU JOIN ter_user) ==========
        LOG.info("Setting up stream: {}", ODS_SOURCE_CONSENT_RECORD);
        DataStreamSource<String> consentRecordStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_CONSENT_RECORD,
                        ODS_SOURCE_CONSENT_RECORD),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-ConsentRecord");

        SingleOutputStreamOperator<String> consentRecordResult = consentRecordStream
                .map(joinFunction::processConsentRecord)
                .name("Join-ConsentRecord")
                .filter(Objects::nonNull)
                .name("Filter-Null-ConsentRecord");

        // 写入 StarRocks
        toStreamLoadSink(consentRecordResult, envConfig, SINK_TABLE_CONSENT_RECORD);
        // 写入 Kafka DWD
        consentRecordResult.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, SINK_TABLE_CONSENT_RECORD))
                .name("Kafka-DWD-" + SINK_TABLE_CONSENT_RECORD);

        // ========== 4. 处理 nps_activity_join_record 流 (LRU JOIN ter_user) ==========
        LOG.info("Setting up stream: {}", ODS_SOURCE_NPS_ACTIVITY);
        DataStreamSource<String> npsActivityStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_ACTIVITY_NPS,
                        ODS_SOURCE_NPS_ACTIVITY),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-NpsActivity");

        SingleOutputStreamOperator<String> npsActivityResult = npsActivityStream
                .map(value -> joinFunction.processActivityRecord(value, "nps"))
                .name("Join-NpsActivity")
                .filter(Objects::nonNull)
                .name("Filter-Null-NpsActivity");

        // ========== 5. 处理 common_activity_join_record 流 (LRU JOIN ter_user) ==========
        LOG.info("Setting up stream: {}", ODS_SOURCE_COMMON_ACTIVITY);
        DataStreamSource<String> commonActivityStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_ACTIVITY_COMMON,
                        ODS_SOURCE_COMMON_ACTIVITY),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-CommonActivity");

        SingleOutputStreamOperator<String> commonActivityResult = commonActivityStream
                .map(value -> joinFunction.processActivityRecord(value, "common"))
                .name("Join-CommonActivity")
                .filter(Objects::nonNull)
                .name("Filter-Null-CommonActivity");

        // ========== 6. UNION ALL 活动记录流 ==========
        DataStream<String> activityUnionResult = npsActivityResult.union(commonActivityResult);

        // 写入 StarRocks
        toStreamLoadSink(activityUnionResult, envConfig, SINK_TABLE_ACTIVITY_JOIN);
        // 写入 Kafka DWD
        activityUnionResult.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, SINK_TABLE_ACTIVITY_JOIN))
                .name("Kafka-DWD-" + SINK_TABLE_ACTIVITY_JOIN);

        LOG.info("DWD Customer Lightweight Detail Job configured successfully");
    }

    /**
     * 将 {"op":"c/u/d", "data":{...}} 格式数据转换为 Stream Load 格式并写入 StarRocks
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
