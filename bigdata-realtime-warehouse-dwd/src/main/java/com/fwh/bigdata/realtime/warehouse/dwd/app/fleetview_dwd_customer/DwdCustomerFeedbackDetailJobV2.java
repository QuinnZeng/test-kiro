package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.FeedbackCoProcessFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层客户反馈明细宽表作业 V2 - 支持 detail_count 实时更新
 * <p>
 * 消费 Kafka topics:
 * - ods_hes_rds_ter_feedback_si (主流)
 * - ods_hes_rds_ter_feedback_detail_si (detail流)
 * <p>
 * 特点:
 * - 双流驱动: 主表或 detail 表任一变化都会触发重新计算
 * - 实时 detail_count: 无延迟，立即更新
 * - 使用 Flink State 维护计数，保证 Exactly-Once
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_feedback_detail_si
 * SELECT 
 *     f.id, f.user_id, u.account AS user_account,
 *     f.nick_name, f.email, f.contact_way, f.title, f.content,
 *     f.status, CASE f.status ... END AS status_desc,
 *     (SELECT COUNT(*) FROM ter_feedback_detail d WHERE d.feed_back_id = f.id) AS detail_count,
 *     f.creation_time, f.turnover_time
 * FROM ods_hes_rds_ter_feedback_si f
 * LEFT JOIN ods_hes_rds_ter_user_si u ON f.user_id = u.id;
 * </pre>
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_ter_user_si (> 100K): 维度表查询 + LRU缓存
 * - ods_hes_rds_ter_feedback_detail_si: 双流 connect + State 计数 (实时更新)
 */
public class DwdCustomerFeedbackDetailJobV2 extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerFeedbackDetailJobV2.class);

    /** 主流消费者组 */
    private static final String GROUP_ID_FEEDBACK = "dwd_customer_feedback_detail_v2_feedback_group_0001";
    
    /** detail流消费者组 */
    private static final String GROUP_ID_DETAIL = "dwd_customer_feedback_detail_v2_detail_group_0001";

    public static void main(String[] args) throws Exception {
        new DwdCustomerFeedbackDetailJobV2().start("DWD-Customer-Feedback-Detail-V2", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取 topic 和表名
        String feedbackTopic = envConfig.getStr(
                "kafka.topic.ods_hes_rds_ter_feedback_si",
                "ods_hes_rds_ter_feedback_si");
        String detailTopic = envConfig.getStr(
                "kafka.topic.ods_hes_rds_ter_feedback_detail_si",
                "ods_hes_rds_ter_feedback_detail_si");
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_feedback_detail_si");

        LOG.info("Starting DWD Customer Feedback Detail Job V2 (Real-time detail_count)");
        LOG.info("Feedback topic: {}", feedbackTopic);
        LOG.info("Detail topic: {}", detailTopic);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (反馈表) ==========
        LOG.info("Creating feedback stream Kafka Source, groupId={}", GROUP_ID_FEEDBACK);
        KafkaSource<String> feedbackKafkaSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, feedbackTopic, GROUP_ID_FEEDBACK);
        DataStreamSource<String> feedbackStream = env.fromSource(
                feedbackKafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-Feedback-" + feedbackTopic);

        // ========== 2. 创建 detail 流 Kafka Source (反馈详情表) ==========
        LOG.info("Creating detail stream Kafka Source, groupId={}", GROUP_ID_DETAIL);
        KafkaSource<String> detailKafkaSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, detailTopic, GROUP_ID_DETAIL);
        DataStreamSource<String> detailStream = env.fromSource(
                detailKafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-Detail-" + detailTopic);

        // ========== 3. 两流按 key 分区 ==========
        // 主流: 按 id 分区 (feedback.id)
        KeyedStream<String, Long> keyedFeedbackStream = feedbackStream
                .filter(value -> {
                    if (value == null || value.isEmpty()) return false;
                    JSONObject msg = JSON.parseObject(value);
                    JSONObject data = msg.getJSONObject("data");
                    return data != null && data.getLong("id") != null;
                })
                .keyBy(value -> {
                    JSONObject msg = JSON.parseObject(value);
                    return msg.getJSONObject("data").getLong("id");
                });

        // detail流: 按 feed_back_id 分区 (关联键)
        KeyedStream<String, Long> keyedDetailStream = detailStream
                .filter(value -> {
                    if (value == null || value.isEmpty()) return false;
                    JSONObject msg = JSON.parseObject(value);
                    JSONObject data = msg.getJSONObject("data");
                    return data != null && data.getLong("feed_back_id") != null;
                })
                .keyBy(value -> {
                    JSONObject msg = JSON.parseObject(value);
                    return msg.getJSONObject("data").getLong("feed_back_id");
                });

        // ========== 4. 双流 connect 并处理 ==========
        SingleOutputStreamOperator<String> joinedStream = keyedFeedbackStream
                .connect(keyedDetailStream)
                .process(new FeedbackCoProcessFunction(envConfig))
                .name("DWD-CoProcess-CustomerFeedbackDetail");

        // ========== 5. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 6. (可选) 同时写入 Kafka topic ==========
        String sinkTopic = envConfig.getStr(
                "kafka.topic.dwd_customer_feedback_detail_si",
                "dwd_customer_feedback_detail_si");
        joinedStream
                .filter(value -> value != null)
                .sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSink(envConfig, sinkTopic))
                .name("Kafka-" + sinkTopic);

        LOG.info("DWD Customer Feedback Detail Job V2 configured successfully");
    }

    /**
     * 将 CoProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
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
