package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.FeedbackDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.FeedbackJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层客户反馈明细宽表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_ter_feedback_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_feedback_detail_si
 * SELECT 
 *     f.id,
 *     f.user_id,
 *     u.account AS user_account,
 *     f.nick_name,
 *     f.email,
 *     f.contact_way,
 *     f.title,
 *     f.content,
 *     f.status,
 *     CASE f.status 
 *         WHEN 0 THEN '待处理' 
 *         WHEN 1 THEN '处理中' 
 *         WHEN 2 THEN '已处理' 
 *         WHEN 3 THEN '已关闭' 
 *         ELSE CONCAT('状态', f.status) 
 *     END AS status_desc,
 *     (SELECT COUNT(*) FROM ter_feedback_detail d WHERE d.feed_back_id = f.id) AS detail_count,
 *     f.creation_time,
 *     f.turnover_time
 * FROM ods_hes_rds_ter_feedback_si f
 * LEFT JOIN ods_hes_rds_ter_user_si u ON f.user_id = u.id;
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_ter_user_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 *   <li>ods_hes_rds_ter_feedback_detail_si: 本地缓存聚合计数 + 广播流触发刷新</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerFeedbackDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerFeedbackDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_feedback_detail_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_NAME = "home_energy_storage_server.ter_feedback";

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerFeedbackDetailJob().start("DWD-Customer-Feedback-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_feedback_detail_si");

        LOG.info("Starting DWD Customer Feedback Detail Job");
        LOG.info("ODS Source: {}", ODS_SOURCE_NAME);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating main stream Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_NAME),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-" + ODS_SOURCE_NAME);

        // ========== 2. 创建维表缓存刷新广播流 ==========
        LOG.info("Creating dimension cache refresh broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new FeedbackDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(FeedbackJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 3. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new FeedbackJoinFunction(envConfig))
                .name("DWD-Join-CustomerFeedbackDetail")
                .filter(value -> value != null)
                .name("Filter-Null");

        // ========== 4. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 5. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Feedback Detail Job configured successfully");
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
                .name("StarRocks-Sink-" + tableName);
    }
}
