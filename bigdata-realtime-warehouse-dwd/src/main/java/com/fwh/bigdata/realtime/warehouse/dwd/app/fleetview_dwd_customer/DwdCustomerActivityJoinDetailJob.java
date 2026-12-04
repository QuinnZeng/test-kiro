package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.ActivityJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层活动参与记录明细宽表作业
 * <p>
 * 消费 Kafka topics:
 * - ods_hes_rds_nps_activity_join_record_si (NPS活动参与记录)
 * - ods_hes_rds_common_activity_join_record_si (通用活动参与记录)
 * <p>
 * SQL 逻辑:
 * <pre>
 * -- NPS活动
 * SELECT
 *     CONCAT('nps_', n.id) AS activity_pk,
 *     'nps' AS activity_source,
 *     n.activity_id,
 *     'NPS' AS activity_type,
 *     u.id AS user_id,
 *     n.account,
 *     n.user_type,
 *     CASE n.user_type WHEN 88 THEN '终端用户' WHEN 99 THEN '安装商' ELSE CONCAT('类型', n.user_type) END AS user_type_desc,
 *     n.show_tip_flag,
 *     n.join_flag,
 *     CASE n.join_flag WHEN 0 THEN '未参与' WHEN 1 THEN '已参与' END AS join_flag_desc,
 *     n.app_push_flag,
 *     n.times_type,
 *     NULL AS msg_user_id,
 *     n.create_time,
 *     n.update_time
 * FROM ods_hes_rds_nps_activity_join_record_si n
 * LEFT JOIN ods_hes_rds_ter_user_si u ON n.account = u.account
 * 
 * UNION ALL
 * 
 * -- 通用活动
 * SELECT
 *     CONCAT('common_', c.id) AS activity_pk,
 *     'common' AS activity_source,
 *     c.activity_id,
 *     c.type AS activity_type,
 *     u.id AS user_id,
 *     c.account,
 *     NULL AS user_type,
 *     NULL AS user_type_desc,
 *     c.show_tip_flag,
 *     NULL AS join_flag,
 *     NULL AS join_flag_desc,
 *     c.app_push_flag,
 *     NULL AS times_type,
 *     c.msg_user_id,
 *     c.create_time,
 *     c.update_time
 * FROM ods_hes_rds_common_activity_join_record_si c
 * LEFT JOIN ods_hes_rds_ter_user_si u ON c.account = u.account;
 * </pre>
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_ter_user_si (> 100K): 维度表查询 + LRU缓存
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerActivityJoinDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerActivityJoinDetailJob.class);

    /** NPS活动消费者组 */
    private static final String GROUP_ID_NPS = "dwd_customer_activity_join_detail_nps_group_0001";

    /** 通用活动消费者组 */
    private static final String GROUP_ID_COMMON = "dwd_customer_activity_join_detail_common_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_NPS = "home_energy_storage_server.nps_activity_join_record";
    private static final String ODS_SOURCE_COMMON = "home_energy_storage_server.common_activity_join_record";

    public static void main(String[] args) throws Exception {
        new DwdCustomerActivityJoinDetailJob().start("DWD-Customer-Activity-Join-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_activity_join_detail_si");

        LOG.info("Starting DWD Customer Activity Join Detail Job");
        LOG.info("ODS Source (NPS): {}", ODS_SOURCE_NPS);
        LOG.info("ODS Source (Common): {}", ODS_SOURCE_COMMON);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建 NPS 活动 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating NPS activity Kafka Source, groupId={}", GROUP_ID_NPS);
        DataStreamSource<String> npsStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_NPS,
                        ODS_SOURCE_NPS),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-NPS");

        // ========== 2. 创建通用活动 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating Common activity Kafka Source, groupId={}", GROUP_ID_COMMON);
        DataStreamSource<String> commonStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_COMMON,
                        ODS_SOURCE_COMMON),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Common");

        // ========== 3. 分别处理并关联维度表 ==========
        // NPS 活动流处理
        SingleOutputStreamOperator<String> npsJoinedStream = npsStream
                .map(new ActivityJoinFunction(envConfig, "nps"))
                .name("Join-NPS-Activity")
                .filter(value -> value != null)
                .name("Filter-Null-NPS");

        // 通用活动流处理
        SingleOutputStreamOperator<String> commonJoinedStream = commonStream
                .map(new ActivityJoinFunction(envConfig, "common"))
                .name("Join-Common-Activity")
                .filter(value -> value != null)
                .name("Filter-Null-Common");

        // ========== 4. UNION ALL 合并两个流 ==========
        DataStream<String> unionStream = npsJoinedStream.union(commonJoinedStream);

        // ========== 5. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(unionStream, envConfig, sinkTable);

        // ========== 6. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        unionStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Activity Join Detail Job configured successfully");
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
