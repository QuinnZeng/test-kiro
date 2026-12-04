package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.ConsentJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层隐私政策同意记录明细宽表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_consent_record_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_consent_record_detail_si
 * SELECT 
 *     c.id,
 *     u.id AS user_id,
 *     c.account,
 *     c.email,
 *     c.user_type,
 *     CASE c.user_type WHEN 1 THEN '终端用户' WHEN 2 THEN '安装商' WHEN 3 THEN '管理员' 
 *                      ELSE CONCAT('类型', c.user_type) END AS user_type_desc,
 *     c.company,
 *     c.policy_version,
 *     c.policy_country,
 *     c.policy_language,
 *     c.consent_status,
 *     CASE c.consent_status WHEN 'Agree' THEN '同意' WHEN 'Reject' THEN '拒绝' 
 *                           ELSE c.consent_status END AS consent_status_desc,
 *     c.consent_time,
 *     c.ip_address,
 *     c.country,
 *     c.language,
 *     c.create_time,
 *     DATE(c.consent_time) AS consent_date
 * FROM ods_hes_rds_consent_record_si c
 * LEFT JOIN ods_hes_rds_ter_user_si u ON c.account = u.account;
 * </pre>
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_ter_user_si (> 100K): 维表查询 + LRU缓存（按 account 查询 user_id）
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerConsentRecordDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerConsentRecordDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_consent_record_detail_group_0001";

    /** ODS 层数据源名称 (home_energy_storage_server.consent_record) */
    private static final String ODS_SOURCE_NAME = "home_energy_storage_server.consent_record";

    public static void main(String[] args) throws Exception {
        new DwdCustomerConsentRecordDetailJob().start("DWD-Customer-Consent-Record-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // ========== 1. 从配置文件读取表名 ==========
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_consent_record_detail_si");

        LOG.info("Starting DWD Customer Consent Record Detail Job");
        LOG.info("ODS Source: {}", ODS_SOURCE_NAME);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 2. 创建 Kafka Source (从统一 ODS 客户域 topic 消费，使用 header 过滤) ==========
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

        // ========== 3. 数据处理: 维表关联 ==========
        LOG.info("Setting up dimension join processing");
        SingleOutputStreamOperator<String> joinedStream = sourceStream
                .map(new ConsentJoinFunction(envConfig))
                .name("DWD-Join-ConsentRecordDetail")
                .filter(value -> value != null)
                .name("Filter-Null-Records");

        // ========== 4. 写入 StarRocks (Stream Load with delete support) ==========
        LOG.info("Configuring StarRocks Sink: table={}", sinkTable);
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 5. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        LOG.info("Configuring Kafka Sink: DWD Customer topic with Header, table={}", sinkTable);
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Consent Record Detail Job configured successfully");
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     * <p>
     * Stream Load 要求数据中包含 __op 列：
     * - __op = 0 → UPSERT（新增/更新）
     * - __op = 1 → DELETE（删除）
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
