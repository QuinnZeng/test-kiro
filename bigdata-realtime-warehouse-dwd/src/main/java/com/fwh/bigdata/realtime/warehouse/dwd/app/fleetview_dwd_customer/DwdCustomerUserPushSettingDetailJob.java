package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushSettingDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.PushSettingJoinFunction;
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
 * DWD 层用户推送设置明细宽表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_iot_event_user_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_user_push_setting_detail_si
 * SELECT 
 *     eu.id,
 *     eu.user_id,
 *     u.account AS user_account,
 *     eu.classifications_id,
 *     -- 计算订阅分类数量（逗号分隔的ID个数）
 *     CASE WHEN eu.classifications_id IS NULL OR eu.classifications_id = '' THEN 0
 *          ELSE LENGTH(eu.classifications_id) - LENGTH(REPLACE(eu.classifications_id, ',', '')) + 1
 *     END AS subscribed_count,
 *     eu.block_time,
 *     eu.week_date,
 *     eu.block_time_flag,
 *     CASE eu.block_time_flag 
 *         WHEN 0 THEN '关闭' 
 *         WHEN 1 THEN '开启' 
 *         ELSE CONCAT('状态', eu.block_time_flag) 
 *     END AS block_time_flag_desc,
 *     eu.create_time,
 *     eu.update_time
 * FROM ods_hes_rds_iot_event_user_si eu
 * LEFT JOIN ods_hes_rds_ter_user_si u ON eu.user_id = u.id;
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_ter_user_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerUserPushSettingDetailJob extends BaseFlinkApp {
  
    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerUserPushSettingDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_user_push_setting_detail_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_NAME = "home_energy_storage_server.iot_event_user";

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerUserPushSettingDetailJob().start("DWD-Customer-User-Push-Setting-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // ========== 1. 从配置文件读取表名 ==========
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_user_push_setting_detail_si");

        LOG.info("Starting DWD Customer User Push Setting Detail Job");
        LOG.info("ODS Source: {}", ODS_SOURCE_NAME);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 2. 创建 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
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

        // ========== 3. 创建维表缓存刷新广播流 ==========
        LOG.info("Creating dimension cache refresh broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new PushSettingDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(PushSettingJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 4. 数据处理: 主流 connect 广播流进行维表关联 ==========
        LOG.info("Setting up dimension join processing");
        SingleOutputStreamOperator<String> joinedStream = sourceStream
                .connect(broadcastStream)
                .process(new PushSettingJoinFunction(envConfig))
                .name("DWD-Join-UserPushSettingDetail")
                .filter(value -> value != null)
                .name("Filter-Null-Records");

        // ========== 5. 写入 StarRocks (Stream Load with delete support) ==========
        LOG.info("Configuring StarRocks Sink: table={}", sinkTable);
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 6. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        LOG.info("Configuring Kafka Sink: DWD Customer topic with Header, table={}", sinkTable);
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer User Push Setting Detail Job configured successfully");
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
