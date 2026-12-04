package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.HomeGroupDeviceDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.HomeGroupDeviceJoinFunction;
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
 * DWD 层 Home Group Device 明细宽表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_iot_home_group_device_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_home_group_device_detail_si
 * SELECT 
 *     d.id, d.group_id, g.group_name, d.account, g.user_account,
 *     u.id AS user_id, d.gateway_id, g.installer_id, g.installer_name,
 *     g.site_id, a.country, a.province, a.city, g.address, g.time_zone
 * FROM ods_hes_rds_iot_home_group_device_si d
 * LEFT JOIN ods_hes_rds_iot_home_group_si g ON d.group_id = g.id
 * LEFT JOIN ods_hes_rds_ter_user_si u ON g.user_account = u.account 
 * LEFT JOIN ods_hes_rds_site_address_info_si a ON g.user_account = a.user_account;
 * </pre>
 * <p>
 * JOIN 策略 (全部使用本地缓存):
 * - ods_hes_rds_iot_home_group_si: 本地缓存 + Kafka CDC 更新
 * - ods_hes_rds_ter_user_si: 本地缓存 + 定时广播刷新 (2分钟)
 * - ods_hes_rds_site_address_info_si: 本地缓存 + 定时广播刷新 (2分钟)
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerHomeGroupDeviceDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerHomeGroupDeviceDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_home_group_device_detail_group_0001";

    /** 广播流消费者组 */
    private static final String GROUP_ID_HOME_GROUP = "dwd_customer_home_group_device_detail_home_group_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_MAIN = "home_energy_storage_server.iot_home_group_device";
    private static final String ODS_SOURCE_HOME_GROUP = "home_energy_storage_server.iot_home_group";

    /** 维表广播刷新间隔 (毫秒) - 默认2分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 2 * 60 * 1000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerHomeGroupDeviceDetailJob().start("DWD-Customer-Home-Group-Device-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_home_group_device_detail_si");

        // 从配置读取刷新间隔 (可配置)
        long dimRefreshIntervalMs = envConfig.getLong(
                "dim.refresh.interval.ms",
                DIM_REFRESH_INTERVAL_MS);

        LOG.info("Starting DWD Customer Home Group Device Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_MAIN);
        LOG.info("ODS Source (home_group): {}", ODS_SOURCE_HOME_GROUP);
        LOG.info("Sink table: {}", sinkTable);
        LOG.info("Dimension refresh interval: {}ms", dimRefreshIntervalMs);

        // ========== 1. 创建主流 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating main stream Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_MAIN),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Main");

        // ========== 2. 创建 home_group CDC 广播流 ==========
        LOG.info("Creating broadcast stream for home_group, groupId={}", GROUP_ID_HOME_GROUP);
        DataStream<String> taggedHomeGroup = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_HOME_GROUP,
                        ODS_SOURCE_HOME_GROUP),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HomeGroup")
                .map(value -> tagBroadcastMessage("home_group", value))
                .setParallelism(1);

        // ========== 3. 创建维表定时广播流 (ter_user + site_address_info) ==========
        LOG.info("Creating dimension broadcast source for ter_user and site_address_info");
        @SuppressWarnings("deprecation")
        DataStream<String> taggedLocalCache = env.addSource(
                new HomeGroupDeviceDimBroadcastSource(envConfig, dimRefreshIntervalMs))
                .setParallelism(1)
                .name("DimBroadcast-TerUser-AddressInfo")
                .map(value -> tagBroadcastMessage("local_cache", value))
                .setParallelism(1);

        // ========== 4. 合并所有广播流 ==========
        DataStream<String> mergedBroadcastStream = taggedHomeGroup.union(taggedLocalCache);

        BroadcastStream<String> unifiedBroadcast = mergedBroadcastStream
                .broadcast(HomeGroupDeviceJoinFunction.UNIFIED_BROADCAST_STATE_DESC);

        // ========== 5. 主流 connect 合并后的广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(unifiedBroadcast)
                .process(new HomeGroupDeviceJoinFunction(envConfig))
                .name("DWD-Join-HomeGroupDeviceDetail");

        // ========== 6. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 7. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Home Group Device Detail Job configured successfully");
    }

    /**
     * 为广播消息添加类型标识
     */
    private static String tagBroadcastMessage(String type, String value) {
        JSONObject wrapper = new JSONObject();
        wrapper.put("_broadcast_type", type);
        wrapper.put("_broadcast_data", value);
        return wrapper.toJSONString();
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     */
    private void toStreamLoadSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        stream
                .filter(value -> value != null && !value.isEmpty())
                .name("Filter-Null-" + tableName)
                .map((MapFunction<String, String>) value -> {
                        JSONObject message = JSON.parseObject(value);
                        if (message == null) {
                            LOG.warn("Failed to parse message: {}", value);
                            return null;
                        }
                        String op = message.getString("op");
                        JSONObject data = message.getJSONObject("data");
                        if (data == null) {
                            data = new JSONObject();
                        }
                        // __op: 0=upsert, 1=delete
                        data.put("__op", "d".equals(op) ? 1 : 0);
                        return data.toJSONString();
                    })
                .filter(value -> value != null)
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-Sink-" + tableName);
    }
}
