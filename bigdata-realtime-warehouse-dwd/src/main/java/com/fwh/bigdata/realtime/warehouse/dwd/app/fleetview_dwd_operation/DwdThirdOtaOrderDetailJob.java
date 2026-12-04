package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.AhubOrderDetailMapFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.ThirdOtaOrderDetailJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.ThirdOtaOrderDimBroadcastSource;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层第三方OTA订单明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则:
 * - 主流1: {"subject": "operation", "project": "fv2.0", 
 *           "source_name": "home_energy_storage_server.iot_third_ota_order_detail", "layer": "ods"}
 * - 主流2: {"subject": "operation", "project": "fv2.0", 
 *           "source_name": "home_energy_storage_server.iot_firmware_order_ahub", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_third_ota_order_detail_si
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_third_ota_order_detail_si")
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_operation_third_ota_order_detail_si
 * 
 * -- 第三方OTA部分
 * SELECT 
 *     CONCAT('third_ota_', d.id) AS detail_pk,
 *     'third_ota' AS ota_source,
 *     d.order_id,
 *     d.gateway_id,
 *     d.device_sn,
 *     o.firmware_type AS device_type,
 *     CASE o.firmware_type WHEN 1 THEN 'Eaton Break' ELSE CONCAT('类型', o.firmware_type) END AS device_type_desc,
 *     d.initial_version AS current_version,
 *     d.target_version,
 *     d.upgrade_status AS status,
 *     CASE d.upgrade_status 
 *         WHEN 2 THEN '成功' 
 *         WHEN 3 THEN '失败'
 *         WHEN 5 THEN '下载中'
 *         WHEN 6 THEN '升级中'
 *         WHEN 7 THEN '等待'
 *         ELSE CONCAT('状态', d.upgrade_status)
 *     END AS status_desc,
 *     d.upgrade_status_reason AS error_code,
 *     d.create_time
 * FROM ods_hes_rds_iot_third_ota_order_detail_si d
 * LEFT JOIN ods_hes_rds_iot_third_ota_order_si o ON d.order_id = o.id
 * 
 * UNION ALL
 * 
 * -- Ahub升级部分
 * SELECT 
 *     CONCAT('ahub_', a.id) AS detail_pk,
 *     'ahub' AS ota_source,
 *     a.id AS order_id,
 *     a.gateway_id,
 *     a.ahub_sn AS device_sn,
 *     NULL AS device_type, 
 *     'Ahub' AS device_type_desc,
 *     COALESCE(a.old_boot_version, a.old_app_version) AS current_version,
 *     COALESCE(a.boot_version, a.app_version) AS target_version,
 *     a.upgrade_result AS status,
 *     CASE a.upgrade_result 
 *         WHEN '0' THEN '成功'
 *         WHEN '1' THEN '部分成功'
 *         WHEN '2' THEN '失败'
 *         ELSE CONCAT('状态', a.upgrade_result)
 *     END AS status_desc,
 *     COALESCE(a.boot_reason, a.app_reason) AS error_code,
 *     a.end_time AS create_time
 * FROM ods_hes_rds_iot_firmware_order_ahub_si a
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_iot_third_ota_order_si: 本地缓存 + 广播流触发刷新</li>
 *   <li>ods_hes_rds_iot_firmware_order_ahub_si: 无 JOIN，直接映射</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdThirdOtaOrderDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdThirdOtaOrderDetailJob.class);

    // ==================== Consumer Group IDs ====================

    /** 第三方OTA订单明细主流消费者组 */
    private static final String GROUP_ID_THIRD_OTA_DETAIL = "dwd_third_ota_order_detail_third_ota_group_0001";

    /** Ahub升级订单主流消费者组 */
    private static final String GROUP_ID_AHUB = "dwd_third_ota_order_detail_ahub_group_0001";

    // ==================== RDS Source Names ====================

    /** ODS 层 RDS 数据源名称 (主流1 - iot_third_ota_order_detail) */
    private static final String RDS_SOURCE_NAME_THIRD_OTA_DETAIL = "home_energy_storage_server.iot_third_ota_order_detail";

    /** ODS 层 RDS 数据源名称 (主流2 - iot_firmware_order_ahub) */
    private static final String RDS_SOURCE_NAME_AHUB = "home_energy_storage_server.iot_firmware_order_ahub";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_third_ota_order_detail_si";

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdThirdOtaOrderDetailJob().start("DWD-Third-OTA-Order-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名（支持覆盖）
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Third OTA Order Detail Job");
        LOG.info("ODS Source (third ota detail): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_THIRD_OTA_DETAIL);
        LOG.info("ODS Source (ahub): bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_AHUB);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建第三方OTA订单明细主流 (统一 ODS topic + Header 过滤) ==========
        LOG.info("Creating third OTA detail main stream with Header filter, groupId={}", GROUP_ID_THIRD_OTA_DETAIL);
        KafkaSource<String> thirdOtaDetailSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_THIRD_OTA_DETAIL, RDS_SOURCE_NAME_THIRD_OTA_DETAIL);
        DataStreamSource<String> thirdOtaDetailStream = env.fromSource(
                thirdOtaDetailSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_THIRD_OTA_DETAIL);

        // ========== 2. 创建Ahub升级订单主流 (统一 ODS topic + Header 过滤) ==========
        LOG.info("Creating Ahub order main stream with Header filter, groupId={}", GROUP_ID_AHUB);
        KafkaSource<String> ahubSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_AHUB, RDS_SOURCE_NAME_AHUB);
        DataStreamSource<String> ahubStream = env.fromSource(
                ahubSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_AHUB);

        // ========== 3. 创建维表缓存刷新广播流 ==========
        LOG.info("Creating dimension cache refresh broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new ThirdOtaOrderDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(ThirdOtaOrderDetailJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 4. 第三方OTA明细流: BroadcastProcessFunction 处理 (本地缓存 + 广播流触发) ==========
        SingleOutputStreamOperator<String> thirdOtaJoinedStream = thirdOtaDetailStream
                .connect(broadcastStream)
                .process(new ThirdOtaOrderDetailJoinFunction(envConfig))
                .name("DWD-Join-ThirdOtaOrderDetail")
                .filter(new FilterFunction<String>() {
                    @Override
                    public boolean filter(String value) throws Exception {
                        return value != null && !value.isEmpty();
                    }
                })
                .name("Filter-Null-ThirdOta");

        // ========== 5. Ahub升级流: 直接 Map 处理 (无 JOIN) ==========
        SingleOutputStreamOperator<String> ahubMappedStream = ahubStream
                .map(new AhubOrderDetailMapFunction())
                .filter(new FilterFunction<String>() {
                    @Override
                    public boolean filter(String value) throws Exception {
                        return value != null && !value.isEmpty();
                    }
                })
                .name("DWD-Map-AhubOrderDetail");

        // ========== 6. UNION ALL 两个流 ==========
        DataStream<String> unionStream = thirdOtaJoinedStream.union(ahubMappedStream);
        LOG.info("Third OTA and Ahub streams union completed");

        // ========== 7. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(unionStream, envConfig, sinkTable);

        // ========== 8. 写入 Kafka 统一 DWD topic (带 Header) ==========
        unionStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Third OTA Order Detail Job configured successfully");
    }

    /**
     * 将 Map/ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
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
                .name("StarRocks-" + tableName);
    }
}
