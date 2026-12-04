package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SiteDetailDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SiteJoinFunction;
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
 * DWD 层客户站点明细宽表作业
 * <p>
 * 功能: 合并正式站点与预创建站点数据，关联地址维表，输出统一的站点明细宽表
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_site_detail_si
 * -- 正式站点
 * SELECT 
 *     CONCAT('formal_', s.id) AS site_pk, 'formal' AS site_source,
 *     CAST(s.site_id AS CHAR) AS site_id, s.site_name, s.gateway_id, s.user_account,
 *     s.installer_id, s.installer_name, s.longitude, s.latitude,
 *     a.country, a.province, a.city,
 *     COALESCE(s.complete_address, s.address, a.complete_address) AS address,
 *     COALESCE(s.post_code, a.post_code) AS post_code,
 *     s.time_zone, s.site_type,
 *     CASE s.site_type WHEN 1 THEN '住宅' WHEN 2 THEN '商业' ELSE CONCAT('类型', s.site_type) END AS site_type_desc,
 *     NULL AS source_from, NULL AS source_from_desc, NULL AS job_status_code, NULL AS job_status_desc,
 *     s.create_time, s.update_time
 * FROM ods_hes_rds_iot_site_si s
 * LEFT JOIN ods_hes_rds_site_address_info_si a ON s.user_account = a.user_account
 * UNION ALL
 * -- 预创建站点
 * SELECT 
 *     CONCAT('pre_created_', p.id) AS site_pk, 'pre_created' AS site_source,
 *     p.site_code AS site_id, p.name AS site_name, p.gateway_id, p.email AS user_account,
 *     NULL AS installer_id, NULL AS installer_name, p.longitude, p.latitude,
 *     a.country, a.province, a.city, a.complete_address AS address, a.post_code,
 *     NULL AS time_zone, NULL AS site_type, NULL AS site_type_desc,
 *     p.source_from, CASE p.source_from WHEN 1 THEN 'Sunrun' WHEN 2 THEN 'Sunnova' ... END AS source_from_desc,
 *     p.job_status_code, CASE p.job_status_code WHEN 1 THEN '待处理' ... END AS job_status_desc,
 *     p.create_time, p.update_time
 * FROM ods_hes_rds_iot_pre_created_site_si p
 * LEFT JOIN ods_hes_rds_site_address_info_si a ON p.email = a.user_account;
 * </pre>
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_site_address_info_si: 本地缓存 + 广播流触发 (2分钟刷新)
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerSiteDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerSiteDetailJob.class);

    /** 正式站点消费者组 */
    private static final String GROUP_ID_FORMAL = "dwd_customer_site_detail_formal_group_0002";

    /** 预创建站点消费者组 */
    private static final String GROUP_ID_PRE_CREATED = "dwd_customer_site_detail_pre_created_group_0002";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_FORMAL = "home_energy_storage_server.iot_site";
    private static final String ODS_SOURCE_PRE_CREATED = "home_energy_storage_server.iot_pre_created_site";

    /** 维表广播刷新间隔 (毫秒) - 默认2分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 2 * 60 * 1000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerSiteDetailJob().start("DWD-Customer-Site-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_site_detail_si");

        // 从配置读取刷新间隔 (可配置)
        long dimRefreshIntervalMs = envConfig.getLong(
                "dim.refresh.interval.ms",
                DIM_REFRESH_INTERVAL_MS);

        LOG.info("Starting DWD Customer Site Detail Job");
        LOG.info("ODS Source (formal site): {}", ODS_SOURCE_FORMAL);
        LOG.info("ODS Source (pre-created site): {}", ODS_SOURCE_PRE_CREATED);
        LOG.info("Sink table: {}", sinkTable);
        LOG.info("Dimension refresh interval: {}ms", dimRefreshIntervalMs);

        // ========== 1. 创建维表广播流 (本地缓存 + 广播流触发) ==========
        LOG.info("Creating dimension broadcast source for site_address_info");
        DataStreamSource<String> dimBroadcastSource = env.addSource(
                new SiteDetailDimBroadcastSource(envConfig, dimRefreshIntervalMs));
        dimBroadcastSource.setParallelism(1);  // 单线程执行
        dimBroadcastSource.name("DimBroadcast-SiteAddressInfo");

        BroadcastStream<String> dimLocalCacheBroadcast = 
                dimBroadcastSource.broadcast(SiteJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 2. 创建正式站点 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating Kafka Source for formal site, groupId={}", GROUP_ID_FORMAL);
        DataStreamSource<String> formalSiteStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_FORMAL,
                        ODS_SOURCE_FORMAL),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-FormalSite");

        // ========== 3. 创建预创建站点 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating Kafka Source for pre-created site, groupId={}", GROUP_ID_PRE_CREATED);
        DataStreamSource<String> preCreatedSiteStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_PRE_CREATED,
                        ODS_SOURCE_PRE_CREATED),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-PreCreatedSite");

        // ========== 4. 正式站点数据处理 (连接广播流，JOIN 地址维表) ==========
        SingleOutputStreamOperator<String> formalSiteJoined = formalSiteStream
                .connect(dimLocalCacheBroadcast)
                .process(new SiteJoinFunction(envConfig, "formal"))
                .name("Join-FormalSite")
                .filter(value -> value != null)
                .name("Filter-Null-FormalSite");

        // ========== 5. 预创建站点数据处理 (连接广播流，JOIN 地址维表) ==========
        SingleOutputStreamOperator<String> preCreatedSiteJoined = preCreatedSiteStream
                .connect(dimLocalCacheBroadcast)
                .process(new SiteJoinFunction(envConfig, "pre_created"))
                .name("Join-PreCreatedSite")
                .filter(value -> value != null)
                .name("Filter-Null-PreCreatedSite");

        // ========== 6. UNION ALL: 合并两个流 ==========
        DataStream<String> unionStream = formalSiteJoined.union(preCreatedSiteJoined);
        LOG.info("Formal site and pre-created site streams merged (UNION ALL)");

        // ========== 7. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(unionStream, envConfig, sinkTable);

        // ========== 8. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        unionStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer Site Detail Job configured successfully");
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     * <p>
     * Stream Load 格式:
     * - upsert: {"__op": 0, ...data}
     * - delete: {"__op": 1, ...data}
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
