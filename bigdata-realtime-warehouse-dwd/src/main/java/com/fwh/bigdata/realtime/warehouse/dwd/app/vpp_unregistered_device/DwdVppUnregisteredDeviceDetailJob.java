package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_unregistered_device;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_unregistered_device.func.UnregisteredDeviceDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_unregistered_device.func.UnregisteredDeviceDimFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.Map;

/**
 * 【DWD 层】未注册 VPP 项目的设备明细实时更新任务
 *
 * <h3>业务含义</h3>
 * 维护一张"已激活但未注册 VPP 项目的设备"列表。
 * 当设备注册 VPP 项目时标记为已注册，退出时标记为未注册。
 *
 * <h3>数据流</h3>
 * <pre>
 * 启动时：全量初始化（JDBC 查询 StarRocks，写入所有设备状态）
 *
 * 运行时：双流 Kafka CDC 增量维护
 * 流1: Kafka ods_hes_rds_program_device_unify_si (设备注册/退出 CDC)
 * 流2: Kafka ods_hes_rds_iot_gateway_si (网关信息变更 CDC)
 *   → 两流 union → 去重 → 维表广播关联:
 *       - iot_gateway: 获取 country/province/post_code/经纬度 等
 *       - program_device_cap: 获取额定功率/容量
 *       - program_device_unify: 补全注册信息（网关流触发时）
 *       - world_*: 获取地理维度英文名/经纬度
 *   → 写入 StarRocks: dwd_vpp_device_register_status_detail_si (Stream Load UPSERT)
 * </pre>
 */
public class DwdVppUnregisteredDeviceDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdVppUnregisteredDeviceDetailJob.class);
    private static final String GROUP_ID = "dwd_vpp_unregistered_device_group_0000003";

    private static final String DEFAULT_SINK_TABLE = "dwd_vpp_device_register_status_detail_si";
    private static final String TABLE_IOT_GATEWAY = "ods_hes_rds_iot_gateway_si";
    private static final String TABLE_PROGRAM_DEVICE_CAP = "ods_hes_rds_program_device_cap_si";
    private static final String TABLE_PROGRAM_DEVICE_UNIFY = "ods_hes_rds_program_device_unify_si";

    public static void main(String[] args) throws Exception {
        new DwdVppUnregisteredDeviceDetailJob().start("rt_ods_dwd_vpp_unregistered_device_detail_si", args);
    }

    @Override
    @SuppressWarnings("deprecation")
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {

        String sinkTable = envConfig.getStarrocksSinkTable(DEFAULT_SINK_TABLE);

        // 0. 全量初始化：启动时先从 StarRocks 查出所有未注册设备写入结果表
        initFullData(envConfig, sinkTable);

        // 1. 消费 program_device_unify CDC（设备注册/退出事件，增量维护）
        KafkaSource<String> source = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, envConfig.getTopicOdsHesRdsProgramDeviceUnifySi(), GROUP_ID);
        SingleOutputStreamOperator<JSONObject> cdcStream = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-device-unify-source")
                .filter(msg -> msg != null && !msg.isEmpty())
                .map(msg -> {
                    try {
                        JSONObject cdcMsg = JSONObject.parseObject(msg);
                        String op = cdcMsg.getString("op");
                        JSONObject data;

                        if ("d".equals(op)) {
                            // delete: 设备退出 VPP → 保留记录，清空注册状态
                            data = cdcMsg.getJSONObject("before");
                            if (data == null) data = cdcMsg.getJSONObject("data");
                            if (data != null) {
                                data.put("program_attending_status", null);
                            }
                        } else {
                            // insert/update: 设备注册 VPP
                            data = cdcMsg.getJSONObject("data");
                        }
                        return data;
                    } catch (Exception e) {
                        LOG.warn("解析 device_unify CDC 消息失败: {}", msg, e);
                        return null;
                    }
                })
                .filter(data -> data != null && data.getString("gateway_id") != null
                        && !data.getString("gateway_id").toUpperCase().contains("TEST"))
                .name("parse-device-unify-cdc");

        // 1.2 消费 iot_gateway CDC（网关信息变更，触发设备地理信息更新）
        KafkaSource<String> gatewaySource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, envConfig.getTopicOdsHesRdsIotGatewaySi(), GROUP_ID + "_gateway");
        SingleOutputStreamOperator<JSONObject> gatewayStream = env
                .fromSource(gatewaySource, WatermarkStrategy.noWatermarks(), "kafka-gateway-source")
                .filter(msg -> msg != null && !msg.isEmpty())
                .map(msg -> {
                    try {
                        JSONObject cdcMsg = JSONObject.parseObject(msg);
                        String op = cdcMsg.getString("op");
                        if ("d".equals(op)) {
                            // 网关删除 → 构造删除标记，下游从 StarRocks 物理删除
                            JSONObject data = cdcMsg.getJSONObject("before");
                            if (data == null) data = cdcMsg.getJSONObject("data");
                            if (data != null) {
                                data.put("gateway_id", data.getString("id"));
                                data.put("_source", "gateway");
                                data.put("_is_delete", true);
                            }
                            return data;
                        }
                        JSONObject data = cdcMsg.getJSONObject("data");
                        if (data != null) {
                            // 网关表的 id 就是 gateway_id
                            data.put("gateway_id", data.getString("id"));
                            data.put("_source", "gateway");
                        }
                        return data;
                    } catch (Exception e) {
                        LOG.warn("解析 iot_gateway CDC 消息失败: {}", msg, e);
                        return null;
                    }
                })
                .filter(data -> data != null && data.getString("gateway_id") != null
                        && !data.getString("gateway_id").toUpperCase().contains("TEST"))
                .name("parse-gateway-cdc");

        // 1.3 两流 union
        DataStream<JSONObject> allCdcStream = cdcStream.union(gatewayStream);

        // 1.5 按 gateway_id 去重，只保留 enroll_commit_time 最新的记录（解决同一设备多项目乱序问题）
        DataStream<JSONObject> dedupStream = allCdcStream
                .keyBy(d -> d.getString("gateway_id"))
                .process(new com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_unregistered_device.func.LatestCreateTimeFilterFunction(envConfig))
                .name("dedup-latest-create-time");

        // 2. 广播关联维表（iot_gateway + program_device_cap）
        // 旧方式（保留，如需回滚取消注释）：
        // DataStream<JSONObject> enrichedStream = AsyncDataStream.unorderedWait(
        //         cdcStream, new UnregisteredDeviceDimFunction(envConfig), 60, TimeUnit.SECONDS, 20
        // ).name("dim-join-device-info");

        UnregisteredDeviceDimBroadcastFunction dimBroadcastFunc = new UnregisteredDeviceDimBroadcastFunction(envConfig);
        DataStream<String> dimRefreshStream = env
                .addSource(new DimBroadcastSource(envConfig, dimBroadcastFunc.getTableConfigs(), 120_000L))
                .name("dim-unregistered-device-refresh-source")
                .setParallelism(1);

        BroadcastStream<String> broadcastDim =
                dimRefreshStream.broadcast(DimBroadcastFunction.DIM_STATE_DESC);

        DataStream<JSONObject> enrichedStream = dedupStream
                .connect(broadcastDim)
                .process(dimBroadcastFunc)
                .name("dim-broadcast-join-device-info");

        // 3. 写入 StarRocks（Stream Load JSON，支持 UPSERT + DELETE）
        enrichedStream
                .map(new MapFunction<JSONObject, String>() {
                    @Override
                    public String map(JSONObject value) { return value.toJSONString(); }
                }).name("ToStreamLoad-" + sinkTable)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, sinkTable))
                .name("StarRocks-" + sinkTable);

        LOG.info("DwdVppUnregisteredDeviceDetailJob 数据流构建完成");
    }

    /**
     * 全量初始化：从 StarRocks 查出所有已激活但未注册 VPP 的设备，写入结果表。
     * 只在任务启动时执行一次。
     */
    private void initFullData(EnvConfig envConfig, String sinkTable) {
        String jdbcUrl = StarRocksQueryUtils.buildJdbcUrl(envConfig);

        String initSql = "INSERT INTO " + sinkTable
                + " SELECT g.id AS gateway_id, g.country, g.country_id, g.province, g.province_id,"
                + " g.post_code, g.sys_hd_version,"
                + " cap.rtg_max_discharge_rate_w AS rated_discharge_power,"
                + " cap.rtg_max_charge_rate_w AS rated_charge_power,"
                + " cap.rtg_max_wh AS capacity,"
                + " pdu.program_attending_status,"
                + " pdu.enroll_commit_time,"
                + " pdu.enroll_approved_time,"
                + " pdu.rejected_time,"
                + " pdu.re_submit_time,"
                + " pdu.un_enroll_commit_time,"
                + " pdu.un_enroll_completed_time,"
                + " pdu.to_c_program_id,"
                + " pdu.to_c_program_name,"
                + " g.city_id,"
                + " g.latitude,"
                + " g.longitude,"
                + " pro.latitude AS pro_latitude,"
                + " pro.longitude AS pro_longitude,"
                + " city.latitude AS city_latitude,"
                + " city.longitude AS city_longitude,"
                + " coun.country_en,"
                + " pro.province_en,"
                + " city.city_en,"
                + " pdu.program_unify_id,"
                + " pu.partner_id,"
                + " pu.partner_name,"
                + " pu.program_id,"
                + " pu.partner_program_id,"
                + " pu.program_name,"
                + " pu.utility,"
                + " pdu.state,"
                + " pdu.state_code,"
                + " g.post_code AS zip_code"
                + " FROM " + TABLE_IOT_GATEWAY + " g"
                + " LEFT JOIN ods_hes_rds_world_countries_si coun ON g.country_id = coun.id"
                + " LEFT JOIN ods_hes_rds_world_provinces_si pro ON g.province_id = pro.id"
                + " LEFT JOIN ods_hes_rds_world_cities_si city ON g.city_id = city.id"
                + " LEFT JOIN " + TABLE_PROGRAM_DEVICE_CAP + " cap ON g.id = cap.gateway_id"
                + " LEFT JOIN (SELECT * FROM ("
                + "   SELECT t.*, ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY enroll_commit_time DESC, id DESC) AS rn"
                + "   FROM " + TABLE_PROGRAM_DEVICE_UNIFY + " t"
                + " ) tmp WHERE rn = 1) pdu ON g.id = pdu.gateway_id"
                + " LEFT JOIN ods_hes_rds_program_unify_si pu ON pdu.program_unify_id = pu.id"
                + " WHERE g.active_status = 1"
                + " AND UPPER(g.id) NOT LIKE '%TEST%'";

        LOG.info("开始全量初始化未注册设备数据...");
        try (Connection conn = DriverManager.getConnection(jdbcUrl,
                envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
             Statement stmt = conn.createStatement()) {
            int rows = stmt.executeUpdate(initSql);
            LOG.info("全量初始化完成，写入 {} 条未注册设备记录", rows);
        } catch (Exception e) {
            LOG.error("全量初始化失败", e);
        }
    }
}
