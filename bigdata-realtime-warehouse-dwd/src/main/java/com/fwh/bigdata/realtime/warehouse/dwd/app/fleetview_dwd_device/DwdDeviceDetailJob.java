package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func.ChatbiDeviceRouterFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

/**
 * FleetView DWD层 设备域明细任务
 * <p>
 * 基于设计文档：01 设备域-数仓分层模型设计（ODS / DWD / DWS / ADS）
 * <p>
 * 功能说明：
 * 1. 消费 ODS 层设备域 Topic，通过 Header 过滤多张源表
 * 2. 根据不同表路由到不同处理逻辑，生成对应 DWD 表
 * 3. 双写：StarRocks (PRIMARY KEY 模型) + Kafka (带 Header)
 * 4. 支持 INSERT/UPDATE/DELETE 全 CDC 操作
 * <p>
 * 输出表（7张）：
 * - dwd_device_info_detail_si           - 设备信息明细宽表
 * - dwd_device_infi_detail_si           - aPower子设备明细表
 * - dwd_device_accessory_detail_si      - 设备配件明细表
 * - dwd_device_accessory_install_record_si - 配件安装记录明细
 * - dwd_device_spare_parts_track_detail_si - 配件物流跟踪明细
 * - dwd_device_data_card_detail_si      - 流量卡明细宽表
 * - dwd_device_dpt_protocol_detail_si   - 点表协议明细宽表
 * <p>
 * ODS 源表映射：
 * - iot_gateway + 7属性扩展表          -> dwd_device_info_detail_si
 * - iot_infi                           -> dwd_device_infi_detail_si
 * - ter_fhp_accessory + third_accessory -> dwd_device_accessory_detail_si
 * - iot_gateway_accessory_record       -> dwd_device_accessory_install_record_si
 * - iot_gateway_spare_parts_order_track -> dwd_device_spare_parts_track_detail_si
 * - iot_gateway_data_card              -> dwd_device_data_card_detail_si
 * - dpt_info + modbus + aws            -> dwd_device_dpt_protocol_detail_si
 */
public class DwdDeviceDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdDeviceDetailJob.class);

    /** 消费者组 */
    private static final String GROUP_ID = "dwd_device_detail_group_0002";

    /** ODS 层源表名称列表 (Header source_name 过滤) */
    private static final Set<String> SOURCE_TABLES = new HashSet<>(Arrays.asList(
            // 设备主表及属性扩展表
            "home_energy_storage_server.iot_gateway",
            "home_energy_storage_server.iot_gateway_property_version",
            "home_energy_storage_server.iot_gateway_setting",
            "home_energy_storage_server.iot_gateway_property_system",
            "home_energy_storage_server.iot_gateway_property_solar",
            "home_energy_storage_server.iot_gateway_property_generator",
            "home_energy_storage_server.iot_gateway_property_sload",
            "home_energy_storage_server.iot_gateway_property_apbox",
            // [新增] 合规配置表
            "home_energy_storage_server.iot_gateway_property_compliance",
            // [新增] 合规模板表
            "home_energy_storage_server.grid_compliance_template",
            // [新增] VPP容量配置表
            "home_energy_storage_server.program_device_cap",
            // [新增] 安装商公司表
            "home_energy_storage_server.t_company",
            // [新增] 国家省份表
            "home_energy_storage_server.t_world_countries",
            "home_energy_storage_server.t_world_provinces",
            // [新增] 型号配置表（用于aPower和infi）
            "home_energy_storage_server.device_cap_config",
            // aPower子设备
            "home_energy_storage_server.iot_infi",
            // 配件表
            "home_energy_storage_server.ter_fhp_accessory",
            "home_energy_storage_server.iot_gateway_third_accessory",
            "home_energy_storage_server.iot_gateway_accessory_record",
            "home_energy_storage_server.iot_gateway_spare_parts_order_track",
            // 流量卡
            "home_energy_storage_server.iot_gateway_data_card",
            // 点表协议
            "home_energy_storage_server.dpt_info",
            "home_energy_storage_server.dpt_info_modbus",
            "home_energy_storage_server.dpt_info_aws"
    ));

    /** DWD 层目标表名 */
    public static final String DWD_TABLE_DEVICE_INFO = "dwd_device_info_detail_si";
    public static final String DWD_TABLE_INFI = "dwd_device_infi_detail_si";
    public static final String DWD_TABLE_ACCESSORY = "dwd_device_accessory_detail_si";
    public static final String DWD_TABLE_ACCESSORY_INSTALL = "dwd_device_accessory_install_record_si";
    public static final String DWD_TABLE_SPARE_PARTS = "dwd_device_spare_parts_track_detail_si";
    public static final String DWD_TABLE_DATA_CARD = "dwd_device_data_card_detail_si";
    public static final String DWD_TABLE_DPT_PROTOCOL = "dwd_device_dpt_protocol_detail_si";

    /** 侧输出标签定义 */
    public static final OutputTag<String> TAG_DEVICE_INFO = new OutputTag<String>("device-info") {};
    public static final OutputTag<String> TAG_INFI = new OutputTag<String>("infi") {};
    public static final OutputTag<String> TAG_ACCESSORY = new OutputTag<String>("accessory") {};
    public static final OutputTag<String> TAG_ACCESSORY_INSTALL = new OutputTag<String>("accessory-install") {};
    public static final OutputTag<String> TAG_SPARE_PARTS = new OutputTag<String>("spare-parts") {};
    public static final OutputTag<String> TAG_DATA_CARD = new OutputTag<String>("data-card") {};
    public static final OutputTag<String> TAG_DPT_PROTOCOL = new OutputTag<String>("dpt-protocol") {};

    public static void main(String[] args) throws Exception {
        new DwdDeviceDetailJob().start("DWD-Device-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting ChatBI DWD Device Detail Job (7 target tables)");
        LOG.info("ODS Source: bigdata_ods_device with Header filter for {} tables", SOURCE_TABLES.size());

        // ========== 1. 创建 ODS Kafka Source ==========
        KafkaSource<Tuple2<String, String>> odsSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilterAndSourceTag(
                envConfig,
                FlinkKafkaConnectorUtils.TOPIC_ODS_DEVICE,
                FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID,
                SOURCE_TABLES);

        DataStreamSource<Tuple2<String, String>> odsStream = env.fromSource(
                odsSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-ChatBI-Device");

        // ========== 2. 解析并按 gateway_id 分区，然后路由处理 ==========
        // 使用 KeyedProcessFunction 实现 7 表 JOIN，需要先按 gateway_id keyBy
        SingleOutputStreamOperator<String> routedStream = odsStream
                .keyBy(tuple -> extractGatewayId(tuple))
                .process(new ChatbiDeviceRouterFunction(envConfig))
                .name("Route-ChatBI-Device");

        // ========== 3. 分流输出 ==========
        
        // 3.1 设备信息明细宽表
        DataStream<String> deviceInfoStream = routedStream.getSideOutput(TAG_DEVICE_INFO);
        sinkToStarRocksAndKafka(deviceInfoStream, envConfig, DWD_TABLE_DEVICE_INFO);

        // 3.2 aPower子设备明细表
        DataStream<String> infiStream = routedStream.getSideOutput(TAG_INFI);
        sinkToStarRocksAndKafka(infiStream, envConfig, DWD_TABLE_INFI);

        // 3.3 设备配件明细表
        DataStream<String> accessoryStream = routedStream.getSideOutput(TAG_ACCESSORY);
        sinkToStarRocksAndKafka(accessoryStream, envConfig, DWD_TABLE_ACCESSORY);

        // 3.4 配件安装记录明细
        DataStream<String> accessoryInstallStream = routedStream.getSideOutput(TAG_ACCESSORY_INSTALL);
        sinkToStarRocksAndKafka(accessoryInstallStream, envConfig, DWD_TABLE_ACCESSORY_INSTALL);

        // 3.5 配件物流跟踪明细
        DataStream<String> sparePartsStream = routedStream.getSideOutput(TAG_SPARE_PARTS);
        sinkToStarRocksAndKafka(sparePartsStream, envConfig, DWD_TABLE_SPARE_PARTS);

        // 3.6 流量卡明细宽表
        DataStream<String> dataCardStream = routedStream.getSideOutput(TAG_DATA_CARD);
        sinkToStarRocksAndKafka(dataCardStream, envConfig, DWD_TABLE_DATA_CARD);

        // 3.7 点表协议明细宽表
        DataStream<String> dptProtocolStream = routedStream.getSideOutput(TAG_DPT_PROTOCOL);
        sinkToStarRocksAndKafka(dptProtocolStream, envConfig, DWD_TABLE_DPT_PROTOCOL);

        LOG.info("ChatBI DWD Device Job configured successfully with 7 target tables");
    }

    /**
     * 从 CDC 消息中提取 gateway_id 用于 keyBy
     * 不同表的 key 字段不同: iot_gateway 用 id，其他表用 gateway_id
     */
    private static String extractGatewayId(Tuple2<String, String> input) {
        try {
            String sourceName = input.f0;
            JSONObject cdcJson = JSON.parseObject(input.f1);
            String op = cdcJson.getString("op");
            JSONObject data = "d".equals(op) ? cdcJson.getJSONObject("before") : cdcJson.getJSONObject("after");
            if (data == null) {
                data = cdcJson.getJSONObject("data");
            }
            if (data == null) {
                return "unknown";
            }
            
            // iot_gateway 表的主键是 id，其他表用 gateway_id
            if ("home_energy_storage_server.iot_gateway".equals(sourceName)) {
                String id = data.getString("id");
                return id != null ? id : "unknown";
            }
            // dpt_info 没有 gateway_id，使用 id
            if ("home_energy_storage_server.dpt_info".equals(sourceName)) {
                Long id = data.getLong("id");
                return id != null ? "dpt_" + id : "unknown";
            }
            // 其他表使用 gateway_id
            String gatewayId = data.getString("gateway_id");
            return gatewayId != null ? gatewayId : "unknown";
        } catch (Exception e) {
            return "unknown";
        }
    }

    /**
     * 统一的双写 Sink：StarRocks + Kafka
     */
    private void sinkToStarRocksAndKafka(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        // 写入 StarRocks
        stream
                .filter(value -> value != null)
                .map(new ToStreamLoadFormat())
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-" + tableName);

        // 写入 Kafka
        stream
                .filter(value -> value != null)
                .sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForLayer(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_DWD_DEVICE,
                        FlinkKafkaConnectorUtils.LAYER_DWD,
                        tableName))
                .name("Kafka-DWD-" + tableName);
    }

    /**
     * 转换为 Stream Load 格式（添加 __op 列）
     */
    private static class ToStreamLoadFormat implements MapFunction<String, String> {
        @Override
        public String map(String value) throws Exception {
            JSONObject message = JSON.parseObject(value);
            String op = message.getString("op");
            JSONObject data = message.getJSONObject("data");
            if (data == null) {
                data = new JSONObject();
            }
            data.put("__op", "d".equals(op) ? 1 : 0);
            return data.toJSONString();
        }
    }
}
