package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_data;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_data.func.MasterDataRouterFunction;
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
 * DWD层 基础数据域明细任务
 * <p>
 * 基于设计文档：01 基础数据域-数仓分层模型设计（ODS / DWD / DWS / ADS）
 * <p>
 * 功能说明：
 * 1. 消费 ODS 层基础数据域 Topic，通过 Header 过滤多张源表
 * 2. 根据不同表路由到不同处理逻辑，生成对应 DWD 表
 * 3. 双写：StarRocks (PRIMARY KEY 模型) + Kafka (带 Header)
 * 4. 支持 INSERT/UPDATE/DELETE 全 CDC 操作
 * <p>
 * 输出表（7张）：
 * - dwd_master_data_geography_detail_si     - 地理维度明细宽表
 * - dwd_master_data_dict_detail_si          - 系统字典明细表
 * - dwd_master_data_menu_detail_si          - 菜单权限明细宽表
 * - dwd_master_data_message_detail_si       - 消息明细宽表
 * - dwd_master_data_syslog_detail_si        - 系统日志明细事实表
 * - dwd_master_data_ter_push_detail_si      - 终端推送消息明细宽表
 * - dwd_master_data_compliance_detail_si    - 并网合规明细宽表
 * <p>
 * ODS 源表映射：
 * - world_provinces + world_countries      -> dwd_master_data_geography_detail_si
 * - sys_dict_data                          -> dwd_master_data_dict_detail_si
 * - man_menu (自关联)                       -> dwd_master_data_menu_detail_si
 * - message_user + message                 -> dwd_master_data_message_detail_si
 * - sys_log                                -> dwd_master_data_syslog_detail_si
 * - ter_push_message                       -> dwd_master_data_ter_push_detail_si
 * - grid_compliance + template             -> dwd_master_data_compliance_detail_si
 */
public class DwdMasterDataDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdMasterDataDetailJob.class);

    /** 消费者组 */
    private static final String GROUP_ID = "dwd_master_data_detail_group_0002";

    /** ODS 层源表名称列表 */
    private static final Set<String> SOURCE_TABLES = new HashSet<>(Arrays.asList(
            // 地理维度 - [修改] 以城市为粒度，新增world_cities
            "home_energy_storage_server.world_cities",
            "home_energy_storage_server.world_provinces",
            "home_energy_storage_server.world_countries",
            // 系统字典
            "home_energy_storage_server.sys_dict_data",
            // 菜单权限
            "home_energy_storage_server.man_menu",
            // 消息
            "home_energy_storage_server.message_user",
            "home_energy_storage_server.message",
            // 系统日志
            "home_energy_storage_server.sys_log",
            // 终端推送
            "home_energy_storage_server.ter_push_message",
            // 并网合规 - [修改] 数据源改为grid_compliance_template
            "home_energy_storage_server.grid_compliance_template",
            // [新增] 合规模板参数明细
            "home_energy_storage_server.grid_compliance_template_detail",
            "home_energy_storage_server.grid_compliance_template_para_unit",
            // [新增] 设备合规配置（用于统计使用设备数）
            "home_energy_storage_server.iot_gateway_property_compliance",
            // 终端事件记录（用于DWS event_agg）
            "home_energy_storage_server.terminal_event_record"
    ));

    /** DWD 层目标表名 */
    public static final String DWD_TABLE_GEOGRAPHY = "dwd_master_data_geography_detail_si";
    public static final String DWD_TABLE_DICT = "dwd_master_data_dict_detail_si";
    public static final String DWD_TABLE_MENU = "dwd_master_data_menu_detail_si";
    public static final String DWD_TABLE_MESSAGE = "dwd_master_data_message_detail_si";
    public static final String DWD_TABLE_SYSLOG = "dwd_master_data_syslog_detail_si";
    public static final String DWD_TABLE_TER_PUSH = "dwd_master_data_ter_push_detail_si";
    public static final String DWD_TABLE_COMPLIANCE = "dwd_master_data_compliance_detail_si";
    public static final String DWD_TABLE_EVENT = "dwd_master_data_event_detail_si";
    // [新增] 合规模板参数明细表
    public static final String DWD_TABLE_COMPLIANCE_PARAM = "dwd_master_data_compliance_param_detail_si";

    /** 侧输出标签定义 */
    public static final OutputTag<String> TAG_GEOGRAPHY = new OutputTag<String>("geography") {};
    public static final OutputTag<String> TAG_DICT = new OutputTag<String>("dict") {};
    public static final OutputTag<String> TAG_MENU = new OutputTag<String>("menu") {};
    public static final OutputTag<String> TAG_MESSAGE = new OutputTag<String>("message") {};
    public static final OutputTag<String> TAG_SYSLOG = new OutputTag<String>("syslog") {};
    public static final OutputTag<String> TAG_TER_PUSH = new OutputTag<String>("ter-push") {};
    public static final OutputTag<String> TAG_COMPLIANCE = new OutputTag<String>("compliance") {};
    public static final OutputTag<String> TAG_EVENT = new OutputTag<String>("event") {};
    // [新增] 合规模板参数明细标签
    public static final OutputTag<String> TAG_COMPLIANCE_PARAM = new OutputTag<String>("compliance-param") {};

    public static void main(String[] args) throws Exception {
        new DwdMasterDataDetailJob().start("DWD-MasterData-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting DWD MasterData Detail Job (7 target tables)");
        LOG.info("ODS Source: bigdata_ods_master with Header filter for {} tables", SOURCE_TABLES.size());

        // ========== 1. 创建 ODS Kafka Source ==========
        KafkaSource<Tuple2<String, String>> odsSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilterAndSourceTag(
                envConfig,
                FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID,
                SOURCE_TABLES);

        DataStreamSource<Tuple2<String, String>> odsStream = env.fromSource(
                odsSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-DWD-MasterData");

        // ========== 2. 路由处理 ==========
        // 使用 keyBy(f0) 按源表名分组，以支持 KeyedProcessFunction 的 KeyedState
        SingleOutputStreamOperator<String> routedStream = odsStream
                .keyBy(tuple -> tuple.f0)
                .process(new MasterDataRouterFunction(envConfig))
                .name("Route-DWD-MasterData");

        // ========== 3. 分流输出 ==========

        // 3.1 地理维度明细宽表
        DataStream<String> geographyStream = routedStream.getSideOutput(TAG_GEOGRAPHY);
        sinkToStarRocksAndKafka(geographyStream, envConfig, DWD_TABLE_GEOGRAPHY);

        // 3.2 系统字典明细表
        DataStream<String> dictStream = routedStream.getSideOutput(TAG_DICT);
        sinkToStarRocksAndKafka(dictStream, envConfig, DWD_TABLE_DICT);

        // 3.3 菜单权限明细宽表
        DataStream<String> menuStream = routedStream.getSideOutput(TAG_MENU);
        sinkToStarRocksAndKafka(menuStream, envConfig, DWD_TABLE_MENU);

        // 3.4 消息明细宽表
        DataStream<String> messageStream = routedStream.getSideOutput(TAG_MESSAGE);
        sinkToStarRocksAndKafka(messageStream, envConfig, DWD_TABLE_MESSAGE);

        // 3.5 系统日志明细事实表
        DataStream<String> syslogStream = routedStream.getSideOutput(TAG_SYSLOG);
        sinkToStarRocksAndKafka(syslogStream, envConfig, DWD_TABLE_SYSLOG);

        // 3.6 终端推送消息明细宽表
        DataStream<String> terPushStream = routedStream.getSideOutput(TAG_TER_PUSH);
        sinkToStarRocksAndKafka(terPushStream, envConfig, DWD_TABLE_TER_PUSH);

        // 3.7 并网合规明细宽表
        DataStream<String> complianceStream = routedStream.getSideOutput(TAG_COMPLIANCE);
        sinkToStarRocksAndKafka(complianceStream, envConfig, DWD_TABLE_COMPLIANCE);

        // 3.8 终端事件明细表（用于DWS event_agg）
        DataStream<String> eventStream = routedStream.getSideOutput(TAG_EVENT);
        sinkToStarRocksAndKafka(eventStream, envConfig, DWD_TABLE_EVENT);

        // 3.9 [新增] 合规模板参数明细表
        DataStream<String> complianceParamStream = routedStream.getSideOutput(TAG_COMPLIANCE_PARAM);
        sinkToStarRocksAndKafka(complianceParamStream, envConfig, DWD_TABLE_COMPLIANCE_PARAM);

        LOG.info("DWD MasterData Job configured successfully with 9 target tables");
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
                        FlinkKafkaConnectorUtils.TOPIC_DWD_MASTER,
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
