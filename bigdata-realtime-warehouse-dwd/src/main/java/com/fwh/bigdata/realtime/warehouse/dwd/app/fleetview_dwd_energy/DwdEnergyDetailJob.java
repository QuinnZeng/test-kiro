package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_energy;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_energy.func.EnergyRouterFunction;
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
 * DWD层 能源域明细任务
 * <p>
 * 基于设计文档：01 能源域-数仓分层模型设计（ODS / DWD / DWS / ADS）
 * <p>
 * 功能说明：
 * 1. 消费 ODS 层能源域 Topic，通过 Header 过滤多张源表
 * 2. 根据不同表路由到不同处理逻辑，生成对应 DWD 表
 * 3. 双写：StarRocks (PRIMARY KEY 模型) + Kafka (带 Header)
 * 4. 支持 INSERT/UPDATE/DELETE 全 CDC 操作
 * <p>
 * 输出表（6张）：
 * - dwd_energy_tou_setting_detail_si        - 设备TOU配置明细宽表
 * - dwd_energy_price_strategy_detail_si     - 设备电价策略明细表
 * - dwd_energy_day_power_detail_si          - 设备日功率明细表
 * - dwd_energy_offline_record_detail_si     - 设备离线记录明细表
 * - dwd_energy_tou_dispatch_log_detail_si   - TOU调度日志明细表
 * - dwd_energy_tou_lib_review_detail_si     - 用户TOU模板审核明细表
 * <p>
 * ODS 源表映射：
 * - iot_tou_setting + advance/ai/extra/sdcp子表 + 维表 -> dwd_energy_tou_setting_detail_si
 * - iot_gateway_price_strategy              -> dwd_energy_price_strategy_detail_si
 * - dwd_device_power_detail_si(已有DWD表)   -> dwd_energy_day_power_detail_si
 * - iot_gateway_offline_record              -> dwd_energy_offline_record_detail_si
 * - iot_tou_e_dispatch_log                  -> dwd_energy_tou_dispatch_log_detail_si
 * - iot_tou_setting_lib_review              -> dwd_energy_tou_lib_review_detail_si
 */
public class DwdEnergyDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdEnergyDetailJob.class);

    /** 消费者组 */
    private static final String GROUP_ID = "dwd_energy_detail_group_0002";

    /** ODS Energy Topic 源表名称列表 */
    private static final Set<String> SOURCE_TABLES_ENERGY = new HashSet<>(Arrays.asList(
            // TOU配置主表及子表
            "home_energy_storage_server.iot_tou_setting",
            "home_energy_storage_server.iot_tou_setting_advance",
            "home_energy_storage_server.iot_tou_setting_ai",
            "home_energy_storage_server.iot_tou_setting_extra",
            "home_energy_storage_server.iot_tou_setting_sdcp",
            // 维表
            "home_energy_storage_server.iot_electric_company",
            "home_energy_storage_server.iot_tou_system_template",
            // 新增：运行模式表（用于获取grid_charge_en和SOC配置）
            "home_energy_storage_server.iot_gateway_property_mode",
            // 电价策略
            "home_energy_storage_server.iot_gateway_price_strategy",
            // 离线记录
            "home_energy_storage_server.iot_gateway_offline_record",
            // TOU调度日志
            "home_energy_storage_server.iot_tou_e_dispatch_log",
            // TOU模板审核
            "home_energy_storage_server.iot_tou_setting_lib_review",
            // [新增] TOU策略相关表（用于 dwd_energy_tou_strategy_detail_si）
            // 旧模板路径
            "home_energy_storage_server.iot_tou_template_strategy",
            "home_energy_storage_server.iot_tou_template_strategy_detail",
            // 新模板路径
            "home_energy_storage_server.iot_tou_new_template",
            "home_energy_storage_server.iot_tou_new_template_strategy",
            "home_energy_storage_server.iot_tou_new_template_strategy_detail"
    ));

    /** ODS Device Topic 源表名称列表 (用于 iot_gateway 触发日功率查询) */
    private static final Set<String> SOURCE_TABLES_DEVICE = new HashSet<>(Arrays.asList(
            "home_energy_storage_server.iot_gateway"
    ));

    /** DWD 层目标表名 */
    public static final String DWD_TABLE_TOU_SETTING = "dwd_energy_tou_setting_detail_si";
    public static final String DWD_TABLE_PRICE_STRATEGY = "dwd_energy_price_strategy_detail_si";
    public static final String DWD_TABLE_DAY_POWER = "dwd_energy_day_power_detail_si";
    public static final String DWD_TABLE_OFFLINE_RECORD = "dwd_energy_offline_record_detail_si";
    public static final String DWD_TABLE_DISPATCH_LOG = "dwd_energy_tou_dispatch_log_detail_si";
    public static final String DWD_TABLE_LIB_REVIEW = "dwd_energy_tou_lib_review_detail_si";
    // [新增] TOU策略明细宽表
    public static final String DWD_TABLE_TOU_STRATEGY = "dwd_energy_tou_strategy_detail_si";

    /** 侧输出标签定义 */
    public static final OutputTag<String> TAG_TOU_SETTING = new OutputTag<String>("tou-setting") {};
    public static final OutputTag<String> TAG_PRICE_STRATEGY = new OutputTag<String>("price-strategy") {};
    public static final OutputTag<String> TAG_DAY_POWER = new OutputTag<String>("day-power") {};
    public static final OutputTag<String> TAG_OFFLINE_RECORD = new OutputTag<String>("offline-record") {};
    public static final OutputTag<String> TAG_DISPATCH_LOG = new OutputTag<String>("dispatch-log") {};
    public static final OutputTag<String> TAG_LIB_REVIEW = new OutputTag<String>("lib-review") {};
    // [新增] TOU策略明细标签
    public static final OutputTag<String> TAG_TOU_STRATEGY = new OutputTag<String>("tou-strategy") {};

    public static void main(String[] args) throws Exception {
        new DwdEnergyDetailJob().start("DWD-Energy-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting DWD Energy Detail Job (6 target tables)");
        LOG.info("ODS Source: Energy Topic ({} tables) + Device Topic (iot_gateway for day_power trigger)", 
                SOURCE_TABLES_ENERGY.size());

        // ========== 1. 创建 ODS Kafka Source (Energy Topic) ==========
        KafkaSource<Tuple2<String, String>> odsEnergySource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilterAndSourceTag(
                envConfig,
                FlinkKafkaConnectorUtils.TOPIC_ODS_ENERGY,
                FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID,
                SOURCE_TABLES_ENERGY);

        DataStreamSource<Tuple2<String, String>> odsEnergyStream = env.fromSource(
                odsEnergySource,
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-DWD-Energy");

        // ========== 2. 创建 ODS Kafka Source (Device Topic - 仅 iot_gateway) ==========
        // iot_gateway 数据在 Device Topic，用于触发 dwd_energy_day_power_detail_si 的增量查询
        KafkaSource<Tuple2<String, String>> odsDeviceSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilterAndSourceTag(
                envConfig,
                FlinkKafkaConnectorUtils.TOPIC_ODS_DEVICE,
                FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID + "_device",  // 使用独立消费者组避免冲突
                SOURCE_TABLES_DEVICE);

        DataStreamSource<Tuple2<String, String>> odsDeviceStream = env.fromSource(
                odsDeviceSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-DWD-Device-Gateway");

        // ========== 3. 合并两个数据流 ==========
        DataStream<Tuple2<String, String>> unionStream = odsEnergyStream.union(odsDeviceStream);

        // ========== 4. 路由处理 ==========
        // 使用 keyBy 按 gateway_id 分组，以支持 KeyedProcessFunction 的 KeyedState
        SingleOutputStreamOperator<String> routedStream = unionStream
                .keyBy(tuple -> extractGatewayId(tuple))
                .process(new EnergyRouterFunction(envConfig))
                .name("Route-DWD-Energy");

        // ========== 5. 分流输出 ==========

        // 5.1 设备TOU配置明细宽表
        DataStream<String> touSettingStream = routedStream.getSideOutput(TAG_TOU_SETTING);
        sinkToStarRocksAndKafka(touSettingStream, envConfig, DWD_TABLE_TOU_SETTING);

        // 5.2 设备电价策略明细表
        DataStream<String> priceStrategyStream = routedStream.getSideOutput(TAG_PRICE_STRATEGY);
        sinkToStarRocksAndKafka(priceStrategyStream, envConfig, DWD_TABLE_PRICE_STRATEGY);

        // 5.3 设备日功率明细表 (由 iot_gateway 消息触发增量查询，带节流)
        // 注意：冷启动全量加载请单独运行 DayPowerColdStartJob
        DataStream<String> dayPowerStream = routedStream.getSideOutput(TAG_DAY_POWER);
        sinkToStarRocksAndKafka(dayPowerStream, envConfig, DWD_TABLE_DAY_POWER);

        // 5.4 设备离线记录明细表
        DataStream<String> offlineRecordStream = routedStream.getSideOutput(TAG_OFFLINE_RECORD);
        sinkToStarRocksAndKafka(offlineRecordStream, envConfig, DWD_TABLE_OFFLINE_RECORD);

        // 5.5 TOU调度日志明细表
        DataStream<String> dispatchLogStream = routedStream.getSideOutput(TAG_DISPATCH_LOG);
        sinkToStarRocksAndKafka(dispatchLogStream, envConfig, DWD_TABLE_DISPATCH_LOG);

        // 5.6 用户TOU模板审核明细表
        DataStream<String> libReviewStream = routedStream.getSideOutput(TAG_LIB_REVIEW);
        sinkToStarRocksAndKafka(libReviewStream, envConfig, DWD_TABLE_LIB_REVIEW);

        // 5.7 [新增] TOU策略明细宽表（新旧模板UNION ALL）
        DataStream<String> touStrategyStream = routedStream.getSideOutput(TAG_TOU_STRATEGY);
        sinkToStarRocksAndKafka(touStrategyStream, envConfig, DWD_TABLE_TOU_STRATEGY);

        LOG.info("DWD Energy Job configured successfully with 7 target tables");
    }

    /**
     * 从 CDC 消息中提取 gateway_id 用于 keyBy
     * 不同表的 key 字段不同: 
     * - tou_setting/advance/ai/extra/sdcp 用 gateway_id
     * - iot_gateway 用 id (主键)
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
            
            // 维表使用 id 作为 key
            if (sourceName.contains("iot_electric_company") || sourceName.contains("iot_tou_system_template")) {
                Long id = data.getLong("id");
                return id != null ? "dim_" + id : "unknown";
            }
            
            // iot_gateway 表使用 id 作为 gateway_id
            if (sourceName.contains("iot_gateway") && !sourceName.contains("iot_gateway_")) {
                String id = data.getString("id");
                return id != null ? id : "unknown";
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
                        FlinkKafkaConnectorUtils.TOPIC_DWD_ENERGY,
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
