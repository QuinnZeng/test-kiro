package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate;

import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.func.GatewayIdExtractFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.func.NemRateProcessFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.func.StepTariffRateProcessFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.func.TariffRateProcessFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.init.NemFullInitializer;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.init.StepTariffFullInitializer;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.init.TariffFullInitializer;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * 【DWD 层】TOU 电价实时 ETL Job
 * <p>
 * 三条链路：
 * 1. tariff 链路：iot_tou_setting / iot_gateway_property_mode 设备变更
 *    → GatewayIdExtractFunction（emit gatewayId|DIRECT）
 *    → TariffRateProcessFunction → dim_device_tariff_rate_range_hi
 * 2. nem 链路：schedule_bundled_rates 变更 → dim_device_nem_tariff_rate_hi
 * 3. step 链路：复用 tariffKeyStream（设备入口），过滤 DIRECT 路径提取 gatewayId
 *    → StepTariffRateProcessFunction → dim_device_step_tariff_price_rate_hi
 * <p>
 * 设计说明：
 * - 只监听设备入口 topic（iot_tou_setting / iot_gateway_property_mode），
 *   业务确认不通过模板变更触发重算，模板相关 topic 不再监听。
 * - onTimer 里直接查 StarRocks 维表（单设备，数据量小，约 200ms），
 *   不使用广播流内存缓存，避免大数据量序列化导致 OOM。
 * - max.poll.records=100 限流，积压消费时给 checkpoint 留出穿越窗口。
 */
public class DwdTouTariffRateJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdTouTariffRateJob.class);
    private static final String GROUP_ID = "dwd_tou_tariff_rate_group_0000003";

    public static void main(String[] args) throws Exception {
        new DwdTouTariffRateJob().start("DWD-TOU-Tariff-Rate", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {

        String tariffSinkTable = envConfig.getRawProps().getProperty(
                "starrocks.sink.table.tariff", "dim_device_tariff_rate_range_hi");
        String nemSinkTable = envConfig.getRawProps().getProperty(
                "starrocks.sink.table.nem", "dim_device_nem_tariff_rate_hi");
        String stepSinkTable = envConfig.getRawProps().getProperty(
                "starrocks.sink.table.step", "dim_device_step_tariff_price_rate_hi");

        // ==================== 0. 全量初始化（可选） ====================
        boolean fullInit = false;
        for (String arg : args) {
            if ("--full-init=true".equals(arg) || "full-init=true".equals(arg)) {
                fullInit = true;
                break;
            }
        }
        if (fullInit) {
            LOG.info("检测到 --full-init=true，开始全量初始化（TOU / NEM / 阶梯）...");
            new TariffFullInitializer(envConfig, tariffSinkTable).run();
            LOG.info("TOU 全量初始化完成");
            new NemFullInitializer(envConfig, nemSinkTable).run();
            LOG.info("NEM 全量初始化完成");
            new StepTariffFullInitializer(envConfig, stepSinkTable).run();
            LOG.info("阶梯电价全量初始化完成");
        } else {
            LOG.info("未传入 --full-init=true，跳过全量初始化，直接启动增量 Kafka 消费");
        }

        // ==================== Tariff 链路 topics ====================
        List<String> tariffTopics = Arrays.asList(
                envConfig.getRawProps().getProperty("kafka.topic.ods_hes_rds_iot_tou_setting_si",
                        "ods_hes_rds_iot_tou_setting_si"),
                envConfig.getRawProps().getProperty("kafka.topic.ods_hes_rds_iot_gateway_property_mode_si",
                        "ods_hes_rds_iot_gateway_property_mode_si")
        );

        String nemTopic = envConfig.getRawProps().getProperty(
                "kafka.topic.ods_hes_rds_schedule_bundled_rates_si",
                "ods_hes_rds_schedule_bundled_rates_si");

        LOG.info("启动增量作业, tariffTopics={}, nemTopic={}", tariffTopics, nemTopic);

        // ==================== 1. Tariff 链路 ====================
        DataStream<Tuple2<String, String>> tariffCdcStream = env
                .fromSource(
                        FlinkKafkaConnectorUtils.getIamKafkaSourceWithTopic(
                                envConfig, tariffTopics, GROUP_ID + "_tariff"),
                        WatermarkStrategy.noWatermarks(),
                        "Kafka-Tariff-CDC-Source"
                );

        SingleOutputStreamOperator<String> tariffKeyStream = tariffCdcStream
                .process(new GatewayIdExtractFunction(envConfig))
                .name("extract-tariff-key");

        SingleOutputStreamOperator<String> tariffResultStream = tariffKeyStream
                .keyBy(key -> key)
                .process(new TariffRateProcessFunction(envConfig, tariffSinkTable))
                .name("tariff-rate-batch-compute");

        tariffResultStream
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tariffSinkTable))
                .name("StarRocks-" + tariffSinkTable);

        // ==================== 2. NEM 链路 ====================
        DataStream<String> nemCdcStream = env
                .fromSource(
                        FlinkKafkaConnectorUtils.getIamKafkaSource(
                                envConfig, nemTopic, GROUP_ID + "_nem"),
                        WatermarkStrategy.noWatermarks(),
                        "Kafka-NEM-CDC-Source"
                );

        SingleOutputStreamOperator<String> nemResultStream = nemCdcStream
                .process(new NemRateProcessFunction())
                .name("nem-rate-transform");

        nemResultStream
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, nemSinkTable))
                .name("StarRocks-" + nemSinkTable);

        // ==================== 3. Step 阶梯电价链路 ====================
        // 复用 tariffKeyStream，过滤出设备直接变更（DIRECT 路径），提取 gatewayId 触发阶梯电价重算
        SingleOutputStreamOperator<String> stepGatewayIdStream = tariffKeyStream
                .filter(key -> key.endsWith("|" + GatewayIdExtractFunction.TYPE_DIRECT))
                .map(key -> key.substring(0, key.lastIndexOf("|")))
                .name("extract-step-gateway-id");

        SingleOutputStreamOperator<String> stepResultStream = stepGatewayIdStream
                .keyBy(gatewayId -> gatewayId)
                .process(new StepTariffRateProcessFunction(envConfig, stepSinkTable))
                .name("step-tariff-rate-compute");

        stepResultStream
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, stepSinkTable))
                .name("StarRocks-" + stepSinkTable);

        LOG.info("DwdTouTariffRateJob 三条链路全部启动");
    }
}
