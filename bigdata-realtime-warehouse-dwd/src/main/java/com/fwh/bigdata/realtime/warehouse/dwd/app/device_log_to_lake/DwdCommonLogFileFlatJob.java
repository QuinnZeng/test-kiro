package com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake;

import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.GlobalAnalyzeConstantConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicDim;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DynamicDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.DynamicDimDeserialization;
import com.fwh.bigdata.realtime.warehouse.common.starrocks.StarRocksDynamicSinkFunction;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.KafkaUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.bean.MqttWithConfig;
import com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.func.DwdLogFileFlatProcessFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.func.DwdLogFlatConfigSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.func.LogWithConfigBroadcastFunction;
import com.starrocks.connector.flink.table.data.DefaultStarRocksRowData;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;

import static org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.earliest;
import static org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer.latest;

/**
 * 通用日志数据打平服务（特别针对那些上传数据文件的协议，比如202、213等，其数据在s3上的文件里）
 *
 * @author soren.huang
 */
public class DwdCommonLogFileFlatJob extends BaseFlinkApp implements Serializable {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCommonLogFileFlatJob.class);

    private static final String APP_NAME = "DwdCommonLogFileFlatJob";

    private static final String CONFIG_TABLE = "dwd_device_log_file_flat_config";

    public static void main(String[] args) throws Exception {
        new DwdCommonLogFileFlatJob().start(APP_NAME, args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String logTopic = envConfig.getStr("kafka.topic.log_topic", "Log_Topic");
        String gatewayTopic = envConfig.getStr("kafka.topic.gateway_topic", "ods_hes_rds_iot_gateway_si");
        Integer sp = envConfig.getInt("flink.read.parallelism", 2);
        Integer wp = envConfig.getInt("flink.write.parallelism", 1);
        String offsetsInitializer = envConfig.getStr("log.topic.offsets.initializer", "latest");
        Boolean fixOpenAllFlag = envConfig.getBool("fix.open.all.flag", true);
        String fixDataProtocolVer = envConfig.getStr("fix.data.protocol.ver", "");
        String bucketName = envConfig.getStr("aws.s3.bucketname", "");
        String sqsRegionName = envConfig.getStr("aws.sqs.region", "");
        String localTempPath = envConfig.getStr("aws.local.temp-url", "");
        GlobalAnalyzeConstantConfig constantConfig = new GlobalAnalyzeConstantConfig(fixOpenAllFlag, fixDataProtocolVer,
                bucketName, sqsRegionName, localTempPath);

        LOG.info("启动设备协议日志（带文件）通用打平作业");

        // 主流：消费 Log_Topic
        OffsetsInitializer oi = "earliest".equals(offsetsInitializer) ? earliest() : latest();
        KafkaSource<String> logSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, logTopic, APP_NAME + "_group", oi);
        DataStreamSource<String> logStream = env.fromSource(
                        logSource, WatermarkStrategy.noWatermarks(), "kafka-" + logTopic)
                .setParallelism(sp);

        // 辅流：gateway CDC流
        KafkaSource<DynamicDim> gatewaySource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, gatewayTopic, APP_NAME + "_group", latest(),
                new DynamicDimDeserialization("iot_gateway", "id, zone_info", "id"));
        DataStreamSource<DynamicDim> gatewayStream = env.fromSource(
                        gatewaySource, WatermarkStrategy.noWatermarks(), "kafka-" + gatewayTopic)
                .setParallelism(1);

        // 定期（2分钟）获取打平配置
        DataStream<DynamicDim> configStream = env
                .addSource(new DwdLogFlatConfigSource(envConfig, CONFIG_TABLE, 120_000L))
                .setParallelism(1).name("config-source").uid("config-source");

        // 广播关联gateway信息（含时区信息）等数据
        LogWithConfigBroadcastFunction dimFunc = new LogWithConfigBroadcastFunction(envConfig, CONFIG_TABLE);
        BroadcastStream<DynamicDim> broadcastDim =
                gatewayStream.union(configStream).broadcast(DynamicDimBroadcastFunction.DIM_STATE_DESC);
        SingleOutputStreamOperator<MqttWithConfig> enrichedStream = logStream
                .connect(broadcastDim)
                .process(dimFunc)
                .setParallelism(1).name("broadcast-join-dim").uid("broadcast-join-dim");

        // 打平
        OutputTag<ProducerRecord<byte[], byte[]>> kafkaDataTag = new OutputTag<>("tag-kafka-data"){};
        SingleOutputStreamOperator<DefaultStarRocksRowData> flattedStream = enrichedStream
                .process(new DwdLogFileFlatProcessFunction(kafkaDataTag, constantConfig))
                .setParallelism(sp).name("flat-process").uid("flat-process");

        // sink到starrocks
        flattedStream.addSink(new StarRocksDynamicSinkFunction(envConfig))
                .setParallelism(wp).name("sink-to-starrocks").uid("sink-to-starrocks");

        // sink到Kafka
        flattedStream.getSideOutput(kafkaDataTag)
                .sinkTo(KafkaUtils.getDynamicKafkaSink(envConfig))
                .setParallelism(Math.max(wp - 1, 1)).name("sink-to-kafka").uid("sink-to-kafka");
    }
}
