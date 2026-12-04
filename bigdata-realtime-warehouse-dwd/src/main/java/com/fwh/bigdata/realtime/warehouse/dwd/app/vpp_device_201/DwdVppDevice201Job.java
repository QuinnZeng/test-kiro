package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_device_201;

import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_device_201.func.DwdLogFilterFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 日志过滤 Job（重构版）：
 * 主流：消费 Log_Topic，筛选 cmdType=201 且 equipNo 在广播状态中的数据
 * 广播流：消费 ods_hes_rds_program_device_unify_si，缓存 gateway_id
 * 输出：写入 Kafka dwd_vpp_device_201_si topic
 */
public class DwdVppDevice201Job extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdVppDevice201Job.class);

    public static void main(String[] args) throws Exception {
        new DwdVppDevice201Job().start("DWD-Log-Filter-201", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String logTopic = envConfig.getTopicBigdataProtocol201Flat();
        String broadcastTopic = envConfig.getTopicOdsHesRdsProgramDeviceUnifySi();
        String sinkTopic = envConfig.getTopicDwdVppDevice201Si();

        LOG.info("启动 DWD Log Filter 201 作业, logTopic={}, broadcastTopic={}, sinkTopic={}", logTopic, broadcastTopic, sinkTopic);

        // 1. 主流：消费 Log_Topic
        KafkaSource<String> logSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, logTopic, "dwd_vpp_device_201_log_group_0000003");
        DataStreamSource<String> logStream = env.fromSource(
                logSource, WatermarkStrategy.noWatermarks(), "Kafka-" + logTopic);
        LOG.info("已创建 Log Kafka Source: topic={}, groupId={}", logTopic, "dwd_vpp_device_201_log_group_0000003");

        // 2. 广播流：消费 ods_hes_rds_program_device_unify_si，缓存 gateway_id
        KafkaSource<String> broadcastSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, broadcastTopic, "dwd_vpp_device_201_broadcast_group_0000003");
        DataStreamSource<String> broadcastStream = env.fromSource(
                broadcastSource, WatermarkStrategy.noWatermarks(), "Kafka-" + broadcastTopic);
        LOG.info("已创建 Broadcast Kafka Source: topic={}, groupId={}", broadcastTopic, "dwd-log-broadcast-consumer");

        // 3. 广播状态描述符
        MapStateDescriptor<String, Boolean> gatewayStateDesc = new MapStateDescriptor<>(
                "gateway-state", Types.STRING, Types.BOOLEAN);

        // 4. 广播流 connect 主流
        BroadcastStream<String> broadcastGatewayStream = broadcastStream.broadcast(gatewayStateDesc);
        SingleOutputStreamOperator<String> filteredStream = logStream
                .connect(broadcastGatewayStream)
                .process(new DwdLogFilterFunction(gatewayStateDesc))
                .name("DWD-Log-Filter-201");

        // 5. 写入 Kafka dwd_vpp_device_201_si
        filteredStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSink(envConfig, sinkTopic))
                .name("Kafka-" + sinkTopic);
        LOG.info("已配置 Kafka Sink: topic={}", sinkTopic);

        filteredStream.print("DWD-Log-201");
    }
}
