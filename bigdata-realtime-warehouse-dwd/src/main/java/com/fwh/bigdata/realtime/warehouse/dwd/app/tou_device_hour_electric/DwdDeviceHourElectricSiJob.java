package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric;

import com.alibaba.fastjson.JSON;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean.Flat201;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.func.DeviceHourElectricProcessFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * 实时计算小时电量
 *
 * @author soren.huang
 */
public class DwdDeviceHourElectricSiJob extends BaseFlinkApp {

    private static final Logger logger = LoggerFactory.getLogger(DwdDeviceHourElectricSiJob.class);

    private static final String APP_NAME = "DwdDeviceHourElectricSiJob";

    public static void main(String[] args) throws Exception {
        new DwdDeviceHourElectricSiJob().start(APP_NAME, args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String logTopic = envConfig.getStr("kafka.topic.log_topic", "");
        Integer sp = envConfig.getInt("flink.read.parallelism", 2);
        Integer wp = envConfig.getInt("flink.write.parallelism", 1);
        String sinkTable = envConfig.getStr("sink.table", "");

        // 主流：消费 Log_Topic
        KafkaSource<String> logSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, logTopic, APP_NAME + "_group", OffsetsInitializer.earliest());
        DataStreamSource<String> logStream = env.fromSource(
                        logSource, WatermarkStrategy.noWatermarks(), "kafka-" + logTopic)
                .setParallelism(sp);

        SingleOutputStreamOperator<Flat201> parsedStream = logStream.map((MapFunction<String, Flat201>)
                        s -> JSON.parseObject(s, Flat201.class))
                .returns(Flat201.class)
                .setParallelism(sp).uid("parse-map").name("parse-map");

        SingleOutputStreamOperator<String> processedStream = parsedStream.keyBy(Flat201::getGatewayId)
                .process(new DeviceHourElectricProcessFunction())
                .setParallelism(sp).uid("process-max").name("process-max");

//        SingleOutputStreamOperator<HourEnergyResult> reducedSteam = processedStream
//                .keyBy(HourEnergyResult::getGatewayId)
//                .window(TumblingProcessingTimeWindows.of(Duration.ofMinutes(1)))
//                .reduce(new LatestHourEnergyReduceFunction())
//                .setParallelism(sp).uid("win-reduce").name("win-reduce");
//
//        SingleOutputStreamOperator<String> jsonStream = reducedSteam.map(JSON::toJSONString)
//                .returns(String.class)
//                .setParallelism(sp).uid("to-json").name("to-json");

        Map<String, String> props = new HashMap<>();
        props.put("sink.semantic", "at-least-once");
        props.put("sink.buffer-flush.interval-ms", "5000");
        props.put("sink.properties.merge_condition", "update_time");
        processedStream.addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, sinkTable, props))
                .setParallelism(wp)
                .name("StarRocks-" + sinkTable);
    }
}
