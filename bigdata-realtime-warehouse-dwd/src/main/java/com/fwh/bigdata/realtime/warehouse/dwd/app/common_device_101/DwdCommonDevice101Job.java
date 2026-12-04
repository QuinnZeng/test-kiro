package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_101;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.BizUtil;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_101.bean.Device101;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.sql.Timestamp;
import java.util.Collections;
import java.util.List;

/**
 * DWD 101设备日志提取 Job：
 * 主流：消费 Log_Topic，筛选 cmdType=101
 */
public class DwdCommonDevice101Job extends BaseFlinkApp {

    private static final String APP_NAME = "DwdCommonDevice101Job";

    public static void main(String[] args) throws Exception {
        new DwdCommonDevice101Job().start(APP_NAME, args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String logTopic = envConfig.getStr("kafka.topic.log_topic", "Log_Topic");
        Integer sp = envConfig.getInt("flink.read.parallelism", 2);
        Integer wp = envConfig.getInt("flink.write.parallelism", 1);
        String sinkTable = envConfig.getStr("flink.sink.table", "");

        // 消费总topic
        KafkaSource<String> logSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, logTopic, APP_NAME + "_group", OffsetsInitializer.earliest());
        DataStreamSource<String> logStream = env.fromSource(
                        logSource, WatermarkStrategy.noWatermarks(), "kafka-" + logTopic)
                .setParallelism(sp);

        // 过滤和解析101数据
        List<Integer> expectedTypes = Collections.singletonList(101);
        SingleOutputStreamOperator<String> filteredStream = logStream
                .flatMap((FlatMapFunction<String, String>) (s, collector) -> {
                    Mqtt mqtt = BizUtil.jsonToMqtt(s, expectedTypes);
                    if (mqtt == null) {
                        return;
                    }
                    if (mqtt.getCmdType() == 101) {
                        JSONObject dataArea = JSON.parseObject(mqtt.getDataArea());
                        Device101 bean = new Device101();
                        bean.setGatewayId(mqtt.getEquipNo());
                        bean.setTimeStamp(mqtt.getTimeStamp());
                        bean.setUtcTime(new Timestamp(mqtt.getTimeStamp() * 1000));

                        Long loginTs = dataArea.getLong("timeStamp");
                        Timestamp loginUtcTime = new Timestamp(loginTs * 1000);
                        bean.setLoginTs(loginTs);
                        bean.setLoginUtcTime(loginUtcTime);
                        bean.setDt(DateUtils.format(loginUtcTime, "yyyy-MM-dd"));
                        bean.setIbgSn(dataArea.getString("IBG_SN"));
                        bean.setDeviceType(dataArea.getInteger("deviceType"));
                        bean.setProtocolVer(dataArea.getString("protocolVer"));
                        bean.setSysHdVersion(dataArea.getInteger("SysHdVersion"));
                        bean.setDeviceVer(dataArea.getInteger("deviceVer"));
                        bean.setDataTableVer(dataArea.getInteger("dataTableVer"));

                        String json = JSON.toJSONString(bean);
                        collector.collect(json);
                    }
                })
                .returns(Types.STRING)
                .setParallelism(sp).name("filter-101").uid("filter-101");

        // TODO 写kafka topic

        // 写starrocks表
        filteredStream
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, sinkTable))
                .setParallelism(wp).name("starRocks-" + sinkTable).uid("starRocks-" + sinkTable);
    }
}
