package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_device_238;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_device_238.func.Dwd238GatewayDimBroadcastFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 【DWD 层】设备 238 数据处理 Job
 * <p>
 * 消费 Log_Topic，过滤 cmdType=238，
 * 广播关联 iot_gateway 获取 zone_info 做时区转换，
 * 双写 Kafka (dwd_vpp_device_238_si) + StarRocks (dwd_vpp_device_238_si)
 */
public class DwdVppDevice238Job extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdVppDevice238Job.class);
    private static final String GROUP_ID = "dwd_vpp_device_238_group_0000003";

    public static void main(String[] args) throws Exception {
        new DwdVppDevice238Job().start("DWD-VPP-Device-238", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String logTopic = envConfig.getTopicLogTopic();
        String sinkTopic = envConfig.getTopicDwdVppDevice238Si();
        String sinkTable = envConfig.getStarrocksSinkTable("dwd_vpp_device_238_si");

        LOG.info("启动 DWD Device 238 作业, logTopic={}, sinkTopic={}, sinkTable={}", logTopic, sinkTopic, sinkTable);

        // 1. 消费 Log_Topic，过滤 cmdType=238
        KafkaSource<String> logSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, logTopic, GROUP_ID);
        SingleOutputStreamOperator<JSONObject> data238Stream = env
                .fromSource(logSource, WatermarkStrategy.noWatermarks(), "Kafka-" + logTopic)
                .filter(msg -> msg != null && !msg.isEmpty())
                .map(new MapFunction<String, JSONObject>() {
                    @Override
                    public JSONObject map(String s) {
                        try { return JSON.parseObject(s); }
                        catch (Exception e) { return null; }
                    }
                })
                .filter(d -> d != null && Integer.valueOf(238).equals(d.getInteger("cmdType")))
                .map(new MapFunction<JSONObject, JSONObject>() {
                    @Override
                    public JSONObject map(JSONObject d) {
                        // 统一字段名: equipNo → gateway_id
                        d.put("gateway_id", d.getString("equipNo"));
                        return d;
                    }
                })
                .filter(d -> d.getString("gateway_id") != null && !d.getString("gateway_id").isEmpty())
                .name("filter-parse-238");

        // 2. 广播关联 iot_gateway 维表 (zone_info)
        Dwd238GatewayDimBroadcastFunction dimFunc = new Dwd238GatewayDimBroadcastFunction(envConfig);
        DataStream<String> dimRefreshStream = env
                .addSource(new DimBroadcastSource(envConfig, dimFunc.getTableConfigs(), 120_000L))
                .name("dim-iot-gateway-refresh-source")
                .setParallelism(1);

        BroadcastStream<String> broadcastDim =
                dimRefreshStream.broadcast(DimBroadcastFunction.DIM_STATE_DESC);

        SingleOutputStreamOperator<JSONObject> enrichedStream = data238Stream
                .connect(broadcastDim)
                .process(dimFunc)
                .name("dim-broadcast-join-iot-gateway");

        // 3. 输出到 Kafka
        SingleOutputStreamOperator<String> jsonStream = enrichedStream
                .map(new MapFunction<JSONObject, String>() {
                    @Override
                    public String map(JSONObject value) { return value.toJSONString(); }
                })
                .name("to-json-string");

        jsonStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSink(envConfig, sinkTopic))
                .name("Kafka-" + sinkTopic);

        // 4. 输出到 StarRocks
        SingleOutputStreamOperator<String> starrocksStream = enrichedStream
                .map(new MapFunction<JSONObject, String>() {
                    @Override
                    public String map(JSONObject value) {
                        // 转为 StarRocks 表字段名（主键: gateway_id, device_time）
                        JSONObject row = new JSONObject();
                        row.put("gateway_id", value.getString("gatewayId"));
                        row.put("device_time", value.getString("deviceTime"));
                        row.put("device_utc_time", value.getString("utcTime") != null
                                ? value.getString("utcTime").replace("T", " ") : null);
                        row.put("process_time", value.getString("processTime"));
                        row.put("soc", value.getDouble("soc"));
                        row.put("p_fhp", value.getDouble("pFhp"));
                        row.put("bat_freq", value.getDouble("batFreq"));
                        return row.toJSONString();
                    }
                })
                .name("to-starrocks-json");

        starrocksStream.addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, sinkTable))
                .name("StarRocks-" + sinkTable);

        LOG.info("DwdVppDevice238Job data flow built");
    }
}
