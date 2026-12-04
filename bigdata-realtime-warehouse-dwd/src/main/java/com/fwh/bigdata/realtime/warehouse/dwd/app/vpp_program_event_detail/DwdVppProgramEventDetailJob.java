package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_event_detail;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.ShardedDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_event_detail.func.DeviceUnifyJoinFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.ShardedDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_event_detail.func.ProgramEventDimBroadcastFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * 【DWD 层】VPP 项目事件明细加工任务 —— 多流 JOIN 版本
 *
 * <h3>在数据流中的位置</h3>
 * 这是 DWD 层的核心任务之一，位于 ODS → DWD 的数据加工环节。
 * 消费 ODS 层的 CDC 原始数据，经过维表关联和字段加工后，输出事件明细宽表。
 * 输出数据同时写入 StarRocks（供直接查询）和 Kafka（供下游 DWS 层消费）。
 *
 * <h3>数据流详解</h3>
 * <pre>
 * Kafka: ods_hes_rds_program_event_unify_si (主流, CDC 格式)
 *   → 解析 CDC 消息，提取 data 部分，DELETE 从 before 提取并标记 _op=DELETE
 *   → 异步关联 StarRocks 维表 (ProgramEventDimJoinFunction):
 *       - dim_vpp_program_si: 项目信息（项目名、合作伙伴、电力公司等）
 *       - iot_gateway: 网关信息（时区、站点、地理位置等）
 *       - program_device_cap: 设备容量信息（额定功率、电池序列号等）
 *   → 流式 LEFT JOIN program_device_unify (DeviceUnifyJoinFunction):
 *       - 设备注册信息（州、设备ID、安装地址、注册时间等）
 *   → 时区转换: enroll_commit_time → enroll_commit_local_time
 *   → 非 DELETE 写入 StarRocks (Stream Load JSON)
 *   → DELETE 写入 StarRocksDeleteSink
 *   → 所有消息写入 Kafka（供下游 DWS 层消费）
 * </pre>
 */
public class DwdVppProgramEventDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdVppProgramEventDetailJob.class);
    private static final String GROUP_ID = "dwd_vpp_program_event_detail_group_0000003";

    public static void main(String[] args) throws Exception {
        new DwdVppProgramEventDetailJob().start("rt_ods_dwd_vpp_program_event_detail_si", args);
    }

    @Override
    @SuppressWarnings("deprecation")
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {

        // 1. 消费主流: program_event_unify（VPP 事件的 CDC 数据）
        // CDC 消息格式: {"op":"c/u/d", "data":{...}, "before":{...}}
        KafkaSource<String> eventSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, envConfig.getTopicOdsHesRdsProgramEventUnifySi(), GROUP_ID);
        SingleOutputStreamOperator<JSONObject> eventStream = env
                .fromSource(eventSource, WatermarkStrategy.noWatermarks(), "kafka-program-event-source")
                .uid("kafka-program-event-source")
                .filter(msg -> msg != null && !msg.isEmpty())
                .name("filter-nonempty-event").uid("filter-nonempty-event")
                .map(msg -> {
                    try {
                        JSONObject cdcMsg = JSONObject.parseObject(msg);
                        String op = cdcMsg.getString("op");
                        if ("d".equals(op)) {
                            // DELETE：从 before 中提取完整数据，标记 _op=DELETE
                            JSONObject data = cdcMsg.getJSONObject("before");
                            if (data == null) data = cdcMsg.getJSONObject("data");
                            if (data != null) data.put("_op", "DELETE");
                            return data;
                        }
                        return cdcMsg.getJSONObject("data");
                    } catch (Exception e) {
                        System.err.println("event-cdc JSON parse failed, skipping: " + msg);
                        return null;
                    }
                })
                .name("map-parse-event-cdc").uid("map-parse-event-cdc")
                .filter(Objects::nonNull)
                .name("parse-event-cdc").uid("parse-event-cdc");

        // 2. 消费 program_device_unify CDC（设备注册信息，用于流式 LEFT JOIN）
        KafkaSource<String> deviceUnifySource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, envConfig.getTopicOdsHesRdsProgramDeviceUnifySi(), GROUP_ID + "_device_unify");
        SingleOutputStreamOperator<JSONObject> deviceUnifyStream = env
                .fromSource(deviceUnifySource, WatermarkStrategy.noWatermarks(), "kafka-device-unify-source")
                .uid("kafka-device-unify-source")
                .filter(msg -> msg != null && !msg.isEmpty())
                .name("filter-nonempty-device-unify").uid("filter-nonempty-device-unify")
                .map(msg -> {
                    try {
                        JSONObject cdcMsg = JSONObject.parseObject(msg);
                        String op = cdcMsg.getString("op");
                        if ("d".equals(op)) return null;
                        return cdcMsg.getJSONObject("data");
                    } catch (Exception e) {
                        System.err.println("device-unify-cdc JSON parse failed, skipping: " + msg);
                        return null;
                    }
                })
                .name("map-parse-device-unify-cdc").uid("map-parse-device-unify-cdc")
                .filter(Objects::nonNull)
                .name("parse-device-unify-cdc").uid("parse-device-unify-cdc");

        // 3. 广播维表关联 (program_unify, iot_gateway, program_device_cap)
        // 旧方式（保留，如需回滚取消注释）：
        // DataStream<JSONObject> dimEnrichedStream = AsyncDataStream.unorderedWait(
        //         eventStream, new ProgramEventDimJoinFunction(envConfig), 60, TimeUnit.SECONDS, 20
        // ).name("dim-join-program-event");

        // 维表广播改为分片发射版，避免整表一次性 JSON 序列化导致 Source OOM。
        ProgramEventDimBroadcastFunction dimBroadcastFunc =
                new ProgramEventDimBroadcastFunction(envConfig);
        DataStream<String> dimRefreshStream = env
                .addSource(new ShardedDimBroadcastSource(
                        envConfig, dimBroadcastFunc.getTableConfigs(), 120_000L))
                .name("dim-program-event-refresh-source")
                .uid("dim-program-event-refresh-source")
                .setParallelism(1);

        BroadcastStream<String> broadcastDim =
                dimRefreshStream.broadcast(ShardedDimBroadcastFunction.DIM_STATE_DESC);

        DataStream<JSONObject> dimEnrichedStream = eventStream
                .connect(broadcastDim)
                .process(dimBroadcastFunc)
                .name("dim-broadcast-join-program-event")
                .uid("dim-broadcast-join-program-event");

        // 4. 流式 LEFT JOIN program_device_unify（设备注册信息）
        // key = program_unify_id:gateway_id
        DataStream<JSONObject> deviceJoinedStream = dimEnrichedStream
                .keyBy(d -> d.getLong("program_unify_id") + ":" + d.getString("gateway_id"))
                .connect(deviceUnifyStream.keyBy(d -> d.getLong("program_unify_id") + ":" + d.getString("gateway_id")))
                .process(new DeviceUnifyJoinFunction())
                .name("join-device-unify")
                .uid("join-device-unify");

        // 5. enroll_commit_local_time 时区转换
        DataStream<JSONObject> finalStream = deviceJoinedStream
                .map(new MapFunction<JSONObject, JSONObject>() {
                    @Override
                    public JSONObject map(JSONObject d) throws Exception {
                        String zone = d.getString("zone");
                        if (zone == null || zone.isEmpty()) zone = "America/New_York";
                        d.put("enroll_commit_local_time", convertTimezone(d.get("enroll_commit_time"), zone));
                        return d;
                    }
                }).name("enroll-time-convert").uid("enroll-time-convert");

        // 6. 写入 StarRocks（Stream Load JSON，统一走 __op 支持 upsert + delete）
        String sinkTable = envConfig.getStarrocksSinkTable("dwd_vpp_program_event_detail_si");

        finalStream
                .map(new MapFunction<JSONObject, String>() {
                    @Override
                    public String map(JSONObject value) {
                        JSONObject out = new JSONObject(value);
                        // __op: 0=upsert, 1=delete
                        out.put("__op", "DELETE".equals(value.getString("_op")) ? 1 : 0);
                        out.remove("_op");
                        return out.toJSONString();
                    }
                }).name("ToStreamLoad-" + sinkTable)
                .uid("to-stream-load-" + sinkTable)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, sinkTable))
                .name("StarRocks-" + sinkTable)
                .uid("starrocks-sink-" + sinkTable);

        // 7. 写入 Kafka（所有消息都写入，供下游 DWS 层消费）
        finalStream
                .map(new MapFunction<JSONObject, String>() {
                    @Override
                    public String map(JSONObject value) { return value.toJSONString(); }
                }).name("to-json-string")
                .uid("to-json-string-event-detail")
                .sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSink(envConfig, envConfig.getTopicDwdVppProgramEventDetailSi()))
                .name("sink-kafka")
                .uid("sink-kafka-event-detail");

        LOG.info("DwdVppProgramEventDetailJob 数据流构建完成");
    }

    /**
     * UTC 时间转换为指定时区的本地时间
     */
    private static String convertTimezone(Object utcTime, String zoneId) {
        if (utcTime == null) return null;
        try {
            java.time.ZoneId targetZone = java.time.ZoneId.of(zoneId);
            java.time.ZoneId utcZone = java.time.ZoneId.of("UTC");
            if (utcTime instanceof Long || utcTime instanceof Integer) {
                long millis = ((Number) utcTime).longValue();
                java.time.Instant instant = java.time.Instant.ofEpochMilli(millis);
                java.time.LocalDateTime localTime = java.time.LocalDateTime.ofInstant(instant, targetZone);
                return localTime.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            } else {
                String timeStr = utcTime.toString();
                java.time.LocalDateTime utcDateTime = java.time.LocalDateTime.parse(
                        timeStr, java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                java.time.ZonedDateTime zonedUtc = utcDateTime.atZone(utcZone);
                java.time.ZonedDateTime zonedLocal = zonedUtc.withZoneSameInstant(targetZone);
                return zonedLocal.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            }
        } catch (Exception e) {
            return utcTime.toString();
        }
    }
}
