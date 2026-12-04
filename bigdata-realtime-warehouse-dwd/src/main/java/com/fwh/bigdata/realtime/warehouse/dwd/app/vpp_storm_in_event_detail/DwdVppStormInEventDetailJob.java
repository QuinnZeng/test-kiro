package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.ShardedDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.func.ShardedDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_event_detail.func.DeviceUnifyJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func.ProgramEventUnifyJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func.StormAlertDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func.StormEventDimBroadcastFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * 【DWD 层】VPP 风暴事件明细加工任务 —— 多流 JOIN 版本
 *
 * <h3>在数据流中的位置</h3>
 * 这是 DWD 层的另一个核心任务，处理风暴（Storm）相关的事件数据。
 * 风暴事件是指在恶劣天气期间，电网要求 VPP 设备紧急响应的特殊事件。
 * 输出数据供 DWS 层消费，用于标记哪些事件是风暴触发的。
 *
 * <h3>数据流详解（三步维表关联：告警时间 → 时间重叠匹配 → 项目维表）</h3>
 * <pre>
 * Kafka: ods_hes_rds_iot_storm_merge_push_record_si (主流, CDC 格式)
 *   → 解析 CDC 消息，拆分 contain_ids（一条推送记录可能包含多个事件 ID）
 *   → 异步关联 storm_alert_info (StormAlertDimFunction):
 *       - 获取 onset/ends 作为 start_time/end_time
 *       - 获取 event_type（告警类型）
 *   → 流式 INNER JOIN program_event_unify (ProgramEventUnifyJoinFunction):
 *       - 双向缓存 + 时间重叠匹配
 *       - 72 小时清理定时器
 *   → 异步关联项目/网关/设备容量维表 (StormEventDimJoinFunction)
 *   → 流式 LEFT JOIN program_device_unify (DeviceUnifyJoinFunction)
 *   → 时区转换
 *   → 双写: StarRocks + Kafka
 * </pre>
 */
public class DwdVppStormInEventDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdVppStormInEventDetailJob.class);
    private static final String GROUP_ID = "dwd_vpp_storm_in_event_detail_group_0000003";

    public static void main(String[] args) throws Exception {
        new DwdVppStormInEventDetailJob().start("rt_ods_dwd_vpp_storm_in_event_detail_si", args);
    }

    @Override
    @SuppressWarnings("deprecation")
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {

        // 1. 消费主流: storm_merge_push_record → 拆分 contain_ids
        // 一条风暴推送记录的 contain_ids 可能是 "1001,1002,1003"（逗号分隔的事件 ID 列表）
        // 需要拆分成多条记录，每条记录对应一个事件 ID，便于后续按事件粒度关联
        KafkaSource<String> stormSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, envConfig.getTopicOdsHesRdsStormMergePushRecordSi(), GROUP_ID);
        SingleOutputStreamOperator<JSONObject> flatStream = env
                .fromSource(stormSource, WatermarkStrategy.noWatermarks(), "kafka-storm-source")
                .uid("kafka-storm-source")
                .filter(msg -> msg != null && !msg.isEmpty())
                .name("filter-nonempty-storm").uid("filter-nonempty-storm")
                .flatMap(new FlatMapFunction<String, JSONObject>() {
                    @Override
                    public void flatMap(String value, Collector<JSONObject> out) throws Exception {
                        try {
                            JSONObject cdcMsg = JSONObject.parseObject(value);
                            if ("d".equals(cdcMsg.getString("op"))) return;
                            JSONObject data = cdcMsg.getJSONObject("data");
                            if (data == null) return;
                            String containIds = data.getString("contain_ids");
                            if (containIds == null || containIds.trim().isEmpty()) return;
                            for (String eventIdStr : containIds.split(",")) {
                                String trimmed = eventIdStr.trim();
                                if (trimmed.isEmpty()) continue;
                                JSONObject record = new JSONObject();
                                record.put("source_id", String.valueOf(data.get("id")));
                                record.put("source_table", "ods_hes_rds_iot_storm_merge_push_record_si");
                                record.put("gateway_id", data.getString("gateway_id"));
                                record.put("event_id", Long.parseLong(trimmed));
                                record.put("strom_status", data.get("status"));
                                record.put("country_id", data.get("country_id"));
                                record.put("county", data.getString("county"));
                                record.put("start_fail_count", data.get("start_fail_count"));
                                record.put("end_fail_count", data.get("end_fail_count"));
                                record.put("retry_type", data.get("retry_type"));
                                record.put("update_time", data.get("update_time"));
                                record.put("creation_time", data.get("creation_time"));
                                out.collect(record);
                            }
                        } catch (Exception e) {
                            LOG.warn("解析风暴推送消息失败: {}", value, e);
                        }
                    }
                }).name("parse-and-split-contain-ids").uid("parse-and-split-contain-ids");

        // 2. 消费 program_event_unify CDC (用于 INNER JOIN 时间重叠)
        KafkaSource<String> eventUnifySource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, envConfig.getTopicOdsHesRdsProgramEventUnifySi(), GROUP_ID + "_event_unify");
        SingleOutputStreamOperator<JSONObject> eventUnifyStream = env
                .fromSource(eventUnifySource, WatermarkStrategy.noWatermarks(), "kafka-event-unify-source")
                .uid("kafka-event-unify-source")
                .filter(msg -> msg != null && !msg.isEmpty())
                .name("filter-nonempty-event-unify").uid("filter-nonempty-event-unify")
                .map(msg -> {
                    try {
                        JSONObject cdcMsg = JSONObject.parseObject(msg);
                        if ("d".equals(cdcMsg.getString("op"))) return null;
                        return cdcMsg.getJSONObject("data");
                    } catch (Exception e) {
                        System.err.println("event-unify-cdc JSON parse failed, skipping: " + msg);
                        return null;
                    }
                })
                .name("map-parse-event-unify-cdc").uid("map-parse-event-unify-cdc")
                .filter(Objects::nonNull)
                .name("parse-event-unify-cdc").uid("parse-event-unify-cdc");

        // 3. 消费 program_device_unify CDC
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
                        if ("d".equals(cdcMsg.getString("op"))) return null;
                        return cdcMsg.getJSONObject("data");
                    } catch (Exception e) {
                        System.err.println("device-unify-cdc JSON parse failed, skipping: " + msg);
                        return null;
                    }
                })
                .name("map-parse-device-unify-cdc").uid("map-parse-device-unify-cdc")
                .filter(Objects::nonNull)
                .name("parse-device-unify-cdc").uid("parse-device-unify-cdc");

        // 4. 广播关联 storm_alert_info（获取告警时间 start_time/end_time + event_type）
        // 旧方式（保留，如需回滚取消注释）：
        // DataStream<JSONObject> alertEnrichedStream = AsyncDataStream.unorderedWait(
        //         flatStream, new StormAlertDimFunction(envConfig), 60, TimeUnit.SECONDS, 20
        // ).name("dim-join-storm-alert");

        // 维表广播改为分片发射版，避免整表一次性 JSON 序列化导致 Source OOM。
        StormAlertDimBroadcastFunction alertBroadcastFunc =
                new StormAlertDimBroadcastFunction(envConfig);
        DataStream<String> alertRefreshStream = env
                .addSource(new ShardedDimBroadcastSource(
                        envConfig, alertBroadcastFunc.getTableConfigs(), 120_000L))
                .name("dim-storm-alert-refresh-source")
                .uid("dim-storm-alert-refresh-source")
                .setParallelism(1);

        BroadcastStream<String> broadcastAlert =
                alertRefreshStream.broadcast(ShardedDimBroadcastFunction.DIM_STATE_DESC);

        DataStream<JSONObject> alertEnrichedStream = flatStream
                .connect(broadcastAlert)
                .process(alertBroadcastFunc)
                .name("dim-broadcast-join-storm-alert")
                .uid("dim-broadcast-join-storm-alert");

        // 5. 流式 INNER JOIN program_event_unify（双向缓存 + 时间重叠匹配）
        // key=gateway_id：同一个网关的风暴记录和项目事件才可能匹配
        DataStream<JSONObject> eventJoinedStream = alertEnrichedStream
                .keyBy(d -> d.getString("gateway_id"))
                .connect(eventUnifyStream.keyBy(d -> d.getString("gateway_id")))
                .process(new ProgramEventUnifyJoinFunction())
                .name("join-event-unify")
                .uid("join-event-unify");

        // 6. 广播关联项目/网关/设备容量维表（此时已有 program_unify_id）
        // 旧方式（保留，如需回滚取消注释）：
        // DataStream<JSONObject> dimEnrichedStream = AsyncDataStream.unorderedWait(
        //         eventJoinedStream, new StormEventDimJoinFunction(envConfig), 60, TimeUnit.SECONDS, 20
        // ).name("dim-join-storm-event");

        StormEventDimBroadcastFunction stormEventBroadcastFunc =
                new StormEventDimBroadcastFunction(envConfig);
        DataStream<String> stormEventRefreshStream = env
                .addSource(new ShardedDimBroadcastSource(
                        envConfig, stormEventBroadcastFunc.getTableConfigs(), 120_000L))
                .name("dim-storm-event-refresh-source")
                .uid("dim-storm-event-refresh-source")
                .setParallelism(1);

        BroadcastStream<String> broadcastStormEvent =
                stormEventRefreshStream.broadcast(ShardedDimBroadcastFunction.DIM_STATE_DESC);

        DataStream<JSONObject> dimEnrichedStream = eventJoinedStream
                .connect(broadcastStormEvent)
                .process(stormEventBroadcastFunc)
                .name("dim-broadcast-join-storm-event")
                .uid("dim-broadcast-join-storm-event");

        // 7. 流式 LEFT JOIN program_device_unify (key=program_unify_id:gateway_id)
        DataStream<JSONObject> deviceJoinedStream = dimEnrichedStream
                .keyBy(d -> d.getLong("program_unify_id") + ":" + d.getString("gateway_id"))
                .connect(deviceUnifyStream.keyBy(d -> d.getLong("program_unify_id") + ":" + d.getString("gateway_id")))
                .process(new DeviceUnifyJoinFunction())
                .name("join-device-unify")
                .uid("join-device-unify");

        // 8. enroll_commit_local_time 时区转换
        DataStream<JSONObject> finalStream = deviceJoinedStream
                .map(new MapFunction<JSONObject, JSONObject>() {
                    @Override
                    public JSONObject map(JSONObject d) throws Exception {
                        String zone = d.getString("zone_info");
                        if (zone == null || zone.isEmpty()) zone = "America/New_York";
                        d.put("enroll_commit_local_time", convertTimezone(d.get("enroll_commit_time"), zone));
                        return d;
                    }
                }).name("enroll-time-convert").uid("enroll-time-convert");

        // 9. 写入 StarRocks（Stream Load JSON 格式，无 delete 支持）
        String sinkTable = envConfig.getStarrocksSinkTable("dwd_vpp_storm_in_event_detail_si");

        finalStream
                .map(new MapFunction<JSONObject, String>() {
                    @Override
                    public String map(JSONObject value) { return value.toJSONString(); }
                }).name("ToStreamLoad-dwd_vpp_storm_in_event_detail_si")
                .uid("to-stream-load-storm-in-event-detail")
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, sinkTable))
                .name("StarRocks-dwd_vpp_storm_in_event_detail_si")
                .uid("starrocks-sink-storm-in-event-detail");

        // 10. 写入 Kafka
        finalStream
                .map(new MapFunction<JSONObject, String>() {
                    @Override
                    public String map(JSONObject value) { return value.toJSONString(); }
                }).name("to-json-string")
                .uid("to-json-string-storm-in-event-detail")
                .sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSink(envConfig, envConfig.getTopicDwdVppStormInEventDetailSi()))
                .name("sink-kafka")
                .uid("sink-kafka-storm-in-event-detail");

        LOG.info("DwdVppStormInEventDetailJob 数据流构建完成");
    }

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
