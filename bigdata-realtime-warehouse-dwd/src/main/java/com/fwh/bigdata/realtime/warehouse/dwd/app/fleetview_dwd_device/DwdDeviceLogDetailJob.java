package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.common.func.DimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.KafkaConfigUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean.AlarmEventUnion;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func.AlarmProcessFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func.DeviceEventProcessFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func.DeviceTimeWindowFilter;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func.Parse214Function;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func.Parse309Function;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func.ParseCdcFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.header.Headers;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.Serial;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * FleetView 设备事件与告警实时计算作业
 * <p>
 * <h3>数据流</h3>
 * <pre>
 * 分支一（设备事件，309 报文）:
 *   Kafka(bigdata_dwd_device, source_name=dwd_device_protocol_log_309_si)
 *     → 解析 + 过滤有效事件 → KeyBy(gateway_id) → DeviceEventProcessFunction
 *       ├─ 主输出: 设备事件最新状态 → Kafka + StarRocks
 *       └─ 侧输出: 设备事件记录 → Kafka + StarRocks
 *
 * 分支二（设备告警，214 报文 + 实时告警 CDC）:
 *   Kafka(bigdata_dwd_device, source_name=dwd_device_protocol_log_214_si) ─┐
 *   Kafka(bigdata_ods_device, source_name=ods_hes_rds_iot_gateway_         ├→ 解析 → Union → KeyBy(gateway_id)
 *         current_alarm_si)                                              ─┘   → connect 广播告警字典 → AlarmProcessFunction
 *       ├─ 主输出: 设备当前告警（CDC 格式） → Kafka + StarRocks(upsert+delete)
 *       └─ 侧输出: 设备告警记录（普通 JSON） → Kafka + StarRocks
 * </pre>
 * <p>
 * 两路 Kafka Source 均使用 {@code getLayeredKafkaSourceWithHeaderFilterAndSourceTag(Set)} 的 Set 重载，
 * 仅校验 layer + source_name（不强制校验 project），以兼容输入源 project=common 的场景。
 * <p>
 * 输出统一写入 Kafka topic {@code bigdata_dwd_device}（Header: layer=dwd, project=fleetview, subject=device），
 * 并通过 Stream Load 同步写入对应的 StarRocks 表。
 */
public class DwdDeviceLogDetailJob extends BaseFlinkApp implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DwdDeviceLogDetailJob.class);

    private static final String APP_NAME = "rt_dwd_device_event_alarm_si";

    /** 输入 source_name */
    private static final String SOURCE_309 = "dwd_device_protocol_log_309_si";
    private static final String SOURCE_214 = "dwd_device_protocol_log_214_si";
    private static final String SOURCE_CURRENT_ALARM_CDC = "ods_hes_rds_iot_gateway_current_alarm_si";

    /** 输出表名（兼 Kafka source_name 与 StarRocks 表名） */
    private static final String TABLE_EVENT_LATEST_STATUS = "dwd_device_event_latest_status_si";
    private static final String TABLE_EVENT_RECORD = "dwd_device_event_record_si";
    private static final String TABLE_ALARM_RECORD = "dwd_device_alarm_record_si";
    private static final String TABLE_CURRENT_ALARM = "dwd_device_current_alarm_si";

    /** 告警字典表 */
    private static final String ALARM_DICT_TABLE = "ods_hes_rds_iot_alarm_si";
    /** 告警字典广播刷新间隔：5 分钟 */
    private static final long DICT_REFRESH_INTERVAL_MS = 5 * 60 * 1000L;

    /** 输出 Kafka Header 的 project 值（输入为 common，输出统一为 fleetview） */
    private static final String PROJECT_FLEETVIEW = "fleetview";

    public static void main(String[] args) throws Exception {
        new DwdDeviceLogDetailJob().start(APP_NAME, args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("启动 FleetView 设备事件与告警实时计算作业");

        // 时间窗口校验边界（天），均可通过配置覆盖默认值
        long pastLimitDays = envConfig.getInt("device.time.window.past.days",
                (int) DeviceTimeWindowFilter.DEFAULT_PAST_LIMIT_DAYS);
        long futureLimitDays = envConfig.getInt("device.time.window.future.days",
                (int) DeviceTimeWindowFilter.DEFAULT_FUTURE_LIMIT_DAYS);
        LOG.info("设备事件/告警时间窗口校验: pastLimitDays={}, futureLimitDays={}", pastLimitDays, futureLimitDays);

        handleDeviceEvent(env, envConfig, pastLimitDays, futureLimitDays);
        handleDeviceAlarm(env, envConfig, pastLimitDays, futureLimitDays);
    }

    // ==================================================================
    //  分支一：309 设备事件处理
    // ==================================================================

    private void handleDeviceEvent(StreamExecutionEnvironment env, EnvConfig envConfig,
                                    long pastLimitDays, long futureLimitDays) {
        Integer sp = envConfig.getInt("flink.read.parallelism", 2);
        Integer wp = envConfig.getInt("flink.write.parallelism", 1);
        Set<String> source309Set = Collections.singleton(SOURCE_309);
        DataStreamSource<Tuple2<String, String>> raw309Stream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilterAndSourceTag(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_DWD_DEVICE, FlinkKafkaConnectorUtils.LAYER_DWD,
                        APP_NAME + "_309_group", source309Set),
                WatermarkStrategy.noWatermarks(), "Kafka-309-Source")
                .setParallelism(sp);

        SingleOutputStreamOperator<String> eventResultStream = raw309Stream
                .flatMap(new Parse309Function(pastLimitDays, futureLimitDays)).name("Parse-309").uid("Parse-309")
                .keyBy(json -> json.getString("gateway_id"))
                .process(new DeviceEventProcessFunction()).name("DeviceEvent-Process")
                .setParallelism(sp);

        // 主输出：设备事件最新状态 → Kafka + StarRocks
        eventResultStream.sinkTo(buildFleetviewDeviceKafkaSink(envConfig, TABLE_EVENT_LATEST_STATUS))
                .name("Kafka-" + TABLE_EVENT_LATEST_STATUS).uid("Kafka-" + TABLE_EVENT_LATEST_STATUS)
                .setParallelism(wp);
        eventResultStream.addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, TABLE_EVENT_LATEST_STATUS, true, 20000))
                .name("StarRocks-" + TABLE_EVENT_LATEST_STATUS).uid("StarRocks-" + TABLE_EVENT_LATEST_STATUS)
                .setParallelism(wp);

        // 侧输出：设备事件记录 → Kafka + StarRocks
        DataStream<String> eventRecordStream = eventResultStream.getSideOutput(DeviceEventProcessFunction.EVENT_RECORD_TAG);
        eventRecordStream.sinkTo(buildFleetviewDeviceKafkaSink(envConfig, TABLE_EVENT_RECORD))
                .name("Kafka-" + TABLE_EVENT_RECORD).uid("Kafka-" + TABLE_EVENT_RECORD)
                .setParallelism(wp);
        eventRecordStream.addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, TABLE_EVENT_RECORD, true, 20000))
                .name("StarRocks-" + TABLE_EVENT_RECORD).uid("StarRocks-" + TABLE_EVENT_RECORD)
                .setParallelism(wp);
    }

    // ==================================================================
    //  分支二：214 + 实时告警 CDC 处理
    // ==================================================================

    private void handleDeviceAlarm(StreamExecutionEnvironment env, EnvConfig envConfig,
                                    long pastLimitDays, long futureLimitDays) {
        Integer sp = envConfig.getInt("flink.read.parallelism", 2);
        Integer wp = envConfig.getInt("flink.write.parallelism", 1);
        Set<String> source214Set = Collections.singleton(SOURCE_214);
        DataStreamSource<Tuple2<String, String>> raw214Stream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilterAndSourceTag(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_DWD_DEVICE, FlinkKafkaConnectorUtils.LAYER_DWD,
                        APP_NAME + "_214_group", source214Set),
                WatermarkStrategy.noWatermarks(), "Kafka-214-Source");

        Set<String> sourceCdcSet = Collections.singleton(SOURCE_CURRENT_ALARM_CDC);
        DataStreamSource<Tuple2<String, String>> rawCdcStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilterAndSourceTag(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_DEVICE, FlinkKafkaConnectorUtils.LAYER_ODS,
                        APP_NAME + "_cdc_group", sourceCdcSet),
                WatermarkStrategy.noWatermarks(), "Kafka-CDC-Source")
                .setParallelism(sp);

        DataStream<AlarmEventUnion> alarm214Stream = raw214Stream
                .flatMap(new Parse214Function(pastLimitDays, futureLimitDays)).name("Parse-214");
        // CDC 数据不受时间窗口限制：其 time/create_time 字段是告警原始产生时间，不代表本次变更的新鲜度
        DataStream<AlarmEventUnion> alarmCdcStream = rawCdcStream
                .flatMap(new ParseCdcFunction()).name("Parse-CDC");

        KeyedStream<AlarmEventUnion, String> alarmKeyedStream = alarm214Stream.union(alarmCdcStream)
                .keyBy(AlarmEventUnion::getGatewayId);

        // 广播告警字典维表：仅取已启用且已通过审核的记录
        DimTableConfig dictTableConfig = new DimTableConfig(
                ALARM_DICT_TABLE,
                "SELECT alarm_code, alarm_level, alarm_name_zh, alarm_name_en, "
                        + "alarm_explanation_zh, alarm_explanation_en, alarm_type "
                        + "FROM " + envConfig.getStarrocksDatabase() + "." + ALARM_DICT_TABLE
                        + " WHERE enable_status = 1 AND approval_status = 3",
                "alarm_code");
        List<DimTableConfig> dimConfigs = Collections.singletonList(dictTableConfig);
        DataStream<String> dimSourceStream = env.addSource(
                        new DimBroadcastSource(envConfig, dimConfigs, DICT_REFRESH_INTERVAL_MS))
                .setParallelism(1).name("DimSource-AlarmDict").uid("DimSource-AlarmDict");
        BroadcastStream<String> broadcastDim = dimSourceStream.broadcast(DimBroadcastFunction.DIM_STATE_DESC);

        SingleOutputStreamOperator<String> alarmResultStream = alarmKeyedStream
                .connect(broadcastDim)
                .process(new AlarmProcessFunction(envConfig, dictTableConfig))
                .name("AlarmEnrich-LifecycleManage").uid("AlarmEnrich-LifecycleManage")
                .setParallelism(sp);

        // 主输出：设备当前告警（CDC 格式） → Kafka + StarRocks（upsert + delete）
        alarmResultStream.sinkTo(buildFleetviewDeviceKafkaSink(envConfig, TABLE_CURRENT_ALARM))
                .name("Kafka-" + TABLE_CURRENT_ALARM).uid("Kafka-" + TABLE_CURRENT_ALARM);
        toStarRocksSinkWithDelete(alarmResultStream, envConfig, TABLE_CURRENT_ALARM, wp);

        // 侧输出：设备告警记录（普通 JSON） → Kafka + StarRocks
        DataStream<String> alarmRecordStream = alarmResultStream.getSideOutput(AlarmProcessFunction.ALARM_RECORD_TAG);
        alarmRecordStream.sinkTo(buildFleetviewDeviceKafkaSink(envConfig, TABLE_ALARM_RECORD))
                .name("Kafka-" + TABLE_ALARM_RECORD).uid("Kafka-" + TABLE_ALARM_RECORD)
                .setParallelism(wp);
        alarmRecordStream.addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, TABLE_ALARM_RECORD, true, 20000))
                .name("StarRocks-" + TABLE_ALARM_RECORD).uid("StarRocks-" + TABLE_ALARM_RECORD)
                .setParallelism(wp);
    }

    // ==================================================================
    //  辅助方法
    // ==================================================================

    /**
     * 构建 FleetView 设备域 Kafka Sink（带 Header）。
     * <p>
     * 写入统一 topic {@code bigdata_dwd_device}，Header: source_name={@code sourceName}，
     * layer=dwd，project=fleetview，subject=device。
     */
    private static KafkaSink<String> buildFleetviewDeviceKafkaSink(EnvConfig config, String sourceName) {
        Properties props = KafkaConfigUtils.getBaseKafkaProps();
        KafkaConfigUtils.configSaslIam(props, config.getKafkaAwsRegion());
        props.put("retries", "3");
        props.put("retry.backoff.ms", "1000");

        String topic = FlinkKafkaConnectorUtils.TOPIC_DWD_DEVICE;

        return KafkaSink.<String>builder()
                .setBootstrapServers(config.getKafkaBrokers())
                .setKafkaProducerConfig(props)
                .setRecordSerializer(new KafkaRecordSerializationSchema<String>() {

                    @Serial
                    private static final long serialVersionUID = 1L;

                    @Override
                    public ProducerRecord<byte[], byte[]> serialize(
                            String element, KafkaSinkContext context, @Nullable Long timestamp) {
                        try {
                            byte[] value = element.getBytes(StandardCharsets.UTF_8);
                            ProducerRecord<byte[], byte[]> record =
                                    new ProducerRecord<>(topic, null, null, null, value);

                            Headers headers = record.headers();
                            headers.add(FlinkKafkaConnectorUtils.HEADER_SUBJECT,
                                    FlinkKafkaConnectorUtils.SUBJECT_DEVICE.getBytes(StandardCharsets.UTF_8));
                            headers.add(FlinkKafkaConnectorUtils.HEADER_PROJECT,
                                    PROJECT_FLEETVIEW.getBytes(StandardCharsets.UTF_8));
                            headers.add(FlinkKafkaConnectorUtils.HEADER_SOURCE_NAME,
                                    sourceName.getBytes(StandardCharsets.UTF_8));
                            headers.add(FlinkKafkaConnectorUtils.HEADER_LAYER,
                                    FlinkKafkaConnectorUtils.LAYER_DWD.getBytes(StandardCharsets.UTF_8));

                            return record;
                        } catch (Exception e) {
                            LOG.error("Kafka 消息序列化失败，跳过该消息: {}", e.getMessage());
                            return null;
                        }
                    }
                })
                .build();
    }

    /**
     * 将 CDC 格式（{"op":"c/u/d","data":{...}}）流转换为 Stream Load 的 __op 格式后写入 StarRocks
     * （PRIMARY_KEY 表，支持 upsert + delete）。
     */
    private static void toStarRocksSinkWithDelete(DataStream<String> stream, EnvConfig envConfig, String tableName,
                                                  int wp) {
        stream
                .filter(Objects::nonNull).name("Filter-Null-" + tableName)
                .map(new MapFunction<String, String>() {
                    @Override
                    public String map(String value) {
                        JSONObject message = JSON.parseObject(value);
                        String op = message.getString("op");
                        JSONObject data = message.getJSONObject("data");
                        if (data == null) {
                            data = new JSONObject();
                        }
                        data.put("__op", "d".equals(op) ? 1 : 0);
                        return data.toJSONString();
                    }
                })
                .name("ToStreamLoad-" + tableName).uid("ToStreamLoad-" + tableName)
                .setParallelism(wp)
                .addSink(FlinkStarRocksConnectorUtils
                        .getStarRocksSinkWithDelete(envConfig, tableName, true, 20000))
                .name("StarRocks-" + tableName).uid("StarRocks-" + tableName)
                .setParallelism(wp);
    }
}
