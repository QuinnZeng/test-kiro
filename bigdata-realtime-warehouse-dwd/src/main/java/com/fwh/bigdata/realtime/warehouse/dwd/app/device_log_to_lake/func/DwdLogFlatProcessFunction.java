package com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StringOps;
import com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.bean.MqttWithConfig;
import com.starrocks.connector.flink.table.data.DefaultStarRocksRowData;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.header.Headers;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

public class DwdLogFlatProcessFunction extends ProcessFunction<MqttWithConfig, DefaultStarRocksRowData> {

    private final OutputTag<ProducerRecord<byte[], byte[]>> kafkaDataTag;

    public DwdLogFlatProcessFunction(OutputTag<ProducerRecord<byte[], byte[]>> kafkaDataTag) {
        this.kafkaDataTag = kafkaDataTag;
    }

    @Override
    public void processElement(MqttWithConfig mqttWithConfig,
                               ProcessFunction<MqttWithConfig, DefaultStarRocksRowData>.Context ctx,
                               Collector<DefaultStarRocksRowData> out) throws Exception {
        Mqtt input = mqttWithConfig.mqtt;
        String zoneInfo = mqttWithConfig.zoneInfo;
        Map<String, String> config = mqttWithConfig.config;
        boolean sinkToKafka = Integer.parseInt(config.get("sink_to_kafka")) == 1;
        Long timestamp = input.getTimeStamp();
        Timestamp utcTime = new Timestamp(timestamp * 1000);
        Timestamp processTime = new Timestamp(System.currentTimeMillis());
        LocalDateTime localDateTime = DateUtils.timeStamp2LocalDateTime(timestamp, zoneInfo);
        String deviceTime = DateUtils.format(localDateTime, defaultFormat);
        Map<String, Object> rawLog = new HashMap<>();
        rawLog.put("cmd_type", input.getCmdType());
        rawLog.put("gateway_id", input.getEquipNo());
        rawLog.put("mqtt_type", input.getType());
        rawLog.put("mqtt_timestamp", input.getTimeStamp());
        rawLog.put("mqtt_snno", input.getSnno());
        rawLog.put("mqtt_len", input.getLen());
        rawLog.put("mqtt_crc", input.getCrc());
        rawLog.put("utc_time", DateUtils.format(utcTime, defaultFormat));
        rawLog.put("device_time", deviceTime);
        rawLog.put("process_time", DateUtils.format(processTime, defaultFormat));
        rawLog.put("zone_info", zoneInfo);

        int cmdType = input.getCmdType();
        JSONObject jo = JSON.parseObject(input.getDataArea());
        if (cmdType == 214) {
            rawLog.put("cur_alarm", jo.getJSONArray("curAlarm"));
        } else {
            for (Map.Entry<String, Object> entry : jo.entrySet()) {
                String fieldName = StringOps.toUnderlineCase(entry.getKey());
                rawLog.put(fieldName, entry.getValue());
            }
        }

        String json = JSON.toJSONString(rawLog);
        String table = String.format("dwd_device_protocol_log_%d_si", input.getCmdType());
        DefaultStarRocksRowData record = new DefaultStarRocksRowData(null,
                "fwh_bigdata", table, json);
        out.collect(record);

        if (sinkToKafka) {
            String topic = "bigdata_dwd_device";
            ProducerRecord<byte[], byte[]> pr =
                    new ProducerRecord<>(topic, null, null, input.getEquipNo().getBytes(StandardCharsets.UTF_8),
                            json.getBytes(StandardCharsets.UTF_8));

            // Headers
            Headers headers = pr.headers();
            headers.add("source_name", table.getBytes(StandardCharsets.UTF_8));
            headers.add("layer", "dwd".getBytes(StandardCharsets.UTF_8));
            headers.add("project", "common".getBytes(StandardCharsets.UTF_8));
            headers.add("subject", "device".getBytes(StandardCharsets.UTF_8));
            ctx.output(kafkaDataTag, pr);
        }
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
    }
}
