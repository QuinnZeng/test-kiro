package com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.func;

import cn.hutool.core.io.FileUtil;
import cn.hutool.core.util.StrUtil;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.GlobalAnalyzeConstantConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.utils.BizUtil;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StringOps;
import com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.bean.MqttWithConfig;
import com.google.common.collect.Lists;
import com.starrocks.connector.flink.table.data.DefaultStarRocksRowData;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.kafka.shaded.org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.flink.kafka.shaded.org.apache.kafka.common.header.Headers;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

public class DwdLogFileFlatProcessFunction extends ProcessFunction<MqttWithConfig, DefaultStarRocksRowData> {

    private static final Logger LOG = LoggerFactory.getLogger(DwdLogFileFlatProcessFunction.class);

    private final OutputTag<ProducerRecord<byte[], byte[]>> kafkaDataTag;
    private final GlobalAnalyzeConstantConfig constantConfig;

    public DwdLogFileFlatProcessFunction(OutputTag<ProducerRecord<byte[], byte[]>> kafkaDataTag,
                                         GlobalAnalyzeConstantConfig constantConfig) {
        this.kafkaDataTag = kafkaDataTag;
        this.constantConfig = constantConfig;
    }

    @Override
    public void processElement(MqttWithConfig a,
                               ProcessFunction<MqttWithConfig, DefaultStarRocksRowData>.Context ctx,
                               Collector<DefaultStarRocksRowData> out) throws Exception {
        Mqtt input = a.mqtt;
        String zoneInfo = a.zoneInfo;
        Map<String, String> config = a.config;
        String gatewayId = input.getEquipNo();
        // Integer cmdType = input.getCmdType();
        JSONObject da = JSON.parseObject(input.getDataArea());
        boolean sinkToKafka = Integer.parseInt(config.get("sink_to_kafka")) == 1;
        int targetCmdType = Integer.parseInt(config.get("target_cmd_type"));
        String fileField = config.get("file_field");
        // LOG.info("MqttWithConfig={}", a);
        String file = null;
        if (!fileField.contains("/")) {
            file = da.getString(fileField);
        } else {
            // 根据协议版本不同，可能会指定不同的文件路径字段名（即有多个）
            String[] fileFields = fileField.split("/");
            for (String field : fileFields) {
                if (da.containsKey(field)) {
                    file = da.getString(field);
                    break;
                }
            }
            if (file == null) {
                file = da.getString("UsrRtFile");
            }
        }
        String fileName = file.substring(file.lastIndexOf("/") + 1);
        Optional<String> localFileOpt = BizUtil.downloadFileByUrl(constantConfig, fileName, gatewayId);
        if (localFileOpt.isEmpty()) {
            return;
        }
        // Files.lines() 惰性加载
        String localFile = localFileOpt.get();
        try (Stream<String> lines = Files.lines(Paths.get(localFile))) {
            // 当 forEach 开始执行时，驱动底层逐行读取
            lines.forEach(line -> {
                Mqtt mqtt = BizUtil.jsonToMqtt(line);
                if (mqtt != null) {
                    List<DefaultStarRocksRowData> records = buildRecords(mqtt, zoneInfo, targetCmdType);
                    for (DefaultStarRocksRowData record : records) {
                        out.collect(record);

                        if (sinkToKafka) {
                            String topic = "bigdata_dwd_device";
                            ProducerRecord<byte[], byte[]> pr = new ProducerRecord<>(topic, null, null,
                                    input.getEquipNo().getBytes(StandardCharsets.UTF_8),
                                    record.getRow().getBytes(StandardCharsets.UTF_8));

                            // Headers
                            Headers headers = pr.headers();
                            headers.add("source_name", record.getTable().getBytes(StandardCharsets.UTF_8));
                            headers.add("layer", "dwd".getBytes(StandardCharsets.UTF_8));
                            headers.add("project", "common".getBytes(StandardCharsets.UTF_8));
                            headers.add("subject", "device".getBytes(StandardCharsets.UTF_8));
                            ctx.output(kafkaDataTag, pr);
                        }
                    }
                }
            });
        } catch (Exception e) {
            LOG.error("根据协议日志，读取已下载到本地的文件时发生异常，fileName={}", localFile, e);
        } finally {
            try {
                FileUtil.del(localFile);
            } catch (Exception ex) {
                LOG.info("协议日志处理结束，删除本地文件发生异常，fileName={}", localFile, ex);
            }
        }
    }

    @NotNull
    private static List<DefaultStarRocksRowData> buildRecords(Mqtt mqtt, String zoneInfo, int targetCmdType) {
        Long timestamp = mqtt.getTimeStamp();
        Timestamp utcTime = new Timestamp(timestamp * 1000);
        Timestamp processTime = new Timestamp(System.currentTimeMillis());
        LocalDateTime localDateTime = DateUtils.timeStamp2LocalDateTime(timestamp, zoneInfo);
        String deviceTime = DateUtils.format(localDateTime, defaultFormat);

        Map<String, Object> bean = new HashMap<>();
        bean.put("cmd_type", mqtt.getCmdType());
        bean.put("gateway_id", mqtt.getEquipNo());
        bean.put("mqtt_type", mqtt.getType());
        bean.put("mqtt_timestamp", mqtt.getTimeStamp());
        bean.put("mqtt_snno", mqtt.getSnno());
        bean.put("mqtt_len", mqtt.getLen());
        bean.put("mqtt_crc", mqtt.getCrc());
        bean.put("utc_time", DateUtils.format(utcTime, defaultFormat));
        bean.put("device_time", deviceTime);
        bean.put("process_time", DateUtils.format(processTime, defaultFormat));

        if (mqtt.getCmdType() == 202) {
            List<Map<String, Object>> list = extractFromDataAreaFor202(mqtt, bean);
            return list.stream().map(m -> {
                String table = String.format("dwd_device_protocol_log_%d_si", targetCmdType);
                return new DefaultStarRocksRowData(null, "fwh_bigdata", table,
                        JSON.toJSONString(m));
            }).collect(Collectors.toList());
        } else {
            extractFromDataArea(mqtt, bean);
            String table = String.format("dwd_device_protocol_log_%d_si", targetCmdType);
            DefaultStarRocksRowData rowData = new DefaultStarRocksRowData(null, "fwh_bigdata", table,
                    JSON.toJSONString(bean));
            return Lists.newArrayList(rowData);
        }
    }

    private static void extractFromDataArea(Mqtt mqtt, Map<String, Object> bean) {
        JSONObject jo = JSON.parseObject(mqtt.getDataArea());
        for (Map.Entry<String, Object> entry : jo.entrySet()) {
            String fieldName = StrUtil.toUnderlineCase(entry.getKey());
            bean.put(fieldName, entry.getValue());
        }
    }

    private static List<Map<String, Object>> extractFromDataAreaFor202(Mqtt mqtt, Map<String, Object> bean) {
        JSONObject jo = JSON.parseObject(mqtt.getDataArea());
        // 每个sub_eq_data的子字段值
        Map<Integer, Map<String, Object>> subEqDataMap = new HashMap<>();
        for (Map.Entry<String, Object> entry : jo.entrySet()) {
            String fieldName = StringOps.toUnderlineCase(entry.getKey());
            if (fieldName.startsWith("sub_eq_data")) {
                // 需要从subEqData这个json解析出子字段，打平
                int subEqIndex = Integer.parseInt(entry.getKey().substring("subEqData".length()));
                // bean.put("sub_eq_index", subEqIndex);
                Map<String, Object> subBean = new HashMap<>();
                JSONObject so = jo.getJSONObject(entry.getKey());
                for (Map.Entry<String, Object> suEntry : so.entrySet()) {
                    String subFieldName = StringOps.toUnderlineCase(suEntry.getKey());
                    subBean.put(subFieldName, suEntry.getValue());
                }
                subEqDataMap.put(subEqIndex, subBean);
            } else {
                // 公共字段值
                bean.put(fieldName, entry.getValue());
            }
        }
        // 有多少个sub_eq_data字段，就返回多少条记录
        List<Map<String, Object>> list = new ArrayList<>(subEqDataMap.size());
        for (Map.Entry<Integer, Map<String, Object>> subEntry : subEqDataMap.entrySet()) {
            // 先添加公共字段值
            Map<String, Object> flatBean = new HashMap<>(bean);
            flatBean.put("sub_eq_index", subEntry.getKey());
            // 再添加sub_eq_data的子字段值
            flatBean.putAll(subEntry.getValue());
            list.add(flatBean);
        }
        return list;
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
    }
}
