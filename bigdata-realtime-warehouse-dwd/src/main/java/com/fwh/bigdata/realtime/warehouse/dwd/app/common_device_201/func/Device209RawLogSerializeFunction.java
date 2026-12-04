package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.config.LogConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.Mqtt201WithDim;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

/**
 * 将209数据文件解析出来的201原始日志转为json
 *
 * @author soren.huang
 */
public class Device209RawLogSerializeFunction extends RichMapFunction<Mqtt201WithDim, String> {
    @Override
    public String map(Mqtt201WithDim s) {
        Mqtt mqtt = s.getMqtt();
        String zoneInfo = s.getZoneInfo();
        Long timestamp = mqtt.getTimeStamp();
        Timestamp utcTime = new Timestamp(timestamp * 1000);
        Timestamp processTime = new Timestamp(System.currentTimeMillis());
        LocalDateTime localDateTime = DateUtils.timeStamp2LocalDateTime(timestamp, zoneInfo);
        String deviceTime = DateUtils.format(localDateTime, defaultFormat);

        Map<String, Object> rawLog = new HashMap<>();
        rawLog.put("gateway_id", mqtt.getEquipNo());
        rawLog.put("device_time", deviceTime);
        rawLog.put("cmd_type", mqtt.getCmdType());
        rawLog.put("snno", mqtt.getSnno());
        rawLog.put("crc", mqtt.getCrc());
        rawLog.put("type", mqtt.getType());
        rawLog.put("time_stamp", mqtt.getTimeStamp());
        rawLog.put("len", mqtt.getLen());
        rawLog.put("data_area", JSON.parseObject(mqtt.getDataArea()));
        rawLog.put("utc_time", DateUtils.format(utcTime, defaultFormat));
        rawLog.put("process_time", DateUtils.format(processTime, defaultFormat));
        rawLog.put("zone_info", zoneInfo);
        rawLog.put("usr_rt_file", s.getUsrRtFile());
        return JSON.toJSONString(rawLog);
    }

    @Override
    public void open(OpenContext openContext) {
        LogConfig.disableStarRocksLog();
    }
}
