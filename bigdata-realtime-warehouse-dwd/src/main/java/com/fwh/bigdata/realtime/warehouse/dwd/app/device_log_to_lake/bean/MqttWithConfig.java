package com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.bean;

import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;

import java.io.Serial;
import java.io.Serializable;
import java.util.Map;

public class MqttWithConfig implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;
    public Mqtt mqtt;
    public String zoneInfo;
    public Map<String, String> config;

    public MqttWithConfig() {
    }

    public MqttWithConfig(Mqtt mqtt, String zoneInfo, Map<String, String> config) {
        this.mqtt = mqtt;
        this.zoneInfo = zoneInfo;
        this.config = config;
    }
}
