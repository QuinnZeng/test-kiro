package com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.func;

import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.bean.MqttWithConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicDimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicRow;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DynamicDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.utils.BizUtil;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 设备数据广播维表关联zoneInfo函数
 *
 * @author soren.huang
 */
public class LogWithConfigBroadcastFunction extends DynamicDimBroadcastFunction<String, MqttWithConfig> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(LogWithConfigBroadcastFunction.class);
    private static final String DEFAULT_ZONE = "America/New_York";
    private final String configTable;


    public LogWithConfigBroadcastFunction(EnvConfig envConfig, String configTable) {
        super(envConfig);
        this.configTable = configTable;
    }

    @Override
    public List<DynamicDimTableConfig> getTableConfigs() {

        return Collections.unmodifiableList(Lists.newArrayList(
                new DynamicDimTableConfig("iot_gateway",
                        "SELECT id, zone_info FROM ods_hes_rds_iot_gateway_si ", "id"),
                new DynamicDimTableConfig("log_flat_config",
                        String.format("SELECT * FROM %s ", configTable), "cmd_type"))
        );
    }


    @Override
    protected MqttWithConfig lookupAndJoin(String input) {
        Mqtt mqtt = BizUtil.jsonToMqtt(input);
        if (mqtt == null) {
            return null;
        }
        String gatewayId = mqtt.getEquipNo();
        Long timestamp = mqtt.getTimeStamp();
        if (gatewayId == null || timestamp == null) {
            return null;
        }

        // 不在配置里的cmd_type，直接忽略
        DynamicRow configRow = lookupDim("log_flat_config", "" + mqtt.getCmdType());
        if (configRow == null) {
            return null;
        }

        // 拼上gateway
        DynamicRow gatewayRow = lookupDim("iot_gateway", gatewayId);
        String zoneInfo = DEFAULT_ZONE;
        Map<String, String> gateway;
        if (gatewayRow != null) {
            gateway = gatewayRow.getData();
            if (StringUtils.isNotEmpty(gateway.get("zone_info"))) {
                zoneInfo = gateway.get("zone_info");
            }
        }

        return new MqttWithConfig(mqtt, zoneInfo, configRow.getData());
    }
}
