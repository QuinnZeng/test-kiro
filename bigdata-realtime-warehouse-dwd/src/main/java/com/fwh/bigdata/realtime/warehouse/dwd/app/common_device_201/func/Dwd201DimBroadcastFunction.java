package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicDimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicRow;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DynamicDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.Mqtt201WithDim;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * 【DWD 层】201 设备数据广播维表关联函数
 */
public class Dwd201DimBroadcastFunction extends DynamicDimBroadcastFunction<Mqtt, Mqtt201WithDim> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(Dwd201DimBroadcastFunction.class);
    private static final String DEFAULT_ZONE = "America/New_York";


    public Dwd201DimBroadcastFunction(EnvConfig envConfig) {
        super(envConfig);
    }

    @Override
    public List<DynamicDimTableConfig> getTableConfigs() {
//        LocalDateTime t31DaysAgo = LocalDateTime.now(ZoneId.of("UTC")).withHour(0).withMinute(0).withSecond(0).withNano(0)
//                .minusDays(31);
//        String str31DaysAgo = DateUtils.format(t31DaysAgo, DateUtils.defaultFormat);
        String touSql = "SELECT t1.gateway_id, t1.id, work_mode, electricity_type, energy_incentives_type, is_old " +
                "FROM ( " +
                "(SELECT id, gateway_id, work_mode, electricity_type, energy_incentives_type, 0 as is_old  " +
                "FROM ods_hes_rds_iot_tou_setting_si " +
                "WHERE work_mode = 1) " +
                "UNION " +
                "(SELECT old_id AS id, gateway_id, work_mode, electricity_type, energy_incentives_type, 1 as is_old  " +
                "FROM ods_hes_rds_iot_tou_setting_si " +
                "WHERE old_id IS NOT NULL AND work_mode = 1) " +
                ")  as t1 " +
                "join dwd_201_repair_device_di as t2 " +
                "on t1.gateway_id = t2.gateway_id";

        String gatewaySql = "SELECT a.id, a.sys_hd_version, a.protocol_ver, a.aws_version, a.zone_info, a.active_time, " +
                "a.name, a.active_status, b.dsp_nem_pv_en  " +
                "FROM ods_hes_rds_iot_gateway_si a " +
                "LEFT JOIN ods_hes_rds_iot_gateway_property_solar_si b " +
                "ON a.id = b.gateway_id ";

        // 测试时用ods_hes_rds_iot_gateway_test
        return Collections.unmodifiableList(Lists.newArrayList(
                new DynamicDimTableConfig("iot_gateway", gatewaySql, "id"),
                new DynamicDimTableConfig("device_cap",
                        "SELECT id, gateway_id, rtg_max_wh from ods_hes_rds_program_device_cap_si", "gateway_id"),
                new DynamicDimTableConfig("tou_setting", touSql, "gateway_id:id"))
        );
    }


    @Override
    protected Mqtt201WithDim lookupAndJoin(Mqtt input) {
        String gatewayId = input.getEquipNo();
        Long timestamp = input.getTimeStamp();
        JSONObject dataArea = JSON.parseObject(input.getDataArea());

        if (gatewayId == null || timestamp == null || dataArea == null) {
            LOG.debug("Skipping 201 record with null fields: gateway_id={}, timeStamp={}", gatewayId, timestamp);
            return null;
        }

        // 拼上gateway
        DynamicRow gatewayRow = lookupDim("iot_gateway", gatewayId);
        String zoneInfo = DEFAULT_ZONE;
        Map<String, String> gateway = null;
        if (gatewayRow != null) {
            gateway = gatewayRow.getData();
            if (StringUtils.isNotEmpty(gateway.get("zone_info"))) {
                zoneInfo = gateway.get("zone_info");
            }
        }

        // 拼上rtg_max_wh
        DynamicRow deviceCapRow = lookupDim("device_cap", gatewayId);
        Integer rtgMaxWh = null;
        if (deviceCapRow != null) {
            Map<String, String> deviceCap = deviceCapRow.getData();
            if (deviceCap.get("rtg_max_wh") != null) {
                rtgMaxWh = Integer.parseInt(deviceCap.get("rtg_max_wh"));
            }
        }

        // 拼上tou_setting
        Long mode = dataArea.getLong("mode");
        DynamicRow touSettingRow = lookupDim("tou_setting", gatewayId + ":" + mode);
        Map<String, String> touSetting = touSettingRow == null? null: touSettingRow.getData();

        return new Mqtt201WithDim(input, gatewayId, rtgMaxWh, zoneInfo, gateway, touSetting, null, input.getCmdType());
    }
}
