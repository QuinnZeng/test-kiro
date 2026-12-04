package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.ShardedDimBroadcastFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.util.Arrays;
import java.util.List;

/**
 * 【DWD 层】风暴事件项目维表广播关联函数（分片广播版）。
 *
 * <p>继承公共 {@link ShardedDimBroadcastFunction}，仅实现业务相关的
 * {@link #getTableConfigs()} 与 {@link #lookupAndJoin(JSONObject)}。
 * 通过 lookupDim 分别查询 program_unify、iot_gateway、program_device_cap。
 */
public class StormEventDimBroadcastFunction extends ShardedDimBroadcastFunction<JSONObject> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(StormEventDimBroadcastFunction.class);

    private final String tableProgramUnify;
    private final String tableIotGateway;
    private final String tableProgramDeviceCap;

    public StormEventDimBroadcastFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableProgramUnify = envConfig.getTableOdsProgramUnifySi();
        this.tableIotGateway = envConfig.getTableOdsIotGatewaySi();
        this.tableProgramDeviceCap = envConfig.getTableOdsProgramDeviceCapSi();
    }

    @Override
    public List<DimTableConfig> getTableConfigs() {
        return Arrays.asList(
            new DimTableConfig("program_unify",
                "SELECT id, partner_id, partner_name, program_name, program_id, partner_program_id, program_type, utility FROM " + tableProgramUnify, "id"),
            new DimTableConfig("iot_gateway",
                "SELECT id, zone_info, post_code, sys_hd_version, country, country_id, province, province_id FROM " + tableIotGateway, "id"),
            new DimTableConfig("program_device_cap",
                "SELECT gateway_id, rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list, battery_setting_discharge_list, battery_rated_cap_list, rtg_max_charge_rate_w FROM " + tableProgramDeviceCap, "gateway_id")
        );
    }

    @Override
    protected JSONObject lookupAndJoin(JSONObject input) {
        String programUnifyId = input.get("program_unify_id") != null ? input.get("program_unify_id").toString() : null;
        String gatewayId = input.getString("gateway_id");

        JSONObject program = lookupDim("program_unify", programUnifyId);
        JSONObject gateway = lookupDim("iot_gateway", gatewayId);
        JSONObject cap = lookupDim("program_device_cap", gatewayId);

        JSONObject result = new JSONObject();

        // 上游传入的字段
        result.put("source_id", input.getString("source_id"));
        result.put("source_table", input.getString("source_table"));
        result.put("gateway_id", input.getString("gateway_id"));
        result.put("event_id", input.getLong("event_id"));
        result.put("program_unify_id", input.getLong("program_unify_id"));
        result.put("partner_event_id", input.getString("partner_event_id"));
        result.put("status", input.get("strom_status"));
        result.put("county", input.getString("county"));
        result.put("start_fail_count", input.get("start_fail_count"));
        result.put("end_fail_count", input.get("end_fail_count"));
        result.put("retry_type", input.get("retry_type"));
        result.put("update_time", formatTimestamp(input.get("update_time")));
        result.put("creation_time", formatTimestamp(input.get("creation_time")));
        result.put("strom_en", 1);
        result.put("notification_time", formatTimestamp(input.get("creation_time")));
        result.put("ideal_charge_power", input.get("ideal_charge_power"));
        result.put("ideal_discharge_power", input.get("ideal_discharge_power"));
        result.put("event_end_by", input.get("event_end_by"));
        result.put("start_time", input.getString("start_time"));
        result.put("end_time", input.getString("end_time"));
        result.put("event_type", input.getString("event_type"));

        // 维表字段
        String zoneInfo = "America/New_York";

        if (program != null) {
            result.put("partner_id", program.getLong("partner_id"));
            result.put("partner_name", program.getString("partner_name"));
            result.put("program_name", program.getString("program_name"));
            result.put("program_id", program.getLong("program_id"));
            result.put("partner_program_id", program.getString("partner_program_id"));
            result.put("program_type", program.getString("program_type"));
            result.put("utility", program.getString("utility"));
        }

        if (gateway != null) {
            if (gateway.getString("zone_info") != null && !gateway.getString("zone_info").isEmpty()) {
                zoneInfo = gateway.getString("zone_info");
            }
            result.put("zip_code", gateway.getString("post_code"));
            result.put("sys_hd_version", gateway.getInteger("sys_hd_version"));
            result.put("country", gateway.getString("country"));
            result.put("country_id", gateway.getInteger("country_id"));
            result.put("province", gateway.getString("province"));
            result.put("province_id", gateway.getInteger("province_id"));
        }

        if (cap != null) {
            result.put("rtg_max_discharge_rate_w", cap.get("rtg_max_discharge_rate_w"));
            result.put("rtg_max_wh", cap.get("rtg_max_wh"));
            result.put("battery_sn_list", cap.getString("battery_sn_list"));
            result.put("battery_setting_discharge_list", cap.getString("battery_setting_discharge_list"));
            result.put("battery_rated_cap_list", cap.getString("battery_rated_cap_list"));
            result.put("rtg_max_charge_rate_w", cap.get("rtg_max_charge_rate_w"));
        }

        if (program == null && gateway == null) {
            LOG.warn("项目维表关联无结果, gateway_id: {}, program_unify_id: {}", gatewayId, programUnifyId);
        }

        // 时区转换
        result.put("notification_local_time", convertTimezone(input.get("creation_time"), zoneInfo));
        result.put("start_local_time", convertTimezone(input.getString("start_time"), zoneInfo));
        result.put("end_local_time", convertTimezone(input.getString("end_time"), zoneInfo));

        result.put("id", Math.abs((input.getString("source_id") + "_" + input.getLong("event_id")).hashCode()));

        return result;
    }

    private String formatTimestamp(Object timestamp) {
        if (timestamp == null) return null;
        try {
            if (timestamp instanceof Long || timestamp instanceof Integer) {
                long millis = ((Number) timestamp).longValue();
                java.time.Instant instant = java.time.Instant.ofEpochMilli(millis);
                java.time.LocalDateTime utcTime = java.time.LocalDateTime.ofInstant(instant, java.time.ZoneId.of("UTC"));
                return utcTime.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            }
            return timestamp.toString();
        } catch (Exception e) { return timestamp.toString(); }
    }

    private String convertTimezone(Object utcTime, String zoneId) {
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
                java.time.LocalDateTime utcDateTime = java.time.LocalDateTime.parse(timeStr, java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                java.time.ZonedDateTime zonedUtc = utcDateTime.atZone(utcZone);
                java.time.ZonedDateTime zonedLocal = zonedUtc.withZoneSameInstant(targetZone);
                return zonedLocal.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            }
        } catch (Exception e) { return utcTime.toString(); }
    }
}
