package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.ShardedDimBroadcastFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * 【DWD 层】项目事件维表广播关联函数（分片广播版）。
 *
 * <p>继承公共 {@link ShardedDimBroadcastFunction}，仅实现业务相关的
 * {@link #getTableConfigs()} 与 {@link #lookupAndJoin(JSONObject)}；
 * 冷启动加载、分片缓存合并、广播状态描述符等通用能力全部由基类提供。
 *
 * <p>通过 lookupDim 分别查询 program_unify、iot_gateway、program_device_cap、
 * world_provinces、world_cities 维表。
 */
public class ProgramEventDimBroadcastFunction extends ShardedDimBroadcastFunction<JSONObject> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ProgramEventDimBroadcastFunction.class);

    private final String tableProgramUnify;
    private final String tableIotGateway;
    private final String tableProgramDeviceCap;
    private final String tableWorldProvinces;
    private final String tableWorldCities;

    public ProgramEventDimBroadcastFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableProgramUnify = envConfig.getTableOdsProgramUnifySi();
        this.tableIotGateway = envConfig.getTableOdsIotGatewaySi();
        this.tableProgramDeviceCap = envConfig.getTableOdsProgramDeviceCapSi();
        this.tableWorldProvinces = envConfig.getTableOdsWorldProvincesSi();
        this.tableWorldCities = envConfig.getTableOdsWorldCitiesSi();
    }

    @Override
    public List<DimTableConfig> getTableConfigs() {
        return Arrays.asList(
            new DimTableConfig("program_unify",
                "SELECT id, partner_id, partner_name, program_id, partner_program_id, program_name, program_type, utility, default_vpp_soc FROM " + tableProgramUnify, "id"),
            new DimTableConfig("iot_gateway",
                "SELECT id, zone_info, site, post_code, sys_hd_version, country, country_id, province, province_id, city_id, longitude, latitude FROM " + tableIotGateway, "id"),
            new DimTableConfig("program_device_cap",
                "SELECT gateway_id, rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list, battery_setting_discharge_list, battery_rated_cap_list, rtg_max_charge_rate_w FROM " + tableProgramDeviceCap, "gateway_id"),
            new DimTableConfig("world_provinces",
                "SELECT id, latitude, longitude FROM " + tableWorldProvinces, "id"),
            new DimTableConfig("world_cities",
                "SELECT id, latitude, longitude FROM " + tableWorldCities, "id")
        );
    }

    @Override
    protected JSONObject lookupAndJoin(JSONObject input) {
        // DELETE 消息直接透传
        if ("DELETE".equals(input.getString("_op"))) {
            JSONObject result = new JSONObject();
            result.put("id", input.getLong("id"));
            result.put("_op", "DELETE");
            result.put("program_unify_id", input.getLong("program_unify_id"));
            result.put("gateway_id", input.getString("gateway_id"));
            result.put("start_time", formatTimestamp(input.get("start_time")));
            result.put("partner_event_id", input.getString("partner_event_id"));
            return result;
        }

        String programUnifyId = input.get("program_unify_id") != null ? input.get("program_unify_id").toString() : null;
        String gatewayId = input.getString("gateway_id");

        JSONObject program = lookupDim("program_unify", programUnifyId);
        JSONObject gateway = lookupDim("iot_gateway", gatewayId);
        JSONObject cap = lookupDim("program_device_cap", gatewayId);

        JSONObject result = new JSONObject();

        // ==================== 主流字段 ====================
        result.put("id", input.getLong("id"));
        result.put("program_unify_id", input.getLong("program_unify_id"));
        result.put("partner_event_id", input.getString("partner_event_id"));
        result.put("gateway_id", input.getString("gateway_id"));
        result.put("gateway_discharge_event_id", input.getLong("gateway_discharge_event_id"));
        result.put("gateway_charge_event_id", input.getLong("gateway_charge_event_id"));
        result.put("gateway_standby_event_id", input.getLong("gateway_standby_event_id"));
        result.put("gateway_discharge_his_event_ids", input.getString("gateway_discharge_his_event_ids"));
        result.put("demand_power", input.get("demand_power"));
        result.put("ideal_power", input.get("ideal_power"));
        result.put("ideal_energy", input.get("ideal_energy"));
        result.put("start_time", formatTimestamp(input.get("start_time")));
        result.put("end_time", formatTimestamp(input.get("end_time")));
        result.put("duration", input.getLong("duration"));
        result.put("event_status", input.getInteger("event_status"));
        result.put("event_start_by", input.get("event_start_by"));
        result.put("event_switch", input.get("event_switch"));
        result.put("event_type", input.get("event_type"));
        result.put("cancel_time", formatTimestamp(input.get("cancel_time")));
        result.put("opt_out_time", formatTimestamp(input.get("opt_out_time")));
        result.put("backup_power", input.get("backup_power"));
        result.put("backup_time", formatTimestamp(input.get("backup_time")));
        result.put("backup_state", input.get("backup_state"));
        result.put("program_tive_type", input.get("program_tive_type"));
        result.put("vpp_soc", input.get("vpp_soc"));
        result.put("targeting", input.get("targeting"));
        result.put("kind", input.getString("kind"));
        result.put("pre_mode", input.get("pre_mode"));
        result.put("pre_self_min_Soc", input.get("pre_self_min_soc"));
        result.put("user_id", input.getLong("user_id"));
        result.put("notification_time", formatTimestamp(input.get("notification_time")));
        result.put("to_c_program_id", input.getLong("to_c_program_id"));
        result.put("to_c_program_name", input.getString("to_c_program_name"));
        result.put("table_create_time", formatTimestamp(input.get("table_create_time")));
        result.put("table_update_time", formatTimestamp(input.get("table_update_time")));
        result.put("create_time", formatTimestamp(input.get("create_time")));
        result.put("update_time", formatTimestamp(input.get("update_time")));
        result.put("ideal_charge_power", input.get("ideal_charge_power"));
        result.put("ideal_discharge_power", input.get("ideal_discharge_power"));
        result.put("event_end_by", input.get("event_end_by"));

        Integer eventStatus = input.getInteger("event_status");
        result.put("isquit", (eventStatus != null && eventStatus == 2) ? 0 : 1);

        Long chargeEventId = input.getLong("gateway_charge_event_id");
        Long standbyEventId = input.getLong("gateway_standby_event_id");
        result.put("start_charge_time", chargeEventId != null ? formatTimestamp(input.get("backup_time")) : null);
        result.put("start_charge_power", chargeEventId != null ? input.get("demand_power") : null);
        result.put("end_charge_time", chargeEventId != null ? formatTimestamp(input.get("start_time")) : null);
        result.put("start_standby_time", standbyEventId != null ? formatTimestamp(input.get("backup_time")) : null);

        // ==================== 维表字段 ====================
        String zoneInfo = null;

        if (program != null) {
            result.put("partner_id", program.getLong("partner_id"));
            result.put("partner_name", program.getString("partner_name"));
            result.put("program_id", program.getLong("program_id"));
            result.put("partner_program_id", program.getString("partner_program_id"));
            result.put("program_name", program.getString("program_name"));
            result.put("program_type", program.getString("program_type"));
            result.put("utility", program.getString("utility"));
            result.put("default_vpp_soc", program.get("default_vpp_soc"));
        }

        if (gateway != null) {
            zoneInfo = gateway.getString("zone_info");
            result.put("zone", zoneInfo);
            result.put("site", gateway.getString("site"));
            result.put("zip_code", gateway.getString("post_code"));
            result.put("sys_hd_version", gateway.getInteger("sys_hd_version"));
            result.put("country", gateway.getString("country"));
            result.put("country_id", gateway.getInteger("country_id"));
            result.put("province", gateway.getString("province"));
            result.put("province_id", gateway.getInteger("province_id"));
            result.put("city_id", gateway.getInteger("city_id"));
            result.put("longitude", gateway.getString("longitude"));
            result.put("latitude", gateway.getString("latitude"));

            String provinceId = gateway.get("province_id") != null ? gateway.get("province_id").toString() : null;
            JSONObject province = lookupDim("world_provinces", provinceId);
            if (province != null) {
                result.put("pro_latitude", province.getString("latitude"));
                result.put("pro_longitude", province.getString("longitude"));
            }

            String cityId = gateway.get("city_id") != null ? gateway.get("city_id").toString() : null;
            JSONObject city = lookupDim("world_cities", cityId);
            if (city != null) {
                result.put("city_latitude", city.getString("latitude"));
                result.put("city_longitude", city.getString("longitude"));
            }
        } else {
            result.put("zone", null);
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
            LOG.warn("维表关联无结果, program_unify_id: {}, gateway_id: {}",
                    input.getLong("program_unify_id"), input.getString("gateway_id"));
        }

        String tzForConvert = (zoneInfo != null && !zoneInfo.isEmpty()) ? zoneInfo : "America/New_York";
        result.put("start_local_time", convertTimezone(input.get("start_time"), tzForConvert));
        result.put("end_local_time", convertTimezone(input.get("end_time"), tzForConvert));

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
