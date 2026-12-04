package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 【DWD 层】风暴事件项目维表关联函数 —— 为风暴记录补充项目/网关/设备容量信息
 *
 * <h3>在数据流中的位置</h3>
 * 位于 DwdVppStormInEventDetailJob 数据流的第 6 步，在 ProgramEventUnifyJoinFunction
 * （时间重叠匹配）之后。此时数据已经有了 program_unify_id，可以查询项目维表。
 *
 * <h3>关联的维表及补充的字段</h3>
 * <ol>
 *   <li>ods_hes_rds_program_unify_si（项目维表）：partner_id, partner_name, program_name 等</li>
 *   <li>ods_hes_rds_iot_gateway_si（网关维表）：zone_info, post_code, country, province 等</li>
 *   <li>ods_hes_rds_program_device_cap_si（设备容量维表）：rtg_max_discharge_rate_w, battery_sn_list 等</li>
 * </ol>
 *
 * @author fwh
 */
public class StormEventDimJoinFunction extends DimAsyncFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(StormEventDimJoinFunction.class);

    private final String tableProgramUnify;
    private final String tableIotGateway;
    private final String tableProgramDeviceCap;

    public StormEventDimJoinFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableProgramUnify = envConfig.getTableOdsProgramUnifySi();
        this.tableIotGateway = envConfig.getTableOdsIotGatewaySi();
        this.tableProgramDeviceCap = envConfig.getTableOdsProgramDeviceCapSi();
    }

    @Override
    protected String getQuerySql(JSONObject input) {
        return "SELECT "
                + "  dp.partner_id, dp.partner_name, dp.program_name, "
                + "  dp.program_id, dp.partner_program_id, "
                + "  dp.program_type, dp.utility, "
                + "  gw.zone_info, gw.post_code, gw.sys_hd_version, "
                + "  gw.country, gw.country_id, gw.province, gw.province_id, "
                + "  cap.rtg_max_discharge_rate_w, cap.rtg_max_wh, "
                + "  cap.battery_sn_list, cap.battery_setting_discharge_list, "
                + "  cap.battery_rated_cap_list, cap.rtg_max_charge_rate_w "
                + "FROM " + tableProgramUnify + " dp "
                + "LEFT JOIN " + tableIotGateway + " gw ON gw.id = ? "
                + "LEFT JOIN " + tableProgramDeviceCap + " cap ON cap.gateway_id = ? "
                + "WHERE dp.id = ? LIMIT 1";
    }

    @Override
    protected Object[] getQueryParams(JSONObject input) {
        return new Object[]{
                input.getString("gateway_id"),
                input.getString("gateway_id"),
                input.getLong("program_unify_id")
        };
    }

    @Override
    protected String buildCacheKey(JSONObject input) {
        return input.getString("gateway_id") + ":" + input.getLong("program_unify_id");
    }

    @Override
    protected JSONObject join(JSONObject input, List<JSONObject> dimResult) {
        JSONObject result = new JSONObject();

        // ==================== 上游传入的字段 ====================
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

        // start_time/end_time/event_type 已由上游 StormAlertDimFunction 补充
        result.put("start_time", input.getString("start_time"));
        result.put("end_time", input.getString("end_time"));
        result.put("event_type", input.getString("event_type"));

        // ==================== 项目/网关/设备容量维表字段 ====================
        String zoneInfo = "America/New_York"; // 默认时区

        if (dimResult != null && !dimResult.isEmpty()) {
            JSONObject dim = dimResult.get(0);

            result.put("partner_id", dim.getLong("partner_id"));
            result.put("partner_name", dim.getString("partner_name"));
            result.put("program_name", dim.getString("program_name"));
            result.put("program_id", dim.getLong("program_id"));
            result.put("partner_program_id", dim.getString("partner_program_id"));
            result.put("program_type", dim.getString("program_type"));
            result.put("utility", dim.getString("utility"));

            result.put("rtg_max_discharge_rate_w", dim.get("rtg_max_discharge_rate_w"));
            result.put("rtg_max_wh", dim.get("rtg_max_wh"));
            result.put("battery_sn_list", dim.getString("battery_sn_list"));
            result.put("battery_setting_discharge_list", dim.getString("battery_setting_discharge_list"));
            result.put("battery_rated_cap_list", dim.getString("battery_rated_cap_list"));
            result.put("rtg_max_charge_rate_w", dim.get("rtg_max_charge_rate_w"));

            if (dim.getString("zone_info") != null && !dim.getString("zone_info").isEmpty()) {
                zoneInfo = dim.getString("zone_info");
            }
            result.put("zip_code", dim.getString("post_code"));
            result.put("sys_hd_version", dim.getInteger("sys_hd_version"));
            result.put("country", dim.getString("country"));
            result.put("country_id", dim.getInteger("country_id"));
            result.put("province", dim.getString("province"));
            result.put("province_id", dim.getInteger("province_id"));
        } else {
            LOG.warn("项目维表关联无结果, gateway_id: {}, program_unify_id: {}",
                    input.getString("gateway_id"), input.getLong("program_unify_id"));
        }

        // 时区转换
        result.put("notification_local_time",
                convertTimezone(input.get("creation_time"), zoneInfo));
        result.put("start_local_time",
                convertTimezone(input.getString("start_time"), zoneInfo));
        result.put("end_local_time",
                convertTimezone(input.getString("end_time"), zoneInfo));

        // id 使用 source_id + event_id 的 hashCode 作为 StarRocks 主键
        result.put("id", Math.abs(
                (input.getString("source_id") + "_" + input.getLong("event_id")).hashCode()));

        return result;
    }

    private String formatTimestamp(Object timestamp) {
        if (timestamp == null) return null;
        try {
            if (timestamp instanceof Long || timestamp instanceof Integer) {
                long millis = ((Number) timestamp).longValue();
                java.time.Instant instant = java.time.Instant.ofEpochMilli(millis);
                java.time.LocalDateTime utcTime = java.time.LocalDateTime.ofInstant(
                        instant, java.time.ZoneId.of("UTC"));
                return utcTime.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            }
            return timestamp.toString();
        } catch (Exception e) {
            LOG.warn("时间戳格式化失败: {}", timestamp, e);
            return timestamp.toString();
        }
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
                java.time.LocalDateTime utcDateTime = java.time.LocalDateTime.parse(
                        timeStr, java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                java.time.ZonedDateTime zonedUtc = utcDateTime.atZone(utcZone);
                java.time.ZonedDateTime zonedLocal = zonedUtc.withZoneSameInstant(targetZone);
                return zonedLocal.format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            }
        } catch (Exception e) {
            LOG.warn("时区转换失败, utcTime: {}, zoneId: {}", utcTime, zoneId, e);
            return utcTime.toString();
        }
    }
}
