package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 【DWD 层】项目事件维表关联函数 —— 为事件数据补充项目/网关/设备容量信息
 *
 * <h3>在数据流中的位置</h3>
 * 位于 DwdVppProgramEventDetailJob 数据流的第 3 步，在 CDC 消息解析之后、流式 JOIN 之前。
 * 通过异步查询 StarRocks 维表，为每条事件数据补充丰富的维度信息。
 *
 * <h3>关联的维表及补充的字段</h3>
 * <ol>
 *   <li>ods_hes_rds_program_unify_si（项目维表）：partner_id, partner_name, program_name, program_type, utility 等</li>
 *   <li>ods_hes_rds_iot_gateway_si（网关维表）：zone_info（时区）, site, post_code（邮编）, country, province 等</li>
 *   <li>ods_hes_rds_program_device_cap_si（设备容量维表）：rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list 等</li>
 * </ol>
 *
 * @author fwh
 */
public class ProgramEventDimJoinFunction extends DimAsyncFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ProgramEventDimJoinFunction.class);

    private final String tableProgramUnify;
    private final String tableIotGateway;
    private final String tableProgramDeviceCap;

    public ProgramEventDimJoinFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableProgramUnify = envConfig.getTableOdsProgramUnifySi();
        this.tableIotGateway = envConfig.getTableOdsIotGatewaySi();
        this.tableProgramDeviceCap = envConfig.getTableOdsProgramDeviceCapSi();
    }

    @Override
    protected String getQuerySql(JSONObject input) {
        return "SELECT "
                // dim_vpp_program_si 字段
                + "  dp.partner_id, dp.partner_name, dp.program_id, "
                + "  dp.partner_program_id, dp.program_name, dp.program_type, "
                + "  dp.utility, dp.default_vpp_soc, "
                // iot_gateway 字段
                + "  gw.zone_info, gw.site, "
                + "  gw.post_code, gw.sys_hd_version, "
                + "  gw.country, gw.country_id, "
                + "  gw.province, gw.province_id, "
                + "  gw.longitude, gw.latitude, "
                // program_device_cap 字段
                + "  cap.rtg_max_discharge_rate_w, cap.rtg_max_wh, "
                + "  cap.battery_sn_list, cap.battery_setting_discharge_list, "
                + "  cap.battery_rated_cap_list, cap.rtg_max_charge_rate_w "
                + "FROM " + tableProgramUnify + " dp "
                + "LEFT JOIN " + tableIotGateway + " gw "
                + "  ON gw.id = ? "
                + "LEFT JOIN " + tableProgramDeviceCap + " cap "
                + "  ON cap.gateway_id = ? "
                + "WHERE dp.id = ? "
                + "LIMIT 1";
    }

    @Override
    protected Object[] getQueryParams(JSONObject input) {
        String gatewayId = input.getString("gateway_id");
        Long programUnifyId = input.getLong("program_unify_id");
        return new Object[]{gatewayId, gatewayId, programUnifyId};
    }

    @Override
    protected String buildCacheKey(JSONObject input) {
        return input.getLong("program_unify_id") + ":" + input.getString("gateway_id");
    }

    @Override
    protected JSONObject join(JSONObject input, List<JSONObject> dimResult) {
        // DELETE 消息直接透传，不做维表关联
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

        // isquit
        Integer eventStatus = input.getInteger("event_status");
        result.put("isquit", (eventStatus != null && eventStatus == 2) ? 0 : 1);

        // 充电/待机相关
        Long chargeEventId = input.getLong("gateway_charge_event_id");
        Long standbyEventId = input.getLong("gateway_standby_event_id");
        result.put("start_charge_time", chargeEventId != null ? formatTimestamp(input.get("backup_time")) : null);
        result.put("start_charge_power", chargeEventId != null ? input.get("demand_power") : null);
        result.put("end_charge_time", chargeEventId != null ? formatTimestamp(input.get("start_time")) : null);
        result.put("start_standby_time", standbyEventId != null ? formatTimestamp(input.get("backup_time")) : null);

        // ==================== 维表字段 ====================
        String zoneInfo = null;

        if (dimResult != null && !dimResult.isEmpty()) {
            JSONObject dim = dimResult.get(0);
            result.put("partner_id", dim.getLong("partner_id"));
            result.put("partner_name", dim.getString("partner_name"));
            result.put("program_id", dim.getLong("program_id"));
            result.put("partner_program_id", dim.getString("partner_program_id"));
            result.put("program_name", dim.getString("program_name"));
            result.put("program_type", dim.getString("program_type"));
            result.put("utility", dim.getString("utility"));
            result.put("default_vpp_soc", dim.get("default_vpp_soc"));

            zoneInfo = dim.getString("zone_info");
            result.put("zone", zoneInfo);
            result.put("site", dim.getString("site"));
            result.put("zip_code", dim.getString("post_code"));
            result.put("sys_hd_version", dim.getInteger("sys_hd_version"));
            result.put("country", dim.getString("country"));
            result.put("country_id", dim.getInteger("country_id"));
            result.put("province", dim.getString("province"));
            result.put("province_id", dim.getInteger("province_id"));

            result.put("rtg_max_discharge_rate_w", dim.get("rtg_max_discharge_rate_w"));
            result.put("rtg_max_wh", dim.get("rtg_max_wh"));
            result.put("battery_sn_list", dim.getString("battery_sn_list"));
            result.put("battery_setting_discharge_list", dim.getString("battery_setting_discharge_list"));
            result.put("battery_rated_cap_list", dim.getString("battery_rated_cap_list"));
            result.put("rtg_max_charge_rate_w", dim.get("rtg_max_charge_rate_w"));

            result.put("longitude", dim.getString("longitude"));
            result.put("latitude", dim.getString("latitude"));
        } else {
            LOG.warn("维表关联无结果, program_unify_id: {}, gateway_id: {}",
                    input.getLong("program_unify_id"), input.getString("gateway_id"));
            result.put("zone", zoneInfo);
        }

        // 时区转换（zone 为空时使用默认时区）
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
