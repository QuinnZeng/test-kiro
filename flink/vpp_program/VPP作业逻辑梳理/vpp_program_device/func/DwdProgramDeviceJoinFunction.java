package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.HashMap;
import java.util.Map;

/**
 * DWD 关联处理函数（广播流版本）
 * <p>
 * 消费 ods_hes_rds_program_device_unify_si 的消息，关联三张维度表：
 * <ul>
 *   <li>LEFT JOIN ods_hes_rds_program_unify_si (b) ON a.program_unify_id = b.id</li>
 *   <li>LEFT JOIN ods_hes_rds_iot_gateway_si (t) ON a.gateway_id = t.id</li>
 *   <li>LEFT JOIN ods_hes_rds_program_device_cap_si (cap) ON a.gateway_id = cap.gateway_id</li>
 * </ul>
 * 输出关联后的宽表数据写入 dwd_vpp_program_device_detail_si
 * <p>
 * <h3>维度表关联策略</h3>
 * <ul>
 *   <li>program_unify (< 10K): LRU缓存 + 启动时预热</li>
 *   <li>iot_gateway (> 100K): 本地缓存 + 定时全量刷新（广播流）</li>
 *   <li>program_device_cap (> 100K): 本地缓存 + 定时全量刷新（广播流）</li>
 * </ul>
 */
public class DwdProgramDeviceJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DwdProgramDeviceJoinFunction.class);

    private final EnvConfig envConfig;
    private final MapStateDescriptor<Void, String> dimLocalCacheStateDesc;
    private Connection connection;

    // program_unify 维度表 LRU 缓存配置（数据量 < 10K，保留LRU缓存方式）
    private static final int PROGRAM_CACHE_SIZE = 10000;
    private static final long PROGRAM_CACHE_TTL_MS = 10 * 60 * 1000L;  // 10分钟
    private transient LruCache<String, JSONObject> programCache;

    /** 本地缓存: iot_gateway (key=id, value=JSONObject) */
    private transient Map<String, JSONObject> gatewayLocalCache;
    /** 本地缓存: program_device_cap (key=gateway_id, value=JSONObject) */
    private transient Map<String, JSONObject> capLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    /** 广播状态描述符 */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("program-device-dim-local-cache-state", Types.VOID, Types.STRING);

    public DwdProgramDeviceJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
        this.dimLocalCacheStateDesc = DIM_LOCAL_CACHE_STATE_DESC;
    }

    public DwdProgramDeviceJoinFunction(EnvConfig envConfig, MapStateDescriptor<Void, String> dimLocalCacheStateDesc) {
        this.envConfig = envConfig;
        this.dimLocalCacheStateDesc = dimLocalCacheStateDesc;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());

        // program_unify 表数据量小，使用 LRU 缓存 + 启动预热
        programCache = new LruCache<>(PROGRAM_CACHE_SIZE, PROGRAM_CACHE_TTL_MS);

        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        gatewayLocalCache = loadGatewayDataWithRetry();
        capLocalCache = loadCapDataWithRetry();

        LOG.info("StarRocks JDBC 连接建立成功");

        // 预热 program_unify 缓存（数据量 < 10K，可以全量加载）
        preloadProgramUnifyCache();

        LOG.info("冷启动维表加载完成: program_unify(LRU缓存), iot_gateway={} 行, program_device_cap={} 行",
                gatewayLocalCache.size(), capLocalCache.size());
    }

    /**
     * 冷启动加载 iot_gateway 数据（带重试）
     */
    private Map<String, JSONObject> loadGatewayDataWithRetry() throws Exception {
        String sql = "SELECT id, zone_info, site, sys_hd_version, post_code, country, country_id, " +
                "province, province_id, longitude, latitude, on_line_time " +
                "FROM ods_hes_rds_iot_gateway_si WHERE id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                Map<String, JSONObject> result = new HashMap<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery(sql)) {
                    while (rs.next()) {
                        String id = rs.getString("id");
                        if (id == null || id.isEmpty()) continue;

                        JSONObject dim = new JSONObject();
                        dim.put("zone_info", rs.getString("zone_info"));
                        dim.put("site", rs.getString("site"));
                        dim.put("sys_hd_version", rs.getString("sys_hd_version"));
                        dim.put("zip_code", rs.getString("post_code"));
                        dim.put("country", rs.getString("country"));
                        dim.put("country_id", rs.getString("country_id"));
                        dim.put("province", rs.getString("province"));
                        dim.put("province_id", rs.getString("province_id"));
                        dim.put("longitude", rs.getString("longitude"));
                        dim.put("latitude", rs.getString("latitude"));
                        dim.put("on_line_time", rs.getString("on_line_time"));
                        result.put(id, dim);
                    }
                }
                if (!result.isEmpty()) {
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 iot_gateway 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 iot_gateway 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    /**
     * 冷启动加载 program_device_cap 数据（带重试）
     */
    private Map<String, JSONObject> loadCapDataWithRetry() throws Exception {
        String sql = "SELECT gateway_id, rtg_max_charge_rate_w, rtg_max_discharge_rate_w, rtg_max_wh, " +
                "battery_sn_list, battery_setting_discharge_list, battery_rated_cap_list " +
                "FROM ods_hes_rds_program_device_cap_si WHERE gateway_id IS NOT NULL";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                Map<String, JSONObject> result = new HashMap<>();
                try (Statement stmt = connection.createStatement();
                     ResultSet rs = stmt.executeQuery(sql)) {
                    while (rs.next()) {
                        String gatewayId = rs.getString("gateway_id");
                        if (gatewayId == null || gatewayId.isEmpty()) continue;

                        JSONObject dim = new JSONObject();
                        dim.put("rtg_max_charge_rate_w", rs.getString("rtg_max_charge_rate_w"));
                        dim.put("rtg_max_discharge_rate_w", rs.getString("rtg_max_discharge_rate_w"));
                        dim.put("rtg_max_wh", rs.getString("rtg_max_wh"));
                        dim.put("battery_sn_list", rs.getString("battery_sn_list"));
                        dim.put("battery_setting_discharge_list", rs.getString("battery_setting_discharge_list"));
                        dim.put("battery_rated_cap_list", rs.getString("battery_rated_cap_list"));
                        result.put(gatewayId, dim);
                    }
                }
                if (!result.isEmpty()) {
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 program_device_cap 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 program_device_cap 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    /**
     * 预热 program_unify 缓存
     * <p>
     * 由于 program_unify 表数据量小于 10K，启动时全量加载到缓存中，
     * 避免运行时的 JDBC 查询延迟。
     */
    private void preloadProgramUnifyCache() {
        String sql = "SELECT id, partner_id, partner_name, program_id, program_name, " +
                "partner_program_id, program_type, utility FROM ods_hes_rds_program_unify_si";

        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            int count = 0;
            while (rs.next()) {
                String id = rs.getString("id");
                JSONObject dim = new JSONObject();
                dim.put("partner_id", rs.getString("partner_id"));
                dim.put("partner_name", rs.getString("partner_name"));
                dim.put("program_id", rs.getString("program_id"));
                dim.put("program_name", rs.getString("program_name"));
                dim.put("partner_program_id", rs.getString("partner_program_id"));
                dim.put("program_type", rs.getString("program_type"));
                dim.put("utility", rs.getString("utility"));
                programCache.put(id, dim);
                count++;
            }
            LOG.info("预热 program_unify 缓存完成, 加载 {} 条记录", count);
        } catch (Exception e) {
            LOG.warn("预热 program_unify 缓存失败: {}", e.getMessage());
        }
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        // 删除操作直接透传
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            out.collect(result.toJSONString());
            return;
        }

        // 查询三张维度表
        String programUnifyId = data.getString("program_unify_id");
        String gatewayId = data.getString("gateway_id");

        JSONObject dimProgram = lookupProgram(programUnifyId);
        JSONObject dimGateway = lookupGateway(gatewayId);
        JSONObject dimCap = lookupCap(gatewayId);

        // 获取 zone_info 用于时区转换
        String zoneInfo = dimGateway != null ? dimGateway.getString("zone_info") : null;

        // 构建宽表数据
        JSONObject joinedData = new JSONObject();

        // ========== a 表字段 (ods_hes_rds_program_device_unify_si) ==========
        joinedData.put("id", data.get("id"));
        joinedData.put("program_unify_id", data.get("program_unify_id"));
        joinedData.put("source_account_number", data.get("source_account_number"));
        joinedData.put("device_id", data.get("device_id"));
        joinedData.put("address_street", data.get("address_street"));
        joinedData.put("address_detail", data.get("address_detail"));
        joinedData.put("user_mobile", data.get("user_mobile"));
        joinedData.put("state", data.get("state"));
        joinedData.put("state_code", data.get("state_code"));
        joinedData.put("gateway_id", data.get("gateway_id"));
        joinedData.put("install_id", data.get("install_id"));
        joinedData.put("install_name", data.get("install_name"));
        joinedData.put("apply_address", data.get("apply_address"));
        joinedData.put("apply_postcode", data.get("apply_postcode"));
        joinedData.put("utility_user_account", data.get("utility_user_account"));
        joinedData.put("gift_apply_id", data.get("gift_apply_id"));
        joinedData.put("program_attending_status", data.get("program_attending_status"));
        joinedData.put("reject_reason", data.get("reject_reason"));
        joinedData.put("last_attending_status_time", data.get("last_attending_status_time"));
        joinedData.put("program_register_code", data.get("program_register_code"));
        joinedData.put("device_program_switch", data.get("device_program_switch"));
        joinedData.put("last_switch_opt_time", data.get("last_switch_opt_time"));
        joinedData.put("user_id", data.get("user_id"));
        joinedData.put("user_email", data.get("user_email"));
        joinedData.put("agreement_url", data.get("agreement_url"));
        joinedData.put("program_url", data.get("program_url"));
        joinedData.put("battery_model", data.get("battery_model"));
        joinedData.put("battery_model_name", data.get("battery_model_name"));
        joinedData.put("battery_sn", data.get("battery_sn"));
        joinedData.put("number_of_battery", data.get("number_of_battery"));
        joinedData.put("enroll_commit_time", data.get("enroll_commit_time"));
        joinedData.put("enroll_approved_time", data.get("enroll_approved_time"));
        joinedData.put("un_enroll_commit_time", data.get("un_enroll_commit_time"));
        joinedData.put("un_enroll_completed_time", data.get("un_enroll_completed_time"));
        joinedData.put("current_mode_soc", data.get("current_mode_soc"));
        joinedData.put("current_mode_name", data.get("current_mode_name"));
        joinedData.put("to_c_program_id", data.get("to_c_program_id"));
        joinedData.put("to_c_program_name", data.get("to_c_program_name"));
        joinedData.put("create_time", data.get("create_time"));
        joinedData.put("update_time", data.get("update_time"));
        joinedData.put("table_update_time", data.get("table_update_time"));
        joinedData.put("rejected_time", data.get("rejected_time"));
        joinedData.put("re_submit_time", data.get("re_submit_time"));
        joinedData.put("unenroll_reason", data.get("unenroll_reason"));

        // ========== 计算字段 ==========
        // enroll_commit_local_time: 将 enroll_commit_time（UTC）按设备 zone 转为本地时间
        joinedData.put("enroll_commit_local_time", convertToLocalTime(data.get("enroll_commit_time"), zoneInfo));

        // ========== b 表字段 (ods_hes_rds_program_unify_si) ==========
        joinedData.put("partner_id", dimProgram != null ? dimProgram.get("partner_id") : null);
        joinedData.put("partner_name", dimProgram != null ? dimProgram.get("partner_name") : null);
        joinedData.put("program_id", dimProgram != null ? dimProgram.get("program_id") : null);
        joinedData.put("program_name", dimProgram != null ? dimProgram.get("program_name") : null);
        joinedData.put("partner_program_id", dimProgram != null ? dimProgram.get("partner_program_id") : null);
        joinedData.put("program_type", dimProgram != null ? dimProgram.get("program_type") : null);
        joinedData.put("utility", dimProgram != null ? dimProgram.get("utility") : null);

        // ========== t 表字段 (ods_hes_rds_iot_gateway_si) ==========
        joinedData.put("zone", zoneInfo);
        joinedData.put("site", dimGateway != null ? dimGateway.get("site") : null);
        joinedData.put("sys_hd_version", dimGateway != null ? dimGateway.get("sys_hd_version") : null);
        joinedData.put("zip_code", dimGateway != null ? dimGateway.get("zip_code") : null);
        joinedData.put("country", dimGateway != null ? dimGateway.get("country") : null);
        joinedData.put("country_id", dimGateway != null ? dimGateway.get("country_id") : null);
        joinedData.put("province", dimGateway != null ? dimGateway.get("province") : null);
        joinedData.put("province_id", dimGateway != null ? dimGateway.get("province_id") : null);
        joinedData.put("longitude", dimGateway != null ? dimGateway.get("longitude") : null);
        joinedData.put("latitude", dimGateway != null ? dimGateway.get("latitude") : null);
        joinedData.put("on_line_time", convertDateTimeValue(dimGateway != null ? dimGateway.get("on_line_time") : null));

        // ========== cap 表字段 (ods_hes_rds_program_device_cap_si) ==========
        joinedData.put("rtg_max_charge_rate_w", dimCap != null ? dimCap.get("rtg_max_charge_rate_w") : null);
        joinedData.put("rtg_max_discharge_rate_w", dimCap != null ? dimCap.get("rtg_max_discharge_rate_w") : null);
        joinedData.put("rtg_max_wh", dimCap != null ? dimCap.get("rtg_max_wh") : null);
        joinedData.put("battery_sn_list", dimCap != null ? dimCap.get("battery_sn_list") : null);
        joinedData.put("battery_setting_discharge_list", dimCap != null ? dimCap.get("battery_setting_discharge_list") : null);
        joinedData.put("battery_rated_cap_list", dimCap != null ? dimCap.get("battery_rated_cap_list") : null);

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", joinedData);
        out.collect(result.toJSONString());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        // 尝试解析为维表本地缓存广播数据
        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});

            if (newData != null && !newData.isEmpty()) {
                // 这是来自 ProgramDeviceDimBroadcastSource 的数据，更新本地缓存

                // 更新 iot_gateway 本地缓存
                Map<String, JSONObject> newGatewayData = newData.get(ProgramDeviceDimBroadcastSource.TABLE_IOT_GATEWAY);
                if (newGatewayData != null && !newGatewayData.isEmpty()) {
                    gatewayLocalCache = newGatewayData;
                    LOG.debug("广播刷新 iot_gateway 本地缓存: {} 行", newGatewayData.size());
                }

                // 更新 program_device_cap 本地缓存
                Map<String, JSONObject> newCapData = newData.get(ProgramDeviceDimBroadcastSource.TABLE_PROGRAM_DEVICE_CAP);
                if (newCapData != null && !newCapData.isEmpty()) {
                    capLocalCache = newCapData;
                    LOG.debug("广播刷新 program_device_cap 本地缓存: {} 行", newCapData.size());
                }

                LOG.info("本地缓存广播刷新完成: iot_gateway={} 行, program_device_cap={} 行",
                        gatewayLocalCache.size(), capLocalCache.size());
            }
        } catch (Exception e) {
            LOG.warn("解析广播数据失败: {}", e.getMessage());
        }
    }

    // ==================== 维度表查询方法 ====================

    /**
     * 查询 ods_hes_rds_program_unify_si（带LRU缓存）
     * <p>
     * 由于启动时已预热缓存，大部分查询会直接命中缓存。
     */
    private JSONObject lookupProgram(String programUnifyId) {
        if (programUnifyId == null || programUnifyId.isEmpty()) return null;

        JSONObject cached = programCache.get(programUnifyId);
        if (cached != null) return cached;

        String sql = "SELECT partner_id, partner_name, program_id, program_name, partner_program_id, program_type, utility " +
                "FROM ods_hes_rds_program_unify_si WHERE id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, programUnifyId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("partner_id", rs.getString("partner_id"));
                    dim.put("partner_name", rs.getString("partner_name"));
                    dim.put("program_id", rs.getString("program_id"));
                    dim.put("program_name", rs.getString("program_name"));
                    dim.put("partner_program_id", rs.getString("partner_program_id"));
                    dim.put("program_type", rs.getString("program_type"));
                    dim.put("utility", rs.getString("utility"));
                    programCache.put(programUnifyId, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("查询 program_unify 失败, id={}, error={}", programUnifyId, e.getMessage());
            reconnect();
        }
        return null;
    }

    /**
     * 查询 ods_hes_rds_iot_gateway_si（从本地缓存查询）
     */
    private JSONObject lookupGateway(String gatewayId) {
        if (gatewayId == null || gatewayId.isEmpty()) return null;
        return gatewayLocalCache.get(gatewayId);
    }

    /**
     * 查询 ods_hes_rds_program_device_cap_si（从本地缓存查询）
     */
    private JSONObject lookupCap(String gatewayId) {
        if (gatewayId == null || gatewayId.isEmpty()) return null;
        return capLocalCache.get(gatewayId);
    }

    // ==================== 工具方法 ====================

    /**
     * 将 UTC 时间值按指定时区转为本地时间字符串（yyyy-MM-dd HH:mm:ss）。
     * <p>
     * 支持：时间戳(Long/String，秒或毫秒)、已格式化的 UTC 日期字符串、null。
     * 如果 zone 为空，默认使用 America/New_York。
     */
    static String convertToLocalTime(Object val, String zone) {
        if (val == null) return null;
        String strVal = val.toString();
        if (strVal.isEmpty()) return null;

        // zone 为空时默认使用 America/New_York
        if (zone == null || zone.isEmpty()) {
            zone = "America/New_York";
        }

        java.util.TimeZone tz = java.util.TimeZone.getTimeZone(zone);
        java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
        sdf.setTimeZone(tz);

        // 尝试作为时间戳解析
        try {
            long millis = Long.parseLong(strVal);
            if (millis <= 9_999_999_999L) {
                millis = millis * 1000; // 秒转毫秒
            }
            return sdf.format(new java.util.Date(millis));
        } catch (NumberFormatException e) {
            // 非数字，当作 UTC 日期字符串解析后转为本地时间
            try {
                java.text.SimpleDateFormat utcParser = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                utcParser.setTimeZone(java.util.TimeZone.getTimeZone("UTC"));
                java.util.Date date = utcParser.parse(strVal);
                return sdf.format(date);
            } catch (Exception ex) {
                // 无法解析，原样返回
                return strVal;
            }
        }
    }

    /**
     * 将时间值转为 DATETIME 字符串格式（yyyy-MM-dd HH:mm:ss）。
     * <p>
     * 支持：毫秒时间戳(Long/String)、已格式化的字符串、null。
     */
    private static String convertDateTimeValue(Object val) {
        if (val == null) return null;
        if (val instanceof Number) {
            long millis = ((Number) val).longValue();
            if (millis <= 9_999_999_999L) {
                millis = millis * 1000; // 秒转毫秒
            }
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            sdf.setTimeZone(java.util.TimeZone.getTimeZone("UTC"));
            return sdf.format(new java.util.Date(millis));
        }
        String strVal = val.toString();
        if (strVal.isEmpty()) return null;
        // 如果是纯数字字符串，也做转换
        try {
            long millis = Long.parseLong(strVal);
            if (millis <= 9_999_999_999L) {
                millis = millis * 1000;
            }
            java.text.SimpleDateFormat sdf = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
            sdf.setTimeZone(java.util.TimeZone.getTimeZone("UTC"));
            return sdf.format(new java.util.Date(millis));
        } catch (NumberFormatException e) {
            // 已经是日期字符串格式，直接返回
            return strVal;
        }
    }

    /**
     * 重新建立 JDBC 连接
     */
    private void reconnect() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
        } catch (Exception ignored) {}

        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
            LOG.info("StarRocks JDBC 重连成功");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC 重连失败", e);
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        if (gatewayLocalCache != null) {
            gatewayLocalCache.clear();
        }
        if (capLocalCache != null) {
            capLocalCache.clear();
        }
    }
}
