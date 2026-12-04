package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.LruCache;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

/**
 * DWD 关联处理函数（UNNEST 展开版）：
 * 消费 ods_hes_rds_program_device_unify_si 的消息，
 * LEFT JOIN program_unify / iot_gateway / program_device_cap，
 * 然后对 battery_model、battery_model_name、battery_sn 等数组字段做 UNNEST 展开，
 * 一条消息输出多行，写入 dwd_vpp_program_apower_detail_si
 */
public class DwdProgramApowerJoinFunction extends ProcessFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DwdProgramApowerJoinFunction.class);

    protected final EnvConfig envConfig;
    protected Connection connection;

    // 维度表 LRU 缓存（容量 10000，TTL 5 分钟）
    private static final int DIM_CACHE_SIZE = 10000;
    private static final long DIM_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, JSONObject> programCache;
    private transient LruCache<String, JSONObject> gatewayCache;
    private transient LruCache<String, JSONObject> capCache;

    // battery_sn 缓存：记录每个设备 id 当前的 battery_sn 列表（容量 50000，永不过期由 LRU 淘汰）
    private static final int BATTERY_SN_CACHE_SIZE = 50000;
    private transient LruCache<String, List<String>> batterySnCache;

    public DwdProgramApowerJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
        programCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        gatewayCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        capCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        batterySnCache = new LruCache<>(BATTERY_SN_CACHE_SIZE, 0); // 0 = 永不过期，靠 LRU 淘汰
        LOG.info("StarRocks JDBC 连接建立成功, 维度表缓存和 battery_sn 缓存已初始化");
    }

    @Override
    public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            out.collect(result.toJSONString());
            return;
        }

        // 注意：已移除 hasRelevantFieldChanged 检查
        // 原因：RELEVANT_FIELDS 包含 DWD 表的列名（含关联后的维度字段），
        // 但 CDC 消息的 before/data 只包含 ODS 表的原始字段，
        // 导致维度字段在两边都是 null，hasRelevantFieldChanged 返回 false，
        // 使有效的状态变更消息被错误跳过。

        // 查询三张维度表
        String programUnifyId = data.getString("program_unify_id");
        String gatewayId = data.getString("gateway_id");

        // 如果是维度表触发的消息（只有 gateway_id，没有 program_unify_id），
        // 需要从 StarRocks 查主表的完整数据
        if (programUnifyId == null && gatewayId != null) {
            java.util.List<JSONObject> mainRows = lookupDeviceUnifyByGateway(gatewayId);
            if (mainRows.isEmpty()) return;
            for (JSONObject mainData : mainRows) {
                JSONObject fakeMsg = new JSONObject();
                fakeMsg.put("op", "u");
                fakeMsg.put("data", mainData);
                String dimSource = message.getString("dim_source");
                JSONObject dimData = message.getJSONObject("dim_data");
                if (dimSource != null) {
                    fakeMsg.put("dim_source", dimSource);
                    fakeMsg.put("dim_data", dimData);
                }
                processElement(fakeMsg.toJSONString(), ctx, out);
            }
            return;
        }

        JSONObject dimProgram = lookupProgram(programUnifyId);
        JSONObject dimGateway = lookupGateway(gatewayId);
        JSONObject dimCap = lookupCap(gatewayId);

        // 如果触发消息携带了维度数据，用它覆盖查询结果并更新缓存
        String dimSource = message.getString("dim_source");
        JSONObject dimData = message.getJSONObject("dim_data");
        if (dimSource != null && dimData != null) {
            if ("program_unify".equals(dimSource)) {
                dimProgram = new JSONObject();
                dimProgram.put("partner_id", dimData.get("partner_id"));
                dimProgram.put("partner_name", dimData.get("partner_name"));
                dimProgram.put("program_id", dimData.get("program_id"));
                dimProgram.put("program_name", dimData.get("program_name"));
                dimProgram.put("partner_program_id", dimData.get("partner_program_id"));
                dimProgram.put("program_type", dimData.get("program_type"));
                dimProgram.put("utility", dimData.get("utility"));
                if (programUnifyId != null) programCache.put(programUnifyId, dimProgram);
            } else if ("iot_gateway".equals(dimSource)) {
                dimGateway = new JSONObject();
                dimGateway.put("zone_info", dimData.get("zone_info"));
                dimGateway.put("site", dimData.get("site"));
                dimGateway.put("sys_hd_version", dimData.get("sys_hd_version"));
                dimGateway.put("zip_code", dimData.get("post_code"));
                dimGateway.put("country", dimData.get("country"));
                dimGateway.put("country_id", dimData.get("country_id"));
                dimGateway.put("province", dimData.get("province"));
                dimGateway.put("province_id", dimData.get("province_id"));
                dimGateway.put("longitude", dimData.get("longitude"));
                dimGateway.put("latitude", dimData.get("latitude"));
                if (gatewayId != null) gatewayCache.put(gatewayId, dimGateway);
            } else if ("program_device_cap".equals(dimSource)) {
                dimCap = new JSONObject();
                dimCap.put("rtg_max_charge_rate_w", dimData.get("rtg_max_charge_rate_w"));
                dimCap.put("rtg_max_discharge_rate_w", dimData.get("rtg_max_discharge_rate_w"));
                dimCap.put("rtg_max_wh", dimData.get("rtg_max_wh"));
                dimCap.put("battery_sn_list", dimData.get("battery_sn_list"));
                dimCap.put("battery_setting_discharge_list", dimData.get("battery_setting_discharge_list"));
                dimCap.put("battery_rated_cap_list", dimData.get("battery_rated_cap_list"));
                if (gatewayId != null) capCache.put(gatewayId, dimCap);
            }
        }

        String zoneInfo = dimGateway != null ? dimGateway.getString("zone_info") : null;

        // UNNEST: 展开数组字段
        List<String> arrModel = splitArray(data.getString("battery_model"));
        List<String> arrModelName = splitArray(data.getString("battery_model_name"));
        List<String> arrSn = splitArray(data.getString("battery_sn"));
        List<String> capSnList = splitArray(dimCap != null ? dimCap.getString("battery_sn_list") : null);
        List<String> capDischargeList = splitArray(dimCap != null ? dimCap.getString("battery_setting_discharge_list") : null);
        List<String> capRatedCapList = splitArray(dimCap != null ? dimCap.getString("battery_rated_cap_list") : null);

        // 取最大长度，对齐各数组
        int maxLen = Math.max(arrModel.size(), Math.max(arrModelName.size(), Math.max(arrSn.size(),
                Math.max(capSnList.size(), Math.max(capDischargeList.size(), capRatedCapList.size())))));
        if (maxLen == 0) maxLen = 1; // 至少输出一行

        // 如果 battery_sn 数组为空，不输出任何行
        if (arrSn.isEmpty()) return;

        // op=u/c 时，删除 StarRocks 中该 id 已不存在的旧 battery_sn 记录
        if ("u".equals(op) || "c".equals(op)) {
            Object idVal = data.get("id");
            if (idVal != null) {
                List<String> oldSnList = lookupOldBatterySn(idVal);
                for (String oldSn : oldSnList) {
                    if (!arrSn.contains(oldSn)) {
                        JSONObject delData = new JSONObject();
                        delData.put("id", idVal);
                        delData.put("battery_sn", oldSn);
                        JSONObject delResult = new JSONObject();
                        delResult.put("op", "d");
                        delResult.put("data", delData);
                        out.collect(delResult.toJSONString());
                        LOG.info("删除旧 battery_sn: id={}, sn={}", idVal, oldSn);
                    }
                }
            }
        }

        // op=u 时，如果 program_attending_status 变更，先为旧状态生成 op=d 删除消息
        // 让 DWS 从旧分组中移除，避免重复计数
        if ("u".equals(op)) {
            JSONObject before = message.getJSONObject("before");
            if (before != null) {
                String oldStatus = String.valueOf(before.get("program_attending_status"));
                String newStatus = String.valueOf(data.get("program_attending_status"));
                if (!oldStatus.equals(newStatus)) {
                    for (int i = 0; i < maxLen; i++) {
                        String snVal = getElement(arrSn, i);
                        if (snVal == null) continue;
                        JSONObject delData = buildJoinedData(data, dimProgram, dimGateway, dimCap, zoneInfo,
                                arrModel, arrModelName, arrSn, capSnList, capDischargeList, capRatedCapList, i);
                        delData.put("program_attending_status", before.get("program_attending_status"));
                        JSONObject delResult = new JSONObject();
                        delResult.put("op", "d");
                        delResult.put("data", delData);
                        out.collect(delResult.toJSONString());
                    }
                    LOG.info("status变更, 生成旧状态删除消息: id={}, oldStatus={}, newStatus={}", data.get("id"), oldStatus, newStatus);
                }
            }
        }

        for (int i = 0; i < maxLen; i++) {
            String snVal = getElement(arrSn, i);
            if (snVal == null) continue;

            JSONObject joinedData = buildJoinedData(data, dimProgram, dimGateway, dimCap, zoneInfo,
                    arrModel, arrModelName, arrSn, capSnList, capDischargeList, capRatedCapList, i);

            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", joinedData);
            out.collect(result.toJSONString());
        }

        // 更新 battery_sn 缓存为当前最新的 sn 列表
        Object idVal = data.get("id");
        if (idVal != null) {
            batterySnCache.put(idVal.toString(), new ArrayList<>(arrSn));
        }
    }

    protected JSONObject buildJoinedData(JSONObject data, JSONObject dimProgram, JSONObject dimGateway,
                                         JSONObject dimCap, String zoneInfo,
                                         List<String> arrModel, List<String> arrModelName, List<String> arrSn,
                                         List<String> capSnList, List<String> capDischargeList, List<String> capRatedCapList,
                                         int i) {
        JSONObject joinedData = new JSONObject();

        // a 表字段
        joinedData.put("id", data.get("id"));
        joinedData.put("program_unify_id", data.get("program_unify_id"));
        joinedData.put("source_account_number", data.get("source_account_number"));
        joinedData.put("device_id", data.get("device_id"));
        joinedData.put("state", data.get("state"));
        joinedData.put("state_code", data.get("state_code"));
        joinedData.put("address_street", data.get("address_street"));
        joinedData.put("address_detail", data.get("address_detail"));
        joinedData.put("user_mobile", data.get("user_mobile"));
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
        joinedData.put("rejected_time", data.get("rejected_time"));
        joinedData.put("re_submit_time", data.get("re_submit_time"));

        // enroll_commit_local_time: 将 enroll_commit_time（UTC）按设备 zone 转为本地时间
        joinedData.put("enroll_commit_local_time", DwdProgramDeviceJoinFunction.convertToLocalTime(data.get("enroll_commit_time"), zoneInfo));

        // b 表字段
        joinedData.put("partner_id", dimProgram != null ? dimProgram.get("partner_id") : null);
        joinedData.put("partner_name", dimProgram != null ? dimProgram.get("partner_name") : null);
        joinedData.put("program_id", dimProgram != null ? dimProgram.get("program_id") : null);
        joinedData.put("program_name", dimProgram != null ? dimProgram.get("program_name") : null);
        joinedData.put("partner_program_id", dimProgram != null ? dimProgram.get("partner_program_id") : null);
        joinedData.put("program_type", dimProgram != null ? dimProgram.get("program_type") : null);
        joinedData.put("utility", dimProgram != null ? dimProgram.get("utility") : null);

        // t 表字段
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

        // cap 表字段
        joinedData.put("rtg_max_discharge_rate_w", dimCap != null ? dimCap.get("rtg_max_discharge_rate_w") : null);
        joinedData.put("rtg_max_charge_rate_w", dimCap != null ? dimCap.get("rtg_max_charge_rate_w") : null);
        joinedData.put("rtg_max_wh", dimCap != null ? dimCap.get("rtg_max_wh") : null);
        joinedData.put("battery_sn_list", dimCap != null ? dimCap.get("battery_sn_list") : null);
        joinedData.put("battery_setting_discharge_list", dimCap != null ? dimCap.get("battery_setting_discharge_list") : null);
        joinedData.put("battery_rated_cap_list", dimCap != null ? dimCap.get("battery_rated_cap_list") : null);

        // UNNEST 展开字段
        joinedData.put("battery_model", getElement(arrModel, i));
        joinedData.put("battery_model_name", getElement(arrModelName, i));
        joinedData.put("battery_sn", getElement(arrSn, i));
        joinedData.put("battery_sn_power", getElement(capSnList, i));
        joinedData.put("battery_discharge", getElement(capDischargeList, i));
        joinedData.put("battery_cap", getElement(capRatedCapList, i));

        return joinedData;
    }

    /**
     * 将 JSON 数组字符串拆分为 List
     * 输入: ["aPower X", "aPower 2"] 或 [0, 1, 2]
     * 输出: ["aPower X", "aPower 2"] 或 ["0", "1", "2"]
     */
    protected List<String> splitArray(String arrayStr) {
        List<String> result = new ArrayList<>();
        if (arrayStr == null || arrayStr.isEmpty()) return result;
        // 去掉 [ ]
        String s = arrayStr.replace("[", "").replace("]", "").trim();
        if (s.isEmpty()) return result;
        for (String item : s.split(",")) {
            // trim + 去双引号
            result.add(item.trim().replace("\"", ""));
        }
        return result;
    }

    protected String getElement(List<String> list, int index) {
        if (list == null || index >= list.size()) return null;
        String val = list.get(index);
        return (val == null || val.isEmpty()) ? null : val;
    }

    protected JSONObject lookupProgram(String programUnifyId) {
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

    protected JSONObject lookupGateway(String gatewayId) {
        if (gatewayId == null || gatewayId.isEmpty()) return null;
        JSONObject cached = gatewayCache.get(gatewayId);
        if (cached != null) return cached;

        String sql = "SELECT zone_info, site, sys_hd_version, post_code, country, country_id, province, province_id, longitude, latitude FROM ods_hes_rds_iot_gateway_si WHERE id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, gatewayId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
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
                    gatewayCache.put(gatewayId, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("查询 iot_gateway 失败, id={}, error={}", gatewayId, e.getMessage());
            reconnect();
        }
        return null;
    }

    protected JSONObject lookupCap(String gatewayId) {
        if (gatewayId == null || gatewayId.isEmpty()) return null;
        JSONObject cached = capCache.get(gatewayId);
        if (cached != null) return cached;

        String sql = "SELECT rtg_max_charge_rate_w, rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list, battery_setting_discharge_list, battery_rated_cap_list " +
                "FROM ods_hes_rds_program_device_cap_si WHERE gateway_id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, gatewayId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("rtg_max_charge_rate_w", rs.getString("rtg_max_charge_rate_w"));
                    dim.put("rtg_max_discharge_rate_w", rs.getString("rtg_max_discharge_rate_w"));
                    dim.put("rtg_max_wh", rs.getString("rtg_max_wh"));
                    dim.put("battery_sn_list", rs.getString("battery_sn_list"));
                    dim.put("battery_setting_discharge_list", rs.getString("battery_setting_discharge_list"));
                    dim.put("battery_rated_cap_list", rs.getString("battery_rated_cap_list"));
                    capCache.put(gatewayId, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("查询 program_device_cap 失败, gateway_id={}, error={}", gatewayId, e.getMessage());
            reconnect();
        }
        return null;
    }

    // 查询主表，根据 gateway_id 获取完整数据
    protected java.util.List<JSONObject> lookupDeviceUnifyByGateway(String gatewayId) {
        java.util.List<JSONObject> list = new java.util.ArrayList<>();
        if (gatewayId == null || gatewayId.isEmpty()) return list;
        String sql = "SELECT * FROM ods_hes_rds_program_device_unify_si WHERE gateway_id = ?";
        try (java.sql.PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, gatewayId);
            try (java.sql.ResultSet rs = ps.executeQuery()) {
                java.sql.ResultSetMetaData meta = rs.getMetaData();
                while (rs.next()) {
                    JSONObject row = new JSONObject();
                    for (int i = 1; i <= meta.getColumnCount(); i++) {
                        row.put(meta.getColumnName(i), rs.getString(i));
                    }
                    list.add(row);
                }
            }
        } catch (Exception e) {
            LOG.error("查询 program_device_unify 失败, gateway_id={}, error={}", gatewayId, e.getMessage());
            reconnect();
        }
        return list;
    }

    protected void reconnect() {
        try { if (connection != null && !connection.isClosed()) connection.close(); } catch (Exception ignored) {}
        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
            LOG.info("StarRocks JDBC 重连成功");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC 重连失败", e);
        }
    }

    protected List<String> lookupOldBatterySn(Object id) {
        if (id == null) return new ArrayList<>();
        String idStr = id.toString();

        // 先从缓存获取
        List<String> cached = batterySnCache.get(idStr);
        if (cached != null) return cached;

        // 缓存未命中，查询数据库
        List<String> snList = new ArrayList<>();
        String sql = "SELECT battery_sn FROM dwd_vpp_program_apower_detail_si WHERE id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String sn = rs.getString("battery_sn");
                    if (sn != null && !sn.isEmpty()) snList.add(sn);
                }
            }
        } catch (Exception e) {
            LOG.error("查询旧 battery_sn 失败, id={}, error={}", id, e.getMessage());
            reconnect();
        }
        // 写入缓存
        batterySnCache.put(idStr, snList);
        return snList;
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) connection.close();
    }
}
