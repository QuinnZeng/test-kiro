package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate.func;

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
 * DWD Participation Rate Join Function:
 * <p>
 * Processes two types of message sources:
 *   1. ods_hes_rds_program_device_unify_si (un table) → extracts gateway_id
 *   2. ods_hes_rds_iot_gateway_si (gateway table) → extracts id as gateway_id
 * <p>
 * After extracting gateway_id, performs CROSS JOIN + LEFT JOIN according to SQL logic,
 * outputs two branches: postcode (condition_type=1) and state (condition_type=2),
 * writes to dwd_vpp_program_participation_rate_si
 */
public class ParticipationRateJoinFunction extends ProcessFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ParticipationRateJoinFunction.class);

    private final EnvConfig envConfig;
    private transient Connection connection;

    // Dimension table LRU cache (capacity 10000, TTL 5 minutes)
    private static final int DIM_CACHE_SIZE = 10000;
    private static final long DIM_CACHE_TTL_MS = 5 * 60 * 1000L;
    private transient LruCache<String, JSONObject> gatewayCache;
    private transient LruCache<String, List<JSONObject>> deviceUnifyCache;
    private transient LruCache<String, List<JSONObject>> postcodeCache;
    private transient LruCache<String, JSONObject> programUnifyCache;
    private transient LruCache<String, JSONObject> worldProvinceCache;
    private transient LruCache<String, List<JSONObject>> programUnifyStateCache;

    public ParticipationRateJoinFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
        gatewayCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        deviceUnifyCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        postcodeCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        programUnifyCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        worldProvinceCache = new LruCache<>(1000, DIM_CACHE_TTL_MS);
        programUnifyStateCache = new LruCache<>(DIM_CACHE_SIZE, DIM_CACHE_TTL_MS);
        LOG.info("StarRocks JDBC connection established, dimension table caches initialized");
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
            // participation_rate table is a wide table with composite primary key
            // (gateway_id, program_unify_id, condition_type, program_attending_status)
            // Delete operations from source tables cannot be directly mapped to participation_rate deletes
            // because one source record may correspond to multiple participation_rate records
            // Correct approach: ignore delete operations, clean dirty data via business logic or scheduled tasks
            LOG.debug("participation_rate table ignores delete operation, data={}", data);
            return;
        }

        // Extract gateway_id from message: un table uses gateway_id, gateway table uses id
        String gatewayId = data.getString("gateway_id");
        if (gatewayId == null || gatewayId.isEmpty()) {
            gatewayId = data.getString("id");
        }
        if (gatewayId == null || gatewayId.isEmpty()) return;

        // 1. Query gate_base
        JSONObject gate = lookupGateway(gatewayId);
        if (gate == null) return;

        String stdPostcode = gate.getString("std_postcode");

        // 2. Query all un records for this gateway
        List<JSONObject> unList = lookupDeviceUnify(gatewayId);

        // 3. LEFT JOIN d: world_provinces ON gate.country_id = d.country_id AND gate.province_id = d.id
        JSONObject d = lookupWorldProvince(gate.getString("country_id"), gate.getString("province_id"));
        // province = COALESCE(d.province_en, gate.province)
        String province = coalesceStr(d != null ? d.getString("province_en") : null, gate.getString("province"));

        // Branch 1: condition_type = 1 (postcode)
        emitPostcodeBranch(op, gate, province, stdPostcode, unList, out);

        // Branch 2: condition_type = 2 (state), d only joined for country_id = 2
        emitStateBranch(op, gate, province, "2".equals(gate.getString("country_id")) ? d : null, unList, out);
    }

    /**
     * Branch 1: postcode matching
     */
    private void emitPostcodeBranch(String op, JSONObject gate, String province, String stdPostcode,
                                     List<JSONObject> unList, Collector<String> out) throws Exception {
        // LEFT JOIN b (WHERE b.id IS NOT NULL — skip if no postcode match)
        List<JSONObject> bRows = lookupPostcode(stdPostcode);
        if (bRows.isEmpty()) return;  // b.id IS NOT NULL: no postcode match, skip entire branch 1

        // For each b, LEFT JOIN c_post (c.country_id = gate.country_id, avoids cross-country postcode collisions)
        String countryId = gate.getString("country_id");
        List<JSONObject> cPostRows = new ArrayList<>();
        for (JSONObject b : bRows) {
            if (b != null) {
                cPostRows.add(lookupProgramUnifyByPostcode(b.getString("program_id"), b.getString("partner_id"), countryId));
            } else {
                cPostRows.add(null);
            }
        }

        // LEFT JOIN un1
        List<JSONObject> un1List = new ArrayList<>(unList);
        if (un1List.isEmpty()) un1List.add(null);

        // For each un1, LEFT JOIN c1_post
        List<JSONObject> c1PostList = new ArrayList<>();
        for (JSONObject un1 : un1List) {
            if (un1 != null) {
                c1PostList.add(lookupProgramUnifyById(un1.getString("program_unify_id")));
            } else {
                c1PostList.add(null);
            }
        }

        // Cartesian product: bRows × un1List
        for (int i = 0; i < bRows.size(); i++) {
            JSONObject b = bRows.get(i);
            JSONObject cPost = cPostRows.get(i);

            for (int j = 0; j < un1List.size(); j++) {
                JSONObject un1 = un1List.get(j);
                JSONObject c1Post = c1PostList.get(j);

                boolean un1Exists = (un1 != null);
                boolean cPostExists = (cPost != null);
                if (!un1Exists && !cPostExists) continue;

                JSONObject row = new JSONObject();
                row.put("gateway_id", gate.getString("id"));
                row.put("program_unify_id", coalesceStr(
                        c1Post != null ? c1Post.getString("id") : null,
                        cPost != null ? cPost.getString("id") : null,
                        "0"));
                row.put("condition_type", "1");
                row.put("to_c_program_name", coalesceStr(
                        un1 != null ? un1.getString("to_c_program_name") : null,
                        cPost != null ? cPost.getString("to_c_program_name") : null));
                row.put("partner_name", coalesceStr(
                        c1Post != null ? c1Post.getString("partner_name") : null,
                        cPost != null ? cPost.getString("partner_name") : null));
                row.put("program_name", coalesceStr(
                        c1Post != null ? c1Post.getString("program_name") : null,
                        cPost != null ? cPost.getString("program_name") : null));
                row.put("country", gate.getString("country"));
                row.put("country_id", gate.getString("country_id"));
                row.put("province", province);
                row.put("province_id", gate.getString("province_id"));
                row.put("state", coalesceStr(
                        c1Post != null ? c1Post.getString("state") : null,
                        cPost != null ? cPost.getString("state") : null));
                row.put("zip_code", gate.getString("post_code"));
                row.put("utility", coalesceStr(
                        c1Post != null ? c1Post.getString("utility") : null,
                        cPost != null ? cPost.getString("utility") : null));
                row.put("program_id", b != null ? b.getString("program_id") : null);
                row.put("state_code", b != null ? b.getString("state") : null);
                row.put("is_or_not", un1Exists ? "1" : "0");
                row.put("active_time", gate.getString("active_time"));
                row.put("local_active_time", gate.getString("local_active_time"));
                row.put("enroll_approved_time", un1 != null ? un1.getString("enroll_approved_time") : null);
                row.put("program_attending_status", un1 != null ? un1.getString("program_attending_status") : "-1");
                row.put("sys_hd_version", gate.getString("sys_hd_version"));
                row.put("partner_id", coalesceStr(
                        c1Post != null ? c1Post.getString("partner_id") : null,
                        cPost != null ? cPost.getString("partner_id") : null));
                row.put("partner_program_id", coalesceStr(
                        c1Post != null ? c1Post.getString("partner_program_id") : null,
                        cPost != null ? cPost.getString("partner_program_id") : null));

                emit(op, row, out);
            }
        }
    }

    /**
     * Branch 2: state matching
     */
    private void emitStateBranch(String op, JSONObject gate, String province, JSONObject d,
                                  List<JSONObject> unList, Collector<String> out) throws Exception {
        String provinceCode = d != null ? d.getString("province_code") : null;

        // LEFT JOIN c_state (c.country_id = gate.country_id)
        List<JSONObject> cStateRows = new ArrayList<>();
        if (provinceCode != null && !provinceCode.isEmpty()) {
            // copy: the looked-up list is shared with the cache and must not be mutated
            cStateRows = new ArrayList<>(lookupProgramUnifyByState(provinceCode, gate.getString("country_id")));
        }
        if (cStateRows.isEmpty()) cStateRows.add(null);

        for (JSONObject cState : cStateRows) {
            // LEFT JOIN un2
            JSONObject un2 = null;
            if (cState != null) {
                String cStateId = cState.getString("id");
                for (JSONObject un : unList) {
                    if (cStateId != null && cStateId.equals(un.getString("program_unify_id"))) {
                        un2 = un;
                        break;
                    }
                }
            }

            // LEFT JOIN c1_state
            JSONObject c1State = null;
            if (un2 != null) {
                c1State = lookupProgramUnifyByIdAndType(un2.getString("program_unify_id"), 2);
            }

            boolean un2Exists = (un2 != null);
            boolean cStateExists = (cState != null);
            if (!un2Exists && !cStateExists) continue;

            JSONObject row = new JSONObject();
            row.put("gateway_id", gate.getString("id"));
            row.put("program_unify_id", coalesceStr(
                    c1State != null ? c1State.getString("id") : null,
                    cState != null ? cState.getString("id") : null,
                    "0"));
            row.put("condition_type", "2");
            row.put("to_c_program_name", coalesceStr(
                    un2 != null ? un2.getString("to_c_program_name") : null,
                    cState != null ? cState.getString("to_c_program_name") : null));
            row.put("partner_name", coalesceStr(
                    c1State != null ? c1State.getString("partner_name") : null,
                    cState != null ? cState.getString("partner_name") : null));
            row.put("program_name", coalesceStr(
                    c1State != null ? c1State.getString("program_name") : null,
                    cState != null ? cState.getString("program_name") : null));
            row.put("country", gate.getString("country"));
            row.put("country_id", gate.getString("country_id"));
            row.put("province", province);
            row.put("province_id", gate.getString("province_id"));
            row.put("state", coalesceStr(
                    c1State != null ? c1State.getString("state") : null,
                    cState != null ? cState.getString("state") : null));
            row.put("zip_code", gate.getString("post_code"));
            row.put("utility", coalesceStr(
                    c1State != null ? c1State.getString("utility") : null,
                    cState != null ? cState.getString("utility") : null));
            row.put("program_id", coalesceStr(
                    c1State != null ? c1State.getString("program_id") : null,
                    cState != null ? cState.getString("program_id") : null));
            row.put("state_code", provinceCode);
            row.put("is_or_not", un2Exists ? "1" : "0");
            row.put("active_time", gate.getString("active_time"));
            row.put("local_active_time", gate.getString("local_active_time"));
            row.put("enroll_approved_time", un2 != null ? un2.getString("enroll_approved_time") : null);
            row.put("program_attending_status", un2 != null ? un2.getString("program_attending_status") : "-1");
            row.put("sys_hd_version", gate.getString("sys_hd_version"));
            row.put("partner_id", coalesceStr(
                    c1State != null ? c1State.getString("partner_id") : null,
                    cState != null ? cState.getString("partner_id") : null));
            row.put("partner_program_id", coalesceStr(
                    c1State != null ? c1State.getString("partner_program_id") : null,
                    cState != null ? cState.getString("partner_program_id") : null));

            emit(op, row, out);
        }
    }

    private void emit(String op, JSONObject row, Collector<String> out) {
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", row);
        out.collect(result.toJSONString());
    }

    private String coalesceStr(String... values) {
        for (String v : values) {
            if (v != null) return v;
        }
        return null;
    }

    // ========== Dimension table queries ==========

    private JSONObject lookupGateway(String gatewayId) {
        if (gatewayId == null || gatewayId.isEmpty()) return null;
        // Filter out TEST devices
        if (gatewayId.toUpperCase().contains("TEST")) return null;

        JSONObject cached = gatewayCache.get(gatewayId);
        if (cached != null) return cached;

        String sql = "SELECT id, country, country_id, province, province_id, post_code, active_time, local_active_time, sys_hd_version, " +
                "CASE " +
                "  WHEN post_code REGEXP '[^0-9]' OR post_code IS NULL THEN NULL " +
                "  WHEN LENGTH(post_code) > 5 THEN SUBSTRING(post_code, 1, 5) " +
                "  WHEN LENGTH(post_code) < 5 THEN LPAD(post_code, 5, '0') " +
                "  ELSE post_code " +
                "END AS std_postcode " +
                "FROM ods_hes_rds_iot_gateway_si WHERE id = ? AND active_status = 1 AND UPPER(id) NOT LIKE '%TEST%'";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, gatewayId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getString("id"));
                    dim.put("country", rs.getString("country"));
                    dim.put("country_id", rs.getString("country_id"));
                    dim.put("province", rs.getString("province"));
                    dim.put("province_id", rs.getString("province_id"));
                    dim.put("post_code", rs.getString("post_code"));
                    dim.put("active_time", rs.getString("active_time"));
                    dim.put("local_active_time", rs.getString("local_active_time"));
                    dim.put("std_postcode", rs.getString("std_postcode"));
                    dim.put("sys_hd_version", rs.getString("sys_hd_version"));
                    gatewayCache.put(gatewayId, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query iot_gateway, id={}, error={}", gatewayId, e.getMessage());
            reconnect();
        }
        return null;
    }

    private List<JSONObject> lookupDeviceUnify(String gatewayId) {
        List<JSONObject> list = new ArrayList<>();
        if (gatewayId == null || gatewayId.isEmpty()) return list;
        List<JSONObject> cached = deviceUnifyCache.get(gatewayId);
        if (cached != null) return cached;

        String sql = "SELECT gateway_id, program_unify_id, to_c_program_name, program_attending_status, enroll_approved_time " +
                "FROM ods_hes_rds_program_device_unify_si WHERE gateway_id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, gatewayId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    JSONObject row = new JSONObject();
                    row.put("gateway_id", rs.getString("gateway_id"));
                    row.put("program_unify_id", rs.getString("program_unify_id"));
                    row.put("to_c_program_name", rs.getString("to_c_program_name"));
                    row.put("program_attending_status", rs.getString("program_attending_status"));
                    row.put("enroll_approved_time", rs.getString("enroll_approved_time"));
                    list.add(row);
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query device_unify, gateway_id={}, error={}", gatewayId, e.getMessage());
            reconnect();
        }
        deviceUnifyCache.put(gatewayId, list);
        return list;
    }

    private List<JSONObject> lookupPostcode(String stdPostcode) {
        List<JSONObject> list = new ArrayList<>();
        if (stdPostcode == null || stdPostcode.isEmpty()) return list;
        List<JSONObject> cached = postcodeCache.get(stdPostcode);
        if (cached != null) return cached;

        String sql = "SELECT program_id, partner_id, state, postcode FROM ods_hes_rds_program_postcode_si WHERE postcode = ? AND program_id IS NOT NULL";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, stdPostcode);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    JSONObject row = new JSONObject();
                    row.put("program_id", rs.getString("program_id"));
                    row.put("partner_id", rs.getString("partner_id"));
                    row.put("state", rs.getString("state"));
                    list.add(row);
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query program_postcode, postcode={}, error={}", stdPostcode, e.getMessage());
            reconnect();
        }
        postcodeCache.put(stdPostcode, list);
        return list;
    }

    private JSONObject lookupProgramUnifyByPostcode(String programId, String partnerId, String countryId) {
        if (programId == null || partnerId == null || countryId == null || countryId.isEmpty()) return null;
        String cacheKey = "byPostcode|" + programId + "|" + partnerId + "|" + countryId;
        JSONObject cached = programUnifyCache.get(cacheKey);
        if (cached != null) return cached;

        String sql = "SELECT id, to_c_program_name, partner_name, program_name, state, utility, partner_id, partner_program_id " +
                "FROM ods_hes_rds_program_unify_si " +
                "WHERE postcode_program_id = ? AND postcode_partner_id = ? AND condition_type = 1 AND country_id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, programId);
            ps.setString(2, partnerId);
            ps.setString(3, countryId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getString("id"));
                    dim.put("to_c_program_name", rs.getString("to_c_program_name"));
                    dim.put("partner_name", rs.getString("partner_name"));
                    dim.put("program_name", rs.getString("program_name"));
                    dim.put("state", rs.getString("state"));
                    dim.put("utility", rs.getString("utility"));
                    dim.put("partner_id", rs.getString("partner_id"));
                    dim.put("partner_program_id", rs.getString("partner_program_id"));
                    programUnifyCache.put(cacheKey, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query program_unify(postcode), error={}", e.getMessage());
            reconnect();
        }
        return null;
    }

    private JSONObject lookupProgramUnifyById(String id) {
        if (id == null || id.isEmpty()) return null;
        String cacheKey = "byId|" + id;
        JSONObject cached = programUnifyCache.get(cacheKey);
        if (cached != null) return cached;

        String sql = "SELECT id, to_c_program_name, partner_name, program_name, state, utility, program_id, condition_type, partner_id, partner_program_id " +
                "FROM ods_hes_rds_program_unify_si WHERE id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getString("id"));
                    dim.put("to_c_program_name", rs.getString("to_c_program_name"));
                    dim.put("partner_name", rs.getString("partner_name"));
                    dim.put("program_name", rs.getString("program_name"));
                    dim.put("state", rs.getString("state"));
                    dim.put("utility", rs.getString("utility"));
                    dim.put("program_id", rs.getString("program_id"));
                    dim.put("condition_type", rs.getString("condition_type"));
                    dim.put("partner_id", rs.getString("partner_id"));
                    dim.put("partner_program_id", rs.getString("partner_program_id"));
                    programUnifyCache.put(cacheKey, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query program_unify(id), id={}, error={}", id, e.getMessage());
            reconnect();
        }
        return null;
    }

    private JSONObject lookupProgramUnifyByIdAndType(String id, int conditionType) {
        if (id == null || id.isEmpty()) return null;
        String cacheKey = "byIdType|" + id + "|" + conditionType;
        JSONObject cached = programUnifyCache.get(cacheKey);
        if (cached != null) return cached;

        String sql = "SELECT id, to_c_program_name, partner_name, program_name, state, utility, program_id, partner_id, partner_program_id " +
                "FROM ods_hes_rds_program_unify_si WHERE id = ? AND condition_type = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, id);
            ps.setInt(2, conditionType);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getString("id"));
                    dim.put("to_c_program_name", rs.getString("to_c_program_name"));
                    dim.put("partner_name", rs.getString("partner_name"));
                    dim.put("program_name", rs.getString("program_name"));
                    dim.put("state", rs.getString("state"));
                    dim.put("utility", rs.getString("utility"));
                    dim.put("program_id", rs.getString("program_id"));
                    dim.put("partner_id", rs.getString("partner_id"));
                    dim.put("partner_program_id", rs.getString("partner_program_id"));
                    programUnifyCache.put(cacheKey, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query program_unify(id+type), id={}, error={}", id, e.getMessage());
            reconnect();
        }
        return null;
    }

    private JSONObject lookupWorldProvince(String countryId, String provinceId) {
        if (countryId == null || countryId.isEmpty() || provinceId == null || provinceId.isEmpty()) return null;
        String cacheKey = countryId + "|" + provinceId;
        JSONObject cached = worldProvinceCache.get(cacheKey);
        if (cached != null) return cached;

        String sql = "SELECT province_code, province_en FROM ods_hes_rds_world_provinces_si WHERE id = ? AND country_id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, provinceId);
            ps.setString(2, countryId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("province_code", rs.getString("province_code"));
                    dim.put("province_en", rs.getString("province_en"));
                    worldProvinceCache.put(cacheKey, dim);
                    return dim;
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query world_provinces, country_id={}, id={}, error={}", countryId, provinceId, e.getMessage());
            reconnect();
        }
        return null;
    }

    private List<JSONObject> lookupProgramUnifyByState(String provinceCode, String countryId) {
        List<JSONObject> list = new ArrayList<>();
        if (provinceCode == null || provinceCode.isEmpty() || countryId == null || countryId.isEmpty()) return list;
        String cacheKey = provinceCode + "|" + countryId;
        List<JSONObject> cached = programUnifyStateCache.get(cacheKey);
        if (cached != null) return cached;

        String pattern = "\"" + provinceCode + "\"";
        String sql = "SELECT id, to_c_program_name, partner_name, program_name, state, utility, program_id, partner_id, partner_program_id " +
                "FROM ods_hes_rds_program_unify_si WHERE condition_type = 2 AND LOCATE(?, state) > 0 AND country_id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, pattern);
            ps.setString(2, countryId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    JSONObject dim = new JSONObject();
                    dim.put("id", rs.getString("id"));
                    dim.put("to_c_program_name", rs.getString("to_c_program_name"));
                    dim.put("partner_name", rs.getString("partner_name"));
                    dim.put("program_name", rs.getString("program_name"));
                    dim.put("state", rs.getString("state"));
                    dim.put("utility", rs.getString("utility"));
                    dim.put("program_id", rs.getString("program_id"));
                    dim.put("partner_id", rs.getString("partner_id"));
                    dim.put("partner_program_id", rs.getString("partner_program_id"));
                    list.add(dim);
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query program_unify(state), provinceCode={}, error={}", provinceCode, e.getMessage());
            reconnect();
        }
        programUnifyStateCache.put(cacheKey, list);
        return list;
    }

    private void reconnect() {
        try { if (connection != null && !connection.isClosed()) connection.close(); } catch (Exception ignored) {}
        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
            LOG.info("StarRocks JDBC reconnection successful");
        } catch (Exception e) {
            LOG.error("StarRocks JDBC reconnection failed", e);
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) connection.close();
    }
}
