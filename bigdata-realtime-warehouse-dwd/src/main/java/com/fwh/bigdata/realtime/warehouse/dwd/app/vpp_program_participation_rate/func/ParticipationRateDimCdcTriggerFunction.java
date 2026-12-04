package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;

/**
 * Dimension Table CDC Trigger Function for Participation Rate:
 * <p>
 * Listens to binlog changes from iot_gateway / program_unify / program_device_unify tables.
 * When relevant fields change, extracts associated gateway_id to trigger downstream recalculation.
 * <p>
 * Different from DwdDimCdcTriggerFunction:
 * - Also listens to program_device_unify table changes (for participation rate calculation)
 * - Different relevant field sets specific to participation rate calculation
 */
public class ParticipationRateDimCdcTriggerFunction extends RichFlatMapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ParticipationRateDimCdcTriggerFunction.class);

    // Relevant fields for participation rate calculation
    private static final Set<String> PROGRAM_UNIFY_FIELDS = new HashSet<>(Arrays.asList(
            "partner_id", "partner_name", "program_id", "program_name",
            "partner_program_id", "to_c_program_name", "state", "utility",
            "condition_type", "postcode_program_id", "postcode_partner_id", "country_id"
    ));
    
    private static final Set<String> IOT_GATEWAY_FIELDS = new HashSet<>(Arrays.asList(
            "country", "country_id", "province", "province_id",
            "post_code", "active_status", "active_time", "local_active_time", "sys_hd_version"
    ));
    
    private static final Set<String> DEVICE_UNIFY_FIELDS = new HashSet<>(Arrays.asList(
            "gateway_id", "program_unify_id", "to_c_program_name",
            "program_attending_status", "enroll_approved_time"
    ));

    private final EnvConfig envConfig;
    private transient Connection connection;

    public ParticipationRateDimCdcTriggerFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
        LOG.info("ParticipationRateDimCdcTriggerFunction StarRocks JDBC connection established");
    }

    @Override
    public void flatMap(String value, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;
        JSONObject cdc = JSON.parseObject(value);
        if (cdc == null) return;
        String op = cdc.getString("op");
        // Skip snapshot reads - only process real-time changes
        if ("r".equals(op)) return;

        JSONObject after = cdc.getJSONObject("after");
        JSONObject before = cdc.getJSONObject("before");
        JSONObject source = cdc.getJSONObject("source");
        String table = source != null ? source.getString("table") : "";

        Set<String> gatewayIds = new LinkedHashSet<>();

        if ("iot_gateway".equals(table)) {
            // Check if relevant fields changed
            if ("u".equals(op) && before != null && after != null
                    && !hasRelevantFieldChanged(before, after, IOT_GATEWAY_FIELDS)) {
                LOG.debug("Skip iot_gateway irrelevant field update: id={}", after.get("id"));
                return;
            }
            if (after != null && after.getString("id") != null) gatewayIds.add(after.getString("id"));
            if (before != null && before.getString("id") != null) gatewayIds.add(before.getString("id"));
            
        } else if ("program_device_unify".equals(table)) {
            // Check if relevant fields changed
            if ("u".equals(op) && before != null && after != null
                    && !hasRelevantFieldChanged(before, after, DEVICE_UNIFY_FIELDS)) {
                LOG.debug("Skip program_device_unify irrelevant field update: gateway_id={}", after.get("gateway_id"));
                return;
            }
            if (after != null && after.getString("gateway_id") != null) gatewayIds.add(after.getString("gateway_id"));
            if (before != null && before.getString("gateway_id") != null) gatewayIds.add(before.getString("gateway_id"));
            
        } else if ("program_unify".equals(table)) {
            // Check if relevant fields changed
            if ("u".equals(op) && before != null && after != null
                    && !hasRelevantFieldChanged(before, after, PROGRAM_UNIFY_FIELDS)) {
                LOG.debug("Skip program_unify irrelevant field update: id={}", after.get("id"));
                return;
            }
            // program_unify changes may affect multiple devices
            String programUnifyId = after != null ? after.getString("id") : (before != null ? before.getString("id") : null);
            if (programUnifyId != null) {
                lookupGatewayIdsByProgramUnifyId(programUnifyId, gatewayIds);
            }
        }

        // Emit trigger messages for each affected gateway
        for (String gid : gatewayIds) {
            JSONObject msg = new JSONObject();
            msg.put("op", "u");
            JSONObject data = new JSONObject();
            data.put("gateway_id", gid);
            msg.put("data", data);
            out.collect(msg.toJSONString());
        }
    }

    /**
     * Check if any relevant field has changed between before and after states
     */
    private boolean hasRelevantFieldChanged(JSONObject before, JSONObject after, Set<String> fields) {
        for (String field : fields) {
            Object oldVal = before.get(field);
            Object newVal = after.get(field);
            if (!Objects.equals(String.valueOf(oldVal), String.valueOf(newVal))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Look up all gateway_ids associated with a program_unify_id
     */
    private void lookupGatewayIdsByProgramUnifyId(String programUnifyId, Set<String> gatewayIds) {
        String sql = "SELECT gateway_id FROM ods_hes_rds_program_device_unify_si WHERE program_unify_id = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, programUnifyId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String gid = rs.getString("gateway_id");
                    if (gid != null && !gid.isEmpty()) {
                        gatewayIds.add(gid);
                    }
                }
            }
        } catch (Exception e) {
            LOG.error("Failed to query program_device_unify, program_unify_id={}, error={}", programUnifyId, e.getMessage());
            reconnect();
        }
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
