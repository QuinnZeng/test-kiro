package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;

/**
 * Participation Rate Full Initialization Source
 * <p>
 * At job startup, scans all devices from StarRocks ods_hes_rds_iot_gateway_si table
 * where active_status=1 and not TEST devices.
 * Generates a simulated gateway CDC message (op=u) for each device and injects into
 * the participation_rate processing stream.
 * <p>
 * This ensures that even if a device has never had a CDC change, it can still be
 * processed by ParticipationRateJoinFunction.
 * <p>
 * Characteristics:
 * - Finite data source: automatically ends after scanning (isRunning=false)
 * - Executes only once at job startup
 * - Parallelism set to 1 to avoid duplicate scans
 */
public class ParticipationRateInitSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(ParticipationRateInitSource.class);

    private final EnvConfig envConfig;
    private volatile boolean isRunning = true;

    public ParticipationRateInitSource(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        LOG.info("[ParticipationRateInit] Starting full scan of active gateways...");

        String jdbcUrl = envConfig.getStarrocksJdbcUrl();
        String username = envConfig.getStarrocksUsername();
        String password = envConfig.getStarrocksPassword();

        String sql = "SELECT id FROM ods_hes_rds_iot_gateway_si " +
                "WHERE active_status = 1 AND UPPER(id) NOT LIKE '%TEST%'";

        int count = 0;
        try (Connection conn = DriverManager.getConnection(jdbcUrl, username, password);
             PreparedStatement ps = conn.prepareStatement(sql);
             ResultSet rs = ps.executeQuery()) {

            while (rs.next() && isRunning) {
                String gatewayId = rs.getString("id");
                if (gatewayId == null || gatewayId.isEmpty()) continue;

                // Build simulated gateway CDC message, format consistent with ods_hes_rds_iot_gateway_si topic
                JSONObject data = new JSONObject();
                data.put("id", gatewayId);

                JSONObject message = new JSONObject();
                message.put("op", "u");
                message.put("data", data);

                ctx.collect(message.toJSONString());
                count++;
            }
        } catch (Exception e) {
            LOG.error("[ParticipationRateInit] Full scan failed after {} records", count, e);
        }

        LOG.info("[ParticipationRateInit] Full scan completed, total gateways emitted: {}", count);
        isRunning = false;
    }

    @Override
    public void cancel() {
        isRunning = false;
    }
}
