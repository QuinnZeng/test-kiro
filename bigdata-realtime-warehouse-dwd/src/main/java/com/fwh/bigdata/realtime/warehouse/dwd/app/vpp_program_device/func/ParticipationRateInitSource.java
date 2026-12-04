package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;

/**
 * Participation Rate 全量初始化 Source
 * <p>
 * 作业启动时，从 StarRocks 的 ods_hes_rds_iot_gateway_si 表中扫描所有 active_status=1 且非 TEST 的设备，
 * 为每个设备生成一条模拟的 gateway CDC 消息（op=u），注入到 participation_rate 的处理流中。
 * <p>
 * 这确保了即使设备从未发生过 CDC 变更，也能被 DwdParticipationRateJoinFunction 处理到。
 * <p>
 * 特点：
 * - 有限数据源：扫描完毕后自动结束（isRunning=false）
 * - 仅在作业启动时执行一次
 * - 并行度设为 1，避免重复扫描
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

                // 构造模拟的 gateway CDC 消息，格式与 ods_hes_rds_iot_gateway_si topic 一致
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
