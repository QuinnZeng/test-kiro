package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.init;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksStreamLoadBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.util.List;

/**
 * NEM 电价全量初始化器。
 * <p>
 * 在 DwdTouTariffRateJob 启动时执行一次全量初始化：
 * 1. 从 StarRocks ODS 表全量查询 schedule_bundled_rates 数据
 * 2. 在 Java 层完成 splitHourToHalfHours 时间段转换
 * 3. 通过 StreamLoad 批量写入 dim_device_nem_tariff_rate_hi（性能远优于 JDBC INSERT）
 * <p>
 * 初始化完成后，Kafka Source 从 LATEST 位置消费增量。
 */
public class NemFullInitializer {

    private static final Logger LOG = LoggerFactory.getLogger(NemFullInitializer.class);
    private static final int BATCH_SIZE = 5000;

    private final EnvConfig envConfig;
    private final String sinkTable;

    public NemFullInitializer(EnvConfig envConfig, String sinkTable) {
        this.envConfig = envConfig;
        this.sinkTable = sinkTable;
    }

    /**
     * 执行全量初始化，同步阻塞直到完成。
     * 采用分页查询（ORDER BY + LIMIT/OFFSET）分批读取，
     * 通过 StarRocksStreamLoadBuffer 批量 Stream Load 写入。
     */
    public void run() {
        LOG.info("开始 NEM 全量初始化，目标表: {}", sinkTable);
        long startTime = System.currentTimeMillis();

        String baseQuerySql = "SELECT id, order_no, electric_company_abbr, electric_company_full, "
                + "nbt_type, year, month, hour, day_type, rate, update_time, create_time "
                + "FROM ods_hes_rds_schedule_bundled_rates_si";

        int totalWritten = 0;
        int offset = 0;

        StarRocksStreamLoadBuffer streamLoadBuffer = new StarRocksStreamLoadBuffer();

        try {
            while (true) {
                String pagedSql = baseQuerySql
                        + " ORDER BY id"
                        + " LIMIT " + BATCH_SIZE + " OFFSET " + offset;

                int pageRead = 0;
                try (Connection queryConn = StarRocksQueryUtils.getConnection(envConfig);
                     java.sql.PreparedStatement queryPs = queryConn.prepareStatement(pagedSql);
                     java.sql.ResultSet rs = queryPs.executeQuery()) {

                    while (rs.next()) {
                        pageRead++;
                        String id = rs.getString("id");
                        String hour = rs.getString("hour");
                        if (id == null || hour == null) continue;

                        String timeRange;
                        try {
                            timeRange = splitHourToHalfHours(hour);
                        } catch (Exception e) {
                            LOG.warn("NEM hour 解析失败: id={}, hour={}", id, hour);
                            continue;
                        }

                        JSONObject resultRow = new JSONObject();
                        resultRow.put("id", id);
                        resultRow.put("order_no", emptyToNull(rs.getString("order_no")));
                        resultRow.put("electric_company_abbr", emptyToNull(rs.getString("electric_company_abbr")));
                        resultRow.put("electric_company_full", emptyToNull(rs.getString("electric_company_full")));
                        resultRow.put("nbt_type", emptyToNull(rs.getString("nbt_type")));
                        resultRow.put("year", emptyToNull(rs.getString("year")));
                        resultRow.put("month", emptyToNull(rs.getString("month")));
                        resultRow.put("hour", hour);
                        resultRow.put("day_type", emptyToNull(rs.getString("day_type")));
                        resultRow.put("rate", emptyToNull(rs.getString("rate")));
                        resultRow.put("time_range", timeRange);
                        resultRow.put("update_time", emptyToNull(rs.getString("update_time")));
                        resultRow.put("create_time", emptyToNull(rs.getString("create_time")));

                        StarRocksStreamLoadBuffer.FlushResult flushResult =
                                streamLoadBuffer.add(envConfig, sinkTable, resultRow.toJSONString(), null);
                        if (flushResult != null) {
                            totalWritten += flushResult.getRecordCount();
                            LOG.info("NEM 初始化已写入 {} 条", totalWritten);
                        }
                    }
                }

                offset += pageRead;
                if (pageRead < BATCH_SIZE) break;
            }

            // 强制 flush 剩余数据
            List<StarRocksStreamLoadBuffer.FlushResult> remaining = streamLoadBuffer.flush(envConfig);
            for (StarRocksStreamLoadBuffer.FlushResult r : remaining) {
                totalWritten += r.getRecordCount();
            }

        } catch (Exception e) {
            LOG.error("NEM 全量初始化失败", e);
            throw new RuntimeException("NEM 全量初始化失败", e);
        }

        long duration = System.currentTimeMillis() - startTime;
        LOG.info("NEM 全量初始化完成，写入 {} 条，耗时 {}ms", totalWritten, duration);
    }

    /**
     * 空字符串 / "null" 字符串 / null 统一返回 null，避免写入空字符串到 dim 表。
     */
    private static String emptyToNull(String value) {
        return (value == null || value.isEmpty() || "null".equals(value)) ? null : value;
    }

    /**
     * 将 hour（1-24）转换为半小时时间段字符串。
     * 例如: hour=1 → "00:30--01:00", hour=24 → "23:30--00:00"
     */
    private String splitHourToHalfHours(String hour) {
        int hours = Integer.parseInt(hour);
        int firstHalfStartMinute = (hours - 1) * 60 + 30;
        int secondHalfStartMinute = firstHalfStartMinute + 30;

        int firstHalfHour = firstHalfStartMinute / 60;
        int firstHalfMinute = firstHalfStartMinute % 60;
        int secondHalfHour = secondHalfStartMinute / 60;
        int secondHalfMinute = secondHalfStartMinute % 60;

        if (secondHalfHour >= 24) secondHalfHour -= 24;

        return String.format("%02d:%02d--%02d:%02d",
                firstHalfHour, firstHalfMinute, secondHalfHour, secondHalfMinute);
    }
}
