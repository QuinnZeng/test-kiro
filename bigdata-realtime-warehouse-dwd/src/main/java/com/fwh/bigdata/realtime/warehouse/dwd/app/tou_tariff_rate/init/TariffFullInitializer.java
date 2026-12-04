package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.init;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksStreamLoadBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

/**
 * Tariff 电价全量初始化器。
 * <p>
 * 在 DwdTouTariffRateJob 启动时执行一次全量初始化：
 * 1. 从 StarRocks ODS 表全量查询所有设备电价数据（UNION ALL 两个分支）
 * 2. 在 Java 层完成 month 拆分、时间段切分、wave_type 映射
 * 3. 通过 StreamLoad 批量写入 dim_device_tariff_rate_range_hi（性能远优于 JDBC INSERT）
 * <p>
 * 初始化完成后，Kafka Source 从 LATEST 位置消费增量，不再需要重放历史消息。
 */
public class TariffFullInitializer {

    private static final Logger LOG = LoggerFactory.getLogger(TariffFullInitializer.class);
    private static final int BATCH_SIZE = 5000;

    private final EnvConfig envConfig;
    private final String sinkTable;

    public TariffFullInitializer(EnvConfig envConfig, String sinkTable) {
        this.envConfig = envConfig;
        this.sinkTable = sinkTable;
    }

    /**
     * 执行全量初始化，同步阻塞直到完成。
     * 采用分页查询（ORDER BY + LIMIT/OFFSET）分批读取，
     * 通过 StarRocksStreamLoadBuffer 批量 Stream Load 写入，
     * 避免 JDBC executeBatch 逐批事务的性能瓶颈。
     */
    public void run() {
        LOG.info("开始 Tariff 全量初始化，目标表: {}", sinkTable);
        long startTime = System.currentTimeMillis();

        String time = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm:ss"));
        String baseQuerySql = buildFullTariffQuerySql();

        int totalRead = 0;
        int totalWritten = 0;
        int offset = 0;

        StarRocksStreamLoadBuffer streamLoadBuffer = new StarRocksStreamLoadBuffer();

        try {
            while (true) {
                String pagedSql = baseQuerySql
                        + " ORDER BY gateway_id, template_id, day_type"
                        + " LIMIT " + BATCH_SIZE + " OFFSET " + offset;

                int pageRead = 0;
                try (Connection queryConn = StarRocksQueryUtils.getConnection(envConfig);
                     java.sql.PreparedStatement queryPs = queryConn.prepareStatement(pagedSql);
                     java.sql.ResultSet rs = queryPs.executeQuery()) {

                    while (rs.next()) {
                        totalRead++;
                        pageRead++;

                        String waveType = rs.getString("wave_type");
                        if (waveType == null) continue;

                        int waveTypeInt;
                        try {
                            waveTypeInt = Integer.parseInt(waveType.trim());
                        } catch (NumberFormatException e) {
                            continue;
                        }

                        String startHourTime = rs.getString("start_hour_time");
                        String endHourTime = rs.getString("end_hour_time");
                        String monthStr = rs.getString("month");
                        String dayTypeStr = rs.getString("day_type");

                        if (monthStr == null || monthStr.trim().isEmpty() || dayTypeStr == null) continue;

                        int dayTypeInt;
                        try {
                            dayTypeInt = Integer.parseInt(dayTypeStr.trim());
                        } catch (NumberFormatException e) {
                            continue;
                        }

                        JSONObject row = new JSONObject();
                        row.put("eletic_rate_valley", emptyToNull(rs.getString("eletic_rate_valley")));
                        row.put("eletic_rate_shoulder", emptyToNull(rs.getString("eletic_rate_shoulder")));
                        row.put("eletic_rate_peak", emptyToNull(rs.getString("eletic_rate_peak")));
                        row.put("eletic_rate_sharp", emptyToNull(rs.getString("eletic_rate_sharp")));
                        row.put("eletic_rate_super_off_peak", emptyToNull(rs.getString("eletic_rate_super_off_peak")));
                        row.put("eletic_sell_valley", emptyToNull(rs.getString("eletic_sell_valley")));
                        row.put("eletic_sell_shoulder", emptyToNull(rs.getString("eletic_sell_shoulder")));
                        row.put("eletic_sell_peak", emptyToNull(rs.getString("eletic_sell_peak")));
                        row.put("eletic_sell_sharp", emptyToNull(rs.getString("eletic_sell_sharp")));
                        row.put("eletic_sell_super_off_peak", emptyToNull(rs.getString("eletic_sell_super_off_peak")));

                        String tariffPrice = getTariffPriceByWaveType(row, waveType);
                        String tariffSellPrice = getTariffSellPriceByWaveType(row, waveType);
                        List<String> timeRanges = timeRangeDeal(startHourTime, endHourTime);
                        String[] months = monthStr.split(",");

                        String gatewayId = rs.getString("gateway_id");
                        String fromType = rs.getString("from_type");
                        String nbtType = rs.getString("nbt_type");
                        String eletricCompanyId = rs.getString("eletric_company_id");
                        String electricCompany = rs.getString("electric_company");
                        String eleCompanyFullName = rs.getString("ele_company_full_name");
                        String derSchdule = rs.getString("der_schdule");
                        String templateId = rs.getString("template_id");
                        String countryId = rs.getString("country_id");
                        String countryZh = rs.getString("country_zh");
                        String countryEn = rs.getString("country_en");
                        String provinceEn = rs.getString("province_en");
                        String provinceId = rs.getString("province_id");
                        String provinceZh = rs.getString("province_zh");
                        String seasonName = rs.getString("season_name");
                        String dayName = rs.getString("day_name");

                        for (String timeRange : timeRanges) {
                            for (String monthRaw : months) {
                                String monthTrimmed = monthRaw.trim();
                                if (monthTrimmed.isEmpty()) continue;
                                int monthInt;
                                try {
                                    monthInt = Integer.parseInt(monthTrimmed);
                                } catch (NumberFormatException e) {
                                    continue;
                                }

                                JSONObject resultRow = new JSONObject();
                                resultRow.put("gateway_id", emptyToNull(gatewayId));
                                resultRow.put("month", monthInt);
                                resultRow.put("day_type", dayTypeInt);
                                resultRow.put("time_range", timeRange);
                                resultRow.put("from_type", emptyToNull(fromType));
                                resultRow.put("nbt_type", emptyToNull(nbtType));
                                resultRow.put("eletric_company_id", emptyToNull(eletricCompanyId));
                                resultRow.put("electric_company", emptyToNull(electricCompany));
                                resultRow.put("ele_company_full_name", emptyToNull(eleCompanyFullName));
                                resultRow.put("der_schdule", emptyToNull(derSchdule));
                                resultRow.put("wave_type", waveTypeInt);
                                resultRow.put("template_id", emptyToNull(templateId));
                                resultRow.put("country_id", emptyToNull(countryId));
                                resultRow.put("country_zh", emptyToNull(countryZh));
                                resultRow.put("country_en", emptyToNull(countryEn));
                                resultRow.put("province_en", emptyToNull(provinceEn));
                                resultRow.put("province_id", emptyToNull(provinceId));
                                resultRow.put("province_zh", emptyToNull(provinceZh));
                                resultRow.put("season_name", emptyToNull(seasonName));
                                resultRow.put("day_name", emptyToNull(dayName));
                                resultRow.put("tariff_price", tariffPrice);
                                resultRow.put("tariff_sell_price", tariffSellPrice);
                                resultRow.put("create_time", time);
                                resultRow.put("update_time", time);

                                StarRocksStreamLoadBuffer.FlushResult flushResult =
                                        streamLoadBuffer.add(envConfig, sinkTable, resultRow.toJSONString(), null);
                                if (flushResult != null) {
                                    totalWritten += flushResult.getRecordCount();
                                    LOG.info("Tariff 初始化进度: 已读 {} 行，已写 {} 条", totalRead, totalWritten);
                                }
                            }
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
            LOG.error("Tariff 全量初始化失败", e);
            throw new RuntimeException("Tariff 全量初始化失败", e);
        }

        long duration = System.currentTimeMillis() - startTime;
        LOG.info("Tariff 全量初始化完成，读取原始行 {}，写入 {} 条，耗时 {}ms", totalRead, totalWritten, duration);
    }

    /**
     * 全量查询 SQL（不带 gateway_id 过滤，两个分支 UNION ALL）
     */
    private String buildFullTariffQuerySql() {
        return "SELECT * FROM ("
                // 分支1: device
                + "SELECT "
                + "  t1.gateway_id, 'device' as from_type, 'nbt_type' as nbt_type, "
                + "  t1.eletric_company_id, t1.electric_company, t1.ele_company_full_name, "
                + "  t1.der_schdule, CAST(t1.id AS VARCHAR) as template_id, "
                + "  t1.country_id, t1.country_zh, t1.country_en, "
                + "  t1.province_en, t1.province_id, t1.province_zh, "
                + "  t2.season_name, t2.day_name, CAST(t2.day_type AS VARCHAR) as day_type, t2.month, "
                + "  t2.eletic_rate_peak, t2.eletic_rate_shoulder, t2.eletic_rate_valley, "
                + "  t2.eletic_rate_sharp, t2.eletic_rate_super_off_peak, "
                + "  t2.eletic_sell_peak, t2.eletic_sell_shoulder, t2.eletic_sell_valley, "
                + "  t2.eletic_sell_sharp, t2.eletic_sell_super_off_peak, "
                + "  t3.start_hour_time, t3.end_hour_time, CAST(t3.wave_type AS VARCHAR) as wave_type "
                + "FROM ods_hes_rds_iot_tou_setting_si t1 "
                + "LEFT JOIN ods_hes_rds_iot_tou_template_strategy_si t2 ON t1.id = t2.template_id "
                + "LEFT JOIN ods_hes_rds_iot_tou_template_strategy_detail_si t3 ON t2.id = t3.strategy_id "
                + "WHERE t1.template_from_type != 0 "
                + "  AND t1.electricity_type != 2 "
                + "  AND t1.energy_incentives_type = 0 "
                + "  AND t1.gateway_id IS NOT NULL "
                + " UNION ALL "
                // 分支2: tou
                + "SELECT "
                + "  t0.gateway_id, 'tou' as from_type, t1.nbt_type, "
                + "  t1.eletric_company_id, t1.electric_company, t1.ele_company_full_name, "
                + "  t1.der_schdule, CAST(t1.id AS VARCHAR) as template_id, "
                + "  t1.country_id, t1.country_zh, t1.country_en, "
                + "  t1.province_en, t1.province_id, t1.province_zh, "
                + "  t2.season_name, t2.day_name, CAST(t2.day_type AS VARCHAR) as day_type, t2.month, "
                + "  t2.eletic_rate_peak, t2.eletic_rate_shoulder, t2.eletic_rate_valley, "
                + "  t2.eletic_rate_sharp, t2.eletic_rate_super_off_peak, "
                + "  t2.eletic_sell_peak, t2.eletic_sell_shoulder, t2.eletic_sell_valley, "
                + "  t2.eletic_sell_sharp, t2.eletic_sell_super_off_peak, "
                + "  t3.start_hour_time, t3.end_hour_time, CAST(t3.wave_type AS VARCHAR) as wave_type "
                + "FROM (SELECT gateway_id, template_id FROM ods_hes_rds_iot_tou_setting_si "
                + "      WHERE template_from_type = 0 AND electricity_type != 2 "
                + "        AND work_mode = 1 AND energy_incentives_type = 0 "
                + "        AND gateway_id IS NOT NULL) t0 "
                + "LEFT JOIN ods_hes_rds_iot_tou_new_template_si t1 ON t0.template_id = t1.id "
                + "LEFT JOIN ods_hes_rds_iot_tou_new_template_strategy_si t2 ON t1.id = t2.template_id "
                + "LEFT JOIN ods_hes_rds_iot_tou_new_template_strategy_detail_si t3 ON t2.id = t3.strategy_id"
                + ") AS tab WHERE wave_type IS NOT NULL";
    }

    private String getTariffPriceByWaveType(JSONObject row, String waveType) {
        switch (waveType) {
            case "0": return emptyToNull(row.getString("eletic_rate_valley"));
            case "1": return emptyToNull(row.getString("eletic_rate_shoulder"));
            case "2": return emptyToNull(row.getString("eletic_rate_peak"));
            case "3": return emptyToNull(row.getString("eletic_rate_sharp"));
            case "4": return emptyToNull(row.getString("eletic_rate_super_off_peak"));
            default: return null;
        }
    }

    private String getTariffSellPriceByWaveType(JSONObject row, String waveType) {
        switch (waveType) {
            case "0": return emptyToNull(row.getString("eletic_sell_valley"));
            case "1": return emptyToNull(row.getString("eletic_sell_shoulder"));
            case "2": return emptyToNull(row.getString("eletic_sell_peak"));
            case "3": return emptyToNull(row.getString("eletic_sell_sharp"));
            case "4": return emptyToNull(row.getString("eletic_sell_super_off_peak"));
            default: return null;
        }
    }

    private static String emptyToNull(String value) {
        return (value == null || value.isEmpty() || "null".equals(value)) ? null : value;
    }

    public static List<String> timeRangeDeal(String startHourTime, String endHourTime) {
        if (startHourTime == null) startHourTime = "00:00";
        if (endHourTime == null) endHourTime = "00:00";

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("HH:mm");
        List<String> timeRanges = new ArrayList<>();
        String endHourFlag = endHourTime;

        if (endHourTime.equals("24:00")) endHourTime = "23:59";

        LocalTime start = LocalTime.parse(startHourTime, formatter);
        LocalTime end = LocalTime.parse(endHourTime, formatter);
        start = start.plusMinutes(30);
        if (start.getMinute() != 0) start = start.minusMinutes(start.getMinute() % 30);
        if (end.getMinute() % 30 != 0) end = end.minusMinutes(end.getMinute() % 30);

        for (LocalTime t = start; t.isBefore(end); t = t.plusMinutes(30)) {
            timeRanges.add(t.format(formatter));
        }
        if (!endHourTime.equals("00:00")) timeRanges.add(end.format(formatter));
        if (endHourFlag.equals("24:00")) timeRanges.add("00:00");

        return timeRanges;
    }
}
