package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * Tariff 电价计算处理函数（DIRECT 路径，单设备粒度）— 异步 JDBC 版本。
 * <p>
 * 核心改造：onTimer 里的 JDBC 查询改为后台线程异步执行，主线程立即返回，
 * checkpoint barrier 可以随时穿越，彻底解决积压消费时 checkpoint 超时问题。
 * <p>
 * Timer 区分方式：
 * - 业务 timer：由 processElement 注册，触发时间存在 lastTriggerTimerState
 * - 轮询 timer：由 ensurePollTimerRegistered 注册，触发时间存在 nextPollTimerState
 * - onTimer 里通过比较 timestamp 和 nextPollTimerState 来精确区分两种 timer
 */
public class TariffRateProcessFunction extends KeyedProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(TariffRateProcessFunction.class);
    private static final long DEDUP_INTERVAL_MS = 5000L;
    private static final long POLL_INTERVAL_MS = 100L;

    private final EnvConfig envConfig;
    private final String tariffSinkTable;

    /** 业务 timer 的触发时刻 */
    private transient ValueState<Long> lastTriggerTimerState;
    private transient ValueState<Boolean> dirtyFlagState;
    /** 轮询 timer 的精确触发时刻（用于在 onTimer 里区分两种 timer）*/
    private transient ValueState<Long> nextPollTimerState;

    private transient ExecutorService jdbcExecutor;
    private transient ConcurrentHashMap<String, Future<?>> pendingTasks;
    private transient ConcurrentLinkedQueue<List<String>> resultQueue;

    public TariffRateProcessFunction(EnvConfig envConfig, String tariffSinkTable) {
        this.envConfig = envConfig;
        this.tariffSinkTable = tariffSinkTable;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        lastTriggerTimerState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("lastTriggerTimer", Types.LONG));
        dirtyFlagState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("tariffDirtyFlag", Types.BOOLEAN));
        nextPollTimerState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("tariffNextPollTimer", Types.LONG));

        jdbcExecutor = Executors.newFixedThreadPool(4);
        pendingTasks = new ConcurrentHashMap<>();
        resultQueue = new ConcurrentLinkedQueue<>();
    }

    @Override
    public void close() throws Exception {
        if (jdbcExecutor != null) {
            jdbcExecutor.shutdown();
        }
    }

    @Override
    public void processElement(String message, Context ctx, Collector<String> out) throws Exception {
        // [TRACE-5] TariffRateProcessFunction 收到 key，确认 emit 是否到达下游
        LOG.info("[TARIFF-TRACE][5-PROCESS] key={}", message);
        ensurePollTimerRegistered(ctx);

        Long lastTimer = lastTriggerTimerState.value();
        long now = ctx.timerService().currentProcessingTime();
        long fireTime = now + DEDUP_INTERVAL_MS;

        if (lastTimer == null) {
            // 无 timer，正常注册
            ctx.timerService().registerProcessingTimeTimer(fireTime);
            lastTriggerTimerState.update(fireTime);
            LOG.info("[TARIFF-TRACE][6-TIMER] key={} 注册业务 timer, fireTime={}", message, fireTime);
        } else if (lastTimer <= now) {
            // timer 已过期：Job 重启后 processing time timer 不会自动恢复，
            // state 里的旧时间戳是僵尸值，需要清掉重新注册
            LOG.info("[TARIFF-TRACE][6-STALE-TIMER] key={} 检测到过期 timer lastTimer={} now={}, 清理并重新注册",
                    message, lastTimer, now);
            dirtyFlagState.clear();
            ctx.timerService().registerProcessingTimeTimer(fireTime);
            lastTriggerTimerState.update(fireTime);
        } else {
            // timer 还在有效期内，标记 dirty 等待触发
            dirtyFlagState.update(true);
            LOG.info("[TARIFF-TRACE][6-DIRTY] key={} timer 有效 lastTimer={}, 标记 dirty", message, lastTimer);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        // 通过精确时间戳区分轮询 timer 和业务 timer
        Long nextPoll = nextPollTimerState.value();
        if (nextPoll != null && timestamp == nextPoll) {
            // 这是轮询 timer：collect 已完成的结果，然后注册下一个轮询 timer
            drainResultQueue(out);
            nextPollTimerState.clear();
            long t = ctx.timerService().currentProcessingTime() + POLL_INTERVAL_MS;
            ctx.timerService().registerProcessingTimeTimer(t);
            nextPollTimerState.update(t);
            return;
        }

        // 这是业务 timer
        lastTriggerTimerState.clear();
        Boolean dirty = dirtyFlagState.value();
        dirtyFlagState.clear();

        String key = ctx.getCurrentKey();
        int sep = key.lastIndexOf('|');
        if (sep < 0) {
            LOG.warn("非法 key 格式: {}", key);
            return;
        }
        String id = key.substring(0, sep);
        String type = key.substring(sep + 1);

        if (!GatewayIdExtractFunction.TYPE_DIRECT.equals(type)) {
            LOG.info("[TARIFF-TRACE][7-NON-DIRECT] 忽略非 DIRECT 路径: type={}, key={}", type, key);
            return;
        }

        String gatewayId = id;
        LOG.info("[TARIFF-TRACE][7-TIMER-FIRE] gatewayId={} 业务 timer 触发, dirty={}", gatewayId, dirty);

        // 检查是否有未完成的任务，避免同一 gateway 并发
        Future<?> existing = pendingTasks.get(gatewayId);
        if (existing != null && !existing.isDone()) {
            // 上一个任务还在执行：补注册一个新的 timer，等待后再触发
            dirtyFlagState.update(true);
            long nextFire = ctx.timerService().currentProcessingTime() + DEDUP_INTERVAL_MS;
            ctx.timerService().registerProcessingTimeTimer(nextFire);
            lastTriggerTimerState.update(nextFire);
            LOG.info("[TARIFF-TRACE][7-PENDING] gatewayId={} 有未完成任务，延迟重试", gatewayId);
            return;
        }

        // 提交异步 JDBC 任务，主线程立即返回
        Future<?> future = jdbcExecutor.submit(() -> {
            try {
                LOG.info("异步开始处理 gatewayId={}", gatewayId);
                Set<String> oldKeys = queryOldKeysByGateway(gatewayId);
                LOG.info("[TARIFF-TRACE][8-OLD-KEYS] gatewayId={} 查到旧主键 {} 条", gatewayId, oldKeys.size());
                List<JSONObject> newRows = lookupAndComputeTariffByGateway(gatewayId);
                LOG.info("[TARIFF-TRACE][9-NEW-ROWS] gatewayId={} 查到新数据 {} 条", gatewayId, newRows.size());
                List<String> outputRows = buildOutputRows(gatewayId, oldKeys, newRows);
                if (!outputRows.isEmpty()) {
                    resultQueue.offer(outputRows);
                } else {
                    LOG.info("[TARIFF-TRACE][10-EMPTY] gatewayId={} 输出为空，不写入 dim 表", gatewayId);
                }
                LOG.info("异步完成 gatewayId={}, 输出 {} 条", gatewayId, outputRows.size());
            } catch (Exception e) {
                LOG.error("异步处理失败 gatewayId={}", gatewayId, e);
            } finally {
                pendingTasks.remove(gatewayId);
            }
        });
        pendingTasks.put(gatewayId, future);

        if (Boolean.TRUE.equals(dirty)) {
            long nextFire = ctx.timerService().currentProcessingTime() + DEDUP_INTERVAL_MS;
            ctx.timerService().registerProcessingTimeTimer(nextFire);
            lastTriggerTimerState.update(nextFire);
            LOG.info("[TARIFF-TRACE][DIRTY-RETRY] gatewayId={} 去重窗口期间有新消息，已补注册定时器", gatewayId);
        }
    }

    /**
     * 确保轮询 timer 已注册（只注册一次，之后由 onTimer 自己续注册）。
     */
    private void ensurePollTimerRegistered(Context ctx) throws Exception {
        Long nextPoll = nextPollTimerState.value();
        if (nextPoll == null) {
            long t = ctx.timerService().currentProcessingTime() + POLL_INTERVAL_MS;
            ctx.timerService().registerProcessingTimeTimer(t);
            nextPollTimerState.update(t);
        }
    }

    /**
     * 从 resultQueue 取出所有已完成的结果并 collect。
     * 同一 gateway 的所有输出行在同一批次连续 collect，保证先删后增原子性。
     */
    private void drainResultQueue(Collector<String> out) {
        List<String> batch;
        int totalRows = 0;
        while ((batch = resultQueue.poll()) != null) {
            for (String row : batch) {
                out.collect(row);
            }
            totalRows += batch.size();
        }
        if (totalRows > 0) {
            LOG.debug("轮询 timer collect {} 行", totalRows);
        }
    }

    // ==================== JDBC 查询（在后台线程执行）====================

    private Set<String> queryOldKeysByGateway(String gatewayId) {
        String sql = "SELECT month, day_type, time_range FROM " + tariffSinkTable
                + " WHERE gateway_id = ?";
        List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig, sql, gatewayId);
        Set<String> keys = new HashSet<>();
        for (JSONObject row : rows) {
            Integer month = row.getInteger("month");
            Integer dayType = row.getInteger("day_type");
            String timeRange = row.getString("time_range");
            if (month != null && dayType != null && timeRange != null) {
                keys.add(month + "|" + dayType + "|" + timeRange);
            }
        }
        return keys;
    }

    private List<JSONObject> lookupAndComputeTariffByGateway(String gatewayId) {
        String sql = buildTariffQuerySqlByGateway();
        List<JSONObject> queryResults = StarRocksQueryUtils.executeQuery(
                envConfig, sql, gatewayId, gatewayId);
        return computeTariffRows(queryResults, "gateway=" + gatewayId);
    }

    private List<String> buildOutputRows(String gatewayId, Set<String> oldKeys,
                                          List<JSONObject> newRows) {
        List<String> outputRows = new ArrayList<>();
        Set<String> newKeys = new HashSet<>();
        for (JSONObject row : newRows) {
            newKeys.add(row.getInteger("month") + "|"
                    + row.getInteger("day_type") + "|"
                    + row.getString("time_range"));
        }
        int deleteCount = 0;
        for (String oldKey : oldKeys) {
            if (!newKeys.contains(oldKey)) {
                String[] parts = oldKey.split("\\|");
                JSONObject deleteRow = new JSONObject();
                deleteRow.put("gateway_id", gatewayId);
                deleteRow.put("month", Integer.parseInt(parts[0]));
                deleteRow.put("day_type", Integer.parseInt(parts[1]));
                deleteRow.put("time_range", parts[2]);
                deleteRow.put("__op", 1);
                outputRows.add(deleteRow.toJSONString());
                deleteCount++;
            }
        }
        for (JSONObject row : newRows) {
            row.put("__op", 0);
            outputRows.add(row.toJSONString());
        }
        LOG.info("gatewayId={} 构建输出: 写入 {} 条, 删除 {} 条",
                gatewayId, newRows.size(), deleteCount);
        return outputRows;
    }

    // ==================== 计算逻辑（零改动）====================

    private List<JSONObject> computeTariffRows(List<JSONObject> queryResults, String context) {
        List<JSONObject> results = new ArrayList<>();
        String time = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy/MM/dd HH:mm:ss"));
        for (JSONObject row : queryResults) {
            String waveType = row.getString("wave_type");
            if (waveType == null) continue;
            int waveTypeInt;
            try { waveTypeInt = Integer.parseInt(waveType.trim()); }
            catch (NumberFormatException e) { continue; }
            String tariffPrice = getTariffPriceByWaveType(row, waveType);
            String tariffSellPrice = getTariffSellPriceByWaveType(row, waveType);
            List<String> timeRanges = timeRangeDeal(
                    row.getString("start_hour_time"), row.getString("end_hour_time"));
            String monthStr = row.getString("month");
            if (monthStr == null || monthStr.trim().isEmpty()) continue;
            String[] months = monthStr.split(",");
            String dayTypeStr = row.getString("day_type");
            if (dayTypeStr == null) continue;
            int dayTypeInt;
            try { dayTypeInt = Integer.parseInt(dayTypeStr.trim()); }
            catch (NumberFormatException e) { continue; }
            for (String timeRange : timeRanges) {
                for (String monthRaw : months) {
                    String mt = monthRaw.trim();
                    if (mt.isEmpty()) continue;
                    int monthInt;
                    try { monthInt = Integer.parseInt(mt); }
                    catch (NumberFormatException e) { continue; }
                    JSONObject resultRow = new JSONObject();
                    resultRow.put("gateway_id", emptyToNull(row.getString("gateway_id")));
                    resultRow.put("month", monthInt);
                    resultRow.put("day_type", dayTypeInt);
                    resultRow.put("time_range", timeRange);
                    resultRow.put("from_type", emptyToNull(row.getString("from_type")));
                    resultRow.put("nbt_type", emptyToNull(row.getString("nbt_type")));
                    resultRow.put("eletric_company_id", emptyToNull(row.getString("eletric_company_id")));
                    resultRow.put("electric_company", emptyToNull(row.getString("electric_company")));
                    resultRow.put("ele_company_full_name", emptyToNull(row.getString("ele_company_full_name")));
                    resultRow.put("der_schdule", emptyToNull(row.getString("der_schdule")));
                    resultRow.put("wave_type", waveTypeInt);
                    resultRow.put("template_id", emptyToNull(row.getString("template_id")));
                    resultRow.put("country_id", emptyToNull(row.getString("country_id")));
                    resultRow.put("country_zh", emptyToNull(row.getString("country_zh")));
                    resultRow.put("country_en", emptyToNull(row.getString("country_en")));
                    resultRow.put("province_en", emptyToNull(row.getString("province_en")));
                    resultRow.put("province_id", emptyToNull(row.getString("province_id")));
                    resultRow.put("province_zh", emptyToNull(row.getString("province_zh")));
                    resultRow.put("season_name", emptyToNull(row.getString("season_name")));
                    resultRow.put("day_name", emptyToNull(row.getString("day_name")));
                    resultRow.put("tariff_price", tariffPrice);
                    resultRow.put("tariff_sell_price", tariffSellPrice);
                    resultRow.put("create_time", time);
                    resultRow.put("update_time", time);
                    results.add(resultRow);
                }
            }
        }
        return results;
    }

    private String buildTariffQuerySqlByGateway() {
        return "SELECT * FROM ("
                + "SELECT"
                + "  t1.gateway_id, 'device' as from_type, 'nbt_type' as nbt_type,"
                + "  t1.eletric_company_id, t1.electric_company, t1.ele_company_full_name,"
                + "  t1.der_schdule, CAST(t1.id AS VARCHAR) as template_id,"
                + "  t1.country_id, t1.country_zh, t1.country_en,"
                + "  t1.province_en, t1.province_id, t1.province_zh,"
                + "  t2.season_name, t2.day_name, CAST(t2.day_type AS VARCHAR) as day_type, t2.month,"
                + "  t2.eletic_rate_peak, t2.eletic_rate_shoulder, t2.eletic_rate_valley,"
                + "  t2.eletic_rate_sharp, t2.eletic_rate_super_off_peak,"
                + "  t2.eletic_sell_peak, t2.eletic_sell_shoulder, t2.eletic_sell_valley,"
                + "  t2.eletic_sell_sharp, t2.eletic_sell_super_off_peak,"
                + "  t3.start_hour_time, t3.end_hour_time, CAST(t3.wave_type AS VARCHAR) as wave_type"
                + " FROM ods_hes_rds_iot_tou_setting_si t1"
                + " LEFT JOIN ods_hes_rds_iot_tou_template_strategy_si t2 ON t1.id = t2.template_id"
                + " LEFT JOIN ods_hes_rds_iot_tou_template_strategy_detail_si t3 ON t2.id = t3.strategy_id"
                + " WHERE t1.gateway_id = ?"
                + "   AND t1.template_from_type != 0"
                + "   AND t1.electricity_type != 2"
                + "   AND t1.energy_incentives_type = 0"
                + " UNION ALL"
                + " SELECT"
                + "  t0.gateway_id, 'tou' as from_type, t1.nbt_type,"
                + "  t1.eletric_company_id, t1.electric_company, t1.ele_company_full_name,"
                + "  t1.der_schdule, CAST(t1.id AS VARCHAR) as template_id,"
                + "  t1.country_id, t1.country_zh, t1.country_en,"
                + "  t1.province_en, t1.province_id, t1.province_zh,"
                + "  t2.season_name, t2.day_name, CAST(t2.day_type AS VARCHAR) as day_type, t2.month,"
                + "  t2.eletic_rate_peak, t2.eletic_rate_shoulder, t2.eletic_rate_valley,"
                + "  t2.eletic_rate_sharp, t2.eletic_rate_super_off_peak,"
                + "  t2.eletic_sell_peak, t2.eletic_sell_shoulder, t2.eletic_sell_valley,"
                + "  t2.eletic_sell_sharp, t2.eletic_sell_super_off_peak,"
                + "  t3.start_hour_time, t3.end_hour_time, CAST(t3.wave_type AS VARCHAR) as wave_type"
                + " FROM (SELECT gateway_id, template_id FROM ods_hes_rds_iot_tou_setting_si"
                + "       WHERE gateway_id = ? AND template_from_type = 0 AND electricity_type != 2"
                + "         AND work_mode = 1 AND energy_incentives_type = 0) t0"
                + " LEFT JOIN ods_hes_rds_iot_tou_new_template_si t1 ON t0.template_id = t1.id"
                + " LEFT JOIN ods_hes_rds_iot_tou_new_template_strategy_si t2 ON t1.id = t2.template_id"
                + " LEFT JOIN ods_hes_rds_iot_tou_new_template_strategy_detail_si t3 ON t2.id = t3.strategy_id"
                + ") AS tab WHERE wave_type IS NOT NULL";
    }

    private String getTariffPriceByWaveType(JSONObject row, String waveType) {
        switch (waveType) {
            case "0": return emptyToNull(row.getString("eletic_rate_valley"));
            case "1": return emptyToNull(row.getString("eletic_rate_shoulder"));
            case "2": return emptyToNull(row.getString("eletic_rate_peak"));
            case "3": return emptyToNull(row.getString("eletic_rate_sharp"));
            case "4": return emptyToNull(row.getString("eletic_rate_super_off_peak"));
            default:  return null;
        }
    }

    private String getTariffSellPriceByWaveType(JSONObject row, String waveType) {
        switch (waveType) {
            case "0": return emptyToNull(row.getString("eletic_sell_valley"));
            case "1": return emptyToNull(row.getString("eletic_sell_shoulder"));
            case "2": return emptyToNull(row.getString("eletic_sell_peak"));
            case "3": return emptyToNull(row.getString("eletic_sell_sharp"));
            case "4": return emptyToNull(row.getString("eletic_sell_super_off_peak"));
            default:  return null;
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
