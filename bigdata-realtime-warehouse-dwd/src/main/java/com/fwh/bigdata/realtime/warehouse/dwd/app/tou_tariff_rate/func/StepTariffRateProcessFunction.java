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
 * 阶梯电价增量处理函数（gateway_id 粒度）— 异步 JDBC 版本。
 * <p>
 * Timer 区分方式：通过 nextPollTimerState 记录轮询 timer 的精确触发时刻，
 * onTimer 里比较 timestamp == nextPollTimerState 来精确区分两种 timer。
 */
public class StepTariffRateProcessFunction extends KeyedProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(StepTariffRateProcessFunction.class);
    private static final long DEDUP_INTERVAL_MS = 5000L;
    private static final long POLL_INTERVAL_MS = 100L;

    private final EnvConfig envConfig;
    private final String stepSinkTable;

    private transient ValueState<Long> lastTriggerTimerState;
    private transient ValueState<Boolean> dirtyFlagState;
    /** 轮询 timer 的精确触发时刻（用于在 onTimer 里区分两种 timer）*/
    private transient ValueState<Long> nextPollTimerState;

    private transient ExecutorService jdbcExecutor;
    private transient ConcurrentHashMap<String, Future<?>> pendingTasks;
    private transient ConcurrentLinkedQueue<List<String>> resultQueue;

    public StepTariffRateProcessFunction(EnvConfig envConfig, String stepSinkTable) {
        this.envConfig = envConfig;
        this.stepSinkTable = stepSinkTable;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        lastTriggerTimerState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("stepLastTriggerTimer", Types.LONG));
        dirtyFlagState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("stepDirtyFlag", Types.BOOLEAN));
        nextPollTimerState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("stepNextPollTimer", Types.LONG));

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
    public void processElement(String gatewayId, Context ctx, Collector<String> out) throws Exception {
        LOG.info("[TARIFF-TRACE][5-STEP-PROCESS] gatewayId={}", gatewayId);
        ensurePollTimerRegistered(ctx);

        Long lastTimer = lastTriggerTimerState.value();
        long now = ctx.timerService().currentProcessingTime();
        long fireTime = now + DEDUP_INTERVAL_MS;

        if (lastTimer == null) {
            // 无 timer，正常注册
            ctx.timerService().registerProcessingTimeTimer(fireTime);
            lastTriggerTimerState.update(fireTime);
            LOG.info("[TARIFF-TRACE][6-STEP-TIMER] gatewayId={} 注册业务 timer, fireTime={}", gatewayId, fireTime);
        } else if (lastTimer <= now) {
            // timer 已过期：Job 重启后 processing time timer 不会自动恢复，
            // state 里的旧时间戳是僵尸值，需要清掉重新注册
            LOG.info("[TARIFF-TRACE][6-STEP-STALE-TIMER] gatewayId={} 检测到过期 timer lastTimer={} now={}, 清理并重新注册",
                    gatewayId, lastTimer, now);
            dirtyFlagState.clear();
            ctx.timerService().registerProcessingTimeTimer(fireTime);
            lastTriggerTimerState.update(fireTime);
        } else {
            // timer 还在有效期内，标记 dirty 等待触发
            dirtyFlagState.update(true);
            LOG.info("[TARIFF-TRACE][6-STEP-DIRTY] gatewayId={} timer 有效 lastTimer={}, 标记 dirty", gatewayId, lastTimer);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        // 通过精确时间戳区分轮询 timer 和业务 timer
        Long nextPoll = nextPollTimerState.value();
        if (nextPoll != null && timestamp == nextPoll) {
            // 这是轮询 timer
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

        String gatewayId = ctx.getCurrentKey();
        LOG.info("[TARIFF-TRACE][7-STEP-TIMER-FIRE] gatewayId={} 业务 timer 触发, dirty={}", gatewayId, dirty);

        // 检查是否有未完成的任务，避免同一 gateway 并发
        Future<?> existing = pendingTasks.get(gatewayId);
        if (existing != null && !existing.isDone()) {
            dirtyFlagState.update(true);
            long nextFire = ctx.timerService().currentProcessingTime() + DEDUP_INTERVAL_MS;
            ctx.timerService().registerProcessingTimeTimer(nextFire);
            lastTriggerTimerState.update(nextFire);
            LOG.info("[TARIFF-TRACE][7-STEP-PENDING] gatewayId={} 有未完成任务，延迟重试", gatewayId);
            return;
        }

        // 提交异步 JDBC 任务，主线程立即返回
        Future<?> future = jdbcExecutor.submit(() -> {
            try {
                LOG.info("异步开始处理 gatewayId={} 阶梯电价", gatewayId);
                Set<String> oldKeys = queryOldKeysByGateway(gatewayId);
                LOG.info("[TARIFF-TRACE][8-STEP-OLD-KEYS] gatewayId={} 查到旧主键 {} 条", gatewayId, oldKeys.size());
                List<JSONObject> newRows = lookupStepTariffByGateway(gatewayId);
                LOG.info("[TARIFF-TRACE][9-STEP-NEW-ROWS] gatewayId={} 查到新数据 {} 条", gatewayId, newRows.size());
                List<String> outputRows = buildOutputRows(gatewayId, oldKeys, newRows);
                if (!outputRows.isEmpty()) {
                    resultQueue.offer(outputRows);
                } else {
                    LOG.info("[TARIFF-TRACE][10-STEP-EMPTY] gatewayId={} 输出为空，不写入 dim 表", gatewayId);
                }
                LOG.info("异步完成 gatewayId={} 阶梯电价, 输出 {} 条", gatewayId, outputRows.size());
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
            LOG.info("[TARIFF-TRACE][STEP-DIRTY-RETRY] gatewayId={} 去重窗口期间有新消息，已补注册定时器", gatewayId);
        }
    }

    private void ensurePollTimerRegistered(Context ctx) throws Exception {
        Long nextPoll = nextPollTimerState.value();
        if (nextPoll == null) {
            long t = ctx.timerService().currentProcessingTime() + POLL_INTERVAL_MS;
            ctx.timerService().registerProcessingTimeTimer(t);
            nextPollTimerState.update(t);
        }
    }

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
            LOG.debug("Step 轮询 timer collect {} 行", totalRows);
        }
    }

    // ==================== JDBC 查询（在后台线程执行）====================

    private Set<String> queryOldKeysByGateway(String gatewayId) {
        String sql = "SELECT ranking, month, day_type FROM " + stepSinkTable
                + " WHERE gateway_id = ?";
        List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig, sql, gatewayId);
        Set<String> keys = new HashSet<>();
        for (JSONObject row : rows) {
            String ranking = row.getString("ranking");
            String month = row.getString("month");
            String dayType = row.getString("day_type");
            if (ranking != null && month != null && dayType != null) {
                keys.add(ranking + "|" + month + "|" + dayType);
            }
        }
        LOG.debug("gatewayId={} 查到旧主键 {} 条", gatewayId, keys.size());
        return keys;
    }

    private List<JSONObject> lookupStepTariffByGateway(String gatewayId) {
        String sql = "SELECT"
                + "  t1.gateway_id,"
                + "  CAST(COALESCE(t3.ranking, 0) AS VARCHAR) AS ranking,"
                + "  t2.month,"
                + "  CAST(t2.day_type AS VARCHAR) AS day_type,"
                + "  t3.template_id,"
                + "  t3.strategy_id,"
                + "  t3.dimension,"
                + "  t3.demand_unit,"
                + "  t3.baseline_wh,"
                + "  t3.sell_rate,"
                + "  t3.buy_rate,"
                + "  t3.percent_start,"
                + "  t3.percent_end,"
                + "  t3.wh_start,"
                + "  t3.wh_end"
                + " FROM ("
                + "   SELECT tb2.*"
                + "   FROM ("
                + "     SELECT gateway_id,"
                + "       CASE WHEN runing_mode > 1024 THEN runing_mode END AS iot_id,"
                + "       CASE WHEN runing_mode <= 1024 THEN"
                + "         CASE WHEN runing_mode = 1 THEN 3"
                + "              WHEN runing_mode = 2 THEN 2"
                + "              WHEN runing_mode = 3 THEN 1"
                + "              ELSE 1 END"
                + "       END AS workmode"
                + "     FROM ods_hes_rds_iot_gateway_property_mode_si"
                + "     WHERE gateway_id = ?"
                + "   ) tb1"
                + "   LEFT JOIN ods_hes_rds_iot_tou_setting_si tb2"
                + "     ON tb1.gateway_id = tb2.gateway_id"
                + "     AND (tb1.iot_id = tb2.id OR tb1.workmode = tb2.work_mode)"
                + "   WHERE tb2.gateway_id IS NOT NULL"
                + "     AND tb2.template_from_type != 0"
                + "     AND tb2.electricity_type = 2"
                + " ) t1"
                + " LEFT JOIN ods_hes_rds_iot_tou_template_strategy_si t2"
                + "   ON t1.id = t2.template_id"
                + " LEFT JOIN ods_hes_rds_iot_tou_template_strategy_rate_si t3"
                + "   ON t2.id = t3.strategy_id";

        List<JSONObject> results = StarRocksQueryUtils.executeQuery(envConfig, sql, gatewayId);
        LOG.debug("gatewayId={} 查到新数据 {} 条", gatewayId, results == null ? 0 : results.size());
        return results == null ? new ArrayList<>() : results;
    }

    private List<String> buildOutputRows(String gatewayId, Set<String> oldKeys,
                                          List<JSONObject> newRows) {
        List<String> outputRows = new ArrayList<>();
        Set<String> newKeys = new HashSet<>();
        for (JSONObject row : newRows) {
            newKeys.add(row.getString("ranking") + "|"
                    + row.getString("month") + "|"
                    + row.getString("day_type"));
        }
        int deleteCount = 0;
        for (String oldKey : oldKeys) {
            if (!newKeys.contains(oldKey)) {
                String[] parts = oldKey.split("\\|", 3);
                JSONObject deleteRow = new JSONObject();
                deleteRow.put("gateway_id", gatewayId);
                deleteRow.put("ranking", parts[0]);
                deleteRow.put("month", parts[1]);
                deleteRow.put("day_type", parts[2]);
                deleteRow.put("__op", 1);
                outputRows.add(deleteRow.toJSONString());
                deleteCount++;
            }
        }
        for (JSONObject row : newRows) {
            row.put("__op", 0);
            outputRows.add(row.toJSONString());
        }
        LOG.info("gatewayId={} 阶梯电价构建输出: 写入 {} 条, 删除 {} 条",
                gatewayId, newRows.size(), deleteCount);
        return outputRows;
    }
}
