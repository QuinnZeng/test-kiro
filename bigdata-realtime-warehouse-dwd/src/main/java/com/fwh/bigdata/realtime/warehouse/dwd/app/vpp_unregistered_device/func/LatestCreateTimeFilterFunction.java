package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_unregistered_device.func;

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

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 按 gateway_id 去重，只输出排序键不低于当前水位线的记录。
 * 解决同一个设备参与多个项目时，CDC 乱序导致旧记录覆盖新记录的问题。
 *
 * <h3>去重规则</h3>
 * 与 SQL 端保持一致：
 * <pre>
 * ROW_NUMBER() OVER (PARTITION BY gateway_id
 *                    ORDER BY enroll_commit_time DESC, id DESC) = 1
 * </pre>
 * 即排序键是二元组 {@code (enroll_commit_time, id)}，按字典序降序比较。
 * id 只在 enroll_commit_time 并列时生效，作用是让结果确定、可重放——
 * 没有它的话并列时是「最后到达者赢」，结果随消息到达顺序漂移。
 *
 * <h3>State 初始化</h3>
 * 任务启动时从 ODS 表预加载每个 gateway 的 rn=1 行排序键，
 * 避免 state=null 时旧消息通过覆盖 initFullData 写入的正确数据。
 *
 * <h3>局限</h3>
 * 本类只维护一条单调水位线，不保存该网关的全部行集合。因此它只在
 * 「没有删除、没有把 enroll_commit_time 改小」的前提下等价于 rn=1：
 * Top1 行被删后次优行顶不上，时间被改小后该网关会卡住。
 * 彻底解决需要用 MapState 保存行集合（参考 DwdProgramDeviceTop1Filter）。
 */
public class LatestCreateTimeFilterFunction
        extends KeyedProcessFunction<String, JSONObject, JSONObject> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(LatestCreateTimeFilterFunction.class);

    private static final String SOURCE_TABLE = "ods_hes_rds_program_device_unify_si";

    /** 预加载映射里 id 缺失时的占位值 */
    private static final long NO_ID = Long.MIN_VALUE;

    private static final java.time.format.DateTimeFormatter TIME_FMT =
            java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final EnvConfig envConfig;

    /** 每个 gateway_id 当前水位线的 enroll_commit_time（毫秒） */
    private transient ValueState<Long> latestUpdateTimeState;
    /**
     * 与水位线同一行的源表主键 id，仅在 enroll_commit_time 并列时参与比较。
     * <p>
     * 单开一个 state 而不是改造原有 state 的类型，是为了保持 checkpoint 兼容：
     * 从旧 checkpoint 恢复时本 state 为 null，退化成改造前的行为，之后自愈。
     */
    private transient ValueState<Long> latestTop1IdState;

    /** 预加载的每个 gateway 的 rn=1 行排序键: gateway_id -> [timeMs, id] */
    private transient Map<String, long[]> initSortKeyMap;

    public LatestCreateTimeFilterFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        latestUpdateTimeState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("latest-update-time", Types.LONG));
        latestTop1IdState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("latest-top1-id", Types.LONG));

        initSortKeyMap = loadLatestSortKeys();
        LOG.info("预加载 gateway rn=1 排序键完成, 共 {} 条", initSortKeyMap.size());
    }

    @Override
    public void processElement(JSONObject value, Context ctx, Collector<JSONObject> out) throws Exception {
        // 来自网关 CDC 的消息：不参与去重，直接透传
        if ("gateway".equals(value.getString("_source"))) {
            if (Boolean.TRUE.equals(value.getBoolean("_is_delete"))) {
                clearState();
            }
            out.collect(value);
            return;
        }

        // program_device_unify delete：直接透传
        if (Boolean.TRUE.equals(value.getBoolean("_is_delete"))) {
            clearState();
            out.collect(value);
            return;
        }

        Object rawTime = value.get("enroll_commit_time");
        Long updateTimeMs = parseTimeToMs(rawTime);
        if (updateTimeMs == null) {
            // 无法定序，透传且不推进水位线。
            // 非空却解析失败说明上游格式变了，必须告警：这条路径会让乱序旧行覆盖新行。
            if (rawTime != null) {
                LOG.warn("enroll_commit_time 无法解析, 本条不经去重直接透传, gateway_id: {}, id: {}, 原值: {}",
                        ctx.getCurrentKey(), value.get("id"), rawTime);
            }
            out.collect(value);
            return;
        }
        Long rowId = parseId(value.get("id"));

        Long currentTime = latestUpdateTimeState.value();
        Long currentId = latestTop1IdState.value();

        // state=null 时，用预加载的 rn=1 排序键初始化
        if (currentTime == null) {
            long[] init = initSortKeyMap.get(ctx.getCurrentKey());
            if (init != null) {
                currentTime = init[0];
                latestUpdateTimeState.update(currentTime);
                if (init[1] != NO_ID) {
                    currentId = init[1];
                    latestTop1IdState.update(currentId);
                }
            }
        }

        if (currentTime == null || notOlderThan(updateTimeMs, rowId, currentTime, currentId)) {
            latestUpdateTimeState.update(updateTimeMs);
            if (rowId != null) {
                latestTop1IdState.update(rowId);
            }
            out.collect(value);
        } else {
            LOG.debug("丢弃旧记录, gateway_id: {}, 排序键: ({}, {}), 当前水位线: ({}, {})",
                    ctx.getCurrentKey(), updateTimeMs, rowId, currentTime, currentId);
        }
    }

    /**
     * 比较二元排序键 {@code (enroll_commit_time, id)}，对应 SQL 的
     * {@code ORDER BY enroll_commit_time DESC, id DESC}。
     * <p>
     * 返回 true 表示待判行不比当前水位线旧，应该下发。完全相等时也返回 true：
     * 同一行被重放应该是幂等的，不能丢。
     */
    private static boolean notOlderThan(Long time, Long id, Long curTime, Long curId) {
        if (!time.equals(curTime)) {
            return time > curTime;
        }
        // enroll_commit_time 并列 → 按 id DESC 定序，id 大者胜
        if (id == null || curId == null) {
            // 缺 id 无法定序，保持改造前「并列放行」的行为，避免静默丢数
            return true;
        }
        return id >= curId;
    }

    private void clearState() throws Exception {
        latestUpdateTimeState.clear();
        latestTop1IdState.clear();
    }

    /**
     * 从 ODS 表预加载每个 gateway 的 rn=1 行排序键。
     * <p>
     * 改造前用的是 {@code MAX(enroll_commit_time) GROUP BY gateway_id}，取不到配套的 id。
     * 改成 rn=1 后和 SQL 侧口径完全一致。
     */
    private Map<String, long[]> loadLatestSortKeys() {
        Map<String, long[]> map = new HashMap<>();
        try {
            String sql = "SELECT gateway_id, enroll_commit_time, id FROM ("
                    + "  SELECT gateway_id, enroll_commit_time, id,"
                    + "         ROW_NUMBER() OVER (PARTITION BY gateway_id"
                    + "                            ORDER BY enroll_commit_time DESC, id DESC) AS rn"
                    + "  FROM " + SOURCE_TABLE
                    + "  WHERE gateway_id IS NOT NULL AND gateway_id <> ''"
                    + ") t WHERE t.rn = 1";
            List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig, sql);
            for (JSONObject row : rows) {
                String gatewayId = row.getString("gateway_id");
                Long ts = parseTimeToMs(row.get("enroll_commit_time"));
                if (gatewayId == null || ts == null) continue;
                Long id = parseId(row.get("id"));
                map.put(gatewayId, new long[]{ts, id == null ? NO_ID : id});
            }
        } catch (Exception e) {
            LOG.error("预加载 gateway rn=1 排序键失败", e);
        }
        return map;
    }

    private static Long parseId(Object id) {
        if (id == null) return null;
        try {
            if (id instanceof Number) {
                return ((Number) id).longValue();
            }
            String str = id.toString().trim();
            return str.isEmpty() ? null : Long.valueOf(str);
        } catch (Exception e) {
            // id 不是数字，放弃定序而不是改用字典序——字典序会把 "9" 排在 "10" 之后
            return null;
        }
    }

    /**
     * 解析 enroll_commit_time 为毫秒。兼容以下格式：
     * <ul>
     *   <li>{@code yyyy-MM-dd HH:mm:ss} —— binlog 路径的格式</li>
     *   <li>{@code yyyy-MM-ddTHH:mm:ss[.SSS]} —— Fastjson 序列化 LocalDateTime 的 ISO 格式，
     *       旧版 ODS 快照会写出这种格式</li>
     * </ul>
     * 小数秒被截掉，与 DATETIME(0) 的精度一致。
     */
    private Long parseTimeToMs(Object time) {
        if (time == null) return null;
        try {
            if (time instanceof Long || time instanceof Integer) {
                return ((Number) time).longValue();
            }
            String str = time.toString().trim();
            if (str.length() > 10 && str.charAt(10) == 'T') {
                str = str.substring(0, 10) + ' ' + str.substring(11);
            }
            if (str.length() > 19) {
                str = str.substring(0, 19);
            }
            java.time.LocalDateTime ldt = java.time.LocalDateTime.parse(str, TIME_FMT);
            return ldt.atZone(java.time.ZoneId.of("UTC")).toInstant().toEpochMilli();
        } catch (Exception e) {
            return null;
        }
    }
}
