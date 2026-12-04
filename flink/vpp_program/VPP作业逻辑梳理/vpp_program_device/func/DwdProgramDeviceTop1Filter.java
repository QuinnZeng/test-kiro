package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * DWD 层 Top1 过滤器（等价于 SQL 的 ROW_NUMBER 去重）。
 * <p>
 * 实现以下 SQL 语义：
 * <pre>
 * SELECT * FROM (
 *     SELECT t.*, ROW_NUMBER() OVER (
 *         PARTITION BY gateway_id
 *         ORDER BY enroll_commit_time DESC, id DESC
 *     ) AS rn
 *     FROM ods_hes_rds_program_device_unify_si t
 * ) ranked WHERE rn = 1
 * </pre>
 *
 * <h3>与旧版 DwdCreateTimeVersionFilter 的区别</h3>
 * 旧版只用 ValueState 保存「见过的最大 enroll_commit_time」，是一个单调递增、
 * 不可逆的近似。max 是不可撤销聚合，面对 CDC 的 update/delete 会出现：
 * <ul>
 *   <li>最大行被删除后，次优行无法顶上（整行被删）</li>
 *   <li>enroll_commit_time 被业务改小后，该 gateway 永久卡死</li>
 *   <li>时间并列时「最后到达者赢」，结果随消息到达顺序漂移</li>
 * </ul>
 * 本版在 gateway_id 这个 key 下用 MapState 保存该网关<b>当前所有行</b>的排序键
 * （id -&gt; enroll_commit_time），每条消息更新集合后重新计算 Top1，因此是
 * <b>幂等</b>的：同一批消息无论顺序如何、重放多少次，结果一致。
 *
 * <h3>排序规则</h3>
 * enroll_commit_time DESC（NULL/空排最末），并列时 id DESC。id 仅用于保证并列
 * 时结果确定、可重放，不改变业务语义。
 *
 * <h3>状态内容</h3>
 * 只保存排序键（id -&gt; enroll_commit_time），不保存整行。当 Top1 换人且新 Top1
 * 不是当前消息时，按 id 回查 ODS 取完整行——该路径只在「最大行被删除」等少数
 * 场景触发，频率很低。
 *
 * <h3>输入格式</h3>
 * <ul>
 *   <li>{"op":"c/u/r/d", "data":{...}} —— 来自 ODS Kafka 的 CDC 消息</li>
 *   <li>{"op":"resync", "data":{"gateway_id":"..."}, "rows":[{"id":..,"enroll_commit_time":..}]}
 *       —— 来自定时校正源，整体替换该网关的行集合</li>
 * </ul>
 *
 * <h3>输出格式</h3>
 * {"op":"u", "data":{完整事实行}} 或 {"op":"d", "data":{"gateway_id":"..."}}
 */
public class DwdProgramDeviceTop1Filter extends KeyedProcessFunction<String, String, String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DwdProgramDeviceTop1Filter.class);

    /** 源事实表名 */
    private static final String SOURCE_TABLE = "ods_hes_rds_program_device_unify_si";

    /** 状态 TTL：90 天未更新则清理 */
    private static final int STATE_TTL_HOURS = 24 * 90;

    private final EnvConfig envConfig;

    /** 该 gateway 当前所有行的排序键: id -> enroll_commit_time */
    private transient MapState<String, String> rowsState;
    /** 上一次下发的 Top1 行的 id */
    private transient ValueState<String> emittedTop1IdState;
    /** 该 gateway 是否已用冷启动快照播种过 */
    private transient ValueState<Boolean> seededState;

    /** 冷启动快照: gateway_id -> (id -> enroll_commit_time) */
    private transient Map<String, Map<String, String>> initRows;

    private transient Counter top1ChangedCounter;
    private transient Counter resyncCounter;
    private transient Counter deleteCounter;

    public DwdProgramDeviceTop1Filter(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        MapStateDescriptor<String, String> rowsDesc =
                new MapStateDescriptor<>("program-device-rows", Types.STRING, Types.STRING);
        rowsDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(STATE_TTL_HOURS));
        rowsState = getRuntimeContext().getMapState(rowsDesc);

        ValueStateDescriptor<String> emittedDesc =
                new ValueStateDescriptor<>("program-device-emitted-top1-id", Types.STRING);
        emittedDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(STATE_TTL_HOURS));
        emittedTop1IdState = getRuntimeContext().getState(emittedDesc);

        ValueStateDescriptor<Boolean> seededDesc =
                new ValueStateDescriptor<>("program-device-seeded", Types.BOOLEAN);
        seededDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(STATE_TTL_HOURS));
        seededState = getRuntimeContext().getState(seededDesc);

        initRows = loadInitRows();

        top1ChangedCounter = getRuntimeContext().getMetricGroup().counter("top1Changed");
        resyncCounter = getRuntimeContext().getMetricGroup().counter("resyncApplied");
        deleteCounter = getRuntimeContext().getMetricGroup().counter("gatewayDeleted");

        LOG.info("DwdProgramDeviceTop1Filter 初始化完成, 冷启动快照 gateway 数={}", initRows.size());
    }

    /**
     * 冷启动：一次性把 ODS 事实表的排序键读进内存，作为 state 的播种数据。
     * <p>
     * 避免「重启后某网关的第一条消息被当成该网关的全部行」。
     * 全表约 5000 行，内存开销可忽略。
     */
    private Map<String, Map<String, String>> loadInitRows() {
        Map<String, Map<String, String>> result = new HashMap<>();
        String sql = "SELECT gateway_id, id, enroll_commit_time FROM " + SOURCE_TABLE
                + " WHERE gateway_id IS NOT NULL AND id IS NOT NULL";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig, sql);
            for (JSONObject row : rows) {
                String gatewayId = row.getString("gateway_id");
                String id = row.getString("id");
                if (gatewayId == null || gatewayId.isEmpty() || id == null || id.isEmpty()) continue;
                result.computeIfAbsent(gatewayId, k -> new HashMap<>())
                        .put(id, nullToEmpty(row.getString("enroll_commit_time")));
            }
            LOG.info("冷启动加载 {} 完成: {} 个 gateway, {} 行", SOURCE_TABLE, result.size(), rows.size());
        } catch (Exception e) {
            LOG.error("冷启动加载 {} 失败，将以空快照启动（首条消息即为该网关的全部行）", SOURCE_TABLE, e);
        }
        return result;
    }

    @Override
    public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");

        // ========== 定时校正：整体替换该网关的行集合 ==========
        if ("resync".equals(op)) {
            applyResync(message, ctx, out);
            return;
        }

        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        String id = data.getString("id");
        if (id == null || id.isEmpty()) {
            // 没有源表主键就无法维护行集合，原样透传，避免静默丢数
            LOG.warn("消息缺少源表主键 id，原样透传: gateway_id={}", ctx.getCurrentKey());
            out.collect(value);
            return;
        }

        seedIfNeeded(ctx);

        if ("d".equals(op)) {
            rowsState.remove(id);
        } else {
            rowsState.put(id, nullToEmpty(data.getString("enroll_commit_time")));
        }

        emitTop1(ctx, out, "d".equals(op) ? null : data, false);
    }

    /**
     * 应用定时校正消息：清空并重建该网关的行集合，然后强制下发 Top1。
     * <p>
     * 连同算子状态一起修正——只改结果表的话，下一条 CDC 消息又会把错误状态写回去。
     */
    private void applyResync(JSONObject message, Context ctx, Collector<String> out) throws Exception {
        rowsState.clear();
        JSONArray rows = message.getJSONArray("rows");
        if (rows != null) {
            for (int i = 0; i < rows.size(); i++) {
                JSONObject row = rows.getJSONObject(i);
                if (row == null) continue;
                String id = row.getString("id");
                if (id == null || id.isEmpty()) continue;
                rowsState.put(id, nullToEmpty(row.getString("enroll_commit_time")));
            }
        }
        seededState.update(Boolean.TRUE);
        resyncCounter.inc();
        LOG.info("应用定时校正: gateway_id={}, 行数={}",
                ctx.getCurrentKey(), rows == null ? 0 : rows.size());
        emitTop1(ctx, out, null, true);
    }

    /**
     * 首次处理该 gateway 时，用冷启动快照补齐行集合。
     */
    private void seedIfNeeded(Context ctx) throws Exception {
        if (Boolean.TRUE.equals(seededState.value())) return;
        seededState.update(Boolean.TRUE);

        // 消费后即从快照移除：既释放内存，也确保同一 gateway 不会被二次播种
        // （否则该网关的行全部删除后再新增时，快照里的旧行会被复活）
        Map<String, String> snapshot = initRows.remove(ctx.getCurrentKey());
        if (snapshot == null || snapshot.isEmpty()) return;

        for (Map.Entry<String, String> entry : snapshot.entrySet()) {
            // 已有的（来自 state 恢复）优先，不覆盖
            if (!rowsState.contains(entry.getKey())) {
                rowsState.put(entry.getKey(), entry.getValue());
            }
        }
    }

    /**
     * 重算 Top1 并按需下发。
     *
     * @param currentData 当前消息携带的完整事实行（删除消息为 null）
     * @param force       true 时无论 Top1 是否变化都下发（定时校正用）
     */
    private void emitTop1(Context ctx, Collector<String> out, JSONObject currentData, boolean force)
            throws Exception {
        String bestId = null;
        String bestTime = null;
        for (Map.Entry<String, String> entry : rowsState.entries()) {
            if (bestId == null || isBetter(entry.getKey(), entry.getValue(), bestId, bestTime)) {
                bestId = entry.getKey();
                bestTime = entry.getValue();
            }
        }

        String gatewayId = ctx.getCurrentKey();
        String emittedId = emittedTop1IdState.value();

        // 该网关已无任何行 → 删除结果表整行
        if (bestId == null) {
            if (emittedId != null || force) {
                JSONObject delData = new JSONObject();
                delData.put("gateway_id", gatewayId);
                JSONObject delMsg = new JSONObject();
                delMsg.put("op", "d");
                delMsg.put("data", delData);
                out.collect(delMsg.toJSONString());
                deleteCounter.inc();
                LOG.info("网关已无任何注册行，下发删除: gateway_id={}", gatewayId);
            }
            emittedTop1IdState.clear();
            // 注意：不清 seededState。清掉的话该网关下次来新行时会被冷启动快照
            // 二次播种，把已删除的旧行复活。
            return;
        }

        boolean currentIsTop1 = currentData != null && bestId.equals(currentData.getString("id"));

        JSONObject outData;
        if (currentIsTop1) {
            // 常见路径：当前消息就是 Top1，直接用消息内容，零额外开销
            outData = currentData;
        } else if (force || !bestId.equals(emittedId)) {
            // 两种情况走这里：
            //   1. Top1 换人（如最大行被删除，次优行顶上）
            //   2. force=true 的定时校正，Top1 没换、只是内容没同步
            // 都需要回查 ODS 取完整行
            outData = lookupRowById(bestId);
            if (outData == null) {
                LOG.warn("回查源表为空，跳过本次下发: gateway_id={}, id={}", gatewayId, bestId);
                return;
            }
            // 只在真的换人时计数：否则每次定时校正都会 +1，指标失去诊断价值
            if (!bestId.equals(emittedId)) {
                top1ChangedCounter.inc();
                LOG.info("Top1 换人: gateway_id={}, {} -> {}", gatewayId, emittedId, bestId);
            }
        } else {
            // 非 Top1 行发生变更，结果行内容不变 → 无需下发
            return;
        }

        JSONObject outMsg = new JSONObject();
        outMsg.put("op", "u");
        outMsg.put("data", outData);
        out.collect(outMsg.toJSONString());
        emittedTop1IdState.update(bestId);
    }

    /**
     * 按源表主键回查完整事实行。
     */
    private JSONObject lookupRowById(String id) {
        String sql = "SELECT * FROM " + SOURCE_TABLE + " WHERE id = ?";
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig, sql, id);
            if (!rows.isEmpty()) return rows.get(0);
        } catch (Exception e) {
            LOG.error("回查源表失败, id={}", id, e);
        }
        return null;
    }

    /**
     * 判断 A 是否应排在 B 前面。
     * <p>
     * 规则：enroll_commit_time DESC（NULL/空排最末），并列时 id DESC。
     */
    private static boolean isBetter(String idA, String timeA, String idB, String timeB) {
        boolean aEmpty = isEmpty(timeA);
        boolean bEmpty = isEmpty(timeB);
        if (aEmpty != bEmpty) {
            return bEmpty;              // 非空的优先
        }
        if (!aEmpty) {
            int c = timeA.compareTo(timeB);
            if (c != 0) return c > 0;   // 时间大的优先（DESC）
        }
        return compareId(idA, idB) > 0; // id 大的优先（DESC）
    }

    /** id 是 bigint，优先按数值比较，避免 "9" &gt; "10" 的字符串陷阱 */
    private static int compareId(String a, String b) {
        try {
            return Long.compare(Long.parseLong(a.trim()), Long.parseLong(b.trim()));
        } catch (NumberFormatException e) {
            return a.compareTo(b);
        }
    }

    private static boolean isEmpty(String s) {
        return s == null || s.isEmpty();
    }

    private static String nullToEmpty(String s) {
        return s == null ? "" : s;
    }
}
