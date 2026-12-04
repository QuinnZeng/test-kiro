package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * 【DWD 层】Storm 与 program_event_unify 的 INNER JOIN —— 双向缓存 + 时间重叠匹配
 *
 * <h3>在数据流中的位置</h3>
 * 位于 DwdVppStormInEventDetailJob 数据流中，在 StormAlertDimFunction（维表关联）之后。
 * 此时 storm 数据已经通过维表关联获取了 start_time/end_time，可以做时间重叠匹配。
 *
 * <h3>双向缓存设计</h3>
 * 风暴数据和事件数据的到达顺序不确定（可能差 1~2 天），因此两边都缓存：
 * <ul>
 *   <li>storm 先到 → 尝试匹配 eventState → 匹配不到则存入 stormState 等待</li>
 *   <li>event 先到 → 存入 eventState → 反向扫描 stormState 尝试匹配</li>
 *   <li>任何一边后到时匹配成功 → 输出结果</li>
 *   <li>72 小时清理定时器 → 避免状态无限膨胀</li>
 * </ul>
 *
 * <h3>JOIN 语义</h3>
 * <ul>
 *   <li>INNER JOIN：只有匹配到的记录才输出</li>
 *   <li>key = gateway_id</li>
 *   <li>匹配条件（时间重叠）：storm.start_time &lt; event.end_time AND event.start_time &lt; storm.end_time</li>
 * </ul>
 *
 * @author fwh
 */
public class ProgramEventUnifyJoinFunction
        extends KeyedCoProcessFunction<String, JSONObject, JSONObject, JSONObject> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ProgramEventUnifyJoinFunction.class);
    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** 双向缓存清理时间：72 小时 */
    private static final long CLEANUP_DELAY_MS = 72 * 60 * 60 * 1000L;

    /** 缓存 event_unify 数据（右侧） */
    private transient ListState<JSONObject> eventUnifyState;

    /** 缓存未匹配的 storm 数据（左侧） */
    private transient MapState<String, JSONObject> stormState;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        eventUnifyState = getRuntimeContext().getListState(
                new ListStateDescriptor<>("event-unify", TypeInformation.of(JSONObject.class)));
        stormState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("storm-pending", TypeInformation.of(String.class),
                        TypeInformation.of(JSONObject.class)));
    }

    /**
     * 左侧：storm 数据到达（已经过维表关联，带有 start_time/end_time）
     */
    @Override
    public void processElement1(JSONObject storm, Context ctx, Collector<JSONObject> out) throws Exception {
        Long stormStartMs = parseTimeMs(storm.get("start_time"));
        Long stormEndMs = parseTimeMs(storm.get("end_time"));
        if (stormStartMs == null || stormEndMs == null) {
            LOG.warn("Storm 数据时间为空, source_id: {}, event_id: {}, start_time: {}, end_time: {}",
                    storm.getString("source_id"), storm.get("event_id"),
                    storm.get("start_time"), storm.get("end_time"));
            return;
        }

        LOG.info("EventUnify JOIN 收到storm数据, gateway_id: {}, event_id: {}, start: {}, end: {}",
                storm.getString("gateway_id"), storm.get("event_id"),
                storm.get("start_time"), storm.get("end_time"));

        // 尝试匹配 eventUnifyState
        for (JSONObject event : eventUnifyState.get()) {
            if (tryMatch(storm, stormStartMs, stormEndMs, event, out)) {
                return;
            }
        }

        // 匹配不到 → 存入 stormState 等待
        String stormKey = storm.getString("source_id") + "_" + storm.get("event_id");
        stormState.put(stormKey, storm);
        ctx.timerService().registerProcessingTimeTimer(
                ctx.timerService().currentProcessingTime() + CLEANUP_DELAY_MS);
        LOG.info("EventUnify JOIN storm 未匹配，存入等待队列, gateway_id: {}, stormKey: {}",
                storm.getString("gateway_id"), stormKey);
    }

    /**
     * 右侧：event_unify CDC 数据到达
     */
    @Override
    public void processElement2(JSONObject eventUnify, Context ctx, Collector<JSONObject> out) throws Exception {
        LOG.info("EventUnify 状态更新, gateway_id: {}, id: {}, program_unify_id: {}",
                eventUnify.getString("gateway_id"), eventUnify.getLong("id"),
                eventUnify.getLong("program_unify_id"));

        // 1. 存入/更新 eventUnifyState（按 id 去重）
        Long newId = eventUnify.getLong("id");
        List<JSONObject> updated = new ArrayList<>();
        boolean found = false;
        for (JSONObject existing : eventUnifyState.get()) {
            if (existing.getLong("id") != null && existing.getLong("id").equals(newId)) {
                updated.add(eventUnify);
                found = true;
            } else {
                updated.add(existing);
            }
        }
        if (!found) {
            updated.add(eventUnify);
        }
        eventUnifyState.update(updated);

        ctx.timerService().registerProcessingTimeTimer(
                ctx.timerService().currentProcessingTime() + CLEANUP_DELAY_MS);

        // 2. 反向扫描 stormState
        Long eventStartMs = parseTimeMs(eventUnify.get("start_time"));
        Long eventEndMs = parseTimeMs(eventUnify.get("end_time"));
        if (eventStartMs == null || eventEndMs == null) return;

        List<String> matchedKeys = new ArrayList<>();
        Iterator<Map.Entry<String, JSONObject>> it = stormState.iterator();
        while (it.hasNext()) {
            Map.Entry<String, JSONObject> entry = it.next();
            JSONObject storm = entry.getValue();
            Long stormStartMs = parseTimeMs(storm.get("start_time"));
            Long stormEndMs = parseTimeMs(storm.get("end_time"));
            if (stormStartMs == null || stormEndMs == null) continue;

            if (stormStartMs < eventEndMs && eventStartMs < stormEndMs) {
                LOG.info("EventUnify JOIN 反向匹配成功, gateway_id: {}, stormKey: {}, program_unify_id: {}",
                        storm.getString("gateway_id"), entry.getKey(),
                        eventUnify.getLong("program_unify_id"));
                JSONObject result = buildResult(storm, eventUnify);
                out.collect(result);
                matchedKeys.add(entry.getKey());
            }
        }
        for (String key : matchedKeys) {
            stormState.remove(key);
        }
    }

    /**
     * 定时器回调：清理过期状态
     */
    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<JSONObject> out) throws Exception {
        long now = ctx.timerService().currentProcessingTime();

        List<String> expiredStormKeys = new ArrayList<>();
        Iterator<Map.Entry<String, JSONObject>> stormIt = stormState.iterator();
        while (stormIt.hasNext()) {
            Map.Entry<String, JSONObject> entry = stormIt.next();
            JSONObject storm = entry.getValue();
            Long creationMs = parseTimeMs(storm.get("creation_time"));
            if (creationMs != null && now - creationMs > CLEANUP_DELAY_MS) {
                expiredStormKeys.add(entry.getKey());
            }
        }
        for (String key : expiredStormKeys) {
            stormState.remove(key);
        }
        if (!expiredStormKeys.isEmpty()) {
            LOG.info("清理过期 storm 状态, gateway_id: {}, 清理数量: {}",
                    ctx.getCurrentKey(), expiredStormKeys.size());
        }

        List<JSONObject> activeEvents = new ArrayList<>();
        boolean eventCleaned = false;
        for (JSONObject event : eventUnifyState.get()) {
            Long endMs = parseTimeMs(event.get("end_time"));
            if (endMs != null && now - endMs > CLEANUP_DELAY_MS) {
                eventCleaned = true;
            } else {
                activeEvents.add(event);
            }
        }
        if (eventCleaned) {
            eventUnifyState.update(activeEvents);
            LOG.info("清理过期 event 状态, gateway_id: {}", ctx.getCurrentKey());
        }
    }

    // ==================== 内部方法 ====================

    private boolean tryMatch(JSONObject storm, Long stormStartMs, Long stormEndMs,
                             JSONObject event, Collector<JSONObject> out) {
        Long eventStartMs = parseTimeMs(event.get("start_time"));
        Long eventEndMs = parseTimeMs(event.get("end_time"));
        if (eventStartMs == null || eventEndMs == null) return false;

        if (stormStartMs < eventEndMs && eventStartMs < stormEndMs) {
            LOG.info("EventUnify JOIN 匹配成功, gateway_id: {}, storm_event_id: {}, program_unify_id: {}",
                    storm.getString("gateway_id"), storm.get("event_id"),
                    event.getLong("program_unify_id"));
            out.collect(buildResult(storm, event));
            return true;
        }
        return false;
    }

    private JSONObject buildResult(JSONObject storm, JSONObject event) {
        JSONObject result = new JSONObject(storm);
        result.put("program_unify_id", event.getLong("program_unify_id"));
        result.put("partner_event_id", event.getString("partner_event_id"));
        result.put("ideal_charge_power", event.get("ideal_charge_power"));
        result.put("ideal_discharge_power", event.get("ideal_discharge_power"));
        result.put("event_end_by", event.get("event_end_by"));
        return result;
    }

    private Long parseTimeMs(Object time) {
        if (time == null) return null;
        try {
            if (time instanceof Long || time instanceof Integer) {
                return ((Number) time).longValue();
            }
            String str = time.toString();
            LocalDateTime ldt = LocalDateTime.parse(str, FMT);
            return ldt.atZone(ZoneId.of("UTC")).toInstant().toEpochMilli();
        } catch (Exception e) {
            return null;
        }
    }
}
