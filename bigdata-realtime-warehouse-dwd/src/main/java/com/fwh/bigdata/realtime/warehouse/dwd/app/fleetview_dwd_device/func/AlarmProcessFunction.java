package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean.AlarmActiveRecord;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.bean.AlarmEventUnion;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 告警处理函数：按 gateway_id 管理告警生命周期（新增/恢复），并关联广播的告警编码字典。
 * <p>
 * 输入两路来源（已在上游 union）：
 * <ul>
 *   <li>source=214：当前告警集合快照展开后的单条告警，用于检测新增/恢复告警</li>
 *   <li>source=CDC：实时告警 CDC 变更记录，op=c/r 新增，op=d 恢复，op=u 更新</li>
 * </ul>
 * 主输出：设备当前告警表（CDC 格式，{@link #ALARM_RECORD_TAG} 以外的默认输出）<br>
 * 侧输出：设备告警记录表（普通 JSON 格式，{@link #ALARM_RECORD_TAG}）
 */
public class AlarmProcessFunction
        extends KeyedBroadcastProcessFunction<String, AlarmEventUnion, String, String> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AlarmProcessFunction.class);

    public static final OutputTag<String> ALARM_RECORD_TAG =
            new OutputTag<String>("alarm-record") {
                @Serial
                private static final long serialVersionUID = 1L;
            };

    /** 当前活跃告警 State TTL：31 天，与源表数据保留期一致 */
    private static final long ACTIVE_ALARM_TTL_MS = 31L * 24 * 60 * 60 * 1000;
    /** 上次 214 快照 State TTL：1 天，仅用于相邻快照对比 */
    private static final long LAST_SNAPSHOT_TTL_MS = 24L * 60 * 60 * 1000;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    private final EnvConfig envConfig;
    private final DimTableConfig dictTableConfig;

    /** 当前活跃告警：key=alarmCode, value=产生时间等信息 */
    private transient MapState<String, AlarmActiveRecord> activeAlarmState;
    /** 上一次 214 快照的告警编码集合（JSON 数组字符串） */
    private transient ValueState<String> lastSnapshotCodesState;
    /** 本地告警字典缓存：alarm_code -> 字典行（冷启动加载 + 广播流定时刷新） */
    private transient Map<String, JSONObject> alarmDictCache;

    public AlarmProcessFunction(EnvConfig envConfig, DimTableConfig dictTableConfig) {
        this.envConfig = envConfig;
        this.dictTableConfig = dictTableConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        MapStateDescriptor<String, AlarmActiveRecord> activeDesc = new MapStateDescriptor<>(
                "alarm-active-state", TypeInformation.of(String.class), TypeInformation.of(AlarmActiveRecord.class));
        activeDesc.enableTimeToLive(StateTtlConfig
                .newBuilder(Duration.ofMillis(ACTIVE_ALARM_TTL_MS))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .build());
        activeAlarmState = getRuntimeContext().getMapState(activeDesc);

        ValueStateDescriptor<String> snapshotDesc = new ValueStateDescriptor<>(
                "alarm-last-snapshot-codes", TypeInformation.of(String.class));
        snapshotDesc.enableTimeToLive(StateTtlConfig
                .newBuilder(Duration.ofMillis(LAST_SNAPSHOT_TTL_MS))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .build());
        lastSnapshotCodesState = getRuntimeContext().getState(snapshotDesc);

        // 冷启动：同步加载告警字典，失败重试，全部失败则拒绝启动（避免空字典下产出大量 NULL 数据）
        alarmDictCache = loadDictWithRetry();
        LOG.info("[AlarmProcess] 冷启动加载告警字典完成, 行数: {}", alarmDictCache.size());
    }

    private Map<String, JSONObject> loadDictWithRetry() throws InterruptedException {
        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, dictTableConfig.getSql(), 3);
            if (!rows.isEmpty()) {
                Map<String, JSONObject> map = new HashMap<>(rows.size() * 2);
                for (JSONObject row : rows) {
                    String code = row.getString(dictTableConfig.getPrimaryKeyField());
                    if (code != null) {
                        map.put(code, row);
                    }
                }
                return map;
            }
            LOG.warn("[AlarmProcess] 冷启动加载告警字典为空 (attempt {}/{}), {}ms 后重试",
                    attempt, COLD_START_MAX_RETRIES, COLD_START_RETRY_INTERVAL_MS);
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        throw new RuntimeException("[AlarmProcess] 冷启动加载告警字典重试"
                + COLD_START_MAX_RETRIES + "次后仍为空，拒绝启动");
    }

    @Override
    public void processElement(AlarmEventUnion event, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        String alarmCode = event.getAlarmCode();
        if (alarmCode == null) {
            return;
        }
        JSONObject dictRow = alarmDictCache.get(alarmCode);
        if (dictRow == null) {
            LOG.warn("[AlarmProcess] 告警字典未命中: alarmCode={}", alarmCode);
        }

        if ("CDC".equals(event.getSource())) {
            processCdcEvent(event, dictRow, ctx, out);
        } else if ("214".equals(event.getSource())) {
            process214Snapshot(event, dictRow, ctx, out);
        }
    }

    /**
     * 处理实时告警 CDC 事件：op=c/r 新增，op=d 恢复，op=u 更新。
     */
    private void processCdcEvent(AlarmEventUnion event, JSONObject dictRow,
                                  ReadOnlyContext ctx, Collector<String> out) throws Exception {
        String alarmCode = event.getAlarmCode();
        String op = event.getOp();

        if ("c".equals(op) || "r".equals(op)) {
            activeAlarmState.put(alarmCode,
                    new AlarmActiveRecord(alarmCode, event.getAlarmTime(), event.getAlarmEqSn()));
            out.collect(buildCurrentAlarmCdc("c", event, dictRow));
            ctx.output(ALARM_RECORD_TAG, buildAlarmRecordJson(event, dictRow, null));

        } else if ("d".equals(op)) {
            AlarmActiveRecord active = activeAlarmState.get(alarmCode);
            String startTime = active != null ? active.getStartTime() : event.getAlarmTime();
            if (active == null) {
                LOG.warn("[AlarmProcess] 收到告警恢复但无匹配的活跃记录: gatewayId={}, alarmCode={}",
                        event.getGatewayId(), alarmCode);
            }
            activeAlarmState.remove(alarmCode);
            out.collect(buildCurrentAlarmCdc("d", event, dictRow));

            event.setAlarmTime(startTime);
            ctx.output(ALARM_RECORD_TAG, buildAlarmRecordJson(event, dictRow, event.getProcessTime()));

        } else if ("u".equals(op)) {
            AlarmActiveRecord active = activeAlarmState.get(alarmCode);
            String startTime = active != null ? active.getStartTime() : event.getAlarmTime();
            activeAlarmState.put(alarmCode,
                    new AlarmActiveRecord(alarmCode, startTime, event.getAlarmEqSn()));
            out.collect(buildCurrentAlarmCdc("u", event, dictRow));
        }
    }

    /**
     * 处理 214 快照单条告警：先检测是否为新增告警，再对比上一次快照检测本次已恢复的告警。
     */
    private void process214Snapshot(AlarmEventUnion event, JSONObject dictRow,
                                     ReadOnlyContext ctx, Collector<String> out) throws Exception {
        String alarmCode = event.getAlarmCode();
        List<String> currentCodes = event.getSnapshotAlarmCodes();

        // 1. 新增告警检测
        if (!activeAlarmState.contains(alarmCode)) {
            activeAlarmState.put(alarmCode,
                    new AlarmActiveRecord(alarmCode, event.getAlarmTime(), event.getAlarmEqSn()));
            out.collect(buildCurrentAlarmCdc("c", event, dictRow));
            ctx.output(ALARM_RECORD_TAG, buildAlarmRecordJson(event, dictRow, null));
        }

        // 2. 恢复检测：对比上一次快照。同一条 214 消息展开的多条告警会重复进入本方法，
        //    但由于下方已第一时间把快照更新为 currentCodes，后续条目将不会重复触发恢复输出。
        String lastCodesJson = lastSnapshotCodesState.value();
        List<String> lastCodes = lastCodesJson != null
                ? JSON.parseArray(lastCodesJson, String.class) : Collections.emptyList();
        Set<String> currentSet = new HashSet<>(currentCodes);
        for (String recoveredCode : lastCodes) {
            if (!currentSet.contains(recoveredCode) && activeAlarmState.contains(recoveredCode)) {
                AlarmActiveRecord active = activeAlarmState.get(recoveredCode);
                activeAlarmState.remove(recoveredCode);

                AlarmEventUnion recovery = new AlarmEventUnion();
                recovery.setGatewayId(event.getGatewayId());
                recovery.setAlarmCode(recoveredCode);
                recovery.setAlarmTime(active.getStartTime());
                recovery.setAlarmEqSn(active.getAlarmEqSn());
                recovery.setProcessTime(event.getProcessTime());

                JSONObject recoveredDict = alarmDictCache.get(recoveredCode);
                out.collect(buildCurrentAlarmCdc("d", recovery, recoveredDict));
                ctx.output(ALARM_RECORD_TAG, buildAlarmRecordJson(recovery, recoveredDict, event.getDeviceTime()));
            }
        }

        // 3. 更新快照状态
        lastSnapshotCodesState.update(JSON.toJSONString(currentCodes));
    }

    @Override
    public void processBroadcastElement(String jsonStr, Context ctx, Collector<String> out) throws Exception {
        Map<String, Map<String, JSONObject>> newData = JSON.parseObject(jsonStr,
                new TypeReference<>() {});
        Map<String, JSONObject> tableData = newData.get(dictTableConfig.getTableName());
        if (tableData != null && !tableData.isEmpty()) {
            alarmDictCache = tableData;
            LOG.info("[AlarmProcess] 广播刷新告警字典完成, 行数: {}", tableData.size());
        } else {
            LOG.warn("[AlarmProcess] 广播刷新告警字典为空，保留旧缓存");
        }
    }

    /**
     * 构建设备当前告警表输出（CDC 格式：{"op":"c/d/u","data":{...}}）
     * <p>
     * 当前告警表额外包含 alarm_eq_sn（告警设备编号），告警记录表不含该字段。
     */
    private String buildCurrentAlarmCdc(String op, AlarmEventUnion event, JSONObject dictRow) {
        JSONObject data = buildAlarmFields(event, dictRow);
        data.put("alarm_eq_sn", event.getAlarmEqSn());
        return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, data, null);
    }

    /**
     * 构建设备告警记录表输出（普通 JSON 格式，含 alarm_end_time）
     */
    private String buildAlarmRecordJson(AlarmEventUnion event, JSONObject dictRow, String alarmEndTime) {
        JSONObject data = buildAlarmFields(event, dictRow);
        data.put("alarm_end_time", alarmEndTime);
        return data.toJSONString();
    }

    private JSONObject buildAlarmFields(AlarmEventUnion event, JSONObject dictRow) {
        JSONObject data = new JSONObject();
        data.put("gateway_id", event.getGatewayId());
        data.put("alarm_code", event.getAlarmCode());
        data.put("alarm_level", dictRow != null ? dictRow.getString("alarm_level") : null);
        data.put("alarm_explanation_zh", dictRow != null ? dictRow.getString("alarm_explanation_zh") : null);
        data.put("alarm_explanation_en", dictRow != null ? dictRow.getString("alarm_explanation_en") : null);
        data.put("alarm_type", dictRow != null ? dictRow.getInteger("alarm_type") : null);
        data.put("alarm_name_zh", dictRow != null ? dictRow.getString("alarm_name_zh") : null);
        data.put("alarm_name_en", dictRow != null ? dictRow.getString("alarm_name_en") : null);
        data.put("alarm_start_time", event.getAlarmTime());
        data.put("process_time", event.getProcessTime());
        return data;
    }
}
