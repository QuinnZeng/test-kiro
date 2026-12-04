package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.*;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.*;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util.Device201RepairUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.fwh.bigdata.realtime.warehouse.common.utils.BizUtil.ceilBucket;
import static com.fwh.bigdata.realtime.warehouse.common.utils.BizUtil.safeAdd;
import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

/**
 * 201数据修复
 *
 * @author soren.huang
 */
public class DwdRepair201Function extends KeyedProcessFunction<String, Mqtt201WithDim, UserRuntimeRowKind> {
    private static final Logger log = LoggerFactory.getLogger(DwdRepair201Function.class);

    private final Device201RepairUtil util;
    private final OutputTag<String> outputTag;
    private final EnvConfig envConfig;
    private final long sideOutputIntervalMs;
    private final String gatewayId;
    private transient Connection conn;

    public DwdRepair201Function(Device201RepairUtil util, OutputTag<String> outputTag, EnvConfig envConfig, long sideOutputIntervalMs,
            String gatewayId) {
        this.util = util;
        this.outputTag = outputTag;
        this.envConfig = envConfig;
        this.sideOutputIntervalMs = sideOutputIntervalMs;
        this.gatewayId = gatewayId;
    }

    private transient MapState<String, UserRunTimeTSDTO> lastUserRuntimeState;
    private transient MapState<String, Cache5MinutesElectricDTO> electricCacheState;
    private transient MapState<String, Integer> processedFlagState;
    private transient MapState<String, UserRunTimeTSDTO> oneHourCacheState;
    private transient MapState<String, UserRunTimeTSDTO> repairedCacheState;
    private transient ValueState<Long> dispatcherTimerState;
    private transient ValueState<String> keyState;



    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        RuntimeContext rc = getRuntimeContext();

        // 键控状态：每天最后一个点位数据
        MapStateDescriptor<String, UserRunTimeTSDTO> lastUserRuntimeDesc =
                new MapStateDescriptor<>("lastUserRuntime", String.class, UserRunTimeTSDTO.class);
        lastUserRuntimeDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(24 * 4));
        lastUserRuntimeState = rc.getMapState(lastUserRuntimeDesc);
        // 键控状态：每天所有点位电量数据（用于修复数据）
        MapStateDescriptor<String, Cache5MinutesElectricDTO> electricCacheDesc =
                new MapStateDescriptor<>("electricCache", String.class, Cache5MinutesElectricDTO.class);
        electricCacheDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(24 * 3));
        electricCacheState = rc.getMapState(electricCacheDesc);
        // 键控状态：记录是否已处理过（用于生成CDC日志）
        MapStateDescriptor<String, Integer> processedFlagDesc =
                new MapStateDescriptor<>("processedFlag", String.class, Integer.class);
        processedFlagDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(24 * 31));
        processedFlagState = rc.getMapState(processedFlagDesc);
        // 键控状态：201数据缓存（1小时过期，不一定用到）
        MapStateDescriptor<String, UserRunTimeTSDTO> oneHourCacheDesc =
                new MapStateDescriptor<>("oneHourCache", String.class, UserRunTimeTSDTO.class);
        oneHourCacheDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(1));
        oneHourCacheState = rc.getMapState(oneHourCacheDesc);
        // 键控状态：201修复数据缓存（26个小时过期，缓存更久，后面很可能用到）
        MapStateDescriptor<String, UserRunTimeTSDTO> repairedCacheDesc =
                new MapStateDescriptor<>("repairedCache", String.class, UserRunTimeTSDTO.class);
        repairedCacheDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(26));
        repairedCacheState = rc.getMapState(repairedCacheDesc);
        // 定时器状态
        dispatcherTimerState = getRuntimeContext().getState(new ValueStateDescriptor<>("dispatcher-timer", Types.LONG));
        keyState = getRuntimeContext().getState(new ValueStateDescriptor<>("current-key", Types.STRING));

        conn = StarRocksQueryUtils.getConnection(envConfig);
    }

    @Override
    public void processElement(Mqtt201WithDim a, KeyedProcessFunction<String, Mqtt201WithDim, UserRuntimeRowKind>.Context ctx,
                               Collector<UserRuntimeRowKind> collector) throws Exception {
        Mqtt mqtt = a.getMqtt();
        String gatewayId = a.getGatewayId();
        Long timeStamp = mqtt.getTimeStamp();
        String zoneInfo = a.getZoneInfo();
        String dataArea = mqtt.getDataArea();
        Map<String, String> gateway = a.getGateway();
        Integer rtgMaxWh = a.getRtgMaxWh();
        Integer cmdType = a.getCmdType();
        Map<String, String> touSetting = a.getTouSetting();
        Map<String, String> eDispatch = a.getEDispatch();
        LocalDateTime deviceTime = DateUtils.timeStamp2LocalDateTime(timeStamp, zoneInfo);
        UserRuntimeData userRuntimeData = util.dataArea2UserRuntime(dataArea);

        String key = keyState.value();
        if (key == null) {
            keyState.update(gatewayId);
        }

        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info("Mqtt201WithDim={}", a);
        }

        IotGatewayProtocoVerDTO oldIotGateway = IotGatewayProtocoVerDTO.of(gateway);
        // 实体类转换
        UserRunTimeTSDTO userRunTimeTSDTO = util.buildDTO(userRuntimeData, gatewayId, deviceTime,
                oldIotGateway, rtgMaxWh, mqtt, zoneInfo, cmdType);

        // 0点附近点位修正
        UserRunTimeTSDTO lastUserRuntime = getLastUserRunTime(deviceTime);
        LocalDateTime fixedLocalDateTime = util.fixedSlotTime(deviceTime, userRunTimeTSDTO, lastUserRuntime);

        LocalDateTime now = DateUtils.timeStamp2LocalDateTime(System.currentTimeMillis(), zoneInfo);
        long days = ChronoUnit.DAYS.between(now, fixedLocalDateTime);
        // 实时不处理60天以前的数据
        if (days > 60) {
            return;
        }

        // 纠正点位计算
        String fixedDeviceDateStr = DateUtils.format(fixedLocalDateTime, "yyyyMMdd");
        Cache5MinutesElectricDTO cacheDTO = electricCacheState.get(fixedDeviceDateStr);
        if (cacheDTO == null && days >= 3) {
            // 当该日期的缓存为空，且比今天早3天以上（处理历史数据，可能是209上报的），从StarRocks召回缓存电量数据
            List<Cache5MinutesElectricDTO> cacheList = StarRocksQueryUtils.executeQueryWithRetry(conn,
                    "SELECT * FROM fwh_bigdata.dwd_common_electric_cache_si WHERE gateway_id = ? AND device_date = ?",
                    3, this::rsToCache, gatewayId, fixedDeviceDateStr);
            cacheDTO = cacheList.isEmpty()? null: cacheList.get(0);
            if (cacheDTO != null) {
                electricCacheState.put(fixedDeviceDateStr, cacheDTO);
            }
        }

        LocalDateTime fixedDeviceDateTime = fixedLocalDateTime.withSecond(0).withNano(0);
        Integer fixedSlotIndex = DateUtils.calIndexMinute(fixedDeviceDateTime);
        UserRuntimeOps userRuntimeOps = util.fix201DataElectricityData(gatewayId, fixedDeviceDateTime, fixedSlotIndex,
                fixedDeviceDateStr, userRunTimeTSDTO, oldIotGateway.getSysHdVersion(), oldIotGateway.getProtocolVer(),
                cacheDTO, touSetting, eDispatch, zoneInfo);
        userRunTimeTSDTO = userRuntimeOps.data;
        // 更新缓存
        if (userRuntimeOps.shouldUpdate) {
            electricCacheState.put(fixedDeviceDateStr, userRuntimeOps.cache);
        }

        // 更新状态：判断是否要更新当天最后一个点位的状态
        UserRunTimeTSDTO lastUr = lastUserRuntimeState.get(fixedDeviceDateStr);
        if (lastUr == null || userRunTimeTSDTO.getDeviceTime().isAfter(lastUr.getDeviceTime())) {
            lastUserRuntimeState.put(fixedDeviceDateStr, userRunTimeTSDTO);
        }

        // 当前点位数据，转为Cdc日志，方便下游消费
        this.withRowKind(collector, userRunTimeTSDTO, userRuntimeOps.repairFlag, false);
        // 存在后面点位数据要更新，也转为Cdc日志发往下游来更新
        if (!CollectionUtils.isEmpty(userRuntimeOps.afterList)) {
            for (UserRunTimeTSDTO dto : userRuntimeOps.afterList) {
                this.withRowKind(collector, dto, true, true);
            }
        }

        // 注册当前 key 的下一个统一Timer
        ensureDispatcherTimerIfNeeded(ctx.timerService());
    }

    private UserRunTimeTSDTO getLastUserRunTime(LocalDateTime oldDeviceTime) throws Exception {
        // 先取今天最新的用户实时实体，取不到再取昨天的
        String today = DateUtils.format(oldDeviceTime, "yyyyMMdd");
        UserRunTimeTSDTO lastUserRuntime = lastUserRuntimeState.get(today);
        if (lastUserRuntime == null) {
            String yesterday = DateUtils.format(oldDeviceTime.minusDays(1), "yyyyMMdd");
            lastUserRuntime = lastUserRuntimeState.get(yesterday);
        }
        return lastUserRuntime;
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<UserRuntimeRowKind> out) throws Exception {
        Long registered = dispatcherTimerState.value();
        if (registered == null || registered != timestamp) {
            // 保护性判断：忽略已失效的旧 Timer。
            return;
        }
        dispatcherTimerState.clear();

        String gatewayId = keyState.value();
        // 旁路输出（物化）所有缓存电量数据
        for (Map.Entry<String, Cache5MinutesElectricDTO> entry : electricCacheState.entries()) {
            entry.getValue().setGatewayId(gatewayId);
            entry.getValue().setDeviceDate(entry.getKey());
            ctx.output(outputTag, JSON.toJSONString(entry.getValue()));
        }

        // 注册当前 key 的下一个统一Timer
        ensureDispatcherTimerIfNeeded(ctx.timerService());
    }

    private void withRowKind(Collector<UserRuntimeRowKind> collector, UserRunTimeTSDTO dto, boolean repairFlag,
                             boolean isPointAfter) throws Exception {
        Tuple2<Integer, LocalDateTime> t2 = DateUtils.convertIndexMinute(dto.getDeviceTime());
        dto.setSlotIndex(t2.f0);
        dto.setDeviceTime(t2.f1);

        UserRuntimeRowKind out;
        String pk = dto.getGatewayId() + "_" + DateUtils.format(dto.getDeviceTime(), defaultFormat);
        Integer lastVersion = processedFlagState.get(pk);
        if (lastVersion == null) {
            // 在存在标记状态不存在，代表INSERT
            processedFlagState.put(pk, 1);
            dto.setLogVersion(1);
            out = new UserRuntimeRowKind("c", dto, null, false, false);
        } else {
            processedFlagState.put(pk, lastVersion + 1);
            dto.setLogVersion(lastVersion + 1);
            UserRunTimeTSDTO old = oneHourCacheState.get(pk);
            if (old == null) {
                // 一小时缓存状态失效，进一步从修复数据缓存状态中查找
                old = repairedCacheState.get(pk);
                if (old == null) {
                    // 修复数据缓存状态失效，需要异步Lookup
                    out = new UserRuntimeRowKind("u", dto, null, true, isPointAfter);
                } else {
                    // 修复数据缓存状态命中，直接生成 before/after
                    out = new UserRuntimeRowKind("u", dto, old, false, isPointAfter);
                }
            } else {
                // 一小时缓存状态命中，直接生成 before/after
                out = new UserRuntimeRowKind("u", dto, old, false, isPointAfter);
            }
        }
        // 更新一小时缓存状态
        oneHourCacheState.put(pk, out.getData());
        // 更新修复数据缓存状态
        if (repairFlag) {
            if (out.isPointAfter()) {
                // 是后面的点位，且不需要再Lookup，字段数据在out对象已被补充完整，这种情况也更新修复数据缓存
                if (!out.isLookupRequired()) {
                    repairedCacheState.put(pk, out.getData());
                }
            } else {
                // 是当前点位，直接更新
                repairedCacheState.put(pk, out.getData());
            }
        }

        collector.collect(out);
    }


    private Cache5MinutesElectricDTO rsToCache(ResultSet rs) throws SQLException {
        Cache5MinutesElectricDTO cache = new Cache5MinutesElectricDTO();
        cache.setGatewayId(rs.getString("gateway_id"));
        cache.setDeviceDate(rs.getString("device_date"));
        cache.setKwhLoad(strToBdList(rs.getString("kwh_load")));
        cache.setKwhUtiIn(strToBdList(rs.getString("kwh_uti_in")));
        cache.setKwhUtiOut(strToBdList(rs.getString("kwh_uti_out")));
        cache.setKwhSun(strToBdList(rs.getString("kwh_sun")));
        cache.setKwhFhpDi(strToBdList(rs.getString("kwh_fhp_di")));
        cache.setKwhFhpChg(strToBdList(rs.getString("kwh_fhp_chg")));

        cache.setModifyFlag(strToIntList(rs.getString("modify_flag")));
        cache.setHaveFlag(strToIntList(rs.getString("have_flag")));

        cache.setKwhSolarLoad(strToBdList(rs.getString("kwh_solar_load")));
        cache.setKwhGridLoad(strToBdList(rs.getString("kwh_grid_load")));
        cache.setKwhFhpLoad(strToBdList(rs.getString("kwh_fhp_load")));
        cache.setSoOutGrid(strToBdList(rs.getString("so_out_grid")));
        cache.setSoChBat(strToBdList(rs.getString("so_ch_bat")));
        cache.setGridChBat(strToBdList(rs.getString("grid_ch_bat")));
        cache.setBatOutGrid(strToBdList(rs.getString("bat_out_grid")));

        cache.setKwhSolarLoadFixed(strToBdList(rs.getString("kwh_solar_load_fixed")));
        cache.setKwhGridLoadFixed(strToBdList(rs.getString("kwh_grid_load_fixed")));
        cache.setKwhFhpLoadFixed(strToBdList(rs.getString("kwh_fhp_load_fixed")));
        cache.setSoOutGridFixed(strToBdList(rs.getString("so_out_grid_fixed")));
        cache.setSoChBatFixed(strToBdList(rs.getString("so_ch_bat_fixed")));
        cache.setGridChBatFixed(strToBdList(rs.getString("grid_ch_bat_fixed")));
        cache.setBatOutGridFixed(strToBdList(rs.getString("bat_out_grid_fixed")));
        return cache;
    }

    private static List<BigDecimal> strToBdList(String v) {
        if (StringUtils.isEmpty(v)) {
            return null;
        }
        List<String> list = JSON.parseArray(v, String.class);
        return list.stream().map(a -> {
            if (StringUtils.isEmpty(a) || "null".equals(a)) {
                return null;
            }
            return new BigDecimal(a);
        }).collect(Collectors.toList());
    }

    private static List<Integer> strToIntList(String v) {
        if (StringUtils.isEmpty(v)) {
            return null;
        }
        List<String> list = JSON.parseArray(v, String.class);
        return list.stream().map(a -> {
            if (StringUtils.isEmpty(a) || "null".equals(a)) {
                return null;
            }
            return Integer.valueOf(a);
        }).collect(Collectors.toList());
    }

    @Override
    public void close() throws Exception {
        IOUtils.closeQuietly(conn);
    }

    /**
     * 每个 joinKey 同一时刻最多维护一个 Processing Time Dispatcher Timer。
     */
    private void ensureDispatcherTimerIfNeeded(TimerService timerService) throws Exception {
        // 已经注册了下一个定时器就啥也没用做
        Long registered = dispatcherTimerState.value();
        if (registered != null) {
            return;
        }
        // 注册下一个定时器
        long processingNow = timerService.currentProcessingTime();
        // 定时器间隔
        long nextTimer = ceilBucket(safeAdd(processingNow, 1L), sideOutputIntervalMs);
        dispatcherTimerState.update(nextTimer);
        timerService.registerProcessingTimeTimer(nextTimer);
    }
}
