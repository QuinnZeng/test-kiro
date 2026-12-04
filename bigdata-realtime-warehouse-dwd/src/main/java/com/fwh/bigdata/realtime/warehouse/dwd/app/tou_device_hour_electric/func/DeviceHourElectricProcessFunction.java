package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.func;

import com.alibaba.fastjson.JSON;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean.Flat201;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean.HourElectricResult;
import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean.HourElectricState;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

/**
 * 小时电量处理函数
 *
 * @author soren.huang
 */
public class DeviceHourElectricProcessFunction extends KeyedProcessFunction<String, Flat201, String> {

    private static final long CLEAN_INTERVAL = 60 * 60 * 1000L;
    private static final long EXPIRE_INTERVAL = 30 * 60 * 60 * 1000L;
    private static final int MIN_STATE_SIZE = 10;

    private static final DateTimeFormatter DATE_TIME_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private static final DateTimeFormatter TIME_FORMATTER =
            DateTimeFormatter.ofPattern("HH:mm:ss");

    private transient MapState<String, HourElectricState> hourState;
    private transient ValueState<Boolean> timerRegistered;
    private transient ValueState<HourElectricState> maxHourState;

    @Override
    public void open(Configuration parameters) throws Exception {

        hourState = getRuntimeContext().getMapState(new MapStateDescriptor<>("hour-energy-state", Types.STRING,
                TypeInformation.of(HourElectricState.class)));

        timerRegistered = getRuntimeContext().getState(new ValueStateDescriptor<>("timer-registered", Boolean.class));

        maxHourState = getRuntimeContext().getState(new ValueStateDescriptor<>("max-hour-state", HourElectricState.class));

    }


    @Override
    public void processElement(Flat201 input, Context ctx, Collector<String> out) throws Exception {
        // 注册清理状态的定时器
        registerCleanTimer(ctx);

        String deviceTimeMode = normalizeDeviceTime(
                input.getDeviceTime()
        );

        // 处理Device时间所属的时段
        String deviceDate = deviceTimeMode.substring(0, 10);
        String deviceTimePart = deviceTimeMode.substring(11);
        String timeRange = calculateTimeRange(deviceTimePart);

        // 从状态中取出当前时段的旧值
        String stateKey = keyOf(deviceDate, timeRange);
        HourElectricState state = hourState.get(stateKey);

        if (state == null) {
            state = new HourElectricState();
            state.setGatewayId(ctx.getCurrentKey());
            state.setDeviceDate(deviceDate);
            state.setTimeRange(timeRange);
        }

        boolean isChanged = false;
        // 同一时段，当前记录的电量跟状态中的旧值对比，对旧值大就更新
        if (compare(input.getKwhLoad(), state.getMaxKwhLoad()) > 0) {
            state.setMaxKwhLoad(input.getKwhLoad());
            isChanged = true;
        }
        if (compare(input.getKwhSun(), state.getMaxKwhSun()) > 0) {
            state.setMaxKwhSun(input.getKwhSun());
            isChanged = true;
        }
        if (compare(input.getMode(), state.getMaxMode()) > 0) {
            state.setMaxMode(input.getMode());
            isChanged = true;
        }

        Long utcTime = parseUtcTime(input.getUtcTime() + ".00Z");
        // 是同一时段内比状态更新的数据
        if (compare(utcTime, state.getUtcTime()) > 0) {
            if (input.getSoc() != null) {
                state.setSoc(input.getSoc());
                isChanged = true;
            }
            if (input.getTAmb() != null) {
                state.setTAmb(input.getTAmb());
                isChanged = true;
            }
            if (input.getSinHTemp() != null) {
                state.setSinHTemp(input.getSinHTemp());
                isChanged = true;
            }
            if (input.getSinLTemp() != null) {
                state.setSinLTemp(input.getSinLTemp());
                isChanged = true;
            }
        }

        // 同一时段，当前记录的电量比状态中的旧值小，无须更新，直接忽略
        if (!isChanged) {
            return;
        }

        state.setProcessTime(System.currentTimeMillis());
        state.setUtcTime(utcTime);

        // 获取前一小时状态
        if (!"00:00:00".equals(timeRange)) {
            HourElectricState prevState = getPreState(deviceDate, timeRange, state);
            // 找到了就赋值
            if (prevState != null) {
                state.setPrevKwhLoad(prevState.getMaxKwhLoad());
                state.setPrevKwhSun(prevState.getMaxKwhSun());
            }
        } else {
            state.setPrevKwhLoad(null);
            state.setPrevKwhSun(null);
            state.setKwhLoadDiff(state.getMaxKwhLoad());
            state.setKwhSunDiff(state.getMaxKwhSun());
        }
        // 计算电量差值（即这个小时产生的电量）
        if (state.getMaxKwhLoad() != null && state.getPrevKwhLoad() != null) {
            state.setKwhLoadDiff(
                    state.getMaxKwhLoad().subtract(state.getPrevKwhLoad())
            );
        }
        if (state.getMaxKwhSun() != null && state.getPrevKwhSun() != null) {
            state.setKwhSunDiff(
                    state.getMaxKwhSun().subtract(state.getPrevKwhSun())
            );
        }

        hourState.put(stateKey, state);
        out.collect(JSON.toJSONString(convertToResult(state)));

        // 判断是否要更新比当前时段还大的记录状态（乱序场景，比如某台设备201和209同时存在）
        updateFutureHourState(out, state, stateKey);

    }

    /**
     * 获取前一个小时的状态
     */
    private HourElectricState getPreState(String deviceDate, String timeRange, HourElectricState state) throws Exception {
        String prevKey = keyOf(deviceDate, previousHour(timeRange));
        HourElectricState prevState = hourState.get(prevKey);
        // 如果前一个小时的状态不存在，就再往前找同一天最近的一个小时的状态
        if (prevState == null) {
            String maxPreKey = keyOf(deviceDate, "00:00:00");
            for (Map.Entry<String, HourElectricState> entry : hourState.entries()) {
                if (!entry.getValue().getDeviceDate().equals(state.getDeviceDate()) ||
                        entry.getKey().compareTo(prevKey) >= 0) {
                    continue;
                }
                if (entry.getKey().compareTo(maxPreKey) > 0) {
                    maxPreKey = entry.getKey();
                }
            }
            prevState = hourState.get(maxPreKey);
        }
        return prevState;
    }

    /**
     * 更新当天已存在的未来几个小时的状态（可能是乱序造成时段大的记录先写入了）
     */
    private void updateFutureHourState(Collector<String> out, HourElectricState state, String stateKey) throws Exception {
        HourElectricState maxState = maxHourState.value();
        if (maxState == null) {
            maxHourState.update(state);
        } else {
            String maxKey = keyOf(maxState.getDeviceDate(), maxState.getTimeRange());
            if (stateKey.compareTo(maxKey) < 0) { // 说明在状态中存在同一天、且比当前时段还大（同一天的未来时段）的记录
                List<Map.Entry<String, HourElectricState>> updateStates = new ArrayList<>();
                // 从状态中取出同一天、比当前时段还大的记录
                for (Map.Entry<String, HourElectricState> entry : hourState.entries()) {
                    if (entry.getValue().getDeviceDate().equals(state.getDeviceDate()) &&
                            entry.getKey().compareTo(stateKey) > 0) {
                        updateStates.add(entry);
                    }
                }
                if (!updateStates.isEmpty()) {
                    // 按时段大小排序
                    updateStates.sort(Map.Entry.comparingByKey());
                    HourElectricState preState = state;
                    // 依次更新比当前时段还大的记录的电量差值
                    for (Map.Entry<String, HourElectricState> entry : updateStates) {
                        HourElectricState currState = calculateKwhDiff(entry, preState);
                        hourState.put(entry.getKey(), currState);
                        out.collect(JSON.toJSONString(convertToResult(currState)));
                        preState = currState;
                    }
                }
            } else {
                maxHourState.update(state);
            }
        }
    }

    /**
     * 计算电量差值
     */
    private static HourElectricState calculateKwhDiff(Map.Entry<String, HourElectricState> entry, HourElectricState preState) {
        HourElectricState currState = entry.getValue();
        currState.setPrevKwhLoad(preState.getMaxKwhLoad());
        currState.setPrevKwhSun(preState.getMaxKwhSun());
        if (currState.getMaxKwhLoad() != null && currState.getPrevKwhLoad() != null) {
            currState.setKwhLoadDiff(
                    currState.getMaxKwhLoad().subtract(currState.getPrevKwhLoad())
            );
        }
        if (currState.getMaxKwhSun() != null && currState.getPrevKwhSun() != null) {
            currState.setKwhSunDiff(
                    currState.getMaxKwhSun().subtract(currState.getPrevKwhSun())
            );
        }
        return currState;
    }

    private static HourElectricResult convertToResult(HourElectricState state) {
        HourElectricResult r = new HourElectricResult();
        r.setGatewayId(state.getGatewayId());
        r.setDt(state.getDeviceDate());
        r.setDeviceTime(state.getDeviceDate() + " " + state.getTimeRange());
        r.setTimeRange(state.getTimeRange());
        r.setMaxKwhLoad(state.getMaxKwhLoad());
        r.setMaxKwhSun(state.getMaxKwhSun());
        r.setPrevKwhLoad(state.getPrevKwhLoad());
        r.setPrevKwhSun(state.getPrevKwhSun());
        r.setMode(state.getMaxMode());
        r.setKwhLoad(state.getKwhLoadDiff());
        r.setKwhSun(state.getKwhSunDiff());
        r.setUpdateTime(new Timestamp(state.getProcessTime()));
        r.setSoc(state.getSoc());
        r.setTAmb(state.getTAmb());
        r.setSinHTemp(state.getSinHTemp());
        r.setSinLTemp(state.getSinLTemp());
        return r;
    }

    private String keyOf(String deviceDate, String timeRange) {
        return deviceDate + "_" + timeRange;
    }


    private void registerCleanTimer(Context ctx) throws Exception {

        Boolean registered = timerRegistered.value();

        if (registered == null || !registered) {

            ctx.timerService()
                    .registerProcessingTimeTimer(
                            System.currentTimeMillis() + CLEAN_INTERVAL
                    );

            timerRegistered.update(true);
        }
    }


    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {

        cleanState(timestamp);

        ctx.timerService().registerProcessingTimeTimer(timestamp + CLEAN_INTERVAL);
    }


    /**
     * 清理当前gatewayId对应的MapState
     */
    private void cleanState(long currentTime) throws Exception {

        long expireTime = currentTime - EXPIRE_INTERVAL;

        List<Map.Entry<String, HourElectricState>> entries = new ArrayList<>();

        for (Map.Entry<String, HourElectricState> entry : hourState.entries()) {
            entries.add(entry);
        }

        if (entries.size() <= MIN_STATE_SIZE) {
            return;
        }

        List<String> removeKeys = new ArrayList<>();
        // 清理过期的状态
        for (Map.Entry<String, HourElectricState> entry : entries) {
            HourElectricState state = entry.getValue();
            if (state.getProcessTime() < expireTime) {
                removeKeys.add(entry.getKey());
            }
        }

        // 但至少保留10个状态
        if (entries.size() - removeKeys.size() < MIN_STATE_SIZE) {

            entries.sort(
                    Comparator.comparing(e -> e.getValue().getProcessTime())
            );

            Set<String> keepKeys =
                    entries.stream()
                            .skip(entries.size() - MIN_STATE_SIZE)
                            .map(Map.Entry::getKey)
                            .collect(Collectors.toSet());

            removeKeys.removeIf(keepKeys::contains);
        }

        for (String key : removeKeys) {
            hourState.remove(key);
        }
    }


    private String normalizeDeviceTime(String deviceTime) {

        LocalDateTime dt = LocalDateTime.parse(deviceTime, DATE_TIME_FORMATTER);

        LocalTime time = dt.toLocalTime();

        if (!time.isAfter(LocalTime.of(0, 9, 59))) {
            dt = dt.minusDays(1)
                    .withHour(23)
                    .withMinute(59)
                    .withSecond(59);
        }

        return dt.format(DATE_TIME_FORMATTER);
    }


    private static String calculateTimeRange(String timePart) {

        LocalTime time = LocalTime.parse(timePart, TIME_FORMATTER);

        if (!time.isAfter(LocalTime.of(0, 9, 59))) {
            return "23:00:00";
        }

        if (!time.isAfter(LocalTime.of(1, 0, 0))) {
            return "00:00:00";
        }

        return String.format("%02d:00:00",
                time.minusSeconds(1).getHour()
        );
    }

    private String previousHour(String timeRange) {

        return LocalTime.parse(
                        timeRange,
                        TIME_FORMATTER
                )
                .minusHours(1)
                .format(TIME_FORMATTER);
    }


    private Long parseUtcTime(String utcTime) {

        return Instant.parse(utcTime).toEpochMilli();
    }


    private int compare(BigDecimal a, BigDecimal b) {

        if (a == null) {
            return -1;
        }

        if (b == null) {
            return 1;
        }

        return a.compareTo(b);
    }

    private int compare(Integer a, Integer b) {

        if (a == null) {
            return -1;
        }

        if (b == null) {
            return 1;
        }

        return a.compareTo(b);
    }

    private int compare(Long a, Long b) {

        if (a == null) {
            return -1;
        }

        if (b == null) {
            return 1;
        }

        return a.compareTo(b);
    }
}