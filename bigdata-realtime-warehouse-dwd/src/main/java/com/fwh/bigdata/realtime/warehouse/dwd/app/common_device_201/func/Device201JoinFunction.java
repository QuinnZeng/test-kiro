package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.D201JoinEvent;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.Mqtt201WithDim;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

/**
 * 主流通过缓存状态方式关联e_dispatch_log等数据
 * <p>支持主流join不上（比如分流的元素未到达）重试</p>
 * <p>支持分流过期状态清理</p>
 *
 * @author soren.huang
 */
public class Device201JoinFunction extends KeyedProcessFunction<String, D201JoinEvent, Mqtt201WithDim> {

    private static final Logger LOG = LoggerFactory.getLogger(Device201JoinFunction.class);

    private String gatewayId;


    /** 各类状态，含义见open()方法 */
    private transient MapState<String, Map<String, String>> eDispatchState;
    private transient ValueState<String> keyState;

    public Device201JoinFunction() {
    }

    public Device201JoinFunction(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        // 状态：保存用于join的e_dispatch数据
        TypeInformation<Map<String, String>> sideTi = TypeInformation.of(new TypeHint<Map<String, String>>() {});
        MapStateDescriptor<String, Map<String, String>> eDispatchDesc = new MapStateDescriptor<>("tou-setting-data",
                Types.STRING, sideTi);
        eDispatchDesc.enableTimeToLive(FlinkUtils.buildTtlConfig(3 * 24));
        eDispatchState = getRuntimeContext().getMapState(eDispatchDesc);
        // 状态：保存当前处理的key
        keyState = getRuntimeContext().getState(new ValueStateDescriptor<>("current-key", Types.STRING));
    }

    @Override
    public void processElement(D201JoinEvent input,
                               KeyedProcessFunction<String, D201JoinEvent, Mqtt201WithDim>.Context ctx,
                               Collector<Mqtt201WithDim> collector) throws Exception {
        long processingNow = ctx.timerService().currentProcessingTime();
        switch (input.eventType) {
            case MAIN:
                processMain(input, collector);
                break;
            case E_DISPATCH:
                processEDispatch(input);
                break;
            default:
                throw new IllegalStateException("Unsupported event type: " + input.eventType);
        }

    }

    /**
     * 处理主流元素：元素一进来，就执行join
     */
    private void processMain(D201JoinEvent input, Collector<Mqtt201WithDim> out) throws Exception {
        Mqtt201WithDim main = input.data;
        String key = keyState.value();
        if (key == null) {
            keyState.update(main.getGatewayId());
        }
        Mqtt201WithDim joinResult = join(main);
        out.collect(joinResult);
    }

    /**
     * 处理分流元素：e_dispatch_log数据，放入状态缓存
     */
    private void processEDispatch(D201JoinEvent input) throws Exception {
        Map<String, String> event = input.eDispatch;
        String showWorkMode = event.get("show_work_mode");
        String dayTime = event.get("day_time").substring(0, defaultFormat.length());
        String id = showWorkMode + ":" + dayTime;

        Map<String, String> old = eDispatchState.get(id);
        if (old != null) {
            long eventTime =  getEventTime(event);
            long oldEventTime = getEventTime(old);
            if (oldEventTime > eventTime) {
                // 防止迟到旧版本覆盖更新版本。
                return;
            }
        }

        eDispatchState.put(id, event);
    }

    /**
     * 主流join保存在状态中的分流元素
     */
    private Mqtt201WithDim join(Mqtt201WithDim main) throws Exception {
        long deviceTs = main.getMqtt().getTimeStamp() * 1000L;

        // e_dispatch_log， 取设备时间戳之前（含）的所有日志，都聚合到一个map里
        Map<String, String> eDispatches = new HashMap<>();
        for (Map.Entry<String, Map<String, String>> entry : eDispatchState.entries()) {
            Map<String, String> event = entry.getValue();
            long eventTime = getEventTime(event);
            if (eventTime <= deviceTs) {
                String showWorkMode = event.get("show_work_mode");
                String dayTime = event.get("day_time").substring(0, defaultFormat.length());
                String flag = event.get("flag");
                String key = showWorkMode + ":" + dayTime;
                eDispatches.put(key, flag);
            }
        }
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(keyState.value())) {
            List<Tuple2<String, String>> list = new ArrayList<>();
            for (Map.Entry<String, Map<String, String>> entry : eDispatchState.entries()) {
                Map<String, String> event = entry.getValue();
                String showWorkMode = event.get("show_work_mode");
                String dayTime = event.get("day_time").substring(0, defaultFormat.length());
                String flag = event.get("flag");
                String key = showWorkMode + ":" + dayTime;
                list.add(Tuple2.of(key, flag));
            }
            list.sort(Comparator.comparing(a -> a.f0));
            LOG.info("gateway_id={}, eDispatchState={}", keyState.value(), list);
        }
// /       if (eDispatches.isEmpty()) {
//            return null;
//        }

        main.setEDispatch(eDispatches);

        return main;
    }

    private static long getEventTime(Map<String, String> event) {
        String createTime = event.get("update_time").substring(0, defaultFormat.length());
        return DateUtils.parseDate(createTime, defaultFormat).getTime();
    }

}
