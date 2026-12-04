package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.D201JoinEvent;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.TsEventType;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.TsEventType.E_DISPATCH;

/**
 * 冷启动标记处理
 * <p>未收到冷启动标记时，缓存主流事件</p>
 * <p>收到冷启动后，将缓存的主流事件发往下游</p>
 *
 * @author soren.huang
 */
public class ColdFlagProcessFunction extends ProcessFunction<D201JoinEvent, D201JoinEvent>
        implements CheckpointedFunction {

    private transient ListState<D201JoinEvent> mainPendingState;

    private transient ListState<TsEventType> endFlagEventTypeState;

    /** 是否完成冷启动 */
    private volatile boolean coldStarted;

    /** 完成冷启动的事件类型 */
    private final List<TsEventType> endFlagEventTypeList;

    /** 从checkpoint恢复后，是否有pending事件要发送 */
    private volatile boolean havePendingEventToSend;

    public ColdFlagProcessFunction() {
        this.coldStarted = false;
        this.havePendingEventToSend = false;
        this.endFlagEventTypeList = new ArrayList<>();
    }

    @Override
    public void processElement(D201JoinEvent input,
                               ProcessFunction<D201JoinEvent, D201JoinEvent>.Context ctx,
                               Collector<D201JoinEvent> collector) throws Exception {
        if (havePendingEventToSend) {
            sendPendingEvent(collector);
        }
        switch (input.eventType) {
            case MAIN:
                processMain(input, collector);
                break;
            case E_DISPATCH:
                processSide(input, collector);
                break;
            default:
                throw new IllegalStateException("Unsupported event type: " + input.eventType);
        }
    }

    /**
     * 处理主流事件
     */
    private void processMain(D201JoinEvent input, Collector<D201JoinEvent> collector) throws Exception {
        // 完成冷启动，直接发往下游
        if (coldStarted) {
            collector.collect(input);
        } else {
            // 未完成冷启动，不发往下游，加入pending状态
            mainPendingState.add(input);
        }
    }

    /**
     * 处理支流事件
     */
    private void processSide(D201JoinEvent input, Collector<D201JoinEvent> collector) throws Exception {
        // 收到冷启动结束标记，处理标记
        if (input.coldEndFlag == 1) {
            endFlagEventTypeList.add(input.eventType);
            if (!coldStarted) {
                updateColdStartFlag();
            }
            // 完成冷启动，若pending状态缓存了主流事件，取出发往下游，再清空状态
            if (coldStarted) {
                sendPendingEvent(collector);
            }
        } else {
            // 非结束标记，直接发往下游
            collector.collect(input);
        }
    }

    private void sendPendingEvent(Collector<D201JoinEvent> collector) throws Exception {
        for (D201JoinEvent mainEvent : mainPendingState.get()) {
            collector.collect(mainEvent);
        }
        mainPendingState.clear();
        havePendingEventToSend = false;
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        endFlagEventTypeState.update(endFlagEventTypeList);
    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        mainPendingState = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("main-pending-cache",
                TypeInformation.of(D201JoinEvent.class)));
        endFlagEventTypeState = context.getOperatorStateStore().getListState(new ListStateDescriptor<>("end-flag-type-list",
                TypeInformation.of(TsEventType.class)));

        if (context.isRestored()) {
            for (TsEventType element : endFlagEventTypeState.get()) {
                endFlagEventTypeList.add(element);
            }
            updateColdStartFlag();
            // 已经完成冷启动，如果pending状态中还有主流事件，标记为要发送
            if (coldStarted) {
                Iterator<D201JoinEvent> joinEvents = mainPendingState.get().iterator();
                if (joinEvents.hasNext()) {
                    havePendingEventToSend = true;
                }
            }
        }
    }

    private void updateColdStartFlag() {
        boolean eDispatchColdStarted = false;
        for (TsEventType element : endFlagEventTypeList) {
            if (element.equals(E_DISPATCH)) {
                eDispatchColdStarted = true;
                break;
            }
        }
        if (eDispatchColdStarted) {
            coldStarted = true;
        }
    }
}
