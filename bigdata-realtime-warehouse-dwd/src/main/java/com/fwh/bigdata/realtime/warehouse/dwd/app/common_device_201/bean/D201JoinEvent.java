package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.TsEventType;

import java.io.Serializable;
import java.util.Map;

/**
 * 用于关联Tou设置日志数据和E调度日志数据的事件
 *
 * @author soren.huang
 */
public class D201JoinEvent implements Serializable {

    public TsEventType eventType;

    public String gatewayId;

    public Mqtt201WithDim data;

    public Map<String, String> eDispatch;

    /** 冷启动数据结束标记：0-不是结束标记，1-是结束标记 */
    public int coldEndFlag;

    public D201JoinEvent() {
    }

    public D201JoinEvent(TsEventType eventType, Mqtt201WithDim data,
                         Map<String, String> eDispatch, int coldEndFlag) {
        this.eventType = eventType;
        this.data = data;
        this.eDispatch = eDispatch;
        this.coldEndFlag = coldEndFlag;
    }

    public static D201JoinEvent of(Mqtt201WithDim data) {
        D201JoinEvent bean = new D201JoinEvent(TsEventType.MAIN, data, null, 0);
        bean.gatewayId = data.getGatewayId();
        return bean;
    }

    public static D201JoinEvent ofEDispatch(Map<String, String> eDispatch) {
        D201JoinEvent bean = new D201JoinEvent(TsEventType.E_DISPATCH, null, eDispatch, 0);
        bean.gatewayId = eDispatch.get("gateway_id");
        return bean;
    }

    public static D201JoinEvent endOfEDispatch(String gatewayId) {
        D201JoinEvent bean = new D201JoinEvent(TsEventType.E_DISPATCH, null, null, 1);
        bean.gatewayId = gatewayId;
        return bean;
    }


    @Override
    public String toString() {
        return "EDispatchJoinEvent{" +
                "eventType=" + eventType +
                ", gatewayId='" + gatewayId + '\'' +
                ", data=" + data +
                ", eDispatch=" + eDispatch +
                ", coldEndFlag=" + coldEndFlag +
                '}';
    }
}
