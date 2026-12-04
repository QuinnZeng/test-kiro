package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.ShardedDimBroadcastFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.util.List;

/**
 * 【DWD 层】风暴告警维表广播关联函数（分片广播版）。
 *
 * <p>继承公共 {@link ShardedDimBroadcastFunction}，仅实现业务相关的
 * {@link #getTableConfigs()} 与 {@link #lookupAndJoin(JSONObject)}。
 * 查询 storm_alert_info 获取告警时间 start_time/end_time + event_type。
 */
public class StormAlertDimBroadcastFunction extends ShardedDimBroadcastFunction<JSONObject> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(StormAlertDimBroadcastFunction.class);

    private final String tableStormAlertInfo;

    public StormAlertDimBroadcastFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableStormAlertInfo = envConfig.getTableOdsStormAlertInfoSi();
    }

    @Override
    public List<DimTableConfig> getTableConfigs() {
        return List.of(
            new DimTableConfig("storm_alert_info",
                "SELECT id, onset AS alert_start_time, ends AS alert_end_time, CAST(event_type AS CHAR) AS event_type FROM " + tableStormAlertInfo, "id")
        );
    }

    @Override
    protected JSONObject lookupAndJoin(JSONObject input) {
        Long eventId = input.getLong("event_id");
        String key = eventId != null ? eventId.toString() : null;
        JSONObject dim = lookupDim("storm_alert_info", key);

        if (dim == null) {
            LOG.warn("storm_alert_info 关联无结果, event_id: {}, gateway_id: {}",
                    input.getLong("event_id"), input.getString("gateway_id"));
            return null;
        }

        JSONObject result = new JSONObject(input);
        result.put("start_time", dim.getString("alert_start_time"));
        result.put("end_time", dim.getString("alert_end_time"));
        result.put("event_type", dim.getString("event_type"));
        return result;
    }
}
