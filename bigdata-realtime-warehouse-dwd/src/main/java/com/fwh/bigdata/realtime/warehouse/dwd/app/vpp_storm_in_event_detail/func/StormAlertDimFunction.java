package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_storm_in_event_detail.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 【DWD 层】风暴告警维表关联函数 —— 仅查询 storm_alert_info 获取告警时间
 *
 * <h3>在数据流中的位置</h3>
 * 位于 DwdVppStormInEventDetailJob 数据流的第 4 步，在 flatMap 拆分 contain_ids 之后、
 * ProgramEventUnifyJoinFunction（时间重叠匹配）之前。
 *
 * <h3>关联的维表及补充的字段</h3>
 * ods_hes_rds_storm_alert_info_si（风暴告警表）：
 * <ul>
 *   <li>onset → start_time（告警开始时间，UTC）</li>
 *   <li>ends → end_time（告警结束时间，UTC）</li>
 *   <li>event_type（告警类型，如 "High Wind Warning"）</li>
 * </ul>
 *
 * @author fwh
 */
public class StormAlertDimFunction extends DimAsyncFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(StormAlertDimFunction.class);

    private final String tableStormAlertInfo;

    public StormAlertDimFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableStormAlertInfo = envConfig.getTableOdsStormAlertInfoSi();
    }

    @Override
    protected String getQuerySql(JSONObject input) {
        // 只查 storm_alert_info，获取告警时间和类型
        return "SELECT "
                + "  sa.onset AS alert_start_time, "
                + "  sa.ends AS alert_end_time, "
                + "  CAST(sa.event_type AS CHAR) AS event_type "
                + "FROM " + tableStormAlertInfo + " sa "
                + "WHERE sa.id = ? LIMIT 1";
    }

    @Override
    protected Object[] getQueryParams(JSONObject input) {
        // event_id 就是 storm_alert_info 的主键
        return new Object[]{ input.getLong("event_id") };
    }

    @Override
    protected String buildCacheKey(JSONObject input) {
        // 按 event_id 缓存（同一个告警的时间不会变）
        return "alert:" + input.getLong("event_id");
    }

    @Override
    protected JSONObject join(JSONObject input, List<JSONObject> dimResult) {
        if (dimResult == null || dimResult.isEmpty()) {
            LOG.warn("storm_alert_info 关联无结果, event_id: {}, gateway_id: {}",
                    input.getLong("event_id"), input.getString("gateway_id"));
            return null; // 没有告警信息的风暴记录无法做时间重叠匹配，丢弃
        }

        // 在原始数据上补充时间和类型字段
        JSONObject result = new JSONObject(input);
        JSONObject dim = dimResult.get(0);
        result.put("start_time", dim.getString("alert_start_time"));
        result.put("end_time", dim.getString("alert_end_time"));
        result.put("event_type", dim.getString("event_type"));

        LOG.debug("storm_alert_info 关联成功, event_id: {}, start: {}, end: {}",
                input.getLong("event_id"), dim.getString("alert_start_time"),
                dim.getString("alert_end_time"));
        return result;
    }
}
