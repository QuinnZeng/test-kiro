package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import org.apache.flink.api.common.functions.MapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * CT 测试明细转换函数 (ods ct_test_report → dwd_operation_ct_test_detail_si)
 * <p>
 * 输入: CDC JSON 格式 {"op":"c/u/d", "data":{...}, "before":{...}}
 * 输出: DWD 标准格式 {"op":"...", "data":{...}, "before":{...}}，解析失败返回 null
 * <p>
 * 被以下作业共用:
 * <ul>
 *   <li>DwdOperationEtlDetailJob (运维域纯 ETL 合并作业，生产部署)</li>
 *   <li>DwdOperationCtTestDetailJob (独立作业，便于单独调试)</li>
 * </ul>
 * <p>
 * 说明: 明细层保留 del_flag 原值，不做过滤；del_flag 过滤在 DWS 聚合时进行。
 */
public class CtTestDetailTransformFunction implements MapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(CtTestDetailTransformFunction.class);

    @Override
    public String map(String value) throws Exception {
        try {
            JSONObject cdcJson = JSON.parseObject(value);
            String op = cdcJson.getString("op");
            JSONObject before = cdcJson.getJSONObject("before");

            // INSERT/UPDATE 取 data, DELETE 取 before
            JSONObject data;
            if ("d".equals(op)) {
                data = before;
            } else {
                data = cdcJson.getJSONObject("data");
                if (data == null) {
                    data = cdcJson.getJSONObject("after");
                }
            }

            if (data == null) {
                LOG.warn("CDC message has no data, op={}, raw={}", op, value);
                return null;
            }

            return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, buildDetail(data), before);

        } catch (Exception e) {
            LOG.error("Failed to transform ct_test_report data, raw={}", value, e);
            return null;
        }
    }

    private static JSONObject buildDetail(JSONObject data) {
        Integer opt = data.getInteger("opt");
        Integer result = data.getInteger("result");
        String createTime = data.getString("create_time");

        JSONObject detail = new JSONObject(true);
        detail.put("id", data.getLong("id"));
        detail.put("gateway_id", data.getString("gateway_id"));
        detail.put("snno", data.getInteger("snno"));
        detail.put("opt", opt);
        detail.put("opt_desc", optDesc(opt));
        detail.put("result", result);
        detail.put("result_desc", resultDesc(result));
        detail.put("is_pass", result != null && result == 0 ? 1 : 0);
        detail.put("is_fail", result != null && result == 1 ? 1 : 0);
        detail.put("err_str", data.getString("err_str"));
        detail.put("fast_check_ret", toJsonText(data.get("fast_check_ret")));
        detail.put("test_summary", toJsonText(data.get("test_summary")));
        detail.put("del_flag", data.getInteger("del_flag"));
        detail.put("stat_date", extractDate(createTime));
        detail.put("create_time", createTime);
        detail.put("update_time", data.getString("update_time"));
        return detail;
    }

    private static String optDesc(Integer opt) {
        if (opt == null) return null;
        switch (opt) {
            case 0: return "CT查询和初检";
            case 1: return "CT单检";
            case 2: return "CT全检";
            default: return "未知";
        }
    }

    private static String resultDesc(Integer result) {
        if (result == null) return null;
        switch (result) {
            case 0: return "下发成功";
            case 1: return "无法检测";
            default: return "未知";
        }
    }

    /** JSON 字段统一转为字符串，兼容 CDC 中以对象或字符串形式出现 */
    private static String toJsonText(Object value) {
        if (value == null) return null;
        return value instanceof String ? (String) value : JSON.toJSONString(value);
    }

    private static String extractDate(String dateTime) {
        if (dateTime != null && dateTime.length() >= 10) {
            return dateTime.substring(0, 10);
        }
        return null;
    }
}
