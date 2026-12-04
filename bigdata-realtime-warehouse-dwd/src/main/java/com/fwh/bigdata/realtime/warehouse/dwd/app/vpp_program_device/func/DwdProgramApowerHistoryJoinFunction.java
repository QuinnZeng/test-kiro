package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;

/**
 * DWD History 关联处理函数（UNNEST 展开版）：
 * 继承 DwdProgramApowerJoinFunction，增加 op=r 全量快照拆分逻辑：
 * 根据 6 个时间字段是否有值，拆分为多条数据，program_attending_status 按映射关系变化：
 *   enroll_commit_time → 1
 *   enroll_approved_time → 2
 *   rejected_time → 3
 *   re_submit_time → 4
 *   un_enroll_commit_time → 5
 *   un_enroll_completed_time → 5
 */
public class DwdProgramApowerHistoryJoinFunction extends DwdProgramApowerJoinFunction {

    private static final Logger LOG = LoggerFactory.getLogger(DwdProgramApowerHistoryJoinFunction.class);

    private static final String[][] TIME_STATUS_MAPPING = {
            {"enroll_commit_time", "1"},
            {"enroll_approved_time", "2"},
            {"rejected_time", "3"},
            {"re_submit_time", "4"},
            {"un_enroll_completed_time", "5"}
    };

    public DwdProgramApowerHistoryJoinFunction(EnvConfig envConfig) {
        super(envConfig);
    }

    @Override
    public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        // 非 op=r 走父类原有逻辑
        if (!"r".equals(op)) {
            super.processElement(value, ctx, out);
            return;
        }

        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            out.collect(result.toJSONString());
            return;
        }

        // op=r: 查询维度表
        String programUnifyId = data.getString("program_unify_id");
        String gatewayId = data.getString("gateway_id");

        JSONObject dimProgram = lookupProgram(programUnifyId);
        JSONObject dimGateway = lookupGateway(gatewayId);
        JSONObject dimCap = lookupCap(gatewayId);

        String zoneInfo = dimGateway != null ? dimGateway.getString("zone_info") : null;

        List<String> arrModel = splitArray(data.getString("battery_model"));
        List<String> arrModelName = splitArray(data.getString("battery_model_name"));
        List<String> arrSn = splitArray(data.getString("battery_sn"));
        List<String> capSnList = splitArray(dimCap != null ? dimCap.getString("battery_sn_list") : null);
        List<String> capDischargeList = splitArray(dimCap != null ? dimCap.getString("battery_setting_discharge_list") : null);
        List<String> capRatedCapList = splitArray(dimCap != null ? dimCap.getString("battery_rated_cap_list") : null);

        int maxLen = Math.max(arrModel.size(), Math.max(arrModelName.size(), Math.max(arrSn.size(),
                Math.max(capSnList.size(), Math.max(capDischargeList.size(), capRatedCapList.size())))));
        if (maxLen == 0) maxLen = 1;

        if (arrSn.isEmpty()) return;

        // 收集有值的时间字段及其对应 status
        List<String[]> timeStatusList = new ArrayList<>();
        for (String[] mapping : TIME_STATUS_MAPPING) {
            String timeVal = data.getString(mapping[0]);
            if (timeVal != null && !timeVal.isEmpty()) {
                timeStatusList.add(mapping);
            }
        }
        // 所有时间字段都为空，按原状态输出一条
        if (timeStatusList.isEmpty()) {
            timeStatusList.add(new String[]{null, data.getString("program_attending_status")});
        }

        for (int i = 0; i < maxLen; i++) {
            String snVal = getElement(arrSn, i);
            if (snVal == null) continue;

            for (String[] mapping : timeStatusList) {
                JSONObject joinedData = buildJoinedData(data, dimProgram, dimGateway, dimCap, zoneInfo,
                        arrModel, arrModelName, arrSn, capSnList, capDischargeList, capRatedCapList, i);
                joinedData.put("program_attending_status", mapping[1]);

                JSONObject result = new JSONObject();
                result.put("op", op);
                result.put("data", joinedData);
                out.collect(result.toJSONString());
            }
        }
    }
}
