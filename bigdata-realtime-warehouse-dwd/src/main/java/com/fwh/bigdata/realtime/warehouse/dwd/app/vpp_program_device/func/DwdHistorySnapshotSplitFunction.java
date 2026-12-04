package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 历史表快照数据拆分函数：
 * <p>
 * 对于 op=r（CDC 全量快照）的数据，根据时间字段拆分为多条历史记录。
 * 映射规则：
 * - enroll_commit_time 有值 → 拆出 program_attending_status=1 的记录
 * - enroll_approved_time 有值 → 拆出 program_attending_status=2 的记录
 * - rejected_time 有值 → 拆出 program_attending_status=3 的记录
 * - re_submit_time 有值 → 拆出 program_attending_status=4 的记录
 * - un_enroll_completed_time 有值 → 拆出 program_attending_status=5 的记录
 * <p>
 * 拆分后每条记录的 update_time 设为对应的时间字段值，
 * 配合 StarRocks PRIMARY KEY (id, program_attending_status, update_time) 实现幂等去重。
 * <p>
 * 对于 op=c/u 的增量数据，直接透传不做拆分。
 */
public class DwdHistorySnapshotSplitFunction implements FlatMapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(DwdHistorySnapshotSplitFunction.class);

    /** 状态与时间字段的映射 */
    private static final String[][] STATUS_TIME_MAPPING = {
            {"enroll_commit_time", "1"},
            {"enroll_approved_time", "2"},
            {"rejected_time", "3"},
            {"re_submit_time", "4"},
            {"un_enroll_completed_time", "5"}
    };

    @Override
    public void flatMap(String value, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null) return;

        if ("d".equals(op)) {
            // 删除操作：直接丢弃，不写入历史表
            LOG.debug("忽略删除消息, id={}", data.get("id"));
            return;
        }

        // 特殊处理：program_attending_status = -1 或 -2 时，不拆分，直接透传
        Integer programAttendingStatus = data.getInteger("program_attending_status");
        if (programAttendingStatus != null && (programAttendingStatus == -1 || programAttendingStatus == -2)) {
            handleNegativeStatus(data, programAttendingStatus, out);
            return;
        }

        // 对 r/c/u 统一处理：按时间字段拆分为多条历史记录
        splitByTimeFields(data, out);
    }

    /**
     * 处理 program_attending_status = -1 或 -2 的特殊情况
     * 不拆分数据，直接使用原始 program_attending_status
     * update_time 取 enroll_commit_time 的值
     */
    private void handleNegativeStatus(JSONObject data, Integer status, Collector<String> out) {
        JSONObject outData = (JSONObject) data.clone();
        
        // update_time 取 enroll_commit_time 的值
        String enrollCommitTime = data.getString("enroll_commit_time");
        if (enrollCommitTime != null && !enrollCommitTime.isEmpty()) {
            outData.put("update_time", enrollCommitTime);
        }
        
        JSONObject outMessage = new JSONObject();
        outMessage.put("op", "r");
        outMessage.put("data", outData);
        
        out.collect(outMessage.toJSONString());
        LOG.info("处理 program_attending_status={} 的数据, id={}, update_time={}", 
                status, data.get("id"), enrollCommitTime);
    }

    /**
     * 按时间字段拆分为多条历史记录
     */
    private void splitByTimeFields(JSONObject data, Collector<String> out) {
        boolean hasSplit = false;
        for (String[] mapping : STATUS_TIME_MAPPING) {
            String timeField = mapping[0];
            String status = mapping[1];

            String timeValue = data.getString(timeField);
            if (timeValue != null && !timeValue.isEmpty()) {
                JSONObject splitData = (JSONObject) data.clone();
                splitData.put("program_attending_status", status);
                splitData.put("update_time", timeValue);

                JSONObject splitMessage = new JSONObject();
                splitMessage.put("op", "r");
                splitMessage.put("data", splitData);

                out.collect(splitMessage.toJSONString());
                hasSplit = true;
            }
        }

        if (!hasSplit) {
            JSONObject outMessage = new JSONObject();
            outMessage.put("op", "r");
            outMessage.put("data", data);
            out.collect(outMessage.toJSONString());
            LOG.warn("快照/新增数据没有任何状态时间字段有值, id={}", data.get("id"));
        }
    }

}
