package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * NEM 电价处理函数。
 * <p>
 * 接收 schedule_bundled_rates 的 CDC 消息，执行 splitHourToHalfHours 转换，
 * 输出 JSON 格式直接写入 StarRocks dim_device_nem_tariff_rate_hi。
 * <p>
 * - insert/update：转换后输出完整行（__op=0，upsert 覆盖）
 * - delete：取 before.id 构造 __op=1 删除行，实时清除 dim 表中对应记录
 */
public class NemRateProcessFunction extends ProcessFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(NemRateProcessFunction.class);

    @Override
    public void processElement(String message, Context ctx, Collector<String> out) throws Exception {
        try {
            JSONObject cdcData = JSON.parseObject(message);
            if (cdcData == null) return;

            String op = cdcData.getString("op");

            // DELETE：优先从 before 取，fallback 取 data（与项目 CDC 处理规范一致）
            if ("d".equals(op)) {
                JSONObject before = cdcData.getJSONObject("before");
                if (before == null) before = cdcData.getJSONObject("data");
                if (before != null) {
                    String deleteId = before.getString("id");
                    if (deleteId != null && !deleteId.isEmpty()) {
                        JSONObject deleteRow = new JSONObject();
                        deleteRow.put("id", deleteId);
                        deleteRow.put("__op", 1);
                        out.collect(deleteRow.toJSONString());
                        LOG.debug("NEM delete: id={}", deleteId);
                    }
                }
                return;
            }

            // 非 DELETE：直接取 data 字段（兼容 op=r/c/u）
            JSONObject data = cdcData.getJSONObject("data");
            // fallback：Debezium after 格式 / 顶层直接是数据
            if (data == null) data = cdcData.getJSONObject("after");
            if (data == null && cdcData.containsKey("id")) data = cdcData;
            if (data == null) return;

            String id = data.getString("id");
            String hour = data.getString("hour");
            if (id == null || hour == null) return;

            // 执行 splitHourToHalfHours 转换
            String timeRange = splitHourToHalfHours(hour);

            // 构建输出 JSON
            JSONObject resultRow = new JSONObject();
            resultRow.put("id", id);
            resultRow.put("order_no", emptyToNull(data.getString("order_no")));
            resultRow.put("electric_company_abbr", emptyToNull(data.getString("electric_company_abbr")));
            resultRow.put("electric_company_full", emptyToNull(data.getString("electric_company_full")));
            resultRow.put("nbt_type", emptyToNull(data.getString("nbt_type")));
            resultRow.put("year", emptyToNull(data.getString("year")));
            resultRow.put("month", emptyToNull(data.getString("month")));
            resultRow.put("hour", hour);
            resultRow.put("day_type", emptyToNull(data.getString("day_type")));
            resultRow.put("rate", emptyToNull(data.getString("rate")));
            resultRow.put("time_range", timeRange);
            resultRow.put("update_time", emptyToNull(data.getString("update_time")));
            resultRow.put("create_time", emptyToNull(data.getString("create_time")));

            out.collect(resultRow.toJSONString());
        } catch (Exception e) {
            LOG.warn("NEM CDC 消息处理失败: {}", e.getMessage());
        }
    }

    /**
     * 空字符串 / "null" 字符串 / null 统一返回 null，避免写入空字符串到 dim 表。
     */
    private static String emptyToNull(String value) {
        return (value == null || value.isEmpty() || "null".equals(value)) ? null : value;
    }

    /**
     * 小时格式处理：将 hour 转换为半小时时间段
     * 例如: hour=1 → "00:30--01:00", hour=2 → "01:30--02:00"
     */
    private String splitHourToHalfHours(String hour) {
        int hours = Integer.parseInt(hour);
        int firstHalfStartMinute = (hours - 1) * 60 + 30;
        int secondHalfStartMinute = firstHalfStartMinute + 30;

        int firstHalfHour = firstHalfStartMinute / 60;
        int firstHalfMinute = firstHalfStartMinute % 60;

        int secondHalfHour = secondHalfStartMinute / 60;
        int secondHalfMinute = secondHalfStartMinute % 60;

        if (secondHalfHour >= 24) {
            secondHalfHour -= 24;
        }

        String firstHalfTime = String.format("%02d:%02d", firstHalfHour, firstHalfMinute);
        String secondHalfTime = String.format("%02d:%02d", secondHalfHour, secondHalfMinute);

        return firstHalfTime + "--" + secondHalfTime;
    }
}
