package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean.DwdCustomerFeedbackRecordDetailBean;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 客户反馈记录明细表转换函数
 * <p>
 * 消费 ods_hes_rds_ter_feedback_record_si，进行字段映射和 CASE WHEN 转换，
 * 输出 dwd_customer_feedback_record_detail_si 格式的数据。
 * <p>
 * 特点: 纯 ETL 转换，无 JOIN 操作
 */
public class FeedbackRecordMapFunction extends RichMapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(FeedbackRecordMapFunction.class);

    @Override
    public void open(Configuration parameters) throws Exception {
        LOG.info("DwdCustomerFeedbackRecordDetailMapFunction initialized");
    }

    @Override
    public String map(String value) throws Exception {
        if (value == null || value.isEmpty()) {
            LOG.warn("Received null or empty message, skipping");
            return null;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.error("Failed to parse JSON message: {}, error: {}", value, e.getMessage());
            return null;
        }

        if (message == null) {
            LOG.warn("Parsed message is null, skipping");
            return null;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            LOG.warn("Message data is null or empty, op={}", op);
            return null;
        }

        // 删除操作直接透传
        if ("d".equals(op)) {
            LOG.debug("Processing delete operation: id={}", data.getLong("id"));
            JSONObject result = new JSONObject();
            result.put("op", op);
            result.put("data", data);
            return result.toJSONString();
        }

        LOG.debug("Processing feedback record: id={}, account={}, op={}", 
                data.getLong("id"), data.getString("account"), op);

        // ========== 构建 Bean 并计算派生字段 ==========
        DwdCustomerFeedbackRecordDetailBean bean = new DwdCustomerFeedbackRecordDetailBean();

        // 反馈记录基础信息
        bean.setId(data.getLong("id"));
        bean.setAccount(data.getString("account"));
        bean.setUserName(data.getString("user_name"));
        bean.setGatewayId(data.getString("gateway_id"));

        // 来源信息
        bean.setSource(data.getInteger("source"));

        // 功能模块信息
        bean.setFunctionModule(data.getInteger("function_module"));

        // 反馈类型信息
        bean.setType(data.getInteger("type"));

        // 反馈内容
        bean.setContent(data.getString("content"));

        // 评分与版本信息
        bean.setScore(data.getInteger("score"));
        bean.setAppVer(data.getString("app_ver"));

        // 时间信息
        bean.setFeedbackTime(data.getString("feedback_time"));
        bean.setCreateTime(data.getString("create_time"));

        // 计算所有派生字段 (CASE WHEN 转换)
        bean.computeDerivedFields();

        // ========== 输出结果 ==========
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());

        LOG.debug("Transformed feedback record detail: id={}, account={}, source={} -> {}, functionModule={} -> {}, type={} -> {}", 
                bean.getId(), 
                bean.getAccount(),
                bean.getSource(), bean.getSourceDesc(),
                bean.getFunctionModule(), bean.getFunctionModuleDesc(),
                bean.getType(), bean.getTypeDesc());

        return result.toJSONString();
    }

    @Override
    public void close() throws Exception {
        LOG.info("DwdCustomerFeedbackRecordDetailMapFunction closed");
    }
}
