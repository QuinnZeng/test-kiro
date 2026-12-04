package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.bean.DwdAuthTenantDetailBean;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 租户数据转换函数
 * <p>
 * 将 ODS 层原始租户数据转换为 DWD 层宽表数据，计算派生字段。
 * <p>
 * 输入格式: {"op":"c/u/d", "data":{...}}
 * 输出格式: {"op":"c/u/d", "data":{...bean fields...}}
 */
public class TenantTransformFunction extends RichMapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(TenantTransformFunction.class);

    @Override
    public void open(Configuration parameters) throws Exception {
        LOG.info("TenantTransformFunction 初始化完成");
    }

    @Override
    public String map(String value) throws Exception {
        if (value == null || value.isEmpty()) {
            return null;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse JSON message: {}", value, e);
            return null;
        }

        if (message == null) {
            return null;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            LOG.debug("Skipping message with empty data: op={}", op);
            return null;
        }

        // 删除操作直接透传（只需主键）
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            LOG.debug("Processing DELETE message: id={}", data.getLong("id"));
            return result.toJSONString();
        }

        // ========== 提取字段并构建 Bean ==========
        Long id = data.getLong("id");
        LOG.debug("Processing tenant record: id={}, op={}", id, op);

        DwdAuthTenantDetailBean bean = new DwdAuthTenantDetailBean();

        // 主键与基础字段
        bean.setId(id);
        bean.setTenantName(data.getString("tenant_name"));
        bean.setTenantCode(data.getString("tenant_code"));

        // 租户类型字段
        bean.setTenantType(data.getString("tenant_type"));

        // 市场与描述字段
        bean.setMarket(data.getString("market"));
        bean.setDescription(data.getString("description"));

        // 公司联系信息字段
        bean.setCompanyEmail(data.getString("company_email"));
        bean.setCompanyPhone(data.getString("company_phone"));
        bean.setWebsite(data.getString("website"));

        // 地址字段
        bean.setCountry(data.getString("country"));
        bean.setState(data.getString("state"));
        bean.setCity(data.getString("city"));
        bean.setZipCode(data.getString("zip_code"));
        bean.setStreetAddress(data.getString("street_address"));

        // 代理人信息字段
        bean.setAgentName(data.getString("agent_name"));
        bean.setAgentEmail(data.getString("agent_email"));
        bean.setAgentPhone(data.getString("agent_phone"));
        bean.setAgentTitle(data.getString("agent_title"));

        // 业务信息字段 (安全解析，处理如 "<1" 等非数字字符串)
        bean.setBusinessYears(safeParseInteger(data, "business_years"));
        bean.setEmployeeCount(safeParseInteger(data, "employee_count"));

        // 认证状态字段
        bean.setCertificationStatus(data.getString("certification_status"));

        // 状态字段
        bean.setStatus(data.getString("status"));

        // 时间戳字段
        bean.setCreatedTime(data.getString("created_time"));
        bean.setUpdatedTime(data.getString("updated_time"));

        // 计算派生字段
        bean.computeDerivedFields();

        LOG.debug("Built DWD bean: id={}, tenantName={}, tenantTypeDesc={}, fullAddress={}, statusDesc={}",
                bean.getId(), bean.getTenantName(), bean.getTenantTypeDesc(), 
                bean.getFullAddress(), bean.getStatusDesc());

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());
        return result.toJSONString();
    }

    /**
     * 安全解析 Integer 字段
     * <p>
     * 处理如 "<1"、">100" 等非标准数字字符串：
     * - "<1" → 0
     * - ">100" → 100
     * - 纯数字 → 直接解析
     * - null/空/无法解析 → null
     */
    private Integer safeParseInteger(JSONObject data, String key) {
        Object value = data.get(key);
        if (value == null) {
            return null;
        }

        // 如果已经是数字类型，直接转换
        if (value instanceof Number) {
            return ((Number) value).intValue();
        }

        String str = value.toString().trim();
        if (str.isEmpty()) {
            return null;
        }

        try {
            // 尝试直接解析
            return Integer.parseInt(str);
        } catch (NumberFormatException e) {
            // 处理特殊格式：<1 表示小于1，转为0
            if (str.startsWith("<")) {
                try {
                    int num = Integer.parseInt(str.substring(1).trim());
                    return Math.max(0, num - 1);
                } catch (NumberFormatException e2) {
                    LOG.warn("Cannot parse integer from '{}' for field '{}'", str, key);
                    return null;
                }
            }
            // 处理特殊格式：>100 表示大于100，取数字部分
            if (str.startsWith(">")) {
                try {
                    return Integer.parseInt(str.substring(1).trim());
                } catch (NumberFormatException e2) {
                    LOG.warn("Cannot parse integer from '{}' for field '{}'", str, key);
                    return null;
                }
            }
            LOG.warn("Cannot parse integer from '{}' for field '{}'", str, key);
            return null;
        }
    }
}
