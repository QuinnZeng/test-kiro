package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean.DwdCustomerManCompanyDetailBean;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 管理后台公司明细宽表关联处理函数
 * <p>
 * 消费 ods_hes_rds_t_company_si 主流，关联认证表：
 * <ul>
 *   <li>广播流: ods_hes_rds_t_company_certification_si (认证信息, < 10K)</li>
 * </ul>
 * <p>
 * SQL 逻辑:
 * <pre>
 * SELECT 
 *     tc.id, tc.name, tc.company_code,
 *     tc.type AS company_type, company_type_desc,
 *     tc.country_id, tc.country AS country_name,
 *     cc.status AS certification_status, certification_status_desc,
 *     tc.email, tc.phone, tc.street_address, tc.city, tc.post_code, tc.website,
 *     tc.company_representative, tc.company_representative_email, tc.company_representative_phone,
 *     tc.distributor_code, tc.service_area, tc.employee_number,
 *     tc.create_time AS creation_time, tc.update_time AS turnover_time
 * FROM ods_hes_rds_t_company_si tc
 * LEFT JOIN ods_hes_rds_t_company_certification_si cc ON tc.certification_id = cc.id
 * WHERE tc.del_flag = 0 OR tc.del_flag IS NULL;
 * </pre>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>processElement(): 从 Broadcast State 查找认证状态进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，更新认证表 Broadcast State</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_man_company_detail_si
 */
public class CompanyDetailJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(CompanyDetailJoinFunction.class);

    /** 广播状态描述符 - 公司认证表 */
    private final MapStateDescriptor<String, JSONObject> certificationStateDesc;

    public CompanyDetailJoinFunction(MapStateDescriptor<String, JSONObject> certificationStateDesc) {
        this.certificationStateDesc = certificationStateDesc;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        LOG.info("CompanyDetailJoinFunction 初始化完成");
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        // ========== 过滤条件: del_flag = 0 OR del_flag IS NULL ==========
        Integer delFlag = data.getInteger("del_flag");
        if (delFlag != null && delFlag != 0) {
            LOG.debug("Skipping company record with del_flag={}, id={}", delFlag, data.getLong("id"));
            return;
        }

        // 删除操作直接透传
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            out.collect(result.toJSONString());
            LOG.debug("Delete company record: id={}", data.getLong("id"));
            return;
        }

        Long companyId = data.getLong("id");
        LOG.debug("Processing company: id={}, name={}, op={}", 
                companyId, data.getString("name"), op);

        // ========== 构建宽表 Bean ==========
        DwdCustomerManCompanyDetailBean bean = new DwdCustomerManCompanyDetailBean();

        // 公司基础信息
        bean.setId(companyId);
        bean.setName(data.getString("name"));
        bean.setCompanyCode(data.getString("company_code"));

        // 公司类型信息
        bean.setCompanyType(data.getInteger("type"));

        // 国家信息
        bean.setCountryId(data.getLong("country_id"));
        bean.setCountryName(data.getString("country"));

        // 认证状态信息 - 从广播状态获取
        Long certificationId = data.getLong("certification_id");
        if (certificationId != null) {
            ReadOnlyBroadcastState<String, JSONObject> certificationState = 
                    ctx.getBroadcastState(certificationStateDesc);
            JSONObject dimCertification = certificationState.get(String.valueOf(certificationId));
            if (dimCertification != null) {
                bean.setCertificationStatus(dimCertification.getInteger("status"));
                LOG.debug("Found certification: certificationId={}, status={}", 
                        certificationId, dimCertification.getInteger("status"));
            } else {
                LOG.debug("Certification not found: certificationId={}", certificationId);
                // 认证信息未找到，设置为未认证
                bean.setCertificationStatus(null);
            }
        } else {
            // 无认证ID，设置为未认证
            bean.setCertificationStatus(null);
        }

        // 联系信息
        bean.setEmail(data.getString("email"));
        bean.setPhone(data.getString("phone"));
        bean.setStreetAddress(data.getString("street_address"));
        bean.setCity(data.getString("city"));
        bean.setPostCode(data.getString("post_code"));
        bean.setWebsite(data.getString("website"));

        // 代表人信息
        bean.setCompanyRepresentative(data.getString("company_representative"));
        bean.setCompanyRepresentativeEmail(data.getString("company_representative_email"));
        bean.setCompanyRepresentativePhone(data.getString("company_representative_phone"));

        // 其他业务信息
        bean.setDistributorCode(data.getString("distributor_code"));
        bean.setServiceArea(data.getString("service_area"));
        bean.setEmployeeNumber(data.getInteger("employee_number"));

        // 时间信息
        bean.setCreationTime(data.getString("create_time"));
        bean.setTurnoverTime(data.getString("update_time"));

        // 计算所有派生字段
        bean.computeDerivedFields();

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());
        out.collect(result.toJSONString());

        LOG.debug("Joined company detail: id={}, name={}, companyType={}, certificationStatus={}",
                bean.getId(), bean.getName(), bean.getCompanyTypeDesc(), 
                bean.getCertificationStatusDesc());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null) return;

        // 更新认证表广播状态
        updateCertificationState(ctx, op, data);
    }

    /**
     * 更新公司认证表广播状态
     * <p>
     * key: certification_id
     * value: JSONObject containing status
     */
    private void updateCertificationState(Context ctx, String op, JSONObject data) throws Exception {
        String key = data.getString("id");
        if (key == null) return;

        BroadcastState<String, JSONObject> state = ctx.getBroadcastState(certificationStateDesc);

        if ("d".equals(op)) {
            state.remove(key);
            LOG.debug("Broadcast state removed: certification id={}", key);
        } else {
            JSONObject dimData = new JSONObject();
            dimData.put("status", data.getInteger("status"));
            state.put(key, dimData);
            LOG.debug("Broadcast state updated: certification id={}, status={}", 
                    key, data.getInteger("status"));
        }
    }
}
