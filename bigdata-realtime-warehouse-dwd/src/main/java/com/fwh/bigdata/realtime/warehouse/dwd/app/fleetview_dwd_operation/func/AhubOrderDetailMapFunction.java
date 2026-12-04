package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdThirdOtaOrderDetailBean;

import org.apache.flink.api.common.functions.MapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ahub升级订单明细转换函数
 * <p>
 * 消费 ods_hes_rds_iot_firmware_order_ahub_si 的消息，转换为 DWD 宽表格式
 * <p>
 * 无 JOIN 操作，直接映射字段
 * <p>
 * SQL 逻辑:
 * <pre>
 * SELECT 
 *     CONCAT('ahub_', a.id) AS detail_pk,
 *     'ahub' AS ota_source,
 *     a.id AS order_id,
 *     a.gateway_id,
 *     a.ahub_sn AS device_sn,
 *     NULL AS device_type, 
 *     'Ahub' AS device_type_desc,
 *     COALESCE(a.old_boot_version, a.old_app_version) AS current_version,
 *     COALESCE(a.boot_version, a.app_version) AS target_version,
 *     a.upgrade_result AS status,  -- 注意: VARCHAR类型
 *     CASE a.upgrade_result 
 *         WHEN '0' THEN '成功'
 *         WHEN '1' THEN '部分成功'
 *         WHEN '2' THEN '失败'
 *         ELSE CONCAT('状态', a.upgrade_result)
 *     END AS status_desc,
 *     COALESCE(a.boot_reason, a.app_reason) AS error_code,
 *     a.end_time AS create_time
 * FROM ods_hes_rds_iot_firmware_order_ahub_si a
 * </pre>
 */
public class AhubOrderDetailMapFunction implements MapFunction<String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(AhubOrderDetailMapFunction.class);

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
            LOG.debug("Skipping Ahub message with empty data, op={}", op);
            return null;
        }

        // 提取Ahub表字段
        Long id = data.getLong("id");
        String gatewayId = data.getString("gateway_id");
        String ahubSn = data.getString("ahub_sn");
        
        // 版本信息 (COALESCE逻辑)
        String oldBootVersion = data.getString("old_boot_version");
        String oldAppVersion = data.getString("old_app_version");
        String bootVersion = data.getString("boot_version");
        String appVersion = data.getString("app_version");
        
        // 升级结果 (VARCHAR类型)
        String upgradeResult = data.getString("upgrade_result");
        
        // 错误原因 (COALESCE逻辑)
        String bootReason = data.getString("boot_reason");
        String appReason = data.getString("app_reason");
        
        // 时间
        String endTime = data.getString("end_time");

        LOG.debug("Processing Ahub order detail, id={}, gatewayId={}, ahubSn={}", id, gatewayId, ahubSn);

        // 构建主键
        String detailPk = "ahub_" + id;

        // 删除操作: 直接构建删除消息
        if ("d".equals(op)) {
            JSONObject deleteResult = new JSONObject();
            deleteResult.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("detail_pk", detailPk);
            deleteResult.put("data", deleteData);
            LOG.debug("Forwarding Ahub delete operation, detailPk={}", detailPk);
            return deleteResult.toJSONString();
        }

        // ========== 构建宽表数据 ==========
        DwdThirdOtaOrderDetailBean bean = new DwdThirdOtaOrderDetailBean();

        // 主键与来源标识
        bean.setDetailPk(detailPk);
        bean.setOtaSource("ahub");

        // 订单字段 (Ahub的id作为order_id)
        bean.setOrderId(id);
        bean.setGatewayId(gatewayId);
        bean.setDeviceSn(ahubSn);

        // 设备类型 (Ahub固定为null和'Ahub')
        bean.setDeviceType(null);
        bean.setDeviceTypeDesc("Ahub");

        // 版本信息 (COALESCE逻辑: old_boot_version 优先于 old_app_version)
        bean.setCurrentVersion(coalesce(oldBootVersion, oldAppVersion));
        bean.setTargetVersion(coalesce(bootVersion, appVersion));

        // 状态信息 (注意: upgrade_result 是 VARCHAR 类型)
        bean.setStatus(upgradeResult);
        bean.setStatusDesc(DwdThirdOtaOrderDetailBean.computeAhubStatusDesc(upgradeResult));

        // 错误码 (COALESCE逻辑: boot_reason 优先于 app_reason)
        bean.setErrorCode(coalesce(bootReason, appReason));

        // 时间 (end_time -> create_time)
        bean.setCreateTime(endTime);

        // ========== 输出结果 ==========
        JSONObject outputMsg = new JSONObject();
        outputMsg.put("op", op);
        outputMsg.put("data", bean.toJsonObject());

        LOG.info("Successfully mapped Ahub order detail, detailPk={}, upgradeResult={}, status={}", 
                detailPk, upgradeResult, bean.getStatusDesc());

        return outputMsg.toJSONString();
    }

    /**
     * COALESCE 逻辑: 返回第一个非空非空字符串的值
     */
    private String coalesce(String first, String second) {
        if (first != null && !first.isEmpty()) {
            return first;
        }
        return second;
    }
}
