package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_unregistered_device.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimAsyncFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 【DWD 层】未注册设备维表关联函数
 * <p>
 * 查询 iot_gateway（设备信息）和 program_device_cap（设备容量），
 * 为每条 program_device_unify CDC 记录补充设备维度信息。
 * <p>
 * 只处理 active_status=1 的已激活设备，未激活设备直接丢弃。
 */
public class UnregisteredDeviceDimFunction extends DimAsyncFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(UnregisteredDeviceDimFunction.class);

    private final String tableIotGateway;
    private final String tableProgramDeviceCap;

    public UnregisteredDeviceDimFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableIotGateway = envConfig.getTableOdsIotGatewaySi();
        this.tableProgramDeviceCap = envConfig.getTableOdsProgramDeviceCapSi();
    }

    @Override
    protected String getQuerySql(JSONObject input) {
        return "SELECT "
                + "  gw.active_status, "
                + "  gw.country, gw.country_id, "
                + "  gw.province, gw.province_id, "
                + "  gw.post_code, gw.sys_hd_version, "
                + "  cap.rtg_max_discharge_rate_w, "
                + "  cap.rtg_max_charge_rate_w, "
                + "  cap.rtg_max_wh "
                + "FROM " + tableIotGateway + " gw "
                + "LEFT JOIN " + tableProgramDeviceCap + " cap "
                + "  ON cap.gateway_id = ? "
                + "WHERE gw.id = ? LIMIT 1";
    }

    @Override
    protected Object[] getQueryParams(JSONObject input) {
        String gatewayId = input.getString("gateway_id");
        return new Object[]{ gatewayId, gatewayId };
    }

    @Override
    protected String buildCacheKey(JSONObject input) {
        return "unreg:" + input.getString("gateway_id");
    }

    @Override
    protected JSONObject join(JSONObject input, List<JSONObject> dimResult) {
        if (dimResult == null || dimResult.isEmpty()) {
            LOG.warn("维表关联无结果, gateway_id: {}", input.getString("gateway_id"));
            return null;
        }

        JSONObject dim = dimResult.get(0);

        // 只处理已激活设备
        Integer activeStatus = dim.getInteger("active_status");
        if (activeStatus == null || activeStatus != 1) {
            LOG.debug("设备未激活, gateway_id: {}, active_status: {}",
                    input.getString("gateway_id"), activeStatus);
            return null;
        }

        JSONObject result = new JSONObject();
        result.put("gateway_id", input.getString("gateway_id"));
        result.put("is_registered", input.getInteger("is_registered"));
        result.put("program_attending_status", input.getString("program_attending_status"));
        result.put("country", dim.getString("country"));
        result.put("country_id", dim.getInteger("country_id"));
        result.put("province", dim.getString("province"));
        result.put("province_id", dim.getInteger("province_id"));
        result.put("post_code", dim.getString("post_code"));
        result.put("sys_hd_version", dim.getInteger("sys_hd_version"));
        result.put("rated_discharge_power", dim.get("rtg_max_discharge_rate_w"));
        result.put("rated_charge_power", dim.get("rtg_max_charge_rate_w"));
        result.put("capacity", dim.get("rtg_max_wh"));

        return result;
    }
}
