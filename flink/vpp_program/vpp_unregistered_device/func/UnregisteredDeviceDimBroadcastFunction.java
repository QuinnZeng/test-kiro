package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_unregistered_device.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.DimTableConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * 【DWD 层】未注册设备维表广播关联函数
 * 通过 lookupDim 查询 iot_gateway 和 program_device_cap
 */
public class UnregisteredDeviceDimBroadcastFunction extends DimBroadcastFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(UnregisteredDeviceDimBroadcastFunction.class);

    private final String tableIotGateway;
    private final String tableProgramDeviceCap;
    private final String tableWorldProvinces;
    private final String tableWorldCities;
    private final String tableWorldCountries;
    private final String tableProgramUnify;
    private final String tableProgramDeviceUnify;

    /** 已存在于 DWD 表中的 gateway_id 集合（用于 gateway 流判断是否跳过） */
    private transient Set<String> existingGatewayIds;

    public UnregisteredDeviceDimBroadcastFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableIotGateway = envConfig.getTableOdsIotGatewaySi();
        this.tableProgramDeviceCap = envConfig.getTableOdsProgramDeviceCapSi();
        this.tableWorldProvinces = envConfig.getTableOdsWorldProvincesSi();
        this.tableWorldCities = envConfig.getTableOdsWorldCitiesSi();
        this.tableWorldCountries = envConfig.getTableOdsWorldCountriesSi();
        this.tableProgramUnify = envConfig.getTableOdsProgramUnifySi();
        this.tableProgramDeviceUnify = "ods_hes_rds_program_device_unify_si";
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // 预加载 DWD 表中已存在的 gateway_id
        existingGatewayIds = new HashSet<>();
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig,
                    "SELECT gateway_id FROM dwd_vpp_device_register_status_detail_si");
            for (JSONObject row : rows) {
                String gid = row.getString("gateway_id");
                if (gid != null) existingGatewayIds.add(gid);
            }
            LOG.info("预加载已存在 gateway_id 完成, 共 {} 条", existingGatewayIds.size());
        } catch (Exception e) {
            LOG.error("预加载已存在 gateway_id 失败", e);
        }
    }

    @Override
    public List<DimTableConfig> getTableConfigs() {
        return Arrays.asList(
            new DimTableConfig("iot_gateway",
                "SELECT id, active_status, country, country_id, province, province_id, post_code, sys_hd_version, city_id, latitude, longitude FROM " + tableIotGateway, "id"),
            new DimTableConfig("program_device_cap",
                "SELECT gateway_id, rtg_max_discharge_rate_w, rtg_max_charge_rate_w, rtg_max_wh FROM " + tableProgramDeviceCap, "gateway_id"),
            new DimTableConfig("program_unify",
                "SELECT id, partner_id, partner_name, program_id, partner_program_id, program_name, utility FROM " + tableProgramUnify, "id"),
            new DimTableConfig("program_device_unify",
                "SELECT gateway_id, program_unify_id, program_attending_status, to_c_program_id, to_c_program_name, state, state_code, enroll_commit_time, enroll_approved_time, rejected_time, re_submit_time, un_enroll_commit_time, un_enroll_completed_time FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY enroll_commit_time DESC, id DESC) AS rn FROM " + tableProgramDeviceUnify + ") t WHERE rn = 1", "gateway_id"),
            new DimTableConfig("world_countries",
                "SELECT id, country_en FROM " + tableWorldCountries, "id"),
            new DimTableConfig("world_provinces",
                "SELECT id, latitude, longitude, province_en FROM " + tableWorldProvinces, "id"),
            new DimTableConfig("world_cities",
                "SELECT id, latitude, longitude, city_en FROM " + tableWorldCities, "id")
        );
    }

    @Override
    protected JSONObject lookupAndJoin(JSONObject input) {
        String gatewayId = input.getString("gateway_id");

        // 删除标记：直接输出带 __op=1 的删除消息
        Boolean isDelete = input.getBoolean("_is_delete");
        if (Boolean.TRUE.equals(isDelete)) {
            JSONObject result = new JSONObject();
            result.put("gateway_id", gatewayId);
            result.put("__op", 1);
            existingGatewayIds.remove(gatewayId);
            return result;
        }

        // 判断消息来源
        boolean fromGatewayCdc = (input.get("_source") != null && "gateway".equals(input.getString("_source")));

        // 网关信息来源：网关流直接从消息取，设备注册流从维表缓存查
        String country;
        Integer countryId;
        String province;
        Integer provinceId;
        String postCode;
        Integer sysHdVersion;
        Integer cityId;
        String latitude;
        String longitude;

        if (fromGatewayCdc) {
            // 已存在的设备：gateway 流不再覆盖（避免从缓存取到旧的注册状态覆盖正确值）
            // 注册状态完全由 program_device_unify CDC 流维护
            if (existingGatewayIds.contains(gatewayId)) {
                LOG.debug("gateway 流跳过已存在设备, gateway_id: {}", gatewayId);
                return null;
            }
            // 新设备：首次写入
            Integer activeStatus = input.getInteger("active_status");
            if (activeStatus == null || activeStatus != 1) {
                LOG.debug("设备未激活(网关流), gateway_id: {}, active_status: {}", gatewayId, activeStatus);
                return null;
            }
            country = input.getString("country");
            countryId = input.getInteger("country_id");
            province = input.getString("province");
            provinceId = input.getInteger("province_id");
            postCode = input.getString("post_code");
            sysHdVersion = input.getInteger("sys_hd_version");
            cityId = input.getInteger("city_id");
            latitude = input.getString("latitude");
            longitude = input.getString("longitude");
        } else {
            // 来自 program_device_unify CDC → 从维表缓存查 iot_gateway
            JSONObject gateway = lookupDim("iot_gateway", gatewayId);
            if (gateway == null) {
                LOG.warn("维表关联无结果, gateway_id: {}", gatewayId);
                return null;
            }
            Integer activeStatus = gateway.getInteger("active_status");
            if (activeStatus == null || activeStatus != 1) {
                LOG.debug("设备未激活, gateway_id: {}, active_status: {}", gatewayId, activeStatus);
                return null;
            }
            country = gateway.getString("country");
            countryId = gateway.getInteger("country_id");
            province = gateway.getString("province");
            provinceId = gateway.getInteger("province_id");
            postCode = gateway.getString("post_code");
            sysHdVersion = gateway.getInteger("sys_hd_version");
            cityId = gateway.getInteger("city_id");
            latitude = gateway.getString("latitude");
            longitude = gateway.getString("longitude");
        }

        JSONObject cap = lookupDim("program_device_cap", gatewayId);

        // 注册信息来源：网关流从维表查，设备注册流从消息取
        String programAttendingStatus;
        String programUnifyId;
        String state;
        String stateCode;
        String enrollCommitTime;
        String enrollApprovedTime;
        String rejectedTime;
        String reSubmitTime;
        String unEnrollCommitTime;
        String unEnrollCompletedTime;
        Object toCProgramId;
        String toCProgramName;

        if (fromGatewayCdc) {
            // 来自网关 CDC → 从 program_device_unify 维表查询注册信息
            JSONObject pdu = lookupDim("program_device_unify", gatewayId);
            programAttendingStatus = pdu != null ? pdu.getString("program_attending_status") : null;
            programUnifyId = pdu != null ? (pdu.get("program_unify_id") != null ? pdu.get("program_unify_id").toString() : null) : null;
            state = pdu != null ? pdu.getString("state") : null;
            stateCode = pdu != null ? pdu.getString("state_code") : null;
            enrollCommitTime = pdu != null ? pdu.getString("enroll_commit_time") : null;
            enrollApprovedTime = pdu != null ? pdu.getString("enroll_approved_time") : null;
            rejectedTime = pdu != null ? pdu.getString("rejected_time") : null;
            reSubmitTime = pdu != null ? pdu.getString("re_submit_time") : null;
            unEnrollCommitTime = pdu != null ? pdu.getString("un_enroll_commit_time") : null;
            unEnrollCompletedTime = pdu != null ? pdu.getString("un_enroll_completed_time") : null;
            toCProgramId = pdu != null ? pdu.get("to_c_program_id") : null;
            toCProgramName = pdu != null ? pdu.getString("to_c_program_name") : null;
        } else {
            // 来自 program_device_unify CDC → 直接从消息中取
            programAttendingStatus = input.getString("program_attending_status");
            programUnifyId = input.get("program_unify_id") != null ? input.get("program_unify_id").toString() : null;
            state = input.getString("state");
            stateCode = input.getString("state_code");
            enrollCommitTime = input.getString("enroll_commit_time");
            enrollApprovedTime = input.getString("enroll_approved_time");
            rejectedTime = input.getString("rejected_time");
            reSubmitTime = input.getString("re_submit_time");
            unEnrollCommitTime = input.getString("un_enroll_commit_time");
            unEnrollCompletedTime = input.getString("un_enroll_completed_time");
            toCProgramId = input.get("to_c_program_id");
            toCProgramName = input.getString("to_c_program_name");
        }

        JSONObject result = new JSONObject();
        result.put("gateway_id", gatewayId);
        result.put("program_attending_status", programAttendingStatus);
        result.put("country", country);
        result.put("country_id", countryId);
        result.put("province", province);
        result.put("province_id", provinceId);
        result.put("post_code", postCode);
        result.put("sys_hd_version", sysHdVersion);

        if (cap != null) {
            result.put("rated_discharge_power", cap.get("rtg_max_discharge_rate_w"));
            result.put("rated_charge_power", cap.get("rtg_max_charge_rate_w"));
            result.put("capacity", cap.get("rtg_max_wh"));
        }

        // 地理位置字段
        result.put("city_id", cityId);
        result.put("latitude", latitude);
        result.put("longitude", longitude);
        result.put("zip_code", postCode);

        // 注册信息字段
        result.put("program_unify_id", programUnifyId);
        result.put("state", state);
        result.put("state_code", stateCode);

        // 通过 program_unify_id 关联 program_unify 维表
        JSONObject programUnify = lookupDim("program_unify", programUnifyId);
        if (programUnify != null) {
            result.put("partner_id", programUnify.get("partner_id"));
            result.put("partner_name", programUnify.getString("partner_name"));
            result.put("program_id", programUnify.get("program_id"));
            result.put("partner_program_id", programUnify.getString("partner_program_id"));
            result.put("program_name", programUnify.getString("program_name"));
            result.put("utility", programUnify.getString("utility"));
        }

        // 关联 world_countries 维表（通过 country_id）
        String countryIdStr = countryId != null ? countryId.toString() : null;
        JSONObject countryDim = lookupDim("world_countries", countryIdStr);
        if (countryDim != null) {
            result.put("country_en", countryDim.getString("country_en"));
        }

        // 关联 world_provinces 维表（通过 province_id）
        String provinceIdStr = provinceId != null ? provinceId.toString() : null;
        JSONObject provinceDim = lookupDim("world_provinces", provinceIdStr);
        if (provinceDim != null) {
            result.put("pro_latitude", provinceDim.getString("latitude"));
            result.put("pro_longitude", provinceDim.getString("longitude"));
            result.put("province_en", provinceDim.getString("province_en"));
        }

        // 关联 world_cities 维表（通过 city_id）
        String cityIdStr = cityId != null ? cityId.toString() : null;
        JSONObject cityDim = lookupDim("world_cities", cityIdStr);
        if (cityDim != null) {
            result.put("city_latitude", cityDim.getString("latitude"));
            result.put("city_longitude", cityDim.getString("longitude"));
            result.put("city_en", cityDim.getString("city_en"));
        }

        // 注册/退出时间字段
        result.put("enroll_commit_time", enrollCommitTime);
        result.put("enroll_approved_time", enrollApprovedTime);
        result.put("rejected_time", rejectedTime);
        result.put("re_submit_time", reSubmitTime);
        result.put("un_enroll_commit_time", unEnrollCommitTime);
        result.put("un_enroll_completed_time", unEnrollCompletedTime);
        result.put("to_c_program_id", toCProgramId);
        result.put("to_c_program_name", toCProgramName);

        // upsert 标记
        result.put("__op", 0);

        // 记录已写入的 gateway_id（后续 gateway 流不再覆盖）
        existingGatewayIds.add(gatewayId);

        return result;
    }
}
