package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_device_238.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.DimTableConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.List;

/**
 * 【DWD 层】238 设备数据广播维表关联函数
 * <p>
 * 从 iot_gateway 获取 zone_info，将 UTC 时间转为设备本地时间。
 */
public class Dwd238GatewayDimBroadcastFunction extends DimBroadcastFunction {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(Dwd238GatewayDimBroadcastFunction.class);
    private static final DateTimeFormatter DT_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DateTimeFormatter ISO_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");
    private static final String DEFAULT_ZONE = "America/New_York";

    private final String tableIotGateway;

    public Dwd238GatewayDimBroadcastFunction(EnvConfig envConfig) {
        super(envConfig);
        this.tableIotGateway = envConfig.getTableOdsIotGatewaySi();
    }

    @Override
    public List<DimTableConfig> getTableConfigs() {
        return Collections.singletonList(
            new DimTableConfig("iot_gateway",
                "SELECT id, zone_info FROM " + tableIotGateway, "id")
        );
    }

    @Override
    protected JSONObject lookupAndJoin(JSONObject input) {
        String gatewayId = input.getString("gateway_id");
        Long timestamp = input.getLong("timeStamp");
        JSONObject dataArea = input.getJSONObject("dataArea");

        if (gatewayId == null || timestamp == null || dataArea == null) {
            LOG.debug("Skipping 238 record with null fields: gateway_id={}, timeStamp={}", gatewayId, timestamp);
            return null;
        }

        // 查找时区
        JSONObject gateway = lookupDim("iot_gateway", gatewayId);
        String zoneInfo = DEFAULT_ZONE;
        if (gateway != null && gateway.getString("zone_info") != null
                && !gateway.getString("zone_info").isEmpty()) {
            zoneInfo = gateway.getString("zone_info");
        }

        // UTC epoch → UTC time string
        Instant instant = Instant.ofEpochSecond(timestamp);
        ZonedDateTime utcDt = instant.atZone(ZoneId.of("UTC"));
        String utcTimeStr = utcDt.format(ISO_FMT);

        // UTC → 本地时间
        String deviceTimeStr;
        try {
            ZonedDateTime localDt = instant.atZone(ZoneId.of(zoneInfo));
            deviceTimeStr = localDt.format(DT_FMT);
        } catch (Exception e) {
            LOG.warn("Invalid zone_info: {}, fallback to {}", zoneInfo, DEFAULT_ZONE);
            ZonedDateTime localDt = instant.atZone(ZoneId.of(DEFAULT_ZONE));
            deviceTimeStr = localDt.format(DT_FMT);
        }

        // 处理时间
        String processTime = ZonedDateTime.now(ZoneId.of("UTC")).format(DT_FMT);

        // 构建输出
        JSONObject result = new JSONObject();
        result.put("gatewayId", gatewayId);
        result.put("utcTime", utcTimeStr);
        result.put("deviceTime", deviceTimeStr);
        result.put("processTime", processTime);
        result.put("soc", dataArea.getDouble("soc"));
        result.put("pFhp", dataArea.getDouble("pFhp"));
        result.put("batFreq", dataArea.getDouble("batFreq"));

        return result;
    }
}
