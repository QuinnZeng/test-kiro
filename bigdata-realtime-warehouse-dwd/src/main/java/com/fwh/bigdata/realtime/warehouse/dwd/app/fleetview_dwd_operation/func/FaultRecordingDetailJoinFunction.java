package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DimFaultRecordingInformationBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdFaultRecordingDetailBean;

import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 故障录波明细关联处理函数
 * <p>
 * 消费 ods_hes_rds_fault_recording_sub_si 的消息，关联:
 * <ul>
 *   <li>LEFT JOIN ods_hes_rds_fault_recording_information_si (fri) ON sub.fault_id = fri.id [广播流]</li>
 * </ul>
 * <p>
 * SQL 逻辑:
 * <pre>
 * SELECT sub.id, fri.gateway_id, fri.device_type,
 *        CASE fri.device_type WHEN 0 THEN 'aPower' WHEN 1 THEN 'aGate' END AS device_type_desc,
 *        sub.failure_time AS record_time, sub.event_trigger_source AS trigger_code,
 *        fri.wave_status AS device_wave_status,
 *        CASE fri.wave_status WHEN 0 THEN '不使能' WHEN 1 THEN '使能' END AS device_wave_status_desc,
 *        sub.sampling_count AS channel_count, sub.index_name, sub.create_time
 * FROM ods_hes_rds_fault_recording_sub_si sub
 * LEFT JOIN ods_hes_rds_fault_recording_information_si fri ON sub.fault_id = fri.id
 * </pre>
 * <p>
 * 输出关联后的宽表数据，写入 dwd_operation_fault_recording_detail_si
 */
public class FaultRecordingDetailJoinFunction 
        extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(FaultRecordingDetailJoinFunction.class);

    /** 故障录波信息表广播状态描述符 */
    private final MapStateDescriptor<String, DimFaultRecordingInformationBean> faultRecordingInfoStateDescriptor;

    public FaultRecordingDetailJoinFunction(
            MapStateDescriptor<String, DimFaultRecordingInformationBean> faultRecordingInfoStateDescriptor) {
        this.faultRecordingInfoStateDescriptor = faultRecordingInfoStateDescriptor;
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            return;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse JSON message: {}", value, e);
            return;
        }

        if (message == null) {
            return;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            LOG.debug("Skipping message with empty data, op={}", op);
            return;
        }

        // 获取主表字段
        Long id = data.getLong("id");
        Long faultId = data.getLong("fault_id");
        String failureTime = data.getString("failure_time");
        Integer eventTriggerSource = data.getInteger("event_trigger_source");
        Integer samplingCount = data.getInteger("sampling_count");
        String indexName = data.getString("index_name");
        String createTime = data.getString("create_time");

        LOG.debug("Processing fault recording sub record, id={}, faultId={}", id, faultId);

        // 删除操作: 直接构建删除消息
        if ("d".equals(op)) {
            JSONObject deleteResult = new JSONObject();
            deleteResult.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", id);
            deleteResult.put("data", deleteData);
            out.collect(deleteResult.toJSONString());
            LOG.debug("Forwarding delete operation, id={}", id);
            return;
        }

        // ========== 1. 从广播状态查询故障录波信息表 ==========
        String gatewayId = null;
        Integer deviceType = null;
        String deviceTypeDesc = null;
        Integer deviceWaveStatus = null;
        String deviceWaveStatusDesc = null;

        if (faultId != null) {
            ReadOnlyBroadcastState<String, DimFaultRecordingInformationBean> faultRecordingInfoState = 
                    ctx.getBroadcastState(faultRecordingInfoStateDescriptor);
            String cacheKey = DimFaultRecordingInformationBean.buildCacheKey(faultId);
            DimFaultRecordingInformationBean dimInfo = faultRecordingInfoState.get(cacheKey);

            if (dimInfo != null) {
                gatewayId = dimInfo.getGatewayId();
                deviceType = dimInfo.getDeviceType();
                deviceTypeDesc = DwdFaultRecordingDetailBean.computeDeviceTypeDesc(deviceType);
                deviceWaveStatus = dimInfo.getWaveStatus();
                deviceWaveStatusDesc = DwdFaultRecordingDetailBean.computeDeviceWaveStatusDesc(deviceWaveStatus);
                LOG.debug("Joined fault recording information dimension, faultId={}, gatewayId={}, deviceType={}", 
                        faultId, gatewayId, deviceType);
            } else {
                LOG.debug("Fault recording information dimension not found in broadcast state, faultId={}", faultId);
            }
        }

        // ========== 2. 构建宽表数据 ==========
        DwdFaultRecordingDetailBean bean = new DwdFaultRecordingDetailBean();

        // 主键
        bean.setId(id);

        // 关联维度表字段
        bean.setGatewayId(gatewayId);
        bean.setDeviceType(deviceType);
        bean.setDeviceTypeDesc(deviceTypeDesc);
        bean.setDeviceWaveStatus(deviceWaveStatus);
        bean.setDeviceWaveStatusDesc(deviceWaveStatusDesc);

        // 主表字段
        bean.setRecordTime(failureTime);
        bean.setTriggerCode(eventTriggerSource);
        bean.setChannelCount(samplingCount);
        bean.setIndexName(indexName);
        bean.setCreateTime(createTime);

        // ========== 3. 输出结果 ==========
        JSONObject outputMsg = new JSONObject();
        outputMsg.put("op", op);
        outputMsg.put("data", bean.toJsonObject());
        out.collect(outputMsg.toJSONString());

        LOG.info("Successfully joined fault recording detail, id={}, faultId={}, gatewayId={}, deviceType={}", 
                id, faultId, gatewayId, deviceType);
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            return;
        }

        JSONObject message;
        try {
            message = JSON.parseObject(value);
        } catch (Exception e) {
            LOG.warn("Failed to parse broadcast JSON message: {}", value, e);
            return;
        }

        if (message == null) {
            return;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");

        if (data == null || data.isEmpty()) {
            return;
        }

        // 处理故障录波信息表广播
        processFaultRecordingInfoBroadcast(op, data, ctx);
    }

    /**
     * 处理故障录波信息表广播
     */
    private void processFaultRecordingInfoBroadcast(String op, JSONObject data, Context ctx) throws Exception {
        Long id = data.getLong("id");
        if (id == null) {
            return;
        }

        BroadcastState<String, DimFaultRecordingInformationBean> broadcastState = 
                ctx.getBroadcastState(faultRecordingInfoStateDescriptor);
        String cacheKey = DimFaultRecordingInformationBean.buildCacheKey(id);

        if ("d".equals(op)) {
            broadcastState.remove(cacheKey);
            LOG.info("Removed fault recording information from broadcast state, id={}", id);
        } else {
            DimFaultRecordingInformationBean bean = new DimFaultRecordingInformationBean();
            bean.setId(id);
            bean.setGatewayId(data.getString("gateway_id"));
            bean.setDeviceType(data.getInteger("device_type"));
            bean.setWaveStatus(data.getInteger("wave_status"));
            bean.setCreateTime(data.getString("create_time"));

            broadcastState.put(cacheKey, bean);
            LOG.info("Updated fault recording information in broadcast state, id={}, gatewayId={}, deviceType={}, waveStatus={}", 
                    id, bean.getGatewayId(), bean.getDeviceType(), bean.getWaveStatus());
        }
    }
}
