package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.utils.BizUtil;
import com.fwh.bigdata.realtime.warehouse.common.utils.CollectionUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.SupplementaryDataUpload;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.AnalyzeConstants;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util.Device201RepairUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * 从iot原始报文中，过滤出201和209数据，209数据再去下载文件解析出201数据，全部转为Mqtt实体
 *
 * @author soren.huang
 * @date 2026-07-29
 */
public class Device201ParseFunction implements FlatMapFunction<String, Mqtt> {
    private static final Logger LOG = LoggerFactory.getLogger(Device201ParseFunction.class);

    private List<Integer> expectedTypes;

    private Device201RepairUtil util;

    private String gatewayId;

    public Device201ParseFunction() {
    }

    public Device201ParseFunction(List<Integer> expectedTypes, Device201RepairUtil util, String gatewayId) {
        this.expectedTypes = expectedTypes;
        this.util = util;
        this.gatewayId = gatewayId;
    }

    @Override
    public void flatMap(String s, Collector<Mqtt> collector) {
        Mqtt mqtt = BizUtil.jsonToMqtt(s, expectedTypes);
        if (mqtt == null) {
            return;
        }
        if (mqtt.getCmdType() == 201) {
            JSONObject dataArea = JSON.parseObject(mqtt.getDataArea());
            // 只要周期性数据
            int reportType = dataArea.containsKey("report_type") ? dataArea.getInteger("report_type") : -1;
            if (!AnalyzeConstants.ReportType.CYFLE.equals(reportType)) {
                return;
            }
            // 过滤掉处于初始状态上报的数据（很多电量值为0）
            int mode = dataArea.containsKey("mode") ? dataArea.getInteger("mode") : 0;
            if (mode == 0) {
                return;
            }
        }
//        if (StringUtils.isNotEmpty(gatewayId)) {
//            // "10050001A03F22100094"
//            if (gatewayId.equals(mqtt.getEquipNo())) {
//                collector.collect(mqtt);
//            }
//        } else {
//            collector.collect(mqtt);
//        }
        collector.collect(mqtt);
    }
}
