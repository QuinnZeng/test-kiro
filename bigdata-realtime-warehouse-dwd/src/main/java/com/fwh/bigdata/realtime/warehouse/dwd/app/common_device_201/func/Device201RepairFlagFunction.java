package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.IotGatewayProtocoVerDTO;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.Mqtt201WithDim;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util.Device201RepairUtil;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util.FHPVersionTools;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.util.Map;

/**
 * 给每个记录打上是否待修复的标记，然后分流
 *
 * @author soren.huang
 */
public class Device201RepairFlagFunction extends ProcessFunction<Mqtt201WithDim, Mqtt201WithDim> {

    private OutputTag<Mqtt201WithDim> mayRepair201Tag;

    private OutputTag<Mqtt201WithDim> mayRepair209Tag;

    private OutputTag<Mqtt201WithDim> noRepair201Tag;

    private OutputTag<Mqtt201WithDim> noRepair209Tag;

    private Device201RepairUtil util;

    public Device201RepairFlagFunction() {
    }

    public Device201RepairFlagFunction(Device201RepairUtil util,
                                       OutputTag<Mqtt201WithDim> mayRepair201Tag,
                                       OutputTag<Mqtt201WithDim> mayRepair209Tag,
                                       OutputTag<Mqtt201WithDim> noRepair201Tag,
                                       OutputTag<Mqtt201WithDim> noRepair209Tag) {
        this.util = util;
        this.mayRepair201Tag = mayRepair201Tag;
        this.mayRepair209Tag = mayRepair209Tag;
        this.noRepair201Tag = noRepair201Tag;
        this.noRepair209Tag = noRepair209Tag;
    }

    @Override
    public void processElement(Mqtt201WithDim a, ProcessFunction<Mqtt201WithDim, Mqtt201WithDim>.Context ctx,
                               Collector<Mqtt201WithDim> collector) throws Exception {
        Map<String, String> gateway = a.getGateway();
        if (gateway == null) {
            return;
        }
        // 先判断设备的硬件版本和软件版本是否满足修复条件，如果满足，就去关联tou_setting和e_dispatch_log信息
        IotGatewayProtocoVerDTO iotGateway = IotGatewayProtocoVerDTO.of(gateway);
        String gatewayId = iotGateway.getGatewayId();
        Integer sysHdVersion = iotGateway.getSysHdVersion();
        String protocolVer = iotGateway.getProtocolVer();
        boolean beforeCheckFlag = util.checkSysHdVersionNeedFix(gatewayId, sysHdVersion, protocolVer);
        boolean checkProtocolFlag = FHPVersionTools.lessThanLow(protocolVer,
                util.getGlobalAnalyzeConstantConfig().getFixDataProtocolVer());
        boolean repairFlag = beforeCheckFlag && checkProtocolFlag;
        a.setRepairFlag(repairFlag);

        if (a.isRepairFlag() && a.getMqtt().getCmdType() == 201) {
            ctx.output(mayRepair201Tag, a);
        }
        if (a.isRepairFlag() && a.getMqtt().getCmdType() == 209) {
            ctx.output(mayRepair209Tag, a);
        }
        if (!a.isRepairFlag() && a.getMqtt().getCmdType() == 201) {
            ctx.output(noRepair201Tag, a);
        }
        if (!a.isRepairFlag() && a.getMqtt().getCmdType() == 209) {
            ctx.output(noRepair209Tag, a);
        }
//        collector.collect(a);
    }

}
