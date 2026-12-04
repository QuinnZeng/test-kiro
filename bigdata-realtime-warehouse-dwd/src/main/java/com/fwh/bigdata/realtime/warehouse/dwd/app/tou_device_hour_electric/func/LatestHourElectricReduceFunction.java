package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.func;

import com.fwh.bigdata.realtime.warehouse.dwd.app.tou_device_hour_electric.bean.HourElectricResult;
import org.apache.flink.api.common.functions.ReduceFunction;

/**
 * 小时电量合并函数
 *
 * @author soren.huang
 */
public class LatestHourElectricReduceFunction implements ReduceFunction<HourElectricResult> {


    @Override
    public HourElectricResult reduce(HourElectricResult r1, HourElectricResult r2) {

        if(r1.getUpdateTime().getTime() > r2.getUpdateTime().getTime()){
            return r1;
        }

        return r2;

    }

}
