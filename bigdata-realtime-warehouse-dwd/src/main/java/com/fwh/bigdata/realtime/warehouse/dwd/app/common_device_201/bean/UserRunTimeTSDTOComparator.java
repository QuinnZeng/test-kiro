package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;

import java.util.Comparator;

/**
 * 根据设备本地时间来比较
 *
 * @author soren.huang
 * &#064;date  2026-07-24
 */
public class UserRunTimeTSDTOComparator implements Comparator<UserRunTimeTSDTO> {
    @Override
    public int compare(UserRunTimeTSDTO o1, UserRunTimeTSDTO o2) {
        if (o1.getDeviceTime().equals(o2.getDeviceTime())) {
            return 0;
        } else {
            // 从小到大排序
            return DateUtils.compareLocalSecondTime(o2.getDeviceTime(), o1.getDeviceTime());
        }
    }
}
