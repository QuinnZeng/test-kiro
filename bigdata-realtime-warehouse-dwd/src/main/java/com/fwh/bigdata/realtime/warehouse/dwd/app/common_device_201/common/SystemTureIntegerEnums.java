package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common;

/**
 * @author soren.huang
 * @description 系统真假整数枚举
 * @date 2026-07-09
 */
public enum SystemTureIntegerEnums {

    YES(1, "真true"),
    NO(0, "假false");

    private Integer status;

    private String desc;

    SystemTureIntegerEnums(Integer status, String desc) {
        this.status = status;
        this.desc = desc;
    }

    public Integer getStatus() {
        return status;
    }

    public String getDesc() {
        return desc;
    }
}
