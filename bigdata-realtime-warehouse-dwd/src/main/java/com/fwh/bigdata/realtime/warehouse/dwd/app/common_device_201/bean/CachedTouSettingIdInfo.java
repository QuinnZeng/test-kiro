package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;


import java.io.Serializable;
import java.util.Map;

/**
 * @author soren.huang
 * @description
 * @date 2026-07-13
 */
public class CachedTouSettingIdInfo implements Serializable {
    private static final long serialVersionUID = 1L;
    private String gatewayId;
    private Map<Long, CachedTouSettingIdInfoItem> itemMap;

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Map<Long, CachedTouSettingIdInfoItem> getItemMap() {
        return itemMap;
    }

    public void setItemMap(Map<Long, CachedTouSettingIdInfoItem> itemMap) {
        this.itemMap = itemMap;
    }

    @Override
    public String toString() {
        return "CachedTouSettingIdInfo{" +
                "gatewayId='" + gatewayId + '\'' +
                ", itemMap=" + itemMap +
                '}';
    }
}
