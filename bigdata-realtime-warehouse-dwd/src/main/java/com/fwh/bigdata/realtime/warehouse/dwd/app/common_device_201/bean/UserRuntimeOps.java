package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import java.io.Serializable;
import java.util.List;

/**
 * 修复后的201数据，包含缓存
 *
 * @author soren.huang
 * @date 2026-07-09
 */
public class UserRuntimeOps implements Serializable {
    private static final long serialVersionUID = 1L;
    /** 修复后的201数据 */
    public UserRunTimeTSDTO data;
    /** 当天缓存数据 */
    public Cache5MinutesElectricDTO cache;
    /** 是否要更新缓存 */
    public Boolean shouldUpdate;
    /** 是否修复过 */
    public Boolean repairFlag;
    /** 后面要更新的201点位列表 */
    public List<UserRunTimeTSDTO> afterList;

    public UserRuntimeOps() {
    }

    public UserRuntimeOps(UserRunTimeTSDTO data, Cache5MinutesElectricDTO cache, Boolean shouldUpdate, Boolean repairFlag) {
        this.data = data;
        this.cache = cache;
        this.shouldUpdate = shouldUpdate;
        this.repairFlag = repairFlag;
        this.afterList = null;
    }

    public UserRuntimeOps(UserRunTimeTSDTO data, Cache5MinutesElectricDTO cache, Boolean shouldUpdate, Boolean repairFlag,
                          List<UserRunTimeTSDTO> afterList) {
        this.data = data;
        this.cache = cache;
        this.shouldUpdate = shouldUpdate;
        this.repairFlag = repairFlag;
        this.afterList = afterList;
    }

    public static UserRuntimeOps of(UserRunTimeTSDTO data, Cache5MinutesElectricDTO cache, Boolean shouldUpdate, Boolean repairFlag) {
        return new UserRuntimeOps(data, cache, shouldUpdate, repairFlag);
    }

}
