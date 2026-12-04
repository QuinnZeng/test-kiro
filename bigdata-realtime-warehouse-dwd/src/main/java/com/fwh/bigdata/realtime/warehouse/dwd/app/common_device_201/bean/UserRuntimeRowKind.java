package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;


import com.fwh.bigdata.realtime.warehouse.common.utils.ToolUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util.Biz201Utils;

import java.io.Serializable;

/**
 * 带更新标识的201实体类
 *
 * @author soren.huang
 * &#064;date  2026-07-25
 */
public class UserRuntimeRowKind implements Serializable {
    private String op;
    private UserRunTimeTSDTO data;
    private UserRunTimeTSDTO old;
    private boolean isLookupRequired;
    private boolean isPointAfter;

    public UserRuntimeRowKind() {
    }

    public UserRuntimeRowKind(String op, UserRunTimeTSDTO data, UserRunTimeTSDTO old, boolean isLookupRequired, boolean isPointAfter) {
        this.op = op;
        this.data = data;
        this.old = old;
        this.isLookupRequired = isLookupRequired;
        this.isPointAfter = isPointAfter;
        // 如果是在修复后面的点位，而且不需要lookup（已从缓存状态中拿到旧值）
        if (this.isPointAfter && !this.isLookupRequired) {
            // 由于后面点位的新值对象只有少量字段，用旧值对象补充缺失的字段
            this.data = Biz201Utils.copyFromOld(this.data, this.old);
        }
    }

    public String getOp() {
        return op;
    }

    public void setOp(String op) {
        this.op = op;
    }

    public UserRunTimeTSDTO getData() {
        return data;
    }

    public void setData(UserRunTimeTSDTO data) {
        this.data = data;
    }

    public UserRunTimeTSDTO getOld() {
        return old;
    }

    public void setOld(UserRunTimeTSDTO old) {
        this.old = old;
    }

    public boolean isLookupRequired() {
        return isLookupRequired;
    }

    public void setLookupRequired(boolean lookupRequired) {
        isLookupRequired = lookupRequired;
    }

    public boolean isPointAfter() {
        return isPointAfter;
    }

    public void setPointAfter(boolean pointAfter) {
        isPointAfter = pointAfter;
    }

    @Override
    public String toString() {
        return "UserRuntimeRowKind{" +
                "op='" + op + '\'' +
                ", data=" + data +
                ", old=" + old +
                ", isLookupRequired=" + isLookupRequired +
                ", isPointAfter=" + isPointAfter +
                '}';
    }
}
