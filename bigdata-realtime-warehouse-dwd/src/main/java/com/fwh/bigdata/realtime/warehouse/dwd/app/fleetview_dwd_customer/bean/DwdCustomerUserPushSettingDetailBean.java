package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层用户推送设置明细表 Bean
 * <p>
 * 表名: dwd_customer_user_push_setting_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_iot_event_user_si (eu) - 用户事件推送设置表
 * - 维度表: ods_hes_rds_ter_user_si (u) - 终端用户表 [维表查询]
 * <p>
 * JOIN 策略:
 * - ods_hes_rds_ter_user_si (> 100K): 维表查询 + LRU缓存
 */
public class DwdCustomerUserPushSettingDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与关联字段 ====================

    /** 主键ID (来自 iot_event_user) */
    @JSONField(name = "id")
    private Long id;

    /** 用户ID (来自 iot_event_user) */
    @JSONField(name = "user_id")
    private Long userId;

    /** 用户账号 (来自 ter_user 维表) */
    @JSONField(name = "user_account")
    private String userAccount;

    // ==================== 推送设置字段 ====================

    /** 订阅分类ID列表（逗号分隔） */
    @JSONField(name = "classifications_id")
    private String classificationsId;

    /** 订阅分类数量（计算字段） */
    @JSONField(name = "subscribed_count")
    private Integer subscribedCount;

    /** 屏蔽时间段 */
    @JSONField(name = "block_time")
    private String blockTime;

    /** 屏蔽星期（如 1,2,3 表示周一到周三） */
    @JSONField(name = "week_date")
    private String weekDate;

    /** 屏蔽时间段开关: 0-关闭, 1-开启 */
    @JSONField(name = "block_time_flag")
    private Integer blockTimeFlag;

    /** 屏蔽时间段开关描述（计算字段） */
    @JSONField(name = "block_time_flag_desc")
    private String blockTimeFlagDesc;

    // ==================== 时间戳字段 ====================

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    /** 更新时间 */
    @JSONField(name = "update_time")
    private String updateTime;

    // ==================== 构造方法 ====================

    public DwdCustomerUserPushSettingDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerUserPushSettingDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerUserPushSettingDetailBean.class);
    }

    public static DwdCustomerUserPushSettingDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerUserPushSettingDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算订阅分类数量
     * CASE WHEN classifications_id IS NULL OR classifications_id = '' THEN 0
     *      ELSE LENGTH(classifications_id) - LENGTH(REPLACE(classifications_id, ',', '')) + 1 END
     */
    public void computeSubscribedCount() {
        if (this.classificationsId == null || this.classificationsId.isEmpty()) {
            this.subscribedCount = 0;
            return;
        }
        int count = 1;
        for (char c : this.classificationsId.toCharArray()) {
            if (c == ',') count++;
        }
        this.subscribedCount = count;
    }

    /**
     * 计算屏蔽时间段开关描述
     * CASE block_time_flag WHEN 0 THEN '关闭' WHEN 1 THEN '开启' ELSE CONCAT('状态', block_time_flag) END
     */
    public void computeBlockTimeFlagDesc() {
        if (this.blockTimeFlag == null) {
            this.blockTimeFlagDesc = "状态" + this.blockTimeFlag;
            return;
        }
        switch (this.blockTimeFlag) {
            case 0: this.blockTimeFlagDesc = "关闭"; break;
            case 1: this.blockTimeFlagDesc = "开启"; break;
            default: this.blockTimeFlagDesc = "状态" + this.blockTimeFlag;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeSubscribedCount();
        computeBlockTimeFlagDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Long getUserId() {
        return userId;
    }

    public void setUserId(Long userId) {
        this.userId = userId;
    }

    public String getUserAccount() {
        return userAccount;
    }

    public void setUserAccount(String userAccount) {
        this.userAccount = userAccount;
    }

    public String getClassificationsId() {
        return classificationsId;
    }

    public void setClassificationsId(String classificationsId) {
        this.classificationsId = classificationsId;
    }

    public Integer getSubscribedCount() {
        return subscribedCount;
    }

    public void setSubscribedCount(Integer subscribedCount) {
        this.subscribedCount = subscribedCount;
    }

    public String getBlockTime() {
        return blockTime;
    }

    public void setBlockTime(String blockTime) {
        this.blockTime = blockTime;
    }

    public String getWeekDate() {
        return weekDate;
    }

    public void setWeekDate(String weekDate) {
        this.weekDate = weekDate;
    }

    public Integer getBlockTimeFlag() {
        return blockTimeFlag;
    }

    public void setBlockTimeFlag(Integer blockTimeFlag) {
        this.blockTimeFlag = blockTimeFlag;
    }

    public String getBlockTimeFlagDesc() {
        return blockTimeFlagDesc;
    }

    public void setBlockTimeFlagDesc(String blockTimeFlagDesc) {
        this.blockTimeFlagDesc = blockTimeFlagDesc;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    public String getUpdateTime() {
        return updateTime;
    }

    public void setUpdateTime(String updateTime) {
        this.updateTime = updateTime;
    }

    @Override
    public String toString() {
        return "DwdCustomerUserPushSettingDetailBean{" +
                "id=" + id +
                ", userId=" + userId +
                ", userAccount='" + userAccount + '\'' +
                ", classificationsId='" + classificationsId + '\'' +
                ", subscribedCount=" + subscribedCount +
                ", blockTime='" + blockTime + '\'' +
                ", weekDate='" + weekDate + '\'' +
                ", blockTimeFlag=" + blockTimeFlag +
                ", blockTimeFlagDesc='" + blockTimeFlagDesc + '\'' +
                ", createTime='" + createTime + '\'' +
                ", updateTime='" + updateTime + '\'' +
                '}';
    }
}
