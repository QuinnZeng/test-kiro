package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 活动参与记录明细宽表 Bean
 * <p>
 * 目标表: dwd_customer_activity_join_detail_si
 * <p>
 * 数据来源:
 * - NPS活动: ods_hes_rds_nps_activity_join_record_si
 * - 通用活动: ods_hes_rds_common_activity_join_record_si
 * <p>
 * 维度表:
 * - ods_hes_rds_ter_user_si (> 100K): 维度表查询 + LRU缓存
 */
public class DwdCustomerActivityJoinDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ========== 主键和来源标识 ==========

    /** 活动参与记录主键 (格式: nps_{id} 或 common_{id}) */
    @JSONField(name = "activity_pk")
    private String activityPk;

    /** 活动来源: nps / common */
    @JSONField(name = "activity_source")
    private String activitySource;

    /** 活动ID */
    @JSONField(name = "activity_id")
    private Integer activityId;

    /** 活动类型 (NPS固定为'NPS', 通用活动取type字段) */
    @JSONField(name = "activity_type")
    private String activityType;

    // ========== 用户信息 ==========

    /** 用户ID (关联 ter_user 获取) */
    @JSONField(name = "user_id")
    private Integer userId;

    /** 用户账号 */
    private String account;

    /** 用户类型 (NPS活动专有: 88=终端用户, 99=安装商) */
    @JSONField(name = "user_type")
    private Integer userType;

    /** 用户类型描述 */
    @JSONField(name = "user_type_desc")
    private String userTypeDesc;

    // ========== 活动参与状态 ==========

    /** 是否显示提示标识 */
    @JSONField(name = "show_tip_flag")
    private Integer showTipFlag;

    /** 参与标识 (NPS活动专有: 0=未参与, 1=已参与) */
    @JSONField(name = "join_flag")
    private Integer joinFlag;

    /** 参与标识描述 */
    @JSONField(name = "join_flag_desc")
    private String joinFlagDesc;

    /** APP推送标识 */
    @JSONField(name = "app_push_flag")
    private Integer appPushFlag;

    /** 次数类型 (NPS活动专有) */
    @JSONField(name = "times_type")
    private Integer timesType;

    /** 消息用户ID (通用活动专有) */
    @JSONField(name = "msg_user_id")
    private Long msgUserId;

    // ========== 时间字段 ==========

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    /** 更新时间 */
    @JSONField(name = "update_time")
    private String updateTime;

    // ========== 构造方法 ==========

    public DwdCustomerActivityJoinDetailBean() {
    }

    // ========== Getter 和 Setter ==========

    public String getActivityPk() {
        return activityPk;
    }

    public void setActivityPk(String activityPk) {
        this.activityPk = activityPk;
    }

    public String getActivitySource() {
        return activitySource;
    }

    public void setActivitySource(String activitySource) {
        this.activitySource = activitySource;
    }

    public Integer getActivityId() {
        return activityId;
    }

    public void setActivityId(Integer activityId) {
        this.activityId = activityId;
    }

    public String getActivityType() {
        return activityType;
    }

    public void setActivityType(String activityType) {
        this.activityType = activityType;
    }

    public Integer getUserId() {
        return userId;
    }

    public void setUserId(Integer userId) {
        this.userId = userId;
    }

    public String getAccount() {
        return account;
    }

    public void setAccount(String account) {
        this.account = account;
    }

    public Integer getUserType() {
        return userType;
    }

    public void setUserType(Integer userType) {
        this.userType = userType;
    }

    public String getUserTypeDesc() {
        return userTypeDesc;
    }

    public void setUserTypeDesc(String userTypeDesc) {
        this.userTypeDesc = userTypeDesc;
    }

    public Integer getShowTipFlag() {
        return showTipFlag;
    }

    public void setShowTipFlag(Integer showTipFlag) {
        this.showTipFlag = showTipFlag;
    }

    public Integer getJoinFlag() {
        return joinFlag;
    }

    public void setJoinFlag(Integer joinFlag) {
        this.joinFlag = joinFlag;
    }

    public String getJoinFlagDesc() {
        return joinFlagDesc;
    }

    public void setJoinFlagDesc(String joinFlagDesc) {
        this.joinFlagDesc = joinFlagDesc;
    }

    public Integer getAppPushFlag() {
        return appPushFlag;
    }

    public void setAppPushFlag(Integer appPushFlag) {
        this.appPushFlag = appPushFlag;
    }

    public Integer getTimesType() {
        return timesType;
    }

    public void setTimesType(Integer timesType) {
        this.timesType = timesType;
    }

    public Long getMsgUserId() {
        return msgUserId;
    }

    public void setMsgUserId(Long msgUserId) {
        this.msgUserId = msgUserId;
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

    // ========== 工具方法 ==========

    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return JSON.toJSONString(this);
    }

    /**
     * 转换为 JSONObject
     */
    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    /**
     * 从 JSON 字符串解析
     */
    public static DwdCustomerActivityJoinDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerActivityJoinDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdCustomerActivityJoinDetailBean fromJsonObject(JSONObject jsonObject) {
        return jsonObject.toJavaObject(DwdCustomerActivityJoinDetailBean.class);
    }

    @Override
    public String toString() {
        return "DwdCustomerActivityJoinDetailBean{" +
                "activityPk='" + activityPk + '\'' +
                ", activitySource='" + activitySource + '\'' +
                ", activityId=" + activityId +
                ", activityType='" + activityType + '\'' +
                ", userId=" + userId +
                ", account='" + account + '\'' +
                ", userType=" + userType +
                ", userTypeDesc='" + userTypeDesc + '\'' +
                ", showTipFlag=" + showTipFlag +
                ", joinFlag=" + joinFlag +
                ", joinFlagDesc='" + joinFlagDesc + '\'' +
                ", appPushFlag=" + appPushFlag +
                ", timesType=" + timesType +
                ", msgUserId=" + msgUserId +
                ", createTime='" + createTime + '\'' +
                ", updateTime='" + updateTime + '\'' +
                '}';
    }
}
