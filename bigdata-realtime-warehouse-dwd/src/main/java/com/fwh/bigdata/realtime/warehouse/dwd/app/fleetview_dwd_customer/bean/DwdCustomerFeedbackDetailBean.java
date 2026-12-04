package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层客户反馈明细宽表 Bean
 * <p>
 * 表名: dwd_customer_feedback_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_ter_feedback_si (f) - 客户反馈表
 * - 维度表: ods_hes_rds_ter_user_si (u) - 用户表 [维度查询]
 * - 聚合表: ods_hes_rds_ter_feedback_detail_si (d) - 反馈详情聚合 [维度查询]
 */
public class DwdCustomerFeedbackDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 反馈基础信息 (ter_feedback) ====================

    /** 反馈ID */
    private Long id;

    /** 用户ID */
    @JSONField(name = "user_id")
    private Long userId;

    /** 用户账号（来自ter_user关联） */
    @JSONField(name = "user_account")
    private String userAccount;

    /** 昵称 */
    @JSONField(name = "nick_name")
    private String nickName;

    /** 邮箱 */
    private String email;

    /** 联系方式 */
    @JSONField(name = "contact_way")
    private String contactWay;

    /** 反馈标题 */
    private String title;

    /** 反馈内容 */
    private String content;

    /** 状态: 0-待处理, 1-处理中, 2-已处理, 3-已关闭 */
    private Integer status;

    /** 状态描述 */
    @JSONField(name = "status_desc")
    private String statusDesc;

    /** 反馈详情数量（聚合计算） */
    @JSONField(name = "detail_count")
    private Integer detailCount;

    /** 创建时间 */
    @JSONField(name = "creation_time")
    private String creationTime;

    /** 更新时间 */
    @JSONField(name = "turnover_time")
    private String turnoverTime;

    // ==================== 构造方法 ====================

    public DwdCustomerFeedbackDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerFeedbackDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerFeedbackDetailBean.class);
    }

    public static DwdCustomerFeedbackDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerFeedbackDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算状态描述
     * CASE status 
     *     WHEN 0 THEN '待处理' 
     *     WHEN 1 THEN '处理中' 
     *     WHEN 2 THEN '已处理' 
     *     WHEN 3 THEN '已关闭' 
     *     ELSE CONCAT('状态', status) 
     * END
     */
    public void computeStatusDesc() {
        if (this.status == null) {
            this.statusDesc = "状态null";
            return;
        }
        switch (this.status) {
            case 0: this.statusDesc = "待处理"; break;
            case 1: this.statusDesc = "处理中"; break;
            case 2: this.statusDesc = "已处理"; break;
            case 3: this.statusDesc = "已关闭"; break;
            default: this.statusDesc = "状态" + this.status;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeStatusDesc();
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

    public String getNickName() {
        return nickName;
    }

    public void setNickName(String nickName) {
        this.nickName = nickName;
    }

    public String getEmail() {
        return email;
    }

    public void setEmail(String email) {
        this.email = email;
    }

    public String getContactWay() {
        return contactWay;
    }

    public void setContactWay(String contactWay) {
        this.contactWay = contactWay;
    }

    public String getTitle() {
        return title;
    }

    public void setTitle(String title) {
        this.title = title;
    }

    public String getContent() {
        return content;
    }

    public void setContent(String content) {
        this.content = content;
    }

    public Integer getStatus() {
        return status;
    }

    public void setStatus(Integer status) {
        this.status = status;
    }

    public String getStatusDesc() {
        return statusDesc;
    }

    public void setStatusDesc(String statusDesc) {
        this.statusDesc = statusDesc;
    }

    public Integer getDetailCount() {
        return detailCount;
    }

    public void setDetailCount(Integer detailCount) {
        this.detailCount = detailCount;
    }

    public String getCreationTime() {
        return creationTime;
    }

    public void setCreationTime(String creationTime) {
        this.creationTime = creationTime;
    }

    public String getTurnoverTime() {
        return turnoverTime;
    }

    public void setTurnoverTime(String turnoverTime) {
        this.turnoverTime = turnoverTime;
    }

    @Override
    public String toString() {
        return "DwdCustomerFeedbackDetailBean{" +
                "id=" + id +
                ", userId=" + userId +
                ", userAccount='" + userAccount + '\'' +
                ", nickName='" + nickName + '\'' +
                ", email='" + email + '\'' +
                ", contactWay='" + contactWay + '\'' +
                ", title='" + title + '\'' +
                ", content='" + content + '\'' +
                ", status=" + status +
                ", statusDesc='" + statusDesc + '\'' +
                ", detailCount=" + detailCount +
                ", creationTime='" + creationTime + '\'' +
                ", turnoverTime='" + turnoverTime + '\'' +
                '}';
    }
}
