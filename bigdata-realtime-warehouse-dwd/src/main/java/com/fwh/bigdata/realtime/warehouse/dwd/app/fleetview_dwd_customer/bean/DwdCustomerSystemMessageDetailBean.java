package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 系统消息明细宽表 Bean
 * <p>
 * 目标表: dwd_customer_system_message_detail_si
 * <p>
 * 主表: ods_hes_rds_message_user_si (mu) - 消息用户关联表
 * 维度表:
 * - ods_hes_rds_message_si (m) - 消息内容 [维度查询, > 100K]
 * - ods_hes_rds_ter_user_si (tu) - 终端用户账号 [维度查询, > 100K]
 * - ods_hes_rds_man_user_si (manu) - 安装商账号 [广播流, < 10K]
 */
public class DwdCustomerSystemMessageDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ========== 关联表主键和状态 ==========

    /** 消息用户关联ID (主键) */
    private Long id;

    /** 消息ID */
    @JSONField(name = "message_id")
    private Long messageId;

    /** 用户ID */
    @JSONField(name = "user_id")
    private Long userId;

    /** 用户类型: 1=终端用户, 2=安装商 */
    @JSONField(name = "user_type")
    private Integer userType;

    /** 用户类型描述 */
    @JSONField(name = "user_type_desc")
    private String userTypeDesc;

    /** 用户账号 (关联 ter_user 或 man_user 获取) */
    @JSONField(name = "user_account")
    private String userAccount;

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private Long gatewayId;

    /** 阅读状态: 0=未读, 1=已读 */
    @JSONField(name = "read_status")
    private Integer readStatus;

    /** 阅读状态描述 */
    @JSONField(name = "read_status_desc")
    private String readStatusDesc;

    /** 关闭状态: 0=未关闭, 1=已关闭 */
    private Integer closed;

    /** 关闭状态描述 */
    @JSONField(name = "closed_desc")
    private String closedDesc;

    /** 用户消息优先级 */
    private Integer priority;

    /** 用户消息过期时间 */
    @JSONField(name = "expire_time")
    private String expireTime;

    // ========== 消息内容字段（退化） ==========

    /** 消息名称 */
    @JSONField(name = "msg_name")
    private String msgName;

    /** 消息标题 */
    @JSONField(name = "msg_title")
    private String msgTitle;

    /** 消息内容 */
    @JSONField(name = "msg_content")
    private String msgContent;

    /** 消息链接URL */
    private String url;

    /** 消息优先级 */
    @JSONField(name = "msg_priority")
    private Integer msgPriority;

    /** 允许关闭: 0=不允许, 1=允许 */
    @JSONField(name = "allow_close")
    private Integer allowClose;

    /** 允许关闭描述 */
    @JSONField(name = "allow_close_desc")
    private String allowCloseDesc;

    // ========== 时间字段 ==========

    /** 消息创建时间 */
    @JSONField(name = "msg_created_time")
    private String msgCreatedTime;

    /** 消息过期时间 */
    @JSONField(name = "msg_expire_time")
    private String msgExpireTime;

    /** 用户消息创建时间 */
    @JSONField(name = "user_created_time")
    private String userCreatedTime;

    /** 用户消息更新时间 */
    @JSONField(name = "user_updated_time")
    private String userUpdatedTime;

    /** 创建日期 (分区字段) */
    @JSONField(name = "created_date")
    private String createdDate;

    // ========== 构造方法 ==========

    public DwdCustomerSystemMessageDetailBean() {
    }

    // ========== Getter 和 Setter ==========

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Long getMessageId() {
        return messageId;
    }

    public void setMessageId(Long messageId) {
        this.messageId = messageId;
    }

    public Long getUserId() {
        return userId;
    }

    public void setUserId(Long userId) {
        this.userId = userId;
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

    public String getUserAccount() {
        return userAccount;
    }

    public void setUserAccount(String userAccount) {
        this.userAccount = userAccount;
    }

    public Long getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(Long gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getReadStatus() {
        return readStatus;
    }

    public void setReadStatus(Integer readStatus) {
        this.readStatus = readStatus;
    }

    public String getReadStatusDesc() {
        return readStatusDesc;
    }

    public void setReadStatusDesc(String readStatusDesc) {
        this.readStatusDesc = readStatusDesc;
    }

    public Integer getClosed() {
        return closed;
    }

    public void setClosed(Integer closed) {
        this.closed = closed;
    }

    public String getClosedDesc() {
        return closedDesc;
    }

    public void setClosedDesc(String closedDesc) {
        this.closedDesc = closedDesc;
    }

    public Integer getPriority() {
        return priority;
    }

    public void setPriority(Integer priority) {
        this.priority = priority;
    }

    public String getExpireTime() {
        return expireTime;
    }

    public void setExpireTime(String expireTime) {
        this.expireTime = expireTime;
    }

    public String getMsgName() {
        return msgName;
    }

    public void setMsgName(String msgName) {
        this.msgName = msgName;
    }

    public String getMsgTitle() {
        return msgTitle;
    }

    public void setMsgTitle(String msgTitle) {
        this.msgTitle = msgTitle;
    }

    public String getMsgContent() {
        return msgContent;
    }

    public void setMsgContent(String msgContent) {
        this.msgContent = msgContent;
    }

    public String getUrl() {
        return url;
    }

    public void setUrl(String url) {
        this.url = url;
    }

    public Integer getMsgPriority() {
        return msgPriority;
    }

    public void setMsgPriority(Integer msgPriority) {
        this.msgPriority = msgPriority;
    }

    public Integer getAllowClose() {
        return allowClose;
    }

    public void setAllowClose(Integer allowClose) {
        this.allowClose = allowClose;
    }

    public String getAllowCloseDesc() {
        return allowCloseDesc;
    }

    public void setAllowCloseDesc(String allowCloseDesc) {
        this.allowCloseDesc = allowCloseDesc;
    }

    public String getMsgCreatedTime() {
        return msgCreatedTime;
    }

    public void setMsgCreatedTime(String msgCreatedTime) {
        this.msgCreatedTime = msgCreatedTime;
    }

    public String getMsgExpireTime() {
        return msgExpireTime;
    }

    public void setMsgExpireTime(String msgExpireTime) {
        this.msgExpireTime = msgExpireTime;
    }

    public String getUserCreatedTime() {
        return userCreatedTime;
    }

    public void setUserCreatedTime(String userCreatedTime) {
        this.userCreatedTime = userCreatedTime;
    }

    public String getUserUpdatedTime() {
        return userUpdatedTime;
    }

    public void setUserUpdatedTime(String userUpdatedTime) {
        this.userUpdatedTime = userUpdatedTime;
    }

    public String getCreatedDate() {
        return createdDate;
    }

    public void setCreatedDate(String createdDate) {
        this.createdDate = createdDate;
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
    public static DwdCustomerSystemMessageDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerSystemMessageDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdCustomerSystemMessageDetailBean fromJsonObject(JSONObject jsonObject) {
        return jsonObject.toJavaObject(DwdCustomerSystemMessageDetailBean.class);
    }

    @Override
    public String toString() {
        return "DwdCustomerSystemMessageDetailBean{" +
                "id=" + id +
                ", messageId=" + messageId +
                ", userId=" + userId +
                ", userType=" + userType +
                ", userTypeDesc='" + userTypeDesc + '\'' +
                ", userAccount='" + userAccount + '\'' +
                ", gatewayId=" + gatewayId +
                ", readStatus=" + readStatus +
                ", readStatusDesc='" + readStatusDesc + '\'' +
                ", closed=" + closed +
                ", closedDesc='" + closedDesc + '\'' +
                ", priority=" + priority +
                ", expireTime='" + expireTime + '\'' +
                ", msgName='" + msgName + '\'' +
                ", msgTitle='" + msgTitle + '\'' +
                ", msgContent='" + (msgContent != null ? msgContent.substring(0, Math.min(50, msgContent.length())) + "..." : null) + '\'' +
                ", url='" + url + '\'' +
                ", msgPriority=" + msgPriority +
                ", allowClose=" + allowClose +
                ", allowCloseDesc='" + allowCloseDesc + '\'' +
                ", msgCreatedTime='" + msgCreatedTime + '\'' +
                ", msgExpireTime='" + msgExpireTime + '\'' +
                ", userCreatedTime='" + userCreatedTime + '\'' +
                ", userUpdatedTime='" + userUpdatedTime + '\'' +
                ", createdDate='" + createdDate + '\'' +
                '}';
    }
}
