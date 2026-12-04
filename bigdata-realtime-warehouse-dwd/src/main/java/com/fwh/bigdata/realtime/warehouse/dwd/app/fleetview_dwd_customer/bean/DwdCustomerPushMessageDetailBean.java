package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层推送消息明细宽表 Bean
 * <p>
 * 表名: dwd_customer_push_message_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_ter_push_message_user_si (pmu) - 推送消息用户关联表
 * - 维度表: ods_hes_rds_ter_push_message_si (pm) - 推送消息表 [维度查询]
 * - 维度表: ods_hes_rds_ter_user_si (u) - 用户表 [维度查询]
 * - 维度表: ods_hes_rds_iot_gateway_si (g) - 设备表 [维度查询]
 * - 维度表: ods_hes_rds_iot_event_classification_si (ec) - 事件分类表 [广播流]
 */
public class DwdCustomerPushMessageDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 关联表主键和状态 (push_message_user) ====================

    /** 主键ID */
    private Long id;

    /** 推送消息ID */
    @JSONField(name = "push_message_id")
    private Long pushMessageId;

    /** 用户ID */
    @JSONField(name = "user_id")
    private Long userId;

    /** 用户账号 (来自 ter_user) */
    @JSONField(name = "user_account")
    private String userAccount;

    /** 管理用户ID */
    @JSONField(name = "manage_user_id")
    private Long manageUserId;

    /** 阅读状态: 0-未读, 1-已读 */
    @JSONField(name = "read_status")
    private Integer readStatus;

    /** 阅读状态描述 */
    @JSONField(name = "read_status_desc")
    private String readStatusDesc;

    /** 发送状态: 0-未发送, 1-已发送, 2-发送失败 */
    @JSONField(name = "send_status")
    private Integer sendStatus;

    /** 发送状态描述 */
    @JSONField(name = "send_status_desc")
    private String sendStatusDesc;

    /** 消息类型: 1-告警, 2-后台推送 */
    @JSONField(name = "msg_type")
    private Integer msgType;

    /** 消息类型描述 */
    @JSONField(name = "msg_type_desc")
    private String msgTypeDesc;

    // ==================== 消息内容字段 (push_message) ====================

    /** 消息标题 (截取前500字符) */
    private String title;

    /** 消息内容 */
    private String content;

    /** 通知内容 */
    private String notice;

    /** 事件码 */
    private String event;

    /** 告警码 */
    @JSONField(name = "alarm_code")
    private String alarmCode;

    /** 发送方式: 0-立即发送, 1-定时发送 */
    @JSONField(name = "send_mode")
    private Integer sendMode;

    /** 发送方式描述 */
    @JSONField(name = "send_mode_desc")
    private String sendModeDesc;

    /** 接收方式: 0-按区域, 1-按用户 */
    @JSONField(name = "receive_mode")
    private Integer receiveMode;

    /** 接收方式描述 */
    @JSONField(name = "receive_mode_desc")
    private String receiveModeDesc;

    /** 推送类型: 1-终端用户, 2-安装商 */
    @JSONField(name = "push_type")
    private Integer pushType;

    /** 推送类型描述 */
    @JSONField(name = "push_type_desc")
    private String pushTypeDesc;

    /** 消息在线类型: 0-在线, 1-离线 */
    @JSONField(name = "msg_online_type")
    private Integer msgOnlineType;

    /** 消息在线类型描述 */
    @JSONField(name = "msg_online_type_desc")
    private String msgOnlineTypeDesc;

    // ==================== 设备信息字段 (iot_gateway) ====================

    /** 设备ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 安装商ID */
    @JSONField(name = "installer_id")
    private Integer installerId;

    /** 安装商名称 */
    @JSONField(name = "installer_name")
    private String installerName;

    // ==================== 事件分类字段 (event_classification) ====================

    /** 事件分类ID */
    @JSONField(name = "event_classification_id")
    private Long eventClassificationId;

    /** 事件分类中文名 */
    @JSONField(name = "event_classification_zh")
    private String eventClassificationZh;

    /** 事件分类英文名 */
    @JSONField(name = "event_classification_en")
    private String eventClassificationEn;

    // ==================== 地理位置字段 (push_message) ====================

    /** 国家列表 */
    private String countrys;

    /** 省份列表 */
    private String provinces;

    /** 城市列表 */
    private String citys;

    // ==================== 时间字段 ====================

    /** 创建时间 */
    @JSONField(name = "creation_time")
    private String creationTime;

    /** 开始时间 */
    @JSONField(name = "start_time")
    private String startTime;

    /** 创建日期 */
    @JSONField(name = "creation_date")
    private String creationDate;

    // ==================== 构造方法 ====================

    public DwdCustomerPushMessageDetailBean() {}

    // ==================== JSON 转换方法 ====================

    public static DwdCustomerPushMessageDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdCustomerPushMessageDetailBean.class);
    }

    public static DwdCustomerPushMessageDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdCustomerPushMessageDetailBean.class);
    }

    public String toJson() {
        return JSON.toJSONString(this);
    }

    public JSONObject toJsonObject() {
        return (JSONObject) JSON.toJSON(this);
    }

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算阅读状态描述
     * CASE read_status WHEN 0 THEN '未读' WHEN 1 THEN '已读' END
     */
    public void computeReadStatusDesc() {
        if (this.readStatus == null) {
            this.readStatusDesc = "状态" + this.readStatus;
            return;
        }
        switch (this.readStatus) {
            case 0: this.readStatusDesc = "未读"; break;
            case 1: this.readStatusDesc = "已读"; break;
            default: this.readStatusDesc = "状态" + this.readStatus;
        }
    }

    /**
     * 计算发送状态描述
     * CASE status WHEN 0 THEN '未发送' WHEN 1 THEN '已发送' WHEN 2 THEN '发送失败' END
     */
    public void computeSendStatusDesc() {
        if (this.sendStatus == null) {
            this.sendStatusDesc = "状态" + this.sendStatus;
            return;
        }
        switch (this.sendStatus) {
            case 0: this.sendStatusDesc = "未发送"; break;
            case 1: this.sendStatusDesc = "已发送"; break;
            case 2: this.sendStatusDesc = "发送失败"; break;
            default: this.sendStatusDesc = "状态" + this.sendStatus;
        }
    }

    /**
     * 计算消息类型描述
     * CASE type WHEN 1 THEN '告警' WHEN 2 THEN '后台推送' END
     */
    public void computeMsgTypeDesc() {
        if (this.msgType == null) {
            this.msgTypeDesc = "类型" + this.msgType;
            return;
        }
        switch (this.msgType) {
            case 1: this.msgTypeDesc = "告警"; break;
            case 2: this.msgTypeDesc = "后台推送"; break;
            default: this.msgTypeDesc = "类型" + this.msgType;
        }
    }

    /**
     * 计算发送方式描述
     * CASE send_mode WHEN 0 THEN '立即发送' WHEN 1 THEN '定时发送' END
     */
    public void computeSendModeDesc() {
        if (this.sendMode == null) {
            this.sendModeDesc = "方式" + this.sendMode;
            return;
        }
        switch (this.sendMode) {
            case 0: this.sendModeDesc = "立即发送"; break;
            case 1: this.sendModeDesc = "定时发送"; break;
            default: this.sendModeDesc = "方式" + this.sendMode;
        }
    }

    /**
     * 计算接收方式描述
     * CASE receive_mode WHEN 0 THEN '按区域' WHEN 1 THEN '按用户' END
     */
    public void computeReceiveModeDesc() {
        if (this.receiveMode == null) {
            this.receiveModeDesc = "方式" + this.receiveMode;
            return;
        }
        switch (this.receiveMode) {
            case 0: this.receiveModeDesc = "按区域"; break;
            case 1: this.receiveModeDesc = "按用户"; break;
            default: this.receiveModeDesc = "方式" + this.receiveMode;
        }
    }

    /**
     * 计算推送类型描述
     * CASE push_type WHEN 1 THEN '终端用户' WHEN 2 THEN '安装商' END
     */
    public void computePushTypeDesc() {
        if (this.pushType == null) {
            this.pushTypeDesc = "类型" + this.pushType;
            return;
        }
        switch (this.pushType) {
            case 1: this.pushTypeDesc = "终端用户"; break;
            case 2: this.pushTypeDesc = "安装商"; break;
            default: this.pushTypeDesc = "类型" + this.pushType;
        }
    }

    /**
     * 计算消息在线类型描述
     * CASE msg_type WHEN 0 THEN '在线' WHEN 1 THEN '离线' END
     */
    public void computeMsgOnlineTypeDesc() {
        if (this.msgOnlineType == null) {
            this.msgOnlineTypeDesc = "类型" + this.msgOnlineType;
            return;
        }
        switch (this.msgOnlineType) {
            case 0: this.msgOnlineTypeDesc = "在线"; break;
            case 1: this.msgOnlineTypeDesc = "离线"; break;
            default: this.msgOnlineTypeDesc = "类型" + this.msgOnlineType;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeReadStatusDesc();
        computeSendStatusDesc();
        computeMsgTypeDesc();
        computeSendModeDesc();
        computeReceiveModeDesc();
        computePushTypeDesc();
        computeMsgOnlineTypeDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Long getPushMessageId() {
        return pushMessageId;
    }

    public void setPushMessageId(Long pushMessageId) {
        this.pushMessageId = pushMessageId;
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

    public Long getManageUserId() {
        return manageUserId;
    }

    public void setManageUserId(Long manageUserId) {
        this.manageUserId = manageUserId;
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

    public Integer getSendStatus() {
        return sendStatus;
    }

    public void setSendStatus(Integer sendStatus) {
        this.sendStatus = sendStatus;
    }

    public String getSendStatusDesc() {
        return sendStatusDesc;
    }

    public void setSendStatusDesc(String sendStatusDesc) {
        this.sendStatusDesc = sendStatusDesc;
    }

    public Integer getMsgType() {
        return msgType;
    }

    public void setMsgType(Integer msgType) {
        this.msgType = msgType;
    }

    public String getMsgTypeDesc() {
        return msgTypeDesc;
    }

    public void setMsgTypeDesc(String msgTypeDesc) {
        this.msgTypeDesc = msgTypeDesc;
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

    public String getNotice() {
        return notice;
    }

    public void setNotice(String notice) {
        this.notice = notice;
    }

    public String getEvent() {
        return event;
    }

    public void setEvent(String event) {
        this.event = event;
    }

    public String getAlarmCode() {
        return alarmCode;
    }

    public void setAlarmCode(String alarmCode) {
        this.alarmCode = alarmCode;
    }

    public Integer getSendMode() {
        return sendMode;
    }

    public void setSendMode(Integer sendMode) {
        this.sendMode = sendMode;
    }

    public String getSendModeDesc() {
        return sendModeDesc;
    }

    public void setSendModeDesc(String sendModeDesc) {
        this.sendModeDesc = sendModeDesc;
    }

    public Integer getReceiveMode() {
        return receiveMode;
    }

    public void setReceiveMode(Integer receiveMode) {
        this.receiveMode = receiveMode;
    }

    public String getReceiveModeDesc() {
        return receiveModeDesc;
    }

    public void setReceiveModeDesc(String receiveModeDesc) {
        this.receiveModeDesc = receiveModeDesc;
    }

    public Integer getPushType() {
        return pushType;
    }

    public void setPushType(Integer pushType) {
        this.pushType = pushType;
    }

    public String getPushTypeDesc() {
        return pushTypeDesc;
    }

    public void setPushTypeDesc(String pushTypeDesc) {
        this.pushTypeDesc = pushTypeDesc;
    }

    public Integer getMsgOnlineType() {
        return msgOnlineType;
    }

    public void setMsgOnlineType(Integer msgOnlineType) {
        this.msgOnlineType = msgOnlineType;
    }

    public String getMsgOnlineTypeDesc() {
        return msgOnlineTypeDesc;
    }

    public void setMsgOnlineTypeDesc(String msgOnlineTypeDesc) {
        this.msgOnlineTypeDesc = msgOnlineTypeDesc;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getInstallerId() {
        return installerId;
    }

    public void setInstallerId(Integer installerId) {
        this.installerId = installerId;
    }

    public String getInstallerName() {
        return installerName;
    }

    public void setInstallerName(String installerName) {
        this.installerName = installerName;
    }

    public Long getEventClassificationId() {
        return eventClassificationId;
    }

    public void setEventClassificationId(Long eventClassificationId) {
        this.eventClassificationId = eventClassificationId;
    }

    public String getEventClassificationZh() {
        return eventClassificationZh;
    }

    public void setEventClassificationZh(String eventClassificationZh) {
        this.eventClassificationZh = eventClassificationZh;
    }

    public String getEventClassificationEn() {
        return eventClassificationEn;
    }

    public void setEventClassificationEn(String eventClassificationEn) {
        this.eventClassificationEn = eventClassificationEn;
    }

    public String getCountrys() {
        return countrys;
    }

    public void setCountrys(String countrys) {
        this.countrys = countrys;
    }

    public String getProvinces() {
        return provinces;
    }

    public void setProvinces(String provinces) {
        this.provinces = provinces;
    }

    public String getCitys() {
        return citys;
    }

    public void setCitys(String citys) {
        this.citys = citys;
    }

    public String getCreationTime() {
        return creationTime;
    }

    public void setCreationTime(String creationTime) {
        this.creationTime = creationTime;
    }

    public String getStartTime() {
        return startTime;
    }

    public void setStartTime(String startTime) {
        this.startTime = startTime;
    }

    public String getCreationDate() {
        return creationDate;
    }

    public void setCreationDate(String creationDate) {
        this.creationDate = creationDate;
    }

    @Override
    public String toString() {
        return "DwdCustomerPushMessageDetailBean{" +
                "id=" + id +
                ", pushMessageId=" + pushMessageId +
                ", userId=" + userId +
                ", userAccount='" + userAccount + '\'' +
                ", manageUserId=" + manageUserId +
                ", readStatus=" + readStatus +
                ", readStatusDesc='" + readStatusDesc + '\'' +
                ", sendStatus=" + sendStatus +
                ", sendStatusDesc='" + sendStatusDesc + '\'' +
                ", msgType=" + msgType +
                ", msgTypeDesc='" + msgTypeDesc + '\'' +
                ", title='" + title + '\'' +
                ", content='" + content + '\'' +
                ", notice='" + notice + '\'' +
                ", event='" + event + '\'' +
                ", alarmCode='" + alarmCode + '\'' +
                ", sendMode=" + sendMode +
                ", sendModeDesc='" + sendModeDesc + '\'' +
                ", receiveMode=" + receiveMode +
                ", receiveModeDesc='" + receiveModeDesc + '\'' +
                ", pushType=" + pushType +
                ", pushTypeDesc='" + pushTypeDesc + '\'' +
                ", msgOnlineType=" + msgOnlineType +
                ", msgOnlineTypeDesc='" + msgOnlineTypeDesc + '\'' +
                ", gatewayId=" + gatewayId +
                ", installerId=" + installerId +
                ", installerName='" + installerName + '\'' +
                ", eventClassificationId=" + eventClassificationId +
                ", eventClassificationZh='" + eventClassificationZh + '\'' +
                ", eventClassificationEn='" + eventClassificationEn + '\'' +
                ", countrys='" + countrys + '\'' +
                ", provinces='" + provinces + '\'' +
                ", citys='" + citys + '\'' +
                ", creationTime='" + creationTime + '\'' +
                ", startTime='" + startTime + '\'' +
                ", creationDate='" + creationDate + '\'' +
                '}';
    }
}
