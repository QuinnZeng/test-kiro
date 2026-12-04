package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层运营告警配置明细 Bean
 * <p>
 * 表名: dwd_operation_alarm_config_detail_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_iot_alarm_si (a) - 告警配置表
 * <p>
 * 业务说明:
 * - 该表存储告警配置的明细信息
 * - 包含告警类型、审核状态、启用状态的枚举翻译
 * - 用于运营侧的告警配置查询与分析
 */
public class DwdOperationAlarmConfigDetailBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主键与基础信息 ====================

    /** 主键ID */
    private Long id;

    /** 告警编码 */
    @JSONField(name = "alarm_code")
    private String alarmCode;

    /** 告警名称(中文) */
    @JSONField(name = "alarm_name_zh")
    private String alarmNameZh;

    /** 告警名称(英文) */
    @JSONField(name = "alarm_name_en")
    private String alarmNameEn;

    /** 通用告警编码 */
    @JSONField(name = "common_alarm_code")
    private String commonAlarmCode;

    /** 告警等级 */
    @JSONField(name = "alarm_level")
    private Integer alarmLevel;

    // ==================== 告警类型 ====================

    /** 告警类型: 1-系统告警, 2-EMS告警, 3-从DSP告警, 4-PE告警, 5-BMS告警, 6-Ahub告警, 7-MPPT告警, 8-其他告警 */
    @JSONField(name = "alarm_type")
    private Integer alarmType;

    /** 告警类型描述 */
    @JSONField(name = "alarm_type_desc")
    private String alarmTypeDesc;

    // ==================== 审核状态 ====================

    /** 审核状态: 1-草稿, 2-待审核, 3-已通过, 4-已退回 */
    @JSONField(name = "approval_status")
    private Integer approvalStatus;

    /** 审核状态描述 */
    @JSONField(name = "approval_status_desc")
    private String approvalStatusDesc;

    // ==================== 启用状态 ====================

    /** 启用状态: 1-启用, 2-禁用 */
    @JSONField(name = "enable_status")
    private Integer enableStatus;

    /** 启用状态描述 */
    @JSONField(name = "enable_status_desc")
    private String enableStatusDesc;

    // ==================== 维度信息 ====================

    /** 国家ID */
    @JSONField(name = "country_id")
    private Long countryId;

    /** 系统硬件版本 */
    @JSONField(name = "sys_hd_version")
    private String sysHdVersion;

    /** 角色范围 */
    @JSONField(name = "role_scope")
    private String roleScope;

    // ==================== 责任人信息 ====================

    /** 研发责任人 */
    @JSONField(name = "development_user_name")
    private String developmentUserName;

    /** 服务责任人 */
    @JSONField(name = "service_user_name")
    private String serviceUserName;

    /** 审核人 */
    @JSONField(name = "approval_user_name")
    private String approvalUserName;

    // ==================== 时间字段 ====================

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    /** 更新时间 */
    @JSONField(name = "update_time")
    private String updateTime;

    // ==================== 构造方法 ====================

    public DwdOperationAlarmConfigDetailBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdOperationAlarmConfigDetailBean fromJson(String json) {
        return JSON.parseObject(json, DwdOperationAlarmConfigDetailBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdOperationAlarmConfigDetailBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdOperationAlarmConfigDetailBean.class);
    }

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

    // ==================== 派生字段计算方法 ====================

    /**
     * 计算告警类型描述
     * <p>
     * 枚举映射:
     * 1-系统告警, 2-EMS告警, 3-从DSP告警, 4-PE告警, 5-BMS告警, 6-Ahub告警, 7-MPPT告警, 8-其他告警
     */
    public void computeAlarmTypeDesc() {
        if (this.alarmType == null) {
            this.alarmTypeDesc = "未知";
            return;
        }
        switch (this.alarmType) {
            case 1: this.alarmTypeDesc = "系统告警"; break;
            case 2: this.alarmTypeDesc = "EMS告警"; break;
            case 3: this.alarmTypeDesc = "从DSP告警"; break;
            case 4: this.alarmTypeDesc = "PE告警"; break;
            case 5: this.alarmTypeDesc = "BMS告警"; break;
            case 6: this.alarmTypeDesc = "Ahub告警"; break;
            case 7: this.alarmTypeDesc = "MPPT告警"; break;
            case 8: this.alarmTypeDesc = "其他告警"; break;
            default: this.alarmTypeDesc = "类型" + this.alarmType;
        }
    }

    /**
     * 计算审核状态描述
     * <p>
     * 枚举映射:
     * 1-草稿, 2-待审核, 3-已通过, 4-已退回
     */
    public void computeApprovalStatusDesc() {
        if (this.approvalStatus == null) {
            this.approvalStatusDesc = "未知";
            return;
        }
        switch (this.approvalStatus) {
            case 1: this.approvalStatusDesc = "草稿"; break;
            case 2: this.approvalStatusDesc = "待审核"; break;
            case 3: this.approvalStatusDesc = "已通过"; break;
            case 4: this.approvalStatusDesc = "已退回"; break;
            default: this.approvalStatusDesc = "状态" + this.approvalStatus;
        }
    }

    /**
     * 计算启用状态描述
     * <p>
     * 枚举映射:
     * 1-启用, 2-禁用
     */
    public void computeEnableStatusDesc() {
        if (this.enableStatus == null) {
            this.enableStatusDesc = "未知";
            return;
        }
        switch (this.enableStatus) {
            case 1: this.enableStatusDesc = "启用"; break;
            case 2: this.enableStatusDesc = "禁用"; break;
            default: this.enableStatusDesc = "状态" + this.enableStatus;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeAlarmTypeDesc();
        computeApprovalStatusDesc();
        computeEnableStatusDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getAlarmCode() {
        return alarmCode;
    }

    public void setAlarmCode(String alarmCode) {
        this.alarmCode = alarmCode;
    }

    public String getAlarmNameZh() {
        return alarmNameZh;
    }

    public void setAlarmNameZh(String alarmNameZh) {
        this.alarmNameZh = alarmNameZh;
    }

    public String getAlarmNameEn() {
        return alarmNameEn;
    }

    public void setAlarmNameEn(String alarmNameEn) {
        this.alarmNameEn = alarmNameEn;
    }

    public String getCommonAlarmCode() {
        return commonAlarmCode;
    }

    public void setCommonAlarmCode(String commonAlarmCode) {
        this.commonAlarmCode = commonAlarmCode;
    }

    public Integer getAlarmLevel() {
        return alarmLevel;
    }

    public void setAlarmLevel(Integer alarmLevel) {
        this.alarmLevel = alarmLevel;
    }

    public Integer getAlarmType() {
        return alarmType;
    }

    public void setAlarmType(Integer alarmType) {
        this.alarmType = alarmType;
    }

    public String getAlarmTypeDesc() {
        return alarmTypeDesc;
    }

    public void setAlarmTypeDesc(String alarmTypeDesc) {
        this.alarmTypeDesc = alarmTypeDesc;
    }

    public Integer getApprovalStatus() {
        return approvalStatus;
    }

    public void setApprovalStatus(Integer approvalStatus) {
        this.approvalStatus = approvalStatus;
    }

    public String getApprovalStatusDesc() {
        return approvalStatusDesc;
    }

    public void setApprovalStatusDesc(String approvalStatusDesc) {
        this.approvalStatusDesc = approvalStatusDesc;
    }

    public Integer getEnableStatus() {
        return enableStatus;
    }

    public void setEnableStatus(Integer enableStatus) {
        this.enableStatus = enableStatus;
    }

    public String getEnableStatusDesc() {
        return enableStatusDesc;
    }

    public void setEnableStatusDesc(String enableStatusDesc) {
        this.enableStatusDesc = enableStatusDesc;
    }

    public Long getCountryId() {
        return countryId;
    }

    public void setCountryId(Long countryId) {
        this.countryId = countryId;
    }

    public String getSysHdVersion() {
        return sysHdVersion;
    }

    public void setSysHdVersion(String sysHdVersion) {
        this.sysHdVersion = sysHdVersion;
    }

    public String getRoleScope() {
        return roleScope;
    }

    public void setRoleScope(String roleScope) {
        this.roleScope = roleScope;
    }

    public String getDevelopmentUserName() {
        return developmentUserName;
    }

    public void setDevelopmentUserName(String developmentUserName) {
        this.developmentUserName = developmentUserName;
    }

    public String getServiceUserName() {
        return serviceUserName;
    }

    public void setServiceUserName(String serviceUserName) {
        this.serviceUserName = serviceUserName;
    }

    public String getApprovalUserName() {
        return approvalUserName;
    }

    public void setApprovalUserName(String approvalUserName) {
        this.approvalUserName = approvalUserName;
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
        return "DwdOperationAlarmConfigDetailBean{" +
                "id=" + id +
                ", alarmCode='" + alarmCode + '\'' +
                ", alarmNameZh='" + alarmNameZh + '\'' +
                ", alarmNameEn='" + alarmNameEn + '\'' +
                ", commonAlarmCode='" + commonAlarmCode + '\'' +
                ", alarmLevel=" + alarmLevel +
                ", alarmType=" + alarmType +
                ", alarmTypeDesc='" + alarmTypeDesc + '\'' +
                ", approvalStatus=" + approvalStatus +
                ", approvalStatusDesc='" + approvalStatusDesc + '\'' +
                ", enableStatus=" + enableStatus +
                ", enableStatusDesc='" + enableStatusDesc + '\'' +
                ", countryId=" + countryId +
                ", sysHdVersion='" + sysHdVersion + '\'' +
                ", roleScope='" + roleScope + '\'' +
                ", developmentUserName='" + developmentUserName + '\'' +
                ", serviceUserName='" + serviceUserName + '\'' +
                ", approvalUserName='" + approvalUserName + '\'' +
                ", createTime='" + createTime + '\'' +
                ", updateTime='" + updateTime + '\'' +
                '}';
    }
}
