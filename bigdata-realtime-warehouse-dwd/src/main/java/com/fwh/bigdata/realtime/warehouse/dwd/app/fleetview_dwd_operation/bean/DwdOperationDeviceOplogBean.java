package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层设备操作日志明细 Bean
 * <p>
 * 表名: dwd_operation_device_oplog_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_operation_log_si - 设备操作日志表
 * <p>
 * 字段转换逻辑:
 * - equip_type_desc: CASE WHEN 转换设备类型描述
 * - opt_records_type_desc: CASE WHEN 转换操作记录类型描述
 * - opt_source_desc: CASE WHEN 转换操作来源描述
 * - result_desc: CASE WHEN 转换操作结果描述
 */
public class DwdOperationDeviceOplogBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主表字段 (ods_hes_rds_operation_log_si) ====================

    /** 主键ID */
    private Long id;

    /** 用户ID */
    @JSONField(name = "user_id")
    private Long userId;

    /** 操作账号 */
    @JSONField(name = "opt_account")
    private String optAccount;

    /** 设备ID */
    @JSONField(name = "device_id")
    private String deviceId;

    /** 设备类型: 0-未选择, 1-FWH, 2-sunnova */
    @JSONField(name = "equip_type")
    private Integer equipType;

    /** 设备类型描述 */
    @JSONField(name = "equip_type_desc")
    private String equipTypeDesc;

    /** 操作记录类型: 0-未知, 1-修改或删除站点, 2-编辑设备信息, ... */
    @JSONField(name = "opt_records_type")
    private Integer optRecordsType;

    /** 操作记录类型描述 */
    @JSONField(name = "opt_records_type_desc")
    private String optRecordsTypeDesc;

    /** 操作来源: 1-APP-MQTT, 2-APP-Socket, 3-APP-HTTP, 4-WEB-HTTP */
    @JSONField(name = "opt_source")
    private Integer optSource;

    /** 操作来源描述 */
    @JSONField(name = "opt_source_desc")
    private String optSourceDesc;

    /** IP地址 */
    private String ip;

    /** 操作结果: -1-进行中, 0-失败, 1-成功 */
    private Integer result;

    /** 操作结果描述 */
    @JSONField(name = "result_desc")
    private String resultDesc;

    /** 分销商ID */
    @JSONField(name = "distributor_id")
    private Long distributorId;

    /** 安装商ID */
    @JSONField(name = "installer_id")
    private Long installerId;

    /** 软件版本 */
    @JSONField(name = "software_version")
    private String softwareVersion;

    /** 操作时间 */
    @JSONField(name = "opt_time")
    private String optTime;

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DwdOperationDeviceOplogBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdOperationDeviceOplogBean fromJson(String json) {
        return JSON.parseObject(json, DwdOperationDeviceOplogBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdOperationDeviceOplogBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdOperationDeviceOplogBean.class);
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
     * 计算设备类型描述
     * CASE equip_type WHEN 0 THEN '未选择' WHEN 1 THEN 'FWH' WHEN 2 THEN 'sunnova' END
     */
    public void computeEquipTypeDesc() {
        if (this.equipType == null) {
            this.equipTypeDesc = null;
            return;
        }
        switch (this.equipType) {
            case 0: this.equipTypeDesc = "未选择"; break;
            case 1: this.equipTypeDesc = "FWH"; break;
            case 2: this.equipTypeDesc = "sunnova"; break;
            default: this.equipTypeDesc = null;
        }
    }

    /**
     * 计算操作记录类型描述
     * CASE opt_records_type 
     *   WHEN 0 THEN '未知' WHEN 1 THEN '修改或删除站点' WHEN 2 THEN '编辑设备信息'
     *   WHEN 3 THEN '设置能源管理参数' WHEN 4 THEN '设置TOU参数' WHEN 5 THEN '设置aPower开关'
     *   WHEN 6 THEN '设置智能电路' WHEN 7 THEN '设置电网事件' WHEN 8 THEN '查询升级记录列表'
     *   WHEN 9 THEN '设置电网参数' WHEN 10 THEN '设置电网互连合规' WHEN 11 THEN '调试参数'
     *   ELSE CONCAT('类型', opt_records_type) END
     */
    public void computeOptRecordsTypeDesc() {
        if (this.optRecordsType == null) {
            this.optRecordsTypeDesc = null;
            return;
        }
        switch (this.optRecordsType) {
            case 0: this.optRecordsTypeDesc = "未知"; break;
            case 1: this.optRecordsTypeDesc = "修改或删除站点"; break;
            case 2: this.optRecordsTypeDesc = "编辑设备信息"; break;
            case 3: this.optRecordsTypeDesc = "设置能源管理参数"; break;
            case 4: this.optRecordsTypeDesc = "设置TOU参数"; break;
            case 5: this.optRecordsTypeDesc = "设置aPower开关"; break;
            case 6: this.optRecordsTypeDesc = "设置智能电路"; break;
            case 7: this.optRecordsTypeDesc = "设置电网事件"; break;
            case 8: this.optRecordsTypeDesc = "查询升级记录列表"; break;
            case 9: this.optRecordsTypeDesc = "设置电网参数"; break;
            case 10: this.optRecordsTypeDesc = "设置电网互连合规"; break;
            case 11: this.optRecordsTypeDesc = "调试参数"; break;
            default: this.optRecordsTypeDesc = "类型" + this.optRecordsType;
        }
    }

    /**
     * 计算操作来源描述
     * CASE opt_source WHEN 1 THEN 'APP-MQTT' WHEN 2 THEN 'APP-Socket' WHEN 3 THEN 'APP-HTTP' WHEN 4 THEN 'WEB-HTTP' END
     */
    public void computeOptSourceDesc() {
        if (this.optSource == null) {
            this.optSourceDesc = null;
            return;
        }
        switch (this.optSource) {
            case 1: this.optSourceDesc = "APP-MQTT"; break;
            case 2: this.optSourceDesc = "APP-Socket"; break;
            case 3: this.optSourceDesc = "APP-HTTP"; break;
            case 4: this.optSourceDesc = "WEB-HTTP"; break;
            default: this.optSourceDesc = null;
        }
    }

    /**
     * 计算操作结果描述
     * CASE result WHEN 0 THEN '失败' WHEN 1 THEN '成功' WHEN -1 THEN '进行中' END
     */
    public void computeResultDesc() {
        if (this.result == null) {
            this.resultDesc = null;
            return;
        }
        switch (this.result) {
            case 0: this.resultDesc = "失败"; break;
            case 1: this.resultDesc = "成功"; break;
            case -1: this.resultDesc = "进行中"; break;
            default: this.resultDesc = null;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeEquipTypeDesc();
        computeOptRecordsTypeDesc();
        computeOptSourceDesc();
        computeResultDesc();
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

    public String getOptAccount() {
        return optAccount;
    }

    public void setOptAccount(String optAccount) {
        this.optAccount = optAccount;
    }

    public String getDeviceId() {
        return deviceId;
    }

    public void setDeviceId(String deviceId) {
        this.deviceId = deviceId;
    }

    public Integer getEquipType() {
        return equipType;
    }

    public void setEquipType(Integer equipType) {
        this.equipType = equipType;
    }

    public String getEquipTypeDesc() {
        return equipTypeDesc;
    }

    public void setEquipTypeDesc(String equipTypeDesc) {
        this.equipTypeDesc = equipTypeDesc;
    }

    public Integer getOptRecordsType() {
        return optRecordsType;
    }

    public void setOptRecordsType(Integer optRecordsType) {
        this.optRecordsType = optRecordsType;
    }

    public String getOptRecordsTypeDesc() {
        return optRecordsTypeDesc;
    }

    public void setOptRecordsTypeDesc(String optRecordsTypeDesc) {
        this.optRecordsTypeDesc = optRecordsTypeDesc;
    }

    public Integer getOptSource() {
        return optSource;
    }

    public void setOptSource(Integer optSource) {
        this.optSource = optSource;
    }

    public String getOptSourceDesc() {
        return optSourceDesc;
    }

    public void setOptSourceDesc(String optSourceDesc) {
        this.optSourceDesc = optSourceDesc;
    }

    public String getIp() {
        return ip;
    }

    public void setIp(String ip) {
        this.ip = ip;
    }

    public Integer getResult() {
        return result;
    }

    public void setResult(Integer result) {
        this.result = result;
    }

    public String getResultDesc() {
        return resultDesc;
    }

    public void setResultDesc(String resultDesc) {
        this.resultDesc = resultDesc;
    }

    public Long getDistributorId() {
        return distributorId;
    }

    public void setDistributorId(Long distributorId) {
        this.distributorId = distributorId;
    }

    public Long getInstallerId() {
        return installerId;
    }

    public void setInstallerId(Long installerId) {
        this.installerId = installerId;
    }

    public String getSoftwareVersion() {
        return softwareVersion;
    }

    public void setSoftwareVersion(String softwareVersion) {
        this.softwareVersion = softwareVersion;
    }

    public String getOptTime() {
        return optTime;
    }

    public void setOptTime(String optTime) {
        this.optTime = optTime;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DwdOperationDeviceOplogBean{" +
                "id=" + id +
                ", userId=" + userId +
                ", optAccount='" + optAccount + '\'' +
                ", deviceId='" + deviceId + '\'' +
                ", equipType=" + equipType +
                ", equipTypeDesc='" + equipTypeDesc + '\'' +
                ", optRecordsType=" + optRecordsType +
                ", optRecordsTypeDesc='" + optRecordsTypeDesc + '\'' +
                ", optSource=" + optSource +
                ", optSourceDesc='" + optSourceDesc + '\'' +
                ", ip='" + ip + '\'' +
                ", result=" + result +
                ", resultDesc='" + resultDesc + '\'' +
                ", distributorId=" + distributorId +
                ", installerId=" + installerId +
                ", softwareVersion='" + softwareVersion + '\'' +
                ", optTime='" + optTime + '\'' +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
