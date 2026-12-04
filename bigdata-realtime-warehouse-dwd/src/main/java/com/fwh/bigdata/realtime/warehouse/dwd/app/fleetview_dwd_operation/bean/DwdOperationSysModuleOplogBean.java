package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DWD 层系统模块操作日志明细 Bean
 * <p>
 * 表名: dwd_operation_sys_module_oplog_si
 * <p>
 * 数据来源:
 * - 主表: ods_hes_rds_system_module_opt_log_si - 系统模块操作日志表
 * <p>
 * 字段转换逻辑:
 * - account_type_desc: CASE WHEN 转换账户类型描述
 * - opt_source_desc: CASE WHEN 转换操作来源描述
 * - type_desc: CASE WHEN 转换日志类型描述
 * - res_result_desc: CASE WHEN 转换操作结果描述
 */
public class DwdOperationSysModuleOplogBean implements Serializable {

    private static final long serialVersionUID = 1L;

    // ==================== 主表字段 (ods_hes_rds_system_module_opt_log_si) ====================

    /** 主键ID */
    private Long id;

    /** 操作ID */
    @JSONField(name = "opt_id")
    private String optId;

    /** 登录名 */
    @JSONField(name = "login_name")
    private String loginName;

    /** 用户名 */
    @JSONField(name = "user_name")
    private String userName;

    /** 邮箱 */
    private String email;

    /** 公司ID */
    @JSONField(name = "company_id")
    private Long companyId;

    /** 网关ID */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 账户类型: 0-APP用户, 1-外部账户, 2-内部账户, 3-厂商子账户, 88-终端用户 */
    @JSONField(name = "account_type")
    private Integer accountType;

    /** 账户类型描述 */
    @JSONField(name = "account_type_desc")
    private String accountTypeDesc;

    /** 操作来源: 1-APP-MQTT, 2-APP-Socket, 3-APP-HTTP, 4-WEB-HTTP */
    @JSONField(name = "opt_source")
    private Integer optSource;

    /** 操作来源描述 */
    @JSONField(name = "opt_source_desc")
    private String optSourceDesc;

    /** 日志类型: 1-系统操作日志, 2-设备操作日志 */
    private Integer type;

    /** 日志类型描述 */
    @JSONField(name = "type_desc")
    private String typeDesc;

    /** 模块名称 */
    @JSONField(name = "module_name")
    private String moduleName;

    /** 子模块名称 */
    @JSONField(name = "module_children_name")
    private String moduleChildrenName;

    /** 操作名称 */
    @JSONField(name = "opt_name")
    private String optName;

    /** 操作结果: -1-进行中, 0-未知, 1-成功, 2-失败 */
    @JSONField(name = "res_result")
    private Integer resResult;

    /** 操作结果描述 */
    @JSONField(name = "res_result_desc")
    private String resResultDesc;

    /** 操作系统版本 */
    @JSONField(name = "opt_system_version")
    private String optSystemVersion;

    /** 软件版本 */
    @JSONField(name = "software_version")
    private String softwareVersion;

    /** 操作设备 */
    @JSONField(name = "opt_device")
    private String optDevice;

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DwdOperationSysModuleOplogBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DwdOperationSysModuleOplogBean fromJson(String json) {
        return JSON.parseObject(json, DwdOperationSysModuleOplogBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DwdOperationSysModuleOplogBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DwdOperationSysModuleOplogBean.class);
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
     * 计算账户类型描述
     * CASE account_type 
     *   WHEN 0 THEN 'APP用户' 
     *   WHEN 1 THEN '外部账户' 
     *   WHEN 2 THEN '内部账户' 
     *   WHEN 3 THEN '厂商子账户' 
     *   WHEN 88 THEN '终端用户' 
     * END
     */
    public void computeAccountTypeDesc() {
        if (this.accountType == null) {
            this.accountTypeDesc = null;
            return;
        }
        switch (this.accountType) {
            case 0: this.accountTypeDesc = "APP用户"; break;
            case 1: this.accountTypeDesc = "外部账户"; break;
            case 2: this.accountTypeDesc = "内部账户"; break;
            case 3: this.accountTypeDesc = "厂商子账户"; break;
            case 88: this.accountTypeDesc = "终端用户"; break;
            default: this.accountTypeDesc = null;
        }
    }

    /**
     * 计算操作来源描述
     * CASE opt_source 
     *   WHEN 1 THEN 'APP-MQTT' 
     *   WHEN 2 THEN 'APP-Socket' 
     *   WHEN 3 THEN 'APP-HTTP' 
     *   WHEN 4 THEN 'WEB-HTTP' 
     * END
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
     * 计算日志类型描述
     * CASE type 
     *   WHEN 1 THEN '系统操作日志' 
     *   WHEN 2 THEN '设备操作日志' 
     * END
     */
    public void computeTypeDesc() {
        if (this.type == null) {
            this.typeDesc = null;
            return;
        }
        switch (this.type) {
            case 1: this.typeDesc = "系统操作日志"; break;
            case 2: this.typeDesc = "设备操作日志"; break;
            default: this.typeDesc = null;
        }
    }

    /**
     * 计算操作结果描述
     * CASE res_result 
     *   WHEN 1 THEN '成功' 
     *   WHEN 2 THEN '失败' 
     *   WHEN -1 THEN '进行中' 
     *   WHEN 0 THEN '未知' 
     * END
     */
    public void computeResResultDesc() {
        if (this.resResult == null) {
            this.resResultDesc = null;
            return;
        }
        switch (this.resResult) {
            case 1: this.resResultDesc = "成功"; break;
            case 2: this.resResultDesc = "失败"; break;
            case -1: this.resResultDesc = "进行中"; break;
            case 0: this.resResultDesc = "未知"; break;
            default: this.resResultDesc = null;
        }
    }

    /**
     * 计算所有派生字段
     */
    public void computeDerivedFields() {
        computeAccountTypeDesc();
        computeOptSourceDesc();
        computeTypeDesc();
        computeResResultDesc();
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getOptId() {
        return optId;
    }

    public void setOptId(String optId) {
        this.optId = optId;
    }

    public String getLoginName() {
        return loginName;
    }

    public void setLoginName(String loginName) {
        this.loginName = loginName;
    }

    public String getUserName() {
        return userName;
    }

    public void setUserName(String userName) {
        this.userName = userName;
    }

    public String getEmail() {
        return email;
    }

    public void setEmail(String email) {
        this.email = email;
    }

    public Long getCompanyId() {
        return companyId;
    }

    public void setCompanyId(Long companyId) {
        this.companyId = companyId;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public Integer getAccountType() {
        return accountType;
    }

    public void setAccountType(Integer accountType) {
        this.accountType = accountType;
    }

    public String getAccountTypeDesc() {
        return accountTypeDesc;
    }

    public void setAccountTypeDesc(String accountTypeDesc) {
        this.accountTypeDesc = accountTypeDesc;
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

    public Integer getType() {
        return type;
    }

    public void setType(Integer type) {
        this.type = type;
    }

    public String getTypeDesc() {
        return typeDesc;
    }

    public void setTypeDesc(String typeDesc) {
        this.typeDesc = typeDesc;
    }

    public String getModuleName() {
        return moduleName;
    }

    public void setModuleName(String moduleName) {
        this.moduleName = moduleName;
    }

    public String getModuleChildrenName() {
        return moduleChildrenName;
    }

    public void setModuleChildrenName(String moduleChildrenName) {
        this.moduleChildrenName = moduleChildrenName;
    }

    public String getOptName() {
        return optName;
    }

    public void setOptName(String optName) {
        this.optName = optName;
    }

    public Integer getResResult() {
        return resResult;
    }

    public void setResResult(Integer resResult) {
        this.resResult = resResult;
    }

    public String getResResultDesc() {
        return resResultDesc;
    }

    public void setResResultDesc(String resResultDesc) {
        this.resResultDesc = resResultDesc;
    }

    public String getOptSystemVersion() {
        return optSystemVersion;
    }

    public void setOptSystemVersion(String optSystemVersion) {
        this.optSystemVersion = optSystemVersion;
    }

    public String getSoftwareVersion() {
        return softwareVersion;
    }

    public void setSoftwareVersion(String softwareVersion) {
        this.softwareVersion = softwareVersion;
    }

    public String getOptDevice() {
        return optDevice;
    }

    public void setOptDevice(String optDevice) {
        this.optDevice = optDevice;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DwdOperationSysModuleOplogBean{" +
                "id=" + id +
                ", optId='" + optId + '\'' +
                ", loginName='" + loginName + '\'' +
                ", userName='" + userName + '\'' +
                ", email='" + email + '\'' +
                ", companyId=" + companyId +
                ", gatewayId='" + gatewayId + '\'' +
                ", accountType=" + accountType +
                ", accountTypeDesc='" + accountTypeDesc + '\'' +
                ", optSource=" + optSource +
                ", optSourceDesc='" + optSourceDesc + '\'' +
                ", type=" + type +
                ", typeDesc='" + typeDesc + '\'' +
                ", moduleName='" + moduleName + '\'' +
                ", moduleChildrenName='" + moduleChildrenName + '\'' +
                ", optName='" + optName + '\'' +
                ", resResult=" + resResult +
                ", resResultDesc='" + resResultDesc + '\'' +
                ", optSystemVersion='" + optSystemVersion + '\'' +
                ", softwareVersion='" + softwareVersion + '\'' +
                ", optDevice='" + optDevice + '\'' +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
