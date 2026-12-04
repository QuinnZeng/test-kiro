package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * 错误码字典维度表 Bean (用于广播流)
 * <p>
 * 表名: ods_hes_rds_error_code_dic_si
 * <p>
 * 广播流策略: 数据量 < 10K，适合全量加载到内存
 */
public class DimErrorCodeBean implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 错误码 */
    @JSONField(name = "err_code")
    private String errCode;

    /** 错误类型: 1-固件升级错误码 */
    private Integer type;

    /** 错误描述(中文) */
    @JSONField(name = "err_msg_zh")
    private String errMsgZh;

    /** 错误描述(英文) */
    @JSONField(name = "err_msg_en")
    private String errMsgEn;

    // ==================== 构造方法 ====================

    public DimErrorCodeBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DimErrorCodeBean fromJson(String json) {
        return JSON.parseObject(json, DimErrorCodeBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DimErrorCodeBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DimErrorCodeBean.class);
    }

    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return JSON.toJSONString(this);
    }

    /**
     * 生成缓存 key (err_code + type 组合，因为 JOIN 条件包含 type = 1)
     */
    public String getCacheKey() {
        return errCode + "_" + type;
    }

    /**
     * 静态方法生成缓存 key
     */
    public static String buildCacheKey(String errCode, Integer type) {
        return errCode + "_" + type;
    }

    // ==================== Getter/Setter ====================

    public String getErrCode() {
        return errCode;
    }

    public void setErrCode(String errCode) {
        this.errCode = errCode;
    }

    public Integer getType() {
        return type;
    }

    public void setType(Integer type) {
        this.type = type;
    }

    public String getErrMsgZh() {
        return errMsgZh;
    }

    public void setErrMsgZh(String errMsgZh) {
        this.errMsgZh = errMsgZh;
    }

    public String getErrMsgEn() {
        return errMsgEn;
    }

    public void setErrMsgEn(String errMsgEn) {
        this.errMsgEn = errMsgEn;
    }

    @Override
    public String toString() {
        return "DimErrorCodeBean{" +
                "errCode='" + errCode + '\'' +
                ", type=" + type +
                ", errMsgZh='" + errMsgZh + '\'' +
                ", errMsgEn='" + errMsgEn + '\'' +
                '}';
    }
}
