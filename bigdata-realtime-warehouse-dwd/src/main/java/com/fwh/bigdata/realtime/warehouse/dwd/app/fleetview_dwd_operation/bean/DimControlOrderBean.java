package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * 控制工单主表维度 Bean (用于广播流)
 * <p>
 * 表名: ods_hes_rds_iot_control_order_si
 * <p>
 * 广播流策略: 数据量 < 10K，适合全量加载到内存
 * <p>
 * JOIN 条件: d.order_id = o.id
 */
public class DimControlOrderBean implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 工单ID (主键，用于 JOIN) - VARCHAR(32) 类型，如 KZ20210907105845075 */
    private String id;

    /** 公司ID */
    @JSONField(name = "company_id")
    private Long companyId;

    /** 工单状态 */
    private Integer status;

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DimControlOrderBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DimControlOrderBean fromJson(String json) {
        return JSON.parseObject(json, DimControlOrderBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DimControlOrderBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DimControlOrderBean.class);
    }

    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return JSON.toJSONString(this);
    }

    /**
     * 生成缓存 key (工单 ID)
     */
    public String getCacheKey() {
        return String.valueOf(id);
    }

    /**
     * 静态方法生成缓存 key
     */
    public static String buildCacheKey(String id) {
        return id;
    }

    // ==================== Getter/Setter ====================

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public Long getCompanyId() {
        return companyId;
    }

    public void setCompanyId(Long companyId) {
        this.companyId = companyId;
    }

    public Integer getStatus() {
        return status;
    }

    public void setStatus(Integer status) {
        this.status = status;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DimControlOrderBean{" +
                "id='" + id + '\'' +
                ", companyId=" + companyId +
                ", status=" + status +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
