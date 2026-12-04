package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * 控制回调维度 Bean (用于广播流)
 * <p>
 * 表名: ods_hes_rds_iot_control_callback_updates_si
 * <p>
 * 广播流策略: 数据量 < 10K，适合全量加载到内存
 * <p>
 * JOIN 条件: d.gateway_id = cb.gateway_id
 * 特殊处理: 按 gateway_id 分组，取 creation_time 最新的一条
 */
public class DimControlCallbackBean implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 回调ID */
    private Long id;

    /** 网关ID (用于 JOIN) */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /** 回调类型 */
    private String type;

    /** 回调结果: 0-失败, 1-成功 */
    private Integer result;

    /** 回调状态: 0-初始, 1-完成, 2-超时 */
    private Integer status;

    /** 创建时间 (用于排序取最新) */
    @JSONField(name = "creation_time")
    private String creationTime;

    // ==================== 构造方法 ====================

    public DimControlCallbackBean() {}

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DimControlCallbackBean fromJson(String json) {
        return JSON.parseObject(json, DimControlCallbackBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DimControlCallbackBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DimControlCallbackBean.class);
    }

    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return JSON.toJSONString(this);
    }

    /**
     * 生成缓存 key (网关 ID)
     */
    public String getCacheKey() {
        return gatewayId;
    }

    /**
     * 静态方法生成缓存 key
     */
    public static String buildCacheKey(String gatewayId) {
        return gatewayId;
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public Integer getResult() {
        return result;
    }

    public void setResult(Integer result) {
        this.result = result;
    }

    public Integer getStatus() {
        return status;
    }

    public void setStatus(Integer status) {
        this.status = status;
    }

    public String getCreationTime() {
        return creationTime;
    }

    public void setCreationTime(String creationTime) {
        this.creationTime = creationTime;
    }

    @Override
    public String toString() {
        return "DimControlCallbackBean{" +
                "id=" + id +
                ", gatewayId='" + gatewayId + '\'' +
                ", type='" + type + '\'' +
                ", result=" + result +
                ", status=" + status +
                ", creationTime='" + creationTime + '\'' +
                '}';
    }
}
