package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;

/**
 * DPT 下发工单主表维度 Bean (用于广播流)
 * <p>
 * 来源表: ods_hes_rds_dpt_send_order_si
 * <p>
 * 数据量: < 10K, 适合使用广播流
 */
public class DimDptSendOrderBean implements Serializable {

    private static final long serialVersionUID = 1L;

    /** 主键 ID */
    private Long id;

    /** 订单编号 */
    @JSONField(name = "order_no")
    private String orderNo;

    /** DPT 类型: 0-Modbus, 1-AWS, 2-AWS-V2 */
    @JSONField(name = "dpt_type")
    private Integer dptType;

    /** DPT 版本 */
    @JSONField(name = "dpt_version")
    private String dptVersion;

    /** PER 版本 */
    @JSONField(name = "per_version")
    private String perVersion;

    /** 金融标签 */
    @JSONField(name = "financier_tag")
    private String financierTag;

    /** 创建时间 */
    @JSONField(name = "create_time")
    private String createTime;

    // ==================== 构造方法 ====================

    public DimDptSendOrderBean() {}

    // ==================== 缓存 Key 构建方法 ====================

    /**
     * 构建广播状态缓存 Key
     * 
     * @param orderId 订单 ID
     * @return 缓存 Key, 格式: dpt_send_order_{orderId}
     */
    public static String buildCacheKey(Long orderId) {
        return "dpt_send_order_" + orderId;
    }

    // ==================== JSON 转换方法 ====================

    /**
     * 从 JSON 字符串解析
     */
    public static DimDptSendOrderBean fromJson(String json) {
        return JSON.parseObject(json, DimDptSendOrderBean.class);
    }

    /**
     * 从 JSONObject 解析
     */
    public static DimDptSendOrderBean fromJsonObject(JSONObject json) {
        return json.toJavaObject(DimDptSendOrderBean.class);
    }

    /**
     * 转换为 JSON 字符串
     */
    public String toJson() {
        return JSON.toJSONString(this);
    }

    // ==================== Getter/Setter ====================

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getOrderNo() {
        return orderNo;
    }

    public void setOrderNo(String orderNo) {
        this.orderNo = orderNo;
    }

    public Integer getDptType() {
        return dptType;
    }

    public void setDptType(Integer dptType) {
        this.dptType = dptType;
    }

    public String getDptVersion() {
        return dptVersion;
    }

    public void setDptVersion(String dptVersion) {
        this.dptVersion = dptVersion;
    }

    public String getPerVersion() {
        return perVersion;
    }

    public void setPerVersion(String perVersion) {
        this.perVersion = perVersion;
    }

    public String getFinancierTag() {
        return financierTag;
    }

    public void setFinancierTag(String financierTag) {
        this.financierTag = financierTag;
    }

    public String getCreateTime() {
        return createTime;
    }

    public void setCreateTime(String createTime) {
        this.createTime = createTime;
    }

    @Override
    public String toString() {
        return "DimDptSendOrderBean{" +
                "id=" + id +
                ", orderNo='" + orderNo + '\'' +
                ", dptType=" + dptType +
                ", dptVersion='" + dptVersion + '\'' +
                ", perVersion='" + perVersion + '\'' +
                ", financierTag='" + financierTag + '\'' +
                ", createTime='" + createTime + '\'' +
                '}';
    }
}
