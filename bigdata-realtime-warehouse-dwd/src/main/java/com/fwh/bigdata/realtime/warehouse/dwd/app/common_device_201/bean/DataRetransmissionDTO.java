package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;


import java.io.Serializable;

/**
 * 数据重传实体
 *
 * @author soren.huang
 * &#064;date  2026-07-24
 */
public class DataRetransmissionDTO implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 当前的数据 5分钟粒度数据
     */
    private Cache5MinutesElectricDTO cache5MinutesElectricDTO;
    /**
     * 开始修复的点位索引  XX>=startFixedIndex
     */
    private Integer startFixedIndex;
    /**
     * 结束修复的点位索引  XX<= endFixedIndex
     */
    private Integer endFixedIndex;

    /**
     * 是否更新缓存
     */
    private boolean updated;

    public DataRetransmissionDTO() {
    }

    public DataRetransmissionDTO(Cache5MinutesElectricDTO cache5MinutesElectricDTO, Integer startFixedIndex, Integer endFixedIndex) {
        this.cache5MinutesElectricDTO = cache5MinutesElectricDTO;
        this.startFixedIndex = startFixedIndex;
        this.endFixedIndex = endFixedIndex;
    }

    public Cache5MinutesElectricDTO getCache5MinutesElectricDTO() {
        return cache5MinutesElectricDTO;
    }

    public void setCache5MinutesElectricDTO(Cache5MinutesElectricDTO cache5MinutesElectricDTO) {
        this.cache5MinutesElectricDTO = cache5MinutesElectricDTO;
    }

    public Integer getStartFixedIndex() {
        return startFixedIndex;
    }

    public void setStartFixedIndex(Integer startFixedIndex) {
        this.startFixedIndex = startFixedIndex;
    }

    public Integer getEndFixedIndex() {
        return endFixedIndex;
    }

    public void setEndFixedIndex(Integer endFixedIndex) {
        this.endFixedIndex = endFixedIndex;
    }

    public boolean isUpdated() {
        return updated;
    }

    public void setUpdated(boolean updated) {
        this.updated = updated;
    }

    @Override
    public String toString() {
        return "DataRetransmissionDTO{" +
                "cache5MinutesElectricDTO=" + cache5MinutesElectricDTO +
                ", startFixedIndex=" + startFixedIndex +
                ", endFixedIndex=" + endFixedIndex +
                ", updated=" + updated +
                '}';
    }
}
