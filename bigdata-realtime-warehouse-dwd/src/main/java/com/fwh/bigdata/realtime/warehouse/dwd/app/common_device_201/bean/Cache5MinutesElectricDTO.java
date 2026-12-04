package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;

/**
 * 201与修复相关的数据缓存实体
 *
 * @author soren.huang
 */
public class Cache5MinutesElectricDTO implements Serializable {

    private static final long serialVersionUID = 1L;

    @JSONField(name = "gateway_id")
    private String gatewayId;

    @JSONField(name = "device_date")
    private String deviceDate;

    /**
     * 原始值
     */
    @JSONField(name = "kwh_load")
    private List<BigDecimal> kwhLoad;
    @JSONField(name = "kwh_uti_in")
    private List<BigDecimal> kwhUtiIn;
    @JSONField(name = "kwh_uti_out")
    private List<BigDecimal> kwhUtiOut;
    @JSONField(name = "kwh_sun")
    private List<BigDecimal> kwhSun;
    @JSONField(name = "kwh_fhp_di")
    private List<BigDecimal> kwhFhpDi;
    @JSONField(name = "kwh_fhp_chg")
    private List<BigDecimal> kwhFhpChg;

    /**
     * 1 是公式修复的点位 0 不是公式修复的点位
     */
    @JSONField(name = "modify_flag")
    private List<Integer> modifyFlag;

    /**
     * 是否存在此点位的数据只 1 有数据 0 无数据,null 无数据
     */
    @JSONField(name = "have_flag")
    private List<Integer> haveFlag;

    /**
     * 原始值
     */
    @JSONField(name = "kwh_solar_load")
    private List<BigDecimal> kwhSolarLoad;
    @JSONField(name = "kwh_grid_load")
    private List<BigDecimal> kwhGridLoad;
    @JSONField(name = "kwh_fhp_load")
    private List<BigDecimal> kwhFhpLoad;
    @JSONField(name = "so_out_grid")
    private List<BigDecimal> soOutGrid;
    @JSONField(name = "so_ch_bat")
    private List<BigDecimal> soChBat;
    @JSONField(name = "grid_ch_bat")
    private List<BigDecimal> gridChBat;
    @JSONField(name = "bat_out_grid")
    private List<BigDecimal> batOutGrid;

    /**
     * 修正后的值
     */
    @JSONField(name = "kwh_solar_load_fixed")
    private List<BigDecimal> kwhSolarLoadFixed;
    @JSONField(name = "kwh_grid_load_fixed")
    private List<BigDecimal> kwhGridLoadFixed;
    @JSONField(name = "kwh_fhp_load_fixed")
    private List<BigDecimal> kwhFhpLoadFixed;
    @JSONField(name = "so_out_grid_fixed")
    private List<BigDecimal> soOutGridFixed;
    @JSONField(name = "so_ch_bat_fixed")
    private List<BigDecimal> soChBatFixed;
    @JSONField(name = "grid_ch_bat_fixed")
    private List<BigDecimal> gridChBatFixed;
    @JSONField(name = "bat_out_grid_fixed")
    private List<BigDecimal> batOutGridFixed;

    public List<BigDecimal> getKwhLoad() {
        return kwhLoad;
    }

    public void setKwhLoad(List<BigDecimal> kwhLoad) {
        this.kwhLoad = kwhLoad;
    }

    public List<BigDecimal> getKwhUtiIn() {
        return kwhUtiIn;
    }

    public void setKwhUtiIn(List<BigDecimal> kwhUtiIn) {
        this.kwhUtiIn = kwhUtiIn;
    }

    public List<BigDecimal> getKwhUtiOut() {
        return kwhUtiOut;
    }

    public void setKwhUtiOut(List<BigDecimal> kwhUtiOut) {
        this.kwhUtiOut = kwhUtiOut;
    }

    public List<BigDecimal> getKwhSun() {
        return kwhSun;
    }

    public void setKwhSun(List<BigDecimal> kwhSun) {
        this.kwhSun = kwhSun;
    }

    public List<BigDecimal> getKwhFhpDi() {
        return kwhFhpDi;
    }

    public void setKwhFhpDi(List<BigDecimal> kwhFhpDi) {
        this.kwhFhpDi = kwhFhpDi;
    }

    public List<BigDecimal> getKwhFhpChg() {
        return kwhFhpChg;
    }

    public void setKwhFhpChg(List<BigDecimal> kwhFhpChg) {
        this.kwhFhpChg = kwhFhpChg;
    }

    public List<Integer> getModifyFlag() {
        return modifyFlag;
    }

    public void setModifyFlag(List<Integer> modifyFlag) {
        this.modifyFlag = modifyFlag;
    }

    public List<Integer> getHaveFlag() {
        return haveFlag;
    }

    public void setHaveFlag(List<Integer> haveFlag) {
        this.haveFlag = haveFlag;
    }

    public List<BigDecimal> getKwhSolarLoad() {
        return kwhSolarLoad;
    }

    public void setKwhSolarLoad(List<BigDecimal> kwhSolarLoad) {
        this.kwhSolarLoad = kwhSolarLoad;
    }

    public List<BigDecimal> getKwhGridLoad() {
        return kwhGridLoad;
    }

    public void setKwhGridLoad(List<BigDecimal> kwhGridLoad) {
        this.kwhGridLoad = kwhGridLoad;
    }

    public List<BigDecimal> getKwhFhpLoad() {
        return kwhFhpLoad;
    }

    public void setKwhFhpLoad(List<BigDecimal> kwhFhpLoad) {
        this.kwhFhpLoad = kwhFhpLoad;
    }

    public List<BigDecimal> getSoOutGrid() {
        return soOutGrid;
    }

    public void setSoOutGrid(List<BigDecimal> soOutGrid) {
        this.soOutGrid = soOutGrid;
    }

    public List<BigDecimal> getSoChBat() {
        return soChBat;
    }

    public void setSoChBat(List<BigDecimal> soChBat) {
        this.soChBat = soChBat;
    }

    public List<BigDecimal> getGridChBat() {
        return gridChBat;
    }

    public void setGridChBat(List<BigDecimal> gridChBat) {
        this.gridChBat = gridChBat;
    }

    public List<BigDecimal> getBatOutGrid() {
        return batOutGrid;
    }

    public void setBatOutGrid(List<BigDecimal> batOutGrid) {
        this.batOutGrid = batOutGrid;
    }

    public List<BigDecimal> getKwhSolarLoadFixed() {
        return kwhSolarLoadFixed;
    }

    public void setKwhSolarLoadFixed(List<BigDecimal> kwhSolarLoadFixed) {
        this.kwhSolarLoadFixed = kwhSolarLoadFixed;
    }

    public List<BigDecimal> getKwhGridLoadFixed() {
        return kwhGridLoadFixed;
    }

    public void setKwhGridLoadFixed(List<BigDecimal> kwhGridLoadFixed) {
        this.kwhGridLoadFixed = kwhGridLoadFixed;
    }

    public List<BigDecimal> getKwhFhpLoadFixed() {
        return kwhFhpLoadFixed;
    }

    public void setKwhFhpLoadFixed(List<BigDecimal> kwhFhpLoadFixed) {
        this.kwhFhpLoadFixed = kwhFhpLoadFixed;
    }

    public List<BigDecimal> getSoOutGridFixed() {
        return soOutGridFixed;
    }

    public void setSoOutGridFixed(List<BigDecimal> soOutGridFixed) {
        this.soOutGridFixed = soOutGridFixed;
    }

    public List<BigDecimal> getSoChBatFixed() {
        return soChBatFixed;
    }

    public void setSoChBatFixed(List<BigDecimal> soChBatFixed) {
        this.soChBatFixed = soChBatFixed;
    }

    public List<BigDecimal> getGridChBatFixed() {
        return gridChBatFixed;
    }

    public void setGridChBatFixed(List<BigDecimal> gridChBatFixed) {
        this.gridChBatFixed = gridChBatFixed;
    }

    public List<BigDecimal> getBatOutGridFixed() {
        return batOutGridFixed;
    }

    public void setBatOutGridFixed(List<BigDecimal> batOutGridFixed) {
        this.batOutGridFixed = batOutGridFixed;
    }

    public String getDeviceDate() {
        return deviceDate;
    }

    public void setDeviceDate(String deviceDate) {
        this.deviceDate = deviceDate;
    }

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    @Override
    public String toString() {
        return "Cache5MinutesElectricDTO{" +
                "gatewayId='" + gatewayId + '\'' +
                ", deviceDate='" + deviceDate + '\'' +
                ", kwhLoad=" + kwhLoad +
                ", kwhUtiIn=" + kwhUtiIn +
                ", kwhUtiOut=" + kwhUtiOut +
                ", kwhSun=" + kwhSun +
                ", kwhFhpDi=" + kwhFhpDi +
                ", kwhFhpChg=" + kwhFhpChg +
                ", modifyFlag=" + modifyFlag +
                ", haveFlag=" + haveFlag +
                ", kwhSolarLoad=" + kwhSolarLoad +
                ", kwhGridLoad=" + kwhGridLoad +
                ", kwhFhpLoad=" + kwhFhpLoad +
                ", soOutGrid=" + soOutGrid +
                ", soChBat=" + soChBat +
                ", gridChBat=" + gridChBat +
                ", batOutGrid=" + batOutGrid +
                ", kwhSolarLoadFixed=" + kwhSolarLoadFixed +
                ", kwhGridLoadFixed=" + kwhGridLoadFixed +
                ", kwhFhpLoadFixed=" + kwhFhpLoadFixed +
                ", soOutGridFixed=" + soOutGridFixed +
                ", soChBatFixed=" + soChBatFixed +
                ", gridChBatFixed=" + gridChBatFixed +
                ", batOutGridFixed=" + batOutGridFixed +
                '}';
    }
}
