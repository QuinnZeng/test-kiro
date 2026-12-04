package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;


import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * 设备实时数据kafka传输实体
 *
 * @author soren.huang
 * &#064;date  2026-07-24
 */
public class DeviceRunTimeDataKafkaDTO implements Serializable {

    private static final long serialVersionUID = 1L;

    private String gatewayId;

    /**
     * 设备时间
     */
    private String deviceTime;

    /**
     * 设备时间
     */
    private LocalDateTime deviceLocalTime;

    /**
     * kf 设备utc时间字符串 yyyy-MM-ddTHH:mm:ss
     */
    private String utcTime;

    /**
     * kf让加的后台上报的 yyyy-MM-ddTHH:mm:ss
     */
    private String processTime;

    /**
     * EMS当前工作模式
     * 0：初始状态；1：待机状态；2：自发自用；3：TOU(平衡)；4：TOU(经济)；5：并网状态下的仅备电状态；
     * 6：风暴等待模式；7：离网，电池备电中；8：离网，发电机备电中；9：VPP调度；10：紧急停止；
     * 11：故障进入安全模式；12：电池维护；13：调试；14：发电机备电演习测试模式；15：电池备电演习测试模式；
     * 16：升级状态；17：停机维护模式；18：禁止进入电网 ；19：PCS运行检测；20：BB&NEM；
     * 21：BB&CSS；22：BB&CGS+；23：远程关机；24：预留；25：apower手动关机
     *  TS 存，DB不存
     */
    private Integer mode;

    private String name;

    private List<Integer> mainSW;

    /**
     * 市电网状态
     * 0：正常；1：故障
     */
    private Integer elecnetState;


    /**
     * 太阳能,光伏发电电量
     */
    private BigDecimal kwhSun;

    /**
     * 发电机,发电机供电电量
     */
    private BigDecimal kwhGen;

    /**
     * 市电输入,市电口输入电量
     */
    private BigDecimal kwhUtiIn;

    /**
     * 市电输出,市电口输出电量
     */
    private BigDecimal kwhUtiOut;

    /**
     * INFI输入,FHP充电电量
     */
    private BigDecimal kwhFhpChg;

    /**
     * INFI输出,FHP放电电量
     */
    private BigDecimal kwhFhpDi;

    /**
     * 用户电量
     */
    private BigDecimal kwhLoad;

    /**
     * 电网给家庭负载电量
     */
    private BigDecimal kwhGridLoad;

    /**
     * 电网给家庭负载电量 报文原始值
     */
    private BigDecimal kwhGridLoadBefore;

    /**
     * 光伏到家庭负载电量
     */
    private BigDecimal kwhSolarLoad;

    /**
     * 修正前 报文原始值
     */
    private BigDecimal kwhSolarLoadBefore;

    /**
     * FHP到家庭负载电量
     */
    private BigDecimal kwhFhpLoad;

    /**
     * FHP到家庭负载电量 报文原始值
     */
    private BigDecimal kwhFhpLoadBefore;

    /**
     * V2L电量
     */
    private BigDecimal kwhV2l;

    /**
     * (201  46) 发电机供载量
     */
    private BigDecimal kwhGenLoad;

    /**
     * 电网给FHP充电电量
     */
    private BigDecimal gridChBat;

    /**
     * 电网给FHP充电电量 报文原始值
     */
    private BigDecimal gridChBatBefore;

    /**
     * FHP馈网电量
     */
    private BigDecimal batOutGrid;

    /**
     * FHP馈网电量 报文原始值
     */
    private BigDecimal batOutGridBefore;

    /**
     * (201 58)油机充电量日统计
     */
    private BigDecimal genChBat;

    /**
     * 光伏给FHP充电电量
     */
    private BigDecimal soChBat;

    /**
     * 报文原始值 光伏给FHP充电电量
     */
    private BigDecimal soChBatBefore;

    /**
     * 光伏输出到电网电量
     */
    private BigDecimal soOutGrid;


    /**
     * 光伏输出到电网电量 报文原始值
     */
    private BigDecimal soOutGridBefore;

    /**
     * 发电机状态 ,0：不使能；1：停机；2：启动；3：运行；4：退出；5：故障
     */
    private Integer genStatus;

    /**
     * 太阳能功率
     */
    private BigDecimal pSun;

    /**
     * 发电机功率
     */
    private BigDecimal pGen;

    /**
     * 市电功率数组
     */
    private BigDecimal pUti;

    /**
     * FHP功率数组
     */
    private BigDecimal pFhp;

    /**
     * 家用负载功率数组
     */
    private BigDecimal pLoad;

    /**
     * soc数组
     */
    private BigDecimal soc;

    /**
     * 系统电量数组
     */
    private BigDecimal kwhTotal;

    /**
     * ems状态
     */
    private Integer runStatus;

    /**
     * 版本号
     */
    private String protocolVer;

    /**
     * agatePv近端光伏h 单位kwh
     */
    private BigDecimal proximalSolarWh;

    /**
     * 所有MPPT日电量 单位kwh
     */
    private BigDecimal mpptWh;

    /**
     * 远端光伏1日电量 单位kwh
     */
    private BigDecimal remoteSolar1Wh;

    /**
     * 远端光伏2日电量 单位kwh
     */
    private BigDecimal remoteSolar2Wh;

    /**
     * 远端光伏3日电量 单位kwh
     */
    private BigDecimal remoteSolar3Wh;

    /**
     * meterkit日电量 单位KWh
     */
    private BigDecimal meterkitPvWh;

    /**
     * secondaryPv第二辅助电表 单位KWh
     */
    private BigDecimal secondaryPvWh;

    /**
     * v2l功率
     */
    private BigDecimal evPower;

    /**
     * 逆变器产生的交流功率（瓦）
     */
    private BigDecimal acPower;

    /**
     * 交流光伏功率--新加
     */
    private BigDecimal aggAcPvPower;

    /**
     * MPPT光伏总功率(单位KW) 直流光伏功率 对应201  mpptAllPower
     */
    private BigDecimal aggPvPower;

    /**
     * iPE当前运行状态
     */
    private List<Integer> peStat;

    /**
     * BMS工作状态
     */
    private List<Integer> bmsWork;

    /**
     * 主配电盘光伏1日电量
     */
    private BigDecimal mpanPv1Wh;

    /**
     * 主配电盘光伏2日电量
     */
    private BigDecimal mpanPv2Wh;

    /**
     * apbox2.0光伏功率电量统计(apbox数组统计)
     */
    private String apbox20PvArray;

    /**
     * apbox2.0光伏功率电量统计(总)
     */
    private BigDecimal apbox20PvWh;

    /**
     * v2l给电池充电电量
     */
    private BigDecimal kwhV2lToFhp;

    /**
     * v2l给家庭负载消耗电量 单位KWh
     */
    private BigDecimal kwhV2lToHome;

    /**
     * 1在线 0离线
     */
    private Byte online;


    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getDeviceTime() {
        return deviceTime;
    }

    public void setDeviceTime(String deviceTime) {
        this.deviceTime = deviceTime;
    }

    public LocalDateTime getDeviceLocalTime() {
        return deviceLocalTime;
    }

    public void setDeviceLocalTime(LocalDateTime deviceLocalTime) {
        this.deviceLocalTime = deviceLocalTime;
    }

    public String getUtcTime() {
        return utcTime;
    }

    public void setUtcTime(String utcTime) {
        this.utcTime = utcTime;
    }

    public String getProcessTime() {
        return processTime;
    }

    public void setProcessTime(String processTime) {
        this.processTime = processTime;
    }

    public Integer getMode() {
        return mode;
    }

    public void setMode(Integer mode) {
        this.mode = mode;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public List<Integer> getMainSW() {
        return mainSW;
    }

    public void setMainSW(List<Integer> mainSW) {
        this.mainSW = mainSW;
    }

    public Integer getElecnetState() {
        return elecnetState;
    }

    public void setElecnetState(Integer elecnetState) {
        this.elecnetState = elecnetState;
    }

    public BigDecimal getKwhSun() {
        return kwhSun;
    }

    public void setKwhSun(BigDecimal kwhSun) {
        this.kwhSun = kwhSun;
    }

    public BigDecimal getKwhGen() {
        return kwhGen;
    }

    public void setKwhGen(BigDecimal kwhGen) {
        this.kwhGen = kwhGen;
    }

    public BigDecimal getKwhUtiIn() {
        return kwhUtiIn;
    }

    public void setKwhUtiIn(BigDecimal kwhUtiIn) {
        this.kwhUtiIn = kwhUtiIn;
    }

    public BigDecimal getKwhUtiOut() {
        return kwhUtiOut;
    }

    public void setKwhUtiOut(BigDecimal kwhUtiOut) {
        this.kwhUtiOut = kwhUtiOut;
    }

    public BigDecimal getKwhFhpChg() {
        return kwhFhpChg;
    }

    public void setKwhFhpChg(BigDecimal kwhFhpChg) {
        this.kwhFhpChg = kwhFhpChg;
    }

    public BigDecimal getKwhFhpDi() {
        return kwhFhpDi;
    }

    public void setKwhFhpDi(BigDecimal kwhFhpDi) {
        this.kwhFhpDi = kwhFhpDi;
    }

    public BigDecimal getKwhLoad() {
        return kwhLoad;
    }

    public void setKwhLoad(BigDecimal kwhLoad) {
        this.kwhLoad = kwhLoad;
    }

    public BigDecimal getKwhGridLoad() {
        return kwhGridLoad;
    }

    public void setKwhGridLoad(BigDecimal kwhGridLoad) {
        this.kwhGridLoad = kwhGridLoad;
    }

    public BigDecimal getKwhGridLoadBefore() {
        return kwhGridLoadBefore;
    }

    public void setKwhGridLoadBefore(BigDecimal kwhGridLoadBefore) {
        this.kwhGridLoadBefore = kwhGridLoadBefore;
    }

    public BigDecimal getKwhSolarLoad() {
        return kwhSolarLoad;
    }

    public void setKwhSolarLoad(BigDecimal kwhSolarLoad) {
        this.kwhSolarLoad = kwhSolarLoad;
    }

    public BigDecimal getKwhSolarLoadBefore() {
        return kwhSolarLoadBefore;
    }

    public void setKwhSolarLoadBefore(BigDecimal kwhSolarLoadBefore) {
        this.kwhSolarLoadBefore = kwhSolarLoadBefore;
    }

    public BigDecimal getKwhFhpLoad() {
        return kwhFhpLoad;
    }

    public void setKwhFhpLoad(BigDecimal kwhFhpLoad) {
        this.kwhFhpLoad = kwhFhpLoad;
    }

    public BigDecimal getKwhFhpLoadBefore() {
        return kwhFhpLoadBefore;
    }

    public void setKwhFhpLoadBefore(BigDecimal kwhFhpLoadBefore) {
        this.kwhFhpLoadBefore = kwhFhpLoadBefore;
    }

    public BigDecimal getKwhV2l() {
        return kwhV2l;
    }

    public void setKwhV2l(BigDecimal kwhV2l) {
        this.kwhV2l = kwhV2l;
    }

    public BigDecimal getKwhGenLoad() {
        return kwhGenLoad;
    }

    public void setKwhGenLoad(BigDecimal kwhGenLoad) {
        this.kwhGenLoad = kwhGenLoad;
    }

    public BigDecimal getGridChBat() {
        return gridChBat;
    }

    public void setGridChBat(BigDecimal gridChBat) {
        this.gridChBat = gridChBat;
    }

    public BigDecimal getGridChBatBefore() {
        return gridChBatBefore;
    }

    public void setGridChBatBefore(BigDecimal gridChBatBefore) {
        this.gridChBatBefore = gridChBatBefore;
    }

    public BigDecimal getBatOutGrid() {
        return batOutGrid;
    }

    public void setBatOutGrid(BigDecimal batOutGrid) {
        this.batOutGrid = batOutGrid;
    }

    public BigDecimal getBatOutGridBefore() {
        return batOutGridBefore;
    }

    public void setBatOutGridBefore(BigDecimal batOutGridBefore) {
        this.batOutGridBefore = batOutGridBefore;
    }

    public BigDecimal getGenChBat() {
        return genChBat;
    }

    public void setGenChBat(BigDecimal genChBat) {
        this.genChBat = genChBat;
    }

    public BigDecimal getSoChBat() {
        return soChBat;
    }

    public void setSoChBat(BigDecimal soChBat) {
        this.soChBat = soChBat;
    }

    public BigDecimal getSoChBatBefore() {
        return soChBatBefore;
    }

    public void setSoChBatBefore(BigDecimal soChBatBefore) {
        this.soChBatBefore = soChBatBefore;
    }

    public BigDecimal getSoOutGrid() {
        return soOutGrid;
    }

    public void setSoOutGrid(BigDecimal soOutGrid) {
        this.soOutGrid = soOutGrid;
    }

    public BigDecimal getSoOutGridBefore() {
        return soOutGridBefore;
    }

    public void setSoOutGridBefore(BigDecimal soOutGridBefore) {
        this.soOutGridBefore = soOutGridBefore;
    }

    public Integer getGenStatus() {
        return genStatus;
    }

    public void setGenStatus(Integer genStatus) {
        this.genStatus = genStatus;
    }

    public BigDecimal getpSun() {
        return pSun;
    }

    public void setpSun(BigDecimal pSun) {
        this.pSun = pSun;
    }

    public BigDecimal getpGen() {
        return pGen;
    }

    public void setpGen(BigDecimal pGen) {
        this.pGen = pGen;
    }

    public BigDecimal getpUti() {
        return pUti;
    }

    public void setpUti(BigDecimal pUti) {
        this.pUti = pUti;
    }

    public BigDecimal getpFhp() {
        return pFhp;
    }

    public void setpFhp(BigDecimal pFhp) {
        this.pFhp = pFhp;
    }

    public BigDecimal getpLoad() {
        return pLoad;
    }

    public void setpLoad(BigDecimal pLoad) {
        this.pLoad = pLoad;
    }

    public BigDecimal getSoc() {
        return soc;
    }

    public void setSoc(BigDecimal soc) {
        this.soc = soc;
    }

    public BigDecimal getKwhTotal() {
        return kwhTotal;
    }

    public void setKwhTotal(BigDecimal kwhTotal) {
        this.kwhTotal = kwhTotal;
    }

    public Integer getRunStatus() {
        return runStatus;
    }

    public void setRunStatus(Integer runStatus) {
        this.runStatus = runStatus;
    }

    public String getProtocolVer() {
        return protocolVer;
    }

    public void setProtocolVer(String protocolVer) {
        this.protocolVer = protocolVer;
    }

    public BigDecimal getProximalSolarWh() {
        return proximalSolarWh;
    }

    public void setProximalSolarWh(BigDecimal proximalSolarWh) {
        this.proximalSolarWh = proximalSolarWh;
    }

    public BigDecimal getMpptWh() {
        return mpptWh;
    }

    public void setMpptWh(BigDecimal mpptWh) {
        this.mpptWh = mpptWh;
    }

    public BigDecimal getRemoteSolar1Wh() {
        return remoteSolar1Wh;
    }

    public void setRemoteSolar1Wh(BigDecimal remoteSolar1Wh) {
        this.remoteSolar1Wh = remoteSolar1Wh;
    }

    public BigDecimal getRemoteSolar2Wh() {
        return remoteSolar2Wh;
    }

    public void setRemoteSolar2Wh(BigDecimal remoteSolar2Wh) {
        this.remoteSolar2Wh = remoteSolar2Wh;
    }

    public BigDecimal getRemoteSolar3Wh() {
        return remoteSolar3Wh;
    }

    public void setRemoteSolar3Wh(BigDecimal remoteSolar3Wh) {
        this.remoteSolar3Wh = remoteSolar3Wh;
    }

    public BigDecimal getMeterkitPvWh() {
        return meterkitPvWh;
    }

    public void setMeterkitPvWh(BigDecimal meterkitPvWh) {
        this.meterkitPvWh = meterkitPvWh;
    }

    public BigDecimal getSecondaryPvWh() {
        return secondaryPvWh;
    }

    public void setSecondaryPvWh(BigDecimal secondaryPvWh) {
        this.secondaryPvWh = secondaryPvWh;
    }

    public BigDecimal getEvPower() {
        return evPower;
    }

    public void setEvPower(BigDecimal evPower) {
        this.evPower = evPower;
    }

    public BigDecimal getAcPower() {
        return acPower;
    }

    public void setAcPower(BigDecimal acPower) {
        this.acPower = acPower;
    }

    public BigDecimal getAggAcPvPower() {
        return aggAcPvPower;
    }

    public void setAggAcPvPower(BigDecimal aggAcPvPower) {
        this.aggAcPvPower = aggAcPvPower;
    }

    public BigDecimal getAggPvPower() {
        return aggPvPower;
    }

    public void setAggPvPower(BigDecimal aggPvPower) {
        this.aggPvPower = aggPvPower;
    }

    public List<Integer> getPeStat() {
        return peStat;
    }

    public void setPeStat(List<Integer> peStat) {
        this.peStat = peStat;
    }

    public List<Integer> getBmsWork() {
        return bmsWork;
    }

    public void setBmsWork(List<Integer> bmsWork) {
        this.bmsWork = bmsWork;
    }

    public BigDecimal getMpanPv1Wh() {
        return mpanPv1Wh;
    }

    public void setMpanPv1Wh(BigDecimal mpanPv1Wh) {
        this.mpanPv1Wh = mpanPv1Wh;
    }

    public BigDecimal getMpanPv2Wh() {
        return mpanPv2Wh;
    }

    public void setMpanPv2Wh(BigDecimal mpanPv2Wh) {
        this.mpanPv2Wh = mpanPv2Wh;
    }

    public String getApbox20PvArray() {
        return apbox20PvArray;
    }

    public void setApbox20PvArray(String apbox20PvArray) {
        this.apbox20PvArray = apbox20PvArray;
    }

    public BigDecimal getApbox20PvWh() {
        return apbox20PvWh;
    }

    public void setApbox20PvWh(BigDecimal apbox20PvWh) {
        this.apbox20PvWh = apbox20PvWh;
    }

    public BigDecimal getKwhV2lToFhp() {
        return kwhV2lToFhp;
    }

    public void setKwhV2lToFhp(BigDecimal kwhV2lToFhp) {
        this.kwhV2lToFhp = kwhV2lToFhp;
    }

    public BigDecimal getKwhV2lToHome() {
        return kwhV2lToHome;
    }

    public void setKwhV2lToHome(BigDecimal kwhV2lToHome) {
        this.kwhV2lToHome = kwhV2lToHome;
    }

    public Byte getOnline() {
        return online;
    }

    public void setOnline(Byte online) {
        this.online = online;
    }
}
