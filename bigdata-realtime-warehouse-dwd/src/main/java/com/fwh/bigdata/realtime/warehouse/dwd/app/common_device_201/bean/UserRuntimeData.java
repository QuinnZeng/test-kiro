package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.List;

/**
 * 用户实时数据(cmdType = 201)
 *
 * @author soren.huang
 * &#064;date  2026-07-08
 */
public class UserRuntimeData implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * EMS当前工作模式
     * 0：初始状态；1：待机状态；2：自发自用；3：TOU(平衡)；4：TOU(经济)；5：并网状态下的仅备电状态；
     * 6：风暴等待模式；7：离网，电池备电中；8：离网，发电机备电中；9：VPP调度；10：紧急停止；
     * 11：故障进入安全模式；12：电池维护；13：调试；14：发电机备电演习测试模式；15：电池备电演习测试模式；
     * 16：升级状态；17：停机维护模式；18：禁止进入电网 ；19：PCS运行检测；20：BB&NEM；
     * 21：BB&CSS；22：BB&CGS+；23：远程关机；24：预留；25：apower手动关机
     */
    private Integer mode;

    /**
     * EMS当前工作模式名字
     */
    private String name;

    /**
     * 电价类型
     */
    @JSONField(name = "electricity_type")
    private Integer electricityType;

    /**
     * 市电继电器2状态
     */
    private Integer gridRelay2;

    /**
     * 光伏继电器2状态
     */
    private Integer pvRelay2;

    /**
     * 黑启动继电器状态
     */
    private Integer blackStartRelay;

    /**
     * 油机电压
     */
    private Integer genVoltage;

    /**
     * 市电相制设置
     */
    private Integer gridPhaseConSet;


    /**
     * EMS 当前运行状态 0：待机；1：充电；2：放电；3：故障
     */
    @JSONField(name = "run_status")
    private Integer runStatus;

    /**
     * 报告类型，0：周期；1：召唤；2：事件变化
     */
    @JSONField(name = "report_type")
    private Integer reportType;

    /**
     * FHP 状态 [0, 0, 0, 3] 代表子设备 FHP 的运行状态，最大 15 台。 0：正常；1：告警；2：故障；3：离线
     */
    @JSONField(name = "infi_status")
    private List<Integer> infiStatus;

    /**
     * FHP 设备编号 数组 字符串
     */
    private List<String> fhpSn;

    /**
     * 市电供电功率 单 位 kW ， 供 电 为 正 (uti->ibg) ， 馈 电 为 负(ibg->uti)
     */
    @JSONField(name = "p_uti")
    private BigDecimal pUti;

    /**
     * 太阳能发电功率 单位 kW，供电为正(sun->ibg)，无馈电
     */
    @JSONField(name = "p_sun")
    private BigDecimal pSun;

    /**
     * 发电机发电功率 单位 kW，供电为正(gen->ibg)，无馈电
     */
    @JSONField(name = "p_gen")
    private BigDecimal pGen;

    /**
     * FHP 发电功率 单位 kW，放电为正(fhp->ibg)，充电为负(ibg->fhp)
     */
    @JSONField(name = "p_fhp")
    private BigDecimal pFhp;

    /**
     * 负荷功率 单位 kW，耗电为正(ibg->load)
     */
    @JSONField(name = "p_load")
    private BigDecimal pLoad;

    /**
     * 市电口输入电量 单位 kWh，截止到当前时间点的电量，下同
     */
    @JSONField(name = "kwh_uti_in")
    private BigDecimal kwhUtiIn;

    /**
     * 市电口输出电量 单位 kWh
     */
    @JSONField(name = "kwh_uti_out")
    private BigDecimal kwhUtiOut;

    /**
     * 太阳能供电电量 单位 kWh
     */
    @JSONField(name = "kwh_sun")
    private BigDecimal kwhSun;

    /**
     * 发电机供电电量 单位 kWh
     */
    @JSONField(name = "kwh_gen")
    private BigDecimal kwhGen;

    /**
     * FHP 放电电量 单位 kWh
     */
    @JSONField(name = "kwh_fhp_di")
    private BigDecimal kwhFhpDi;

    /**
     * FHP 充电电量 单位 kWh
     */
    @JSONField(name = "kwh_fhp_chg")
    private BigDecimal kwhFhpChg;

    /**
     * 负荷用电量 单位 kWh
     */
    @JSONField(name = "kwh_load")
    private BigDecimal kwhLoad;

    /**
     * 电池 SOC 单位%
     */
    private BigDecimal soc;

    /**
     * v2l供载量
     */
    private BigDecimal kwhV2l;

    /**
     * v2l给电池充电电量
     */
    private BigDecimal kwhV2lToFhp;

    /**
     * v2l给家庭负载消耗电量 单位KWh
     */
    private BigDecimal kwhV2lToHome;

    /**
     * 智能负载线路使用电量
     */
    private List<BigDecimal> kwhIqLoad1;

    /**
     * MPPT光伏总功率(单位KW) 直流光伏功率 对应sunrun api->aggPvPower
     */
    private BigDecimal mpptAllPower;

    /**
     * MPPT光伏有功功率
     */
    private List<BigDecimal> mpptActPower;

    /**
     * MPPT工作状态
     */
    private List<Integer> mpptSta;

    /**
     * 环境温度 单位℃
     */
    @JSONField(name = "t_amb")
    private BigDecimal tAmb;

    /**
     * 主开关状态 [1,0] a1：备电主开关，a2：发电机主开关； 0：开关断开，1：开关闭合
     */
    @JSONField(name = "main_sw")
    private List<Integer> mainSw;

    /**
     * 编程负载状态 [1,0,1] 代表 3 个编程负载状态； 0：断开，1：闭合
     */
    @JSONField(name = "pro_load")
    private List<Integer> proLoad;

    /**
     * PE状态,-1 离线；0 初始化；1 参数初始化；2监听；3 待机；4 预充检测；5 预充；6起机延时；7 逆变继电器吸合；8运行；9故障
     */
    @JSONField(name = "pe_stat")
    private List<Integer> peStat;

    /**
     * 干接点继电器输出状态 [1,0,1,0] 代表 4 个干接点继电器输出状态 0：断开，1：闭合
     */
    @JSONField(name = "do")
    private List<Integer> doStatus;

    /**
     * BMS工作状态,[0, 0, 0, 3]
     * 0=停机；1=初始化；2=自检；3=待机；4=预充；5=运行；6=充电；7=放电；8=充电保护；9=放电保护；10=充放电保护；11=故障；12=异常充电准备；13=异常充电；14=异常充电停止；15=工装模式；16=补电模式；17=补电故障
     */
    @JSONField(name = "bms_work")
    private List<Integer> bmsWork;

    /**
     * BMS加热状态,[0, 1, 3, 7, 15]
     * 取值为0~15：Bit0 加热膜1状态，0：未使能；1：使能；Bit1 加热膜2状态，0：未使能；1：使能；Bit2 加热膜3状态，0：未使能；1：使能；Bit3 加热膜4状态，0：未使能；1：使能
     */
    @JSONField(name = "bms_heat_state")
    private List<Integer> bmsHeatState;

    /**
     * 输入干接点状态 [1,0,1,0] 代表 4 个编输入干接点状态 0：断开，1：闭合
     */
    private List<Integer> di;

    /**
     * 4g 信号强度。（平台网关信息更新用）
     */
    private Integer signal;

    /**
     * 市电网状态: 0：异常；1：正常
     */
    @JSONField(name = "elecnet_state")
    private Integer elecnetState;

    /**
     * EMS当前运行状态:  0：初始化，1：参数获取；2：监听；3：待机；4：市电并网运行；5：离网运行；6:油机并网运行 7：故障
     */
    @JSONField(name = "slaver_stat")
    private Integer slaverStat;

    /**
     * 太阳能直供率
     */
    private BigDecimal solarSupply;

    /**
     * 自发自用率
     */
    @JSONField(name = "p_use")
    private BigDecimal pUse;

    /**
     * FHP电池SOC
     */
    private List<BigDecimal> fhpSoc;

    /**
     * FHP有功功率
     */
    private List<BigDecimal> fhpPower;

    /**
     * 发电机接入使能(默认-0不使能 1使能)
     */
    private Integer genEn;

    /**
     * 发电机状态(0不使能 1停机 2启动 3运行 4退出 5故障)
     */
    private Integer genStat;

    /**
     * 太阳能供载量
     */
    private Long kwhSolarLoad;

    /**
     * 电网供载量
     */
    private Long kwhGridLoad;

    /**
     * FHP供载量
     */
    private Long kwhFhpLoad;

    /**
     * 发电机供载量
     */
    private Long kwhGenLoad;

    /**
     * wifi信号强度
     */
    private Integer wifiSignal;

    /**
     * 连接方式(0：未接入网络 1：eth0 2：eth1 3：wifi 4：4G)
     */
    private Integer connType;

    /**
     * 近端光伏功率
     */
    private Integer solarPower;

    /**
     * DSP内置电表NEM光伏功率
     */
    private Integer DSPNEMPVPower;

    /**
     * 远端光伏1功率
     */
    private Integer remoteSolar1Power;

    /**
     * 远端光伏2功率
     */
    private Integer remoteSolar2Power;

    /**
     * 远端光伏接入使能
     */
    private Integer remoteSolarEn;

    /**
     * 电网充电量日统计
     */
    private BigDecimal gridChBat;

    /**
     * 光伏馈网量日统计
     */
    private BigDecimal soOutGrid;

    /**
     * 光伏充电量日统计
     */
    private BigDecimal soChBat;

    /**
     * 油机充电量日统计
     */
    private BigDecimal genChBat;

    /**
     * 系统最高单体温度
     */
    private BigDecimal sinHTemp;

    /**
     * 系统最低单体温度
     */
    private BigDecimal sinLTemp;

    /**
     * batOutGrid
     */
    private BigDecimal batOutGrid;

    /**
     * 三相光伏功率
     */
    private Integer threePhasePvPower;

    /**
     * 三相光伏功率
     */
    @JSONField(name = "BFPVApboxRelay")
    private Integer bfpvApboxRelay;

    /**
     * 0：非主动离网状态 1：主动离⽹
     */
    @JSONField(name = "offgridreason")
    private Integer offGridReason;

    /**
     * 0:关闭紧急电源使能。
     * 1：打开紧急电源模式使能开关。
     */
    private Integer v2lModeEnable;

    /**
     * 0：不使能 1：停机 2：启动  3：运行 4：退出 5：故障
     */
    private Integer v2lRunState;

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
     * 主配电盘光伏1日电量
     */
    private BigDecimal mPanPv1Wh;

    /**
     * 主配电盘光伏2日电量
     */
    private BigDecimal mPanPv2Wh;

    /**
     * 逆变器产生的交流功率（瓦）
     */
    private BigDecimal acPower;

    /**
     * 交流光伏功率--新加
     */
    private BigDecimal aggAcPvPower;

    /**
     * 主配电盘光伏1功率
     */
    private BigDecimal mPanPv1Power;

    /**
     * 主配电盘光伏2功率
     */
    private BigDecimal mPanPv2Power;

    /**
     * 智能负载线路4使用电量（油机当智能负载）
     */
    private BigDecimal kwhIqLoadGen;

    /**
     * CSIP-AUX网关Modbus-TCP连接状态
     */
    private Integer csipAuxMdLinkStatus;

    private String apbox20Pv;

    /**
     * 每台mppt电量
     */
    private String mpptEngyArry;

    /**
     * ahub继电器状态
     */
    private String ahubRelaySta;

    /**
     * 电池加热功率
     */
    private BigDecimal batHeatPwr;

    /**
     * 电池加热电量
     */
    private BigDecimal batHeatEngy;

    /**
     * FHP实际功率
     */
    private BigDecimal fhpActPwr;

    /**
     * FHP实际充电电量
     */
    private BigDecimal fhpActChEngy;

    /**
     * FHP实际放电电量
     */
    private BigDecimal fhpActDischEngy;

    /**
     * BPS运行状态：0:初始态 1:升级态 2:待机态 3:并网态 4:离网态 5:故障态 6:调试态 7:手动态 8:设备离线 9~15:预留
     */
    private Integer bpsRunStatus;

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

    public Integer getElectricityType() {
        return electricityType;
    }

    public void setElectricityType(Integer electricityType) {
        this.electricityType = electricityType;
    }

    public Integer getGridRelay2() {
        return gridRelay2;
    }

    public void setGridRelay2(Integer gridRelay2) {
        this.gridRelay2 = gridRelay2;
    }

    public Integer getPvRelay2() {
        return pvRelay2;
    }

    public void setPvRelay2(Integer pvRelay2) {
        this.pvRelay2 = pvRelay2;
    }

    public Integer getBlackStartRelay() {
        return blackStartRelay;
    }

    public void setBlackStartRelay(Integer blackStartRelay) {
        this.blackStartRelay = blackStartRelay;
    }

    public Integer getGenVoltage() {
        return genVoltage;
    }

    public void setGenVoltage(Integer genVoltage) {
        this.genVoltage = genVoltage;
    }

    public Integer getGridPhaseConSet() {
        return gridPhaseConSet;
    }

    public void setGridPhaseConSet(Integer gridPhaseConSet) {
        this.gridPhaseConSet = gridPhaseConSet;
    }

    public Integer getRunStatus() {
        return runStatus;
    }

    public void setRunStatus(Integer runStatus) {
        this.runStatus = runStatus;
    }

    public Integer getReportType() {
        return reportType;
    }

    public void setReportType(Integer reportType) {
        this.reportType = reportType;
    }

    public List<Integer> getInfiStatus() {
        return infiStatus;
    }

    public void setInfiStatus(List<Integer> infiStatus) {
        this.infiStatus = infiStatus;
    }

    public List<String> getFhpSn() {
        return fhpSn;
    }

    public void setFhpSn(List<String> fhpSn) {
        this.fhpSn = fhpSn;
    }

    public BigDecimal getpUti() {
        return pUti;
    }

    public void setpUti(BigDecimal pUti) {
        this.pUti = pUti;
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

    public BigDecimal getKwhFhpDi() {
        return kwhFhpDi;
    }

    public void setKwhFhpDi(BigDecimal kwhFhpDi) {
        this.kwhFhpDi = kwhFhpDi;
    }

    public BigDecimal getKwhFhpChg() {
        return kwhFhpChg;
    }

    public void setKwhFhpChg(BigDecimal kwhFhpChg) {
        this.kwhFhpChg = kwhFhpChg;
    }

    public BigDecimal getKwhLoad() {
        return kwhLoad;
    }

    public void setKwhLoad(BigDecimal kwhLoad) {
        this.kwhLoad = kwhLoad;
    }

    public BigDecimal getSoc() {
        return soc;
    }

    public void setSoc(BigDecimal soc) {
        this.soc = soc;
    }

    public BigDecimal getKwhV2l() {
        return kwhV2l;
    }

    public void setKwhV2l(BigDecimal kwhV2l) {
        this.kwhV2l = kwhV2l;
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

    public List<BigDecimal> getKwhIqLoad1() {
        return kwhIqLoad1;
    }

    public void setKwhIqLoad1(List<BigDecimal> kwhIqLoad1) {
        this.kwhIqLoad1 = kwhIqLoad1;
    }

    public BigDecimal getMpptAllPower() {
        return mpptAllPower;
    }

    public void setMpptAllPower(BigDecimal mpptAllPower) {
        this.mpptAllPower = mpptAllPower;
    }

    public List<BigDecimal> getMpptActPower() {
        return mpptActPower;
    }

    public void setMpptActPower(List<BigDecimal> mpptActPower) {
        this.mpptActPower = mpptActPower;
    }

    public List<Integer> getMpptSta() {
        return mpptSta;
    }

    public void setMpptSta(List<Integer> mpptSta) {
        this.mpptSta = mpptSta;
    }

    public BigDecimal gettAmb() {
        return tAmb;
    }

    public void settAmb(BigDecimal tAmb) {
        this.tAmb = tAmb;
    }

    public List<Integer> getMainSw() {
        return mainSw;
    }

    public void setMainSw(List<Integer> mainSw) {
        this.mainSw = mainSw;
    }

    public List<Integer> getProLoad() {
        return proLoad;
    }

    public void setProLoad(List<Integer> proLoad) {
        this.proLoad = proLoad;
    }

    public List<Integer> getPeStat() {
        return peStat;
    }

    public void setPeStat(List<Integer> peStat) {
        this.peStat = peStat;
    }

    public List<Integer> getDoStatus() {
        return doStatus;
    }

    public void setDoStatus(List<Integer> doStatus) {
        this.doStatus = doStatus;
    }

    public List<Integer> getBmsWork() {
        return bmsWork;
    }

    public void setBmsWork(List<Integer> bmsWork) {
        this.bmsWork = bmsWork;
    }

    public List<Integer> getBmsHeatState() {
        return bmsHeatState;
    }

    public void setBmsHeatState(List<Integer> bmsHeatState) {
        this.bmsHeatState = bmsHeatState;
    }

    public List<Integer> getDi() {
        return di;
    }

    public void setDi(List<Integer> di) {
        this.di = di;
    }

    public Integer getSignal() {
        return signal;
    }

    public void setSignal(Integer signal) {
        this.signal = signal;
    }

    public Integer getElecnetState() {
        return elecnetState;
    }

    public void setElecnetState(Integer elecnetState) {
        this.elecnetState = elecnetState;
    }

    public Integer getSlaverStat() {
        return slaverStat;
    }

    public void setSlaverStat(Integer slaverStat) {
        this.slaverStat = slaverStat;
    }

    public BigDecimal getSolarSupply() {
        return solarSupply;
    }

    public void setSolarSupply(BigDecimal solarSupply) {
        this.solarSupply = solarSupply;
    }

    public BigDecimal getpUse() {
        return pUse;
    }

    public void setpUse(BigDecimal pUse) {
        this.pUse = pUse;
    }

    public List<BigDecimal> getFhpSoc() {
        return fhpSoc;
    }

    public void setFhpSoc(List<BigDecimal> fhpSoc) {
        this.fhpSoc = fhpSoc;
    }

    public List<BigDecimal> getFhpPower() {
        return fhpPower;
    }

    public void setFhpPower(List<BigDecimal> fhpPower) {
        this.fhpPower = fhpPower;
    }

    public Integer getGenEn() {
        return genEn;
    }

    public void setGenEn(Integer genEn) {
        this.genEn = genEn;
    }

    public Integer getGenStat() {
        return genStat;
    }

    public void setGenStat(Integer genStat) {
        this.genStat = genStat;
    }

    public Long getKwhSolarLoad() {
        return kwhSolarLoad;
    }

    public void setKwhSolarLoad(Long kwhSolarLoad) {
        this.kwhSolarLoad = kwhSolarLoad;
    }

    public Long getKwhGridLoad() {
        return kwhGridLoad;
    }

    public void setKwhGridLoad(Long kwhGridLoad) {
        this.kwhGridLoad = kwhGridLoad;
    }

    public Long getKwhFhpLoad() {
        return kwhFhpLoad;
    }

    public void setKwhFhpLoad(Long kwhFhpLoad) {
        this.kwhFhpLoad = kwhFhpLoad;
    }

    public Long getKwhGenLoad() {
        return kwhGenLoad;
    }

    public void setKwhGenLoad(Long kwhGenLoad) {
        this.kwhGenLoad = kwhGenLoad;
    }

    public Integer getWifiSignal() {
        return wifiSignal;
    }

    public void setWifiSignal(Integer wifiSignal) {
        this.wifiSignal = wifiSignal;
    }

    public Integer getConnType() {
        return connType;
    }

    public void setConnType(Integer connType) {
        this.connType = connType;
    }

    public Integer getSolarPower() {
        return solarPower;
    }

    public void setSolarPower(Integer solarPower) {
        this.solarPower = solarPower;
    }

    public Integer getDSPNEMPVPower() {
        return DSPNEMPVPower;
    }

    public void setDSPNEMPVPower(Integer DSPNEMPVPower) {
        this.DSPNEMPVPower = DSPNEMPVPower;
    }

    public Integer getRemoteSolar1Power() {
        return remoteSolar1Power;
    }

    public void setRemoteSolar1Power(Integer remoteSolar1Power) {
        this.remoteSolar1Power = remoteSolar1Power;
    }

    public Integer getRemoteSolar2Power() {
        return remoteSolar2Power;
    }

    public void setRemoteSolar2Power(Integer remoteSolar2Power) {
        this.remoteSolar2Power = remoteSolar2Power;
    }

    public Integer getRemoteSolarEn() {
        return remoteSolarEn;
    }

    public void setRemoteSolarEn(Integer remoteSolarEn) {
        this.remoteSolarEn = remoteSolarEn;
    }

    public BigDecimal getGridChBat() {
        return gridChBat;
    }

    public void setGridChBat(BigDecimal gridChBat) {
        this.gridChBat = gridChBat;
    }

    public BigDecimal getSoOutGrid() {
        return soOutGrid;
    }

    public void setSoOutGrid(BigDecimal soOutGrid) {
        this.soOutGrid = soOutGrid;
    }

    public BigDecimal getSoChBat() {
        return soChBat;
    }

    public void setSoChBat(BigDecimal soChBat) {
        this.soChBat = soChBat;
    }

    public BigDecimal getGenChBat() {
        return genChBat;
    }

    public void setGenChBat(BigDecimal genChBat) {
        this.genChBat = genChBat;
    }

    public BigDecimal getSinHTemp() {
        return sinHTemp;
    }

    public void setSinHTemp(BigDecimal sinHTemp) {
        this.sinHTemp = sinHTemp;
    }

    public BigDecimal getSinLTemp() {
        return sinLTemp;
    }

    public void setSinLTemp(BigDecimal sinLTemp) {
        this.sinLTemp = sinLTemp;
    }

    public BigDecimal getBatOutGrid() {
        return batOutGrid;
    }

    public void setBatOutGrid(BigDecimal batOutGrid) {
        this.batOutGrid = batOutGrid;
    }

    public Integer getThreePhasePvPower() {
        return threePhasePvPower;
    }

    public void setThreePhasePvPower(Integer threePhasePvPower) {
        this.threePhasePvPower = threePhasePvPower;
    }

    public Integer getBfpvApboxRelay() {
        return bfpvApboxRelay;
    }

    public void setBfpvApboxRelay(Integer bfpvApboxRelay) {
        this.bfpvApboxRelay = bfpvApboxRelay;
    }

    public Integer getOffGridReason() {
        return offGridReason;
    }

    public void setOffGridReason(Integer offGridReason) {
        this.offGridReason = offGridReason;
    }

    public Integer getV2lModeEnable() {
        return v2lModeEnable;
    }

    public void setV2lModeEnable(Integer v2lModeEnable) {
        this.v2lModeEnable = v2lModeEnable;
    }

    public Integer getV2lRunState() {
        return v2lRunState;
    }

    public void setV2lRunState(Integer v2lRunState) {
        this.v2lRunState = v2lRunState;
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

    public BigDecimal getMPanPv1Wh() {
        return mPanPv1Wh;
    }

    public void setMPanPv1Wh(BigDecimal mPanPv1Wh) {
        this.mPanPv1Wh = mPanPv1Wh;
    }

    public BigDecimal getMPanPv2Wh() {
        return mPanPv2Wh;
    }

    public void setMPanPv2Wh(BigDecimal mPanPv2Wh) {
        this.mPanPv2Wh = mPanPv2Wh;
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

    public BigDecimal getmPanPv1Power() {
        return mPanPv1Power;
    }

    public void setmPanPv1Power(BigDecimal mPanPv1Power) {
        this.mPanPv1Power = mPanPv1Power;
    }

    public BigDecimal getmPanPv2Power() {
        return mPanPv2Power;
    }

    public void setmPanPv2Power(BigDecimal mPanPv2Power) {
        this.mPanPv2Power = mPanPv2Power;
    }

    public BigDecimal getKwhIqLoadGen() {
        return kwhIqLoadGen;
    }

    public void setKwhIqLoadGen(BigDecimal kwhIqLoadGen) {
        this.kwhIqLoadGen = kwhIqLoadGen;
    }

    public Integer getCsipAuxMdLinkStatus() {
        return csipAuxMdLinkStatus;
    }

    public void setCsipAuxMdLinkStatus(Integer csipAuxMdLinkStatus) {
        this.csipAuxMdLinkStatus = csipAuxMdLinkStatus;
    }

    public String getApbox20Pv() {
        return apbox20Pv;
    }

    public void setApbox20Pv(String apbox20Pv) {
        this.apbox20Pv = apbox20Pv;
    }

    public String getMpptEngyArry() {
        return mpptEngyArry;
    }

    public void setMpptEngyArry(String mpptEngyArry) {
        this.mpptEngyArry = mpptEngyArry;
    }

    public String getAhubRelaySta() {
        return ahubRelaySta;
    }

    public void setAhubRelaySta(String ahubRelaySta) {
        this.ahubRelaySta = ahubRelaySta;
    }

    public BigDecimal getBatHeatPwr() {
        return batHeatPwr;
    }

    public void setBatHeatPwr(BigDecimal batHeatPwr) {
        this.batHeatPwr = batHeatPwr;
    }

    public BigDecimal getBatHeatEngy() {
        return batHeatEngy;
    }

    public void setBatHeatEngy(BigDecimal batHeatEngy) {
        this.batHeatEngy = batHeatEngy;
    }

    public BigDecimal getFhpActPwr() {
        return fhpActPwr;
    }

    public void setFhpActPwr(BigDecimal fhpActPwr) {
        this.fhpActPwr = fhpActPwr;
    }

    public BigDecimal getFhpActChEngy() {
        return fhpActChEngy;
    }

    public void setFhpActChEngy(BigDecimal fhpActChEngy) {
        this.fhpActChEngy = fhpActChEngy;
    }

    public BigDecimal getFhpActDischEngy() {
        return fhpActDischEngy;
    }

    public void setFhpActDischEngy(BigDecimal fhpActDischEngy) {
        this.fhpActDischEngy = fhpActDischEngy;
    }

    public Integer getBpsRunStatus() {
        return bpsRunStatus;
    }

    public void setBpsRunStatus(Integer bpsRunStatus) {
        this.bpsRunStatus = bpsRunStatus;
    }

    @Override
    public String toString() {
        return "UserRuntimeData{" +
                "mode=" + mode +
                ", name='" + name + '\'' +
                ", electricityType=" + electricityType +
                ", gridRelay2=" + gridRelay2 +
                ", pvRelay2=" + pvRelay2 +
                ", blackStartRelay=" + blackStartRelay +
                ", genVoltage=" + genVoltage +
                ", gridPhaseConSet=" + gridPhaseConSet +
                ", runStatus=" + runStatus +
                ", reportType=" + reportType +
                ", infiStatus=" + infiStatus +
                ", fhpSn=" + fhpSn +
                ", pUti=" + pUti +
                ", pSun=" + pSun +
                ", pGen=" + pGen +
                ", pFhp=" + pFhp +
                ", pLoad=" + pLoad +
                ", kwhUtiIn=" + kwhUtiIn +
                ", kwhUtiOut=" + kwhUtiOut +
                ", kwhSun=" + kwhSun +
                ", kwhGen=" + kwhGen +
                ", kwhFhpDi=" + kwhFhpDi +
                ", kwhFhpChg=" + kwhFhpChg +
                ", kwhLoad=" + kwhLoad +
                ", soc=" + soc +
                ", kwhV2l=" + kwhV2l +
                ", kwhV2lToFhp=" + kwhV2lToFhp +
                ", kwhV2lToHome=" + kwhV2lToHome +
                ", kwhIqLoad1=" + kwhIqLoad1 +
                ", mpptAllPower=" + mpptAllPower +
                ", mpptActPower=" + mpptActPower +
                ", mpptSta=" + mpptSta +
                ", tAmb=" + tAmb +
                ", mainSw=" + mainSw +
                ", proLoad=" + proLoad +
                ", peStat=" + peStat +
                ", doStatus=" + doStatus +
                ", bmsWork=" + bmsWork +
                ", bmsHeatState=" + bmsHeatState +
                ", di=" + di +
                ", signal=" + signal +
                ", elecnetState=" + elecnetState +
                ", slaverStat=" + slaverStat +
                ", solarSupply=" + solarSupply +
                ", pUse=" + pUse +
                ", fhpSoc=" + fhpSoc +
                ", fhpPower=" + fhpPower +
                ", genEn=" + genEn +
                ", genStat=" + genStat +
                ", kwhSolarLoad=" + kwhSolarLoad +
                ", kwhGridLoad=" + kwhGridLoad +
                ", kwhFhpLoad=" + kwhFhpLoad +
                ", kwhGenLoad=" + kwhGenLoad +
                ", wifiSignal=" + wifiSignal +
                ", connType=" + connType +
                ", solarPower=" + solarPower +
                ", DSPNEMPVPower=" + DSPNEMPVPower +
                ", remoteSolar1Power=" + remoteSolar1Power +
                ", remoteSolar2Power=" + remoteSolar2Power +
                ", remoteSolarEn=" + remoteSolarEn +
                ", gridChBat=" + gridChBat +
                ", soOutGrid=" + soOutGrid +
                ", soChBat=" + soChBat +
                ", genChBat=" + genChBat +
                ", sinHTemp=" + sinHTemp +
                ", sinLTemp=" + sinLTemp +
                ", batOutGrid=" + batOutGrid +
                ", threePhasePvPower=" + threePhasePvPower +
                ", bfpvApboxRelay=" + bfpvApboxRelay +
                ", offGridReason=" + offGridReason +
                ", v2lModeEnable=" + v2lModeEnable +
                ", v2lRunState=" + v2lRunState +
                ", proximalSolarWh=" + proximalSolarWh +
                ", mpptWh=" + mpptWh +
                ", remoteSolar1Wh=" + remoteSolar1Wh +
                ", remoteSolar2Wh=" + remoteSolar2Wh +
                ", remoteSolar3Wh=" + remoteSolar3Wh +
                ", meterkitPvWh=" + meterkitPvWh +
                ", secondaryPvWh=" + secondaryPvWh +
                ", mPanPv1Wh=" + mPanPv1Wh +
                ", mPanPv2Wh=" + mPanPv2Wh +
                ", acPower=" + acPower +
                ", aggAcPvPower=" + aggAcPvPower +
                ", mPanPv1Power=" + mPanPv1Power +
                ", mPanPv2Power=" + mPanPv2Power +
                ", kwhIqLoadGen=" + kwhIqLoadGen +
                ", csipAuxMdLinkStatus=" + csipAuxMdLinkStatus +
                ", apbox20Pv='" + apbox20Pv + '\'' +
                ", mpptEngyArry='" + mpptEngyArry + '\'' +
                ", ahubRelaySta='" + ahubRelaySta + '\'' +
                ", batHeatPwr=" + batHeatPwr +
                ", batHeatEngy=" + batHeatEngy +
                ", fhpActPwr=" + fhpActPwr +
                ", fhpActChEngy=" + fhpActChEngy +
                ", fhpActDischEngy=" + fhpActDischEngy +
                ", bpsRunStatus=" + bpsRunStatus +
                '}';
    }
}
