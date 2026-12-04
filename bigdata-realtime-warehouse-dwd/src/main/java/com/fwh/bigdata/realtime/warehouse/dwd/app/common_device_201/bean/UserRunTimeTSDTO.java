package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import com.alibaba.fastjson.annotation.JSONField;

import java.io.Serial;
import java.io.Serializable;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;

/**
 * 存入Kafka中的实体类
 * 单位是Kw  或者 Kwh
 *
 * @author soren.huang
 * &#064;date  2026-07-08
 */
public class UserRunTimeTSDTO implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * 设备ID
     */
    @JSONField(name = "gateway_id")
    private String gatewayId;

    /**
     * 处理时间UTC
     */
    @JSONField(name = "utc_time")
    private String utcTime;

    /**
     * 时间戳
     */
    @JSONField(name = "time_stamp")
    private Long timeStamp;

    /**
     * 日志版本
     */
    @JSONField(name = "log_version")
    private Integer logVersion;

    /**
     * 时区信息
     */
    @JSONField(name = "zone_info")
    private String zoneInfo;

    /**
     * EMS当前工作模式
     */
    @JSONField(name = "mode")
    private Integer mode;

    @JSONField(name = "name")
    private String name;

    @JSONField(name = "main_sw")
    private List<Integer> mainSW;

    /**
     * 市电网状态
     * 0：正常；1：故障
     */
    @JSONField(name = "elecnet_state")
    private Integer elecnetState;

    /**
     * 太阳能,光伏发电电量
     */
    @JSONField(name = "kwh_sun")
    private BigDecimal kwhSun;

    /**
     * 发电机,发电机供电电量
     */
    @JSONField(name = "kwh_gen")
    private BigDecimal kwhGen;

    /**
     * 市电输入,市电口输入电量
     */
    @JSONField(name = "kwh_uti_in")
    private BigDecimal kwhUtiIn;

    /**
     * 市电输出,市电口输出电量
     */
    @JSONField(name = "kwh_uti_out")
    private BigDecimal kwhUtiOut;

    /**
     * INFI输入,FHP充电电量
     */
    @JSONField(name = "kwh_fhp_chg")
    private BigDecimal kwhFhpChg;

    /**
     * INFI输出,FHP放电电量
     */
    @JSONField(name = "kwh_fhp_di")
    private BigDecimal kwhFhpDi;

    /**
     * 用户电量
     */
    @JSONField(name = "kwh_load")
    private BigDecimal kwhLoad;

    /**
     * 电网给家庭负载电量
     */
    @JSONField(name = "kwh_grid_load")
    private BigDecimal kwhGridLoad;

    /**
     * 光伏到家庭负载电量
     */
    @JSONField(name = "kwh_solar_load")
    private BigDecimal kwhSolarLoad;

    /**
     * FHP到家庭负载电量
     */
    @JSONField(name = "kwh_fhp_load")
    private BigDecimal kwhFhpLoad;

    /**
     * V2L电量
     */
    @JSONField(name = "kwh_v2l")
    private BigDecimal kwhV2l;

    /**
     * v2l给电池充电电量
     */
    @JSONField(name = "kwh_v2l_to_fhp")
    private BigDecimal kwhV2lToFhp;

    /**
     * (201  46) 发电机供载量
     */
    @JSONField(name = "kwh_gen_load")
    private BigDecimal kwhGenLoad;

    /**
     * 电网给FHP充电电量
     */
    @JSONField(name = "grid_ch_bat")
    private BigDecimal gridChBat;

    /**
     * FHP馈网电量
     */
    @JSONField(name = "bat_out_grid")
    private BigDecimal batOutGrid;

    /**
     * (201 58)油机充电量日统计
     */
    @JSONField(name = "gen_ch_bat")
    private BigDecimal genChBat;

    /**
     * 光伏给FHP充电电量
     */
    @JSONField(name = "so_ch_bat")
    private BigDecimal soChBat;

    /**
     * 光伏输出到电网电量
     */
    @JSONField(name = "so_out_grid")
    private BigDecimal soOutGrid;

    /**
     * 太阳能功率
     */
    @JSONField(name = "p_sun")
    private BigDecimal pSun;

    /**
     * 发电机功率
     */
    @JSONField(name = "p_gen")
    private BigDecimal pGen;

    /**
     * 市电功率
     */
    @JSONField(name = "p_uti")
    private BigDecimal pUti;

    /**
     * FHP功率
     */
    @JSONField(name = "p_fhp")
    private BigDecimal pFhp;

    /**
     * 家用负载功率
     */
    @JSONField(name = "p_load")
    private BigDecimal pLoad;

    /**
     * soc
     */
    @JSONField(name = "soc")
    private BigDecimal soc;

    /**
     * 系统电量
     */
    @JSONField(name = "kwh_total")
    private BigDecimal kwhTotal;

    /**
     * ems状态
     */
    @JSONField(name = "run_status")
    private Integer runStatus;

    /**
     * 设备时间
     */
    @JSONField(name = "device_time")
    private LocalDateTime deviceTime;

    /**
     * 在一天中的点位
     */
    @JSONField(name = "slot_index")
    private Integer slotIndex;

    /**
     * 版本号
     */
    @JSONField(name = "protocol_ver")
    private String protocolVer;

    /**
     * agatePv近端光伏h 单位kwh
     */
    @JSONField(name = "proximal_solar_wh")
    private BigDecimal proximalSolarWh;

    /**
     * 所有MPPT日电量 单位kwh
     */
    @JSONField(name = "mppt_wh")
    private BigDecimal mpptWh;

    /**
     * 远端光伏1日电量 单位kwh
     */
    @JSONField(name = "remote_solar1_wh")
    private BigDecimal remoteSolar1Wh;

    /**
     * 远端光伏2日电量 单位kwh
     */
    @JSONField(name = "remote_solar2_wh")
    private BigDecimal remoteSolar2Wh;

    /**
     * 远端光伏3日电量 单位kwh
     */
    @JSONField(name = "remote_solar3_wh")
    private BigDecimal remoteSolar3Wh;

    /**
     * meterkit日电量 单位KWh
     */
    @JSONField(name = "meterkit_pv_wh")
    private BigDecimal meterkitPvWh;

    /**
     * secondaryPv第二辅助电表 单位KWh
     */
    @JSONField(name = "secondary_pv_wh")
    private BigDecimal secondaryPvWh;

    /**
     * 主配电盘光伏1日电量
     */
    @JSONField(name = "m_pan_pv1_wh")
    private BigDecimal mPanPv1Wh;

    /**
     * 主配电盘光伏2日电量
     */
    @JSONField(name = "m_pan_pv2_wh")
    private BigDecimal mPanPv2Wh;

    /**
     * v2l功率
     */
    @JSONField(name = "ev_power")
    private BigDecimal evPower;

    /**
     * 逆变器产生的交流功率（瓦）
     */
    @JSONField(name = "ac_power")
    private BigDecimal acPower;

    /**
     * 交流光伏功率--新加
     */
    @JSONField(name = "agg_ac_pv_power")
    private BigDecimal aggAcPvPower;

    /**
     * iPE当前运行状态
     */
    @JSONField(name = "pe_stat")
    private List<Integer> peStat;

    /**
     * BMS工作状态
     */
    @JSONField(name = "bms_work")
    private List<Integer> bmsWork;

    /**
     * v2l给家庭负载消耗电量 单位KWh
     */
    @JSONField(name = "kwh_v2l_to_home")
    private BigDecimal kwhV2lToHome;

    /**
     * 电价类型
     */
    @JSONField(name = "electricity_type")
    private Integer electricityType;

    /**
     * 市电继电器2状态
     */
    @JSONField(name = "grid_relay2")
    private Integer gridRelay2;

    /**
     * 光伏继电器2状态
     */
    @JSONField(name = "pv_relay2")
    private Integer pvRelay2;

    /**
     * 黑启动继电器状态
     */
    @JSONField(name = "black_start_relay")
    private Integer blackStartRelay;

    /**
     * 油机电压
     */
    @JSONField(name = "gen_voltage")
    private Integer genVoltage;

    /**
     * 市电相制设置
     */
    @JSONField(name = "grid_phase_con_set")
    private Integer gridPhaseConSet;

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
    @JSONField(name = "fhp_sn")
    private List<String> fhpSn;

    /**
     * 智能负载线路使用电量
     */
    @JSONField(name = "kwh_iq_load1")
    private List<BigDecimal> kwhIqLoad1;

    /**
     * MPPT光伏总功率(单位KW) 直流光伏功率
     */
    @JSONField(name = "mppt_all_power")
    private BigDecimal mpptAllPower;

    /**
     * MPPT光伏有功功率
     */
    @JSONField(name = "mppt_act_power")
    private List<BigDecimal> mpptActPower;

    /**
     * MPPT工作状态
     */
    @JSONField(name = "mppt_sta")
    private List<Integer> mpptSta;

    /**
     * 环境温度 单位℃
     */
    @JSONField(name = "t_amb")
    private BigDecimal tAmb;

    /**
     * 编程负载状态 [1,0,1] 代表 3 个编程负载状态； 0：断开，1：闭合
     */
    @JSONField(name = "pro_load")
    private List<Integer> proLoad;

    /**
     * 干接点继电器输出状态 [1,0,1,0] 代表 4 个干接点继电器输出状态 0：断开，1：闭合
     */
    @JSONField(name = "do_status")
    private List<Integer> doStatus;

    /**
     * BMS加热状态,[0, 1, 3, 7, 15]
     */
    @JSONField(name = "bms_heat_state")
    private List<Integer> bmsHeatState;

    /**
     * 输入干接点状态 [1,0,1,0] 代表 4 个编输入干接点状态 0：断开，1：闭合
     */
    @JSONField(name = "di")
    private List<Integer> di;


    /**
     * 4g 信号强度
     */
    @JSONField(name = "signal")
    private Integer signal;

    /**
     * EMS当前运行状态: 0：初始化，1：参数获取；2：监听；3：待机；4：市电并网运行；5：离网运行；6:油机并网运行 7：故障
     */
    @JSONField(name = "slaver_stat")
    private Integer slaverStat;

    /**
     * 太阳能直供率
     */
    @JSONField(name = "solar_supply")
    private BigDecimal solarSupply;

    /**
     * 自发自用率
     */
    @JSONField(name = "p_use")
    private BigDecimal pUse;

    /**
     * FHP电池SOC
     */
    @JSONField(name = "fhp_soc")
    private List<BigDecimal> fhpSoc;

    /**
     * FHP有功功率
     */
    @JSONField(name = "fhp_power")
    private List<BigDecimal> fhpPower;

    /**
     * 发电机接入使能(默认-0不使能 1使能)
     */
    @JSONField(name = "gen_en")
    private Integer genEn;

    /**
     * 发电机状态(0不使能 1停机 2启动 3运行 4退出 5故障)
     */
    @JSONField(name = "gen_stat")
    private Integer genStat;

    /**
     * wifi信号强度
     */
    @JSONField(name = "wifi_signal")
    private Integer wifiSignal;

    /**
     * 连接方式(0：未接入网络 1：eth0 2：eth1 3：wifi 4：4G)
     */
    @JSONField(name = "conn_type")
    private Integer connType;

    /**
     * 近端光伏功率
     */
    @JSONField(name = "solar_power")
    private Integer solarPower;

    /**
     * DSP内置电表NEM光伏功率
     */
    @JSONField(name = "dsp_nem_pv_power")
    private Integer dspNemPvPower;

    /**
     * 远端光伏1功率
     */
    @JSONField(name = "remote_solar1_power")
    private Integer remoteSolar1Power;

    /**
     * 远端光伏2功率
     */
    @JSONField(name = "remote_solar2_power")
    private Integer remoteSolar2Power;

    /**
     * 远端光伏接入使能
     */
    @JSONField(name = "remote_solar_en")
    private Integer remoteSolarEn;

    /**
     * 系统最高单体温度
     */
    @JSONField(name = "sin_h_temp")
    private BigDecimal sinHTemp;

    /**
     * 系统最低单体温度
     */
    @JSONField(name = "sin_l_temp")
    private BigDecimal sinLTemp;

    /**
     * 三相光伏功率
     */
    @JSONField(name = "three_phase_pv_power")
    private Integer threePhasePvPower;

    /**
     * BFPVApboxRelay
     */
    @JSONField(name = "bfpv_apbox_relay")
    private Integer bfpvApboxRelay;

    /**
     * 0：非主动离网状态 1：主动离网
     */
    @JSONField(name = "off_grid_reason")
    private Integer offGridReason;

    /**
     * 0:关闭紧急电源使能。1：打开紧急电源模式使能开关。
     */
    @JSONField(name = "v2l_mode_enable")
    private Integer v2lModeEnable;

    /**
     * 0：不使能 1：停机 2：启动 3：运行 4：退出 5：故障
     */
    @JSONField(name = "v2l_run_state")
    private Integer v2lRunState;

    /**
     * aPbox2.0光伏
     */
    @JSONField(name = "apbox20_pv")
    private Object apbox20Pv;

    /**
     * 主配电盘光伏1功率
     */
    @JSONField(name = "m_pan_pv1_power")
    private BigDecimal mPanPv1Power;

    /**
     * 主配电盘光伏2功率
     */
    @JSONField(name = "m_pan_pv2_power")
    private BigDecimal mPanPv2Power;

    /**
     * 智能负载线路4使用电量（油机当智能负载）
     */
    @JSONField(name = "kwh_iq_load_gen")
    private BigDecimal kwhIqLoadGen;

    /**
     * CSIP-AUX网关Modbus-TCP连接状态
     */
    @JSONField(name = "csip_aux_md_link_status")
    private Integer csipAuxMdLinkStatus;

    /**
     * 数据来源：201或209
     */
    @JSONField(name = "cmd_type")
    private Integer cmdType;

    /**
     * 是否被修复过：0-否，1-是
     */
    @JSONField(name = "is_repaired")
    private Integer isRepaired;

    /**
     * 处理时间（UTC时间）
     */
    @JSONField(name = "process_time")
    private LocalDateTime processTime;

    /**
     * 每台mppt电量
     */
    @JSONField(name = "mppt_engy_arry")
    private Object mpptEngyArry;

    /**
     * ahub继电器状态
     */
    @JSONField(name = "ahub_relay_sta")
    private Object ahubRelaySta;

    /**
     * 电池加热功率
     */
    @JSONField(name = "bat_heat_pwr")
    private BigDecimal batHeatPwr;

    /**
     * 电池加热电量
     */
    @JSONField(name = "bat_heat_engy")
    private BigDecimal batHeatEngy;

    /**
     * FHP实际功率
     */
    @JSONField(name = "fhp_act_pwr")
    private BigDecimal fhpActPwr;

    /**
     * FHP实际充电电量
     */
    @JSONField(name = "fhp_act_ch_engy")
    private BigDecimal fhpActChEngy;

    /**
     * FHP实际放电电量
     */
    @JSONField(name = "fhp_act_disch_engy")
    private BigDecimal fhpActDischEngy;

    /**
     * BPS运行状态：0:初始态 1:升级态 2:待机态 3:并网态 4:离网态 5:故障态 6:调试态 7:手动态 8:设备离线 9~15:预留
     */
    @JSONField(name = "bps_run_status")
    private Integer bpsRunStatus;

    public String getGatewayId() {
        return gatewayId;
    }

    public void setGatewayId(String gatewayId) {
        this.gatewayId = gatewayId;
    }

    public String getUtcTime() {
        return utcTime;
    }

    public void setUtcTime(String utcTime) {
        this.utcTime = utcTime;
    }

    public Long getTimeStamp() {
        return timeStamp;
    }

    public void setTimeStamp(Long timeStamp) {
        this.timeStamp = timeStamp;
    }

    public Integer getLogVersion() {
        return logVersion;
    }

    public void setLogVersion(Integer logVersion) {
        this.logVersion = logVersion;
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

    public BigDecimal getKwhSolarLoad() {
        return kwhSolarLoad;
    }

    public void setKwhSolarLoad(BigDecimal kwhSolarLoad) {
        this.kwhSolarLoad = kwhSolarLoad;
    }

    public BigDecimal getKwhFhpLoad() {
        return kwhFhpLoad;
    }

    public void setKwhFhpLoad(BigDecimal kwhFhpLoad) {
        this.kwhFhpLoad = kwhFhpLoad;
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

    public BigDecimal getBatOutGrid() {
        return batOutGrid;
    }

    public void setBatOutGrid(BigDecimal batOutGrid) {
        this.batOutGrid = batOutGrid;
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

    public BigDecimal getSoOutGrid() {
        return soOutGrid;
    }

    public void setSoOutGrid(BigDecimal soOutGrid) {
        this.soOutGrid = soOutGrid;
    }

    public BigDecimal getPSun() {
        return pSun;
    }

    public void setPSun(BigDecimal pSun) {
        this.pSun = pSun;
    }

    public BigDecimal getPGen() {
        return pGen;
    }

    public void setPGen(BigDecimal pGen) {
        this.pGen = pGen;
    }

    public BigDecimal getPUti() {
        return pUti;
    }

    public void setPUti(BigDecimal pUti) {
        this.pUti = pUti;
    }

    public BigDecimal getPFhp() {
        return pFhp;
    }

    public void setPFhp(BigDecimal pFhp) {
        this.pFhp = pFhp;
    }

    public BigDecimal getPLoad() {
        return pLoad;
    }

    public void setPLoad(BigDecimal pLoad) {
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

    public LocalDateTime getDeviceTime() {
        return deviceTime;
    }

    public void setDeviceTime(LocalDateTime deviceTime) {
        this.deviceTime = deviceTime;
    }

    public Integer getSlotIndex() {
        return slotIndex;
    }

    public void setSlotIndex(Integer slotIndex) {
        this.slotIndex = slotIndex;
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

    public BigDecimal getKwhV2lToHome() {
        return kwhV2lToHome;
    }

    public void setKwhV2lToHome(BigDecimal kwhV2lToHome) {
        this.kwhV2lToHome = kwhV2lToHome;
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

    public List<Integer> getProLoad() {
        return proLoad;
    }

    public void setProLoad(List<Integer> proLoad) {
        this.proLoad = proLoad;
    }

    public List<Integer> getDoStatus() {
        return doStatus;
    }

    public void setDoStatus(List<Integer> doStatus) {
        this.doStatus = doStatus;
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

    public BigDecimal getPUse() {
        return pUse;
    }

    public void setPUse(BigDecimal pUse) {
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

    public Integer getDspNemPvPower() {
        return dspNemPvPower;
    }

    public void setDspNemPvPower(Integer dspNemPvPower) {
        this.dspNemPvPower = dspNemPvPower;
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

    public BigDecimal getmPanPv1Power() {
        return mPanPv1Power;
    }

    public void setmPanPv1Power(BigDecimal mPanPv1Power) {
        this.mPanPv1Power = mPanPv1Power;
    }

    public Object getApbox20Pv() {
        return apbox20Pv;
    }

    public void setApbox20Pv(Object apbox20Pv) {
        this.apbox20Pv = apbox20Pv;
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

    public String getZoneInfo() {
        return zoneInfo;
    }

    public void setZoneInfo(String zoneInfo) {
        this.zoneInfo = zoneInfo;
    }

    public Integer getCmdType() {
        return cmdType;
    }

    public void setCmdType(Integer cmdType) {
        this.cmdType = cmdType;
    }

    public Integer getIsRepaired() {
        return isRepaired;
    }

    public void setIsRepaired(Integer isRepaired) {
        this.isRepaired = isRepaired;
    }

    public LocalDateTime getProcessTime() {
        return processTime;
    }

    public void setProcessTime(LocalDateTime processTime) {
        this.processTime = processTime;
    }

    public Object getMpptEngyArry() {
        return mpptEngyArry;
    }

    public void setMpptEngyArry(Object mpptEngyArry) {
        this.mpptEngyArry = mpptEngyArry;
    }

    public Object getAhubRelaySta() {
        return ahubRelaySta;
    }

    public void setAhubRelaySta(Object ahubRelaySta) {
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
        return "UserRunTimeTSDTO{" +
                "gatewayId='" + gatewayId + '\'' +
                ", utcTime='" + utcTime + '\'' +
                ", timeStamp=" + timeStamp +
                ", logVersion=" + logVersion +
                ", zoneInfo='" + zoneInfo + '\'' +
                ", mode=" + mode +
                ", name='" + name + '\'' +
                ", mainSW=" + mainSW +
                ", elecnetState=" + elecnetState +
                ", kwhSun=" + kwhSun +
                ", kwhGen=" + kwhGen +
                ", kwhUtiIn=" + kwhUtiIn +
                ", kwhUtiOut=" + kwhUtiOut +
                ", kwhFhpChg=" + kwhFhpChg +
                ", kwhFhpDi=" + kwhFhpDi +
                ", kwhLoad=" + kwhLoad +
                ", kwhGridLoad=" + kwhGridLoad +
                ", kwhSolarLoad=" + kwhSolarLoad +
                ", kwhFhpLoad=" + kwhFhpLoad +
                ", kwhV2l=" + kwhV2l +
                ", kwhV2lToFhp=" + kwhV2lToFhp +
                ", kwhGenLoad=" + kwhGenLoad +
                ", gridChBat=" + gridChBat +
                ", batOutGrid=" + batOutGrid +
                ", genChBat=" + genChBat +
                ", soChBat=" + soChBat +
                ", soOutGrid=" + soOutGrid +
                ", pSun=" + pSun +
                ", pGen=" + pGen +
                ", pUti=" + pUti +
                ", pFhp=" + pFhp +
                ", pLoad=" + pLoad +
                ", soc=" + soc +
                ", kwhTotal=" + kwhTotal +
                ", runStatus=" + runStatus +
                ", deviceTime=" + deviceTime +
                ", slotIndex=" + slotIndex +
                ", protocolVer='" + protocolVer + '\'' +
                ", proximalSolarWh=" + proximalSolarWh +
                ", mpptWh=" + mpptWh +
                ", remoteSolar1Wh=" + remoteSolar1Wh +
                ", remoteSolar2Wh=" + remoteSolar2Wh +
                ", remoteSolar3Wh=" + remoteSolar3Wh +
                ", meterkitPvWh=" + meterkitPvWh +
                ", secondaryPvWh=" + secondaryPvWh +
                ", mPanPv1Wh=" + mPanPv1Wh +
                ", mPanPv2Wh=" + mPanPv2Wh +
                ", evPower=" + evPower +
                ", acPower=" + acPower +
                ", aggAcPvPower=" + aggAcPvPower +
                ", peStat=" + peStat +
                ", bmsWork=" + bmsWork +
                ", kwhV2lToHome=" + kwhV2lToHome +
                ", electricityType=" + electricityType +
                ", gridRelay2=" + gridRelay2 +
                ", pvRelay2=" + pvRelay2 +
                ", blackStartRelay=" + blackStartRelay +
                ", genVoltage=" + genVoltage +
                ", gridPhaseConSet=" + gridPhaseConSet +
                ", reportType=" + reportType +
                ", infiStatus=" + infiStatus +
                ", fhpSn=" + fhpSn +
                ", kwhIqLoad1=" + kwhIqLoad1 +
                ", mpptAllPower=" + mpptAllPower +
                ", mpptActPower=" + mpptActPower +
                ", mpptSta=" + mpptSta +
                ", tAmb=" + tAmb +
                ", proLoad=" + proLoad +
                ", doStatus=" + doStatus +
                ", bmsHeatState=" + bmsHeatState +
                ", di=" + di +
                ", slaverStat=" + slaverStat +
                ", solarSupply=" + solarSupply +
                ", pUse=" + pUse +
                ", fhpSoc=" + fhpSoc +
                ", fhpPower=" + fhpPower +
                ", genEn=" + genEn +
                ", genStat=" + genStat +
                ", wifiSignal=" + wifiSignal +
                ", connType=" + connType +
                ", solarPower=" + solarPower +
                ", dspNemPvPower=" + dspNemPvPower +
                ", remoteSolar1Power=" + remoteSolar1Power +
                ", remoteSolar2Power=" + remoteSolar2Power +
                ", remoteSolarEn=" + remoteSolarEn +
                ", sinHTemp=" + sinHTemp +
                ", sinLTemp=" + sinLTemp +
                ", threePhasePvPower=" + threePhasePvPower +
                ", bfpvApboxRelay=" + bfpvApboxRelay +
                ", offGridReason=" + offGridReason +
                ", v2lModeEnable=" + v2lModeEnable +
                ", v2lRunState=" + v2lRunState +
                ", apbox20Pv=" + apbox20Pv +
                ", mPanPv1Power=" + mPanPv1Power +
                ", mPanPv2Power=" + mPanPv2Power +
                ", kwhIqLoadGen=" + kwhIqLoadGen +
                ", csipAuxMdLinkStatus=" + csipAuxMdLinkStatus +
                ", cmdType=" + cmdType +
                ", isRepaired=" + isRepaired +
                ", processTime=" + processTime +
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
