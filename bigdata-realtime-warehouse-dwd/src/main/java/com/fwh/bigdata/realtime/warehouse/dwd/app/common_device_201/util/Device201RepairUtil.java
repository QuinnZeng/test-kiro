package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util;

import com.alibaba.fastjson.JSON;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.GlobalAnalyzeConstantConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.utils.CollectionUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.ToolUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.*;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.AnalyzeConstants;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.SystemTureIntegerEnums;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.TouTemplateConstant;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.java.tuple.Tuple2;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.*;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

/**
 * 201数据修复业务工具类
 *
 * @author soren.huang
 * &#064;date  2026-07-09
 */
public class Device201RepairUtil implements Serializable {

    @Serial
    private final static long serialVersionUID = 1L;

    private final Logger log = LoggerFactory.getLogger(Device201RepairUtil.class);

    private GlobalAnalyzeConstantConfig globalAnalyzeConstantConfig;
    private String gatewayId;

    public Device201RepairUtil() {
    }

    public Device201RepairUtil(GlobalAnalyzeConstantConfig globalAnalyzeConstantConfig, String gatewayId) {
        this.globalAnalyzeConstantConfig = globalAnalyzeConstantConfig;
        this.gatewayId = gatewayId;
    }

    public GlobalAnalyzeConstantConfig getGlobalAnalyzeConstantConfig() {
        return globalAnalyzeConstantConfig;
    }

    public UserRuntimeData dataArea2UserRuntime(String dataArea) {
        return JSON.parseObject(dataArea, UserRuntimeData.class);
    }

    public UserRunTimeTSDTO buildDTO(UserRuntimeData userRuntimeData, String gatewayId,
                                     LocalDateTime deviceTime, IotGatewayProtocoVerDTO iotGatewayProtocoVerDTO,
                                     Integer rtgMaxWh, Mqtt mqtt, String zoneInfo, Integer cmdType) {
        UserRunTimeTSDTO tsDTO = new UserRunTimeTSDTO();
        tsDTO.setMode(userRuntimeData.getMode());
        tsDTO.setElecnetState(userRuntimeData.getElecnetState());
        tsDTO.setKwhV2l(userRuntimeData.getKwhV2l());
        tsDTO.setKwhV2lToFhp(userRuntimeData.getKwhV2lToFhp());
        tsDTO.setKwhV2lToHome(userRuntimeData.getKwhV2lToHome());
        tsDTO.setGatewayId(gatewayId);
        tsDTO.setKwhSun(ToolUtils.convertBigDecimalScale(userRuntimeData.getKwhSun()));
        tsDTO.setKwhGen(ToolUtils.convertBigDecimalScale(userRuntimeData.getKwhGen()));
        tsDTO.setKwhUtiIn(ToolUtils.convertBigDecimalScale(userRuntimeData.getKwhUtiIn()));
        tsDTO.setKwhUtiOut(ToolUtils.convertBigDecimalScale(userRuntimeData.getKwhUtiOut()));
        tsDTO.setKwhFhpChg(ToolUtils.convertBigDecimalScale(userRuntimeData.getKwhFhpChg()));
        tsDTO.setKwhFhpDi(ToolUtils.convertBigDecimalScale(userRuntimeData.getKwhFhpDi()));
        tsDTO.setKwhLoad(ToolUtils.convertBigDecimalScale(userRuntimeData.getKwhLoad()));

        // 经EMS确认后，单位是KW的 AWS 版本号是V10R10B09D00 需要除以1000
        if ("V10R10B09D00".equals(iotGatewayProtocoVerDTO.getAwsVersion())) {
            tsDTO.setBatOutGrid(ToolUtils.convertWToKW(userRuntimeData.getBatOutGrid()));
            tsDTO.setSoOutGrid(ToolUtils.convertWToKW(userRuntimeData.getSoOutGrid()));
            tsDTO.setSoChBat(ToolUtils.convertWToKW(userRuntimeData.getSoChBat()));
            tsDTO.setGridChBat(ToolUtils.convertWToKW(userRuntimeData.getGridChBat()));
            tsDTO.setGenChBat(ToolUtils.convertWToKW(userRuntimeData.getGenChBat()));
        } else {
            tsDTO.setBatOutGrid(ToolUtils.convertBigDecimalScale(userRuntimeData.getBatOutGrid()));
            tsDTO.setSoOutGrid(ToolUtils.convertBigDecimalScale(userRuntimeData.getSoOutGrid()));
            tsDTO.setSoChBat(ToolUtils.convertBigDecimalScale(userRuntimeData.getSoChBat()));
            tsDTO.setGridChBat(ToolUtils.convertBigDecimalScale(userRuntimeData.getGridChBat()));
            tsDTO.setGenChBat(ToolUtils.convertBigDecimalScale(userRuntimeData.getGenChBat()));
        }

        tsDTO.setKwhGridLoad(ToolUtils.convertWToKW(userRuntimeData.getKwhGridLoad()));
        tsDTO.setKwhSolarLoad(ToolUtils.convertWToKW(userRuntimeData.getKwhSolarLoad()));
        tsDTO.setKwhFhpLoad(ToolUtils.convertWToKW((userRuntimeData.getKwhFhpLoad())));
        tsDTO.setKwhGenLoad(ToolUtils.convertWToKW(userRuntimeData.getKwhGenLoad()));
        tsDTO.setGenStat(userRuntimeData.getGenStat());

        tsDTO.setProximalSolarWh(userRuntimeData.getProximalSolarWh());
        tsDTO.setMpptWh(userRuntimeData.getMpptWh());
        tsDTO.setRemoteSolar1Wh(userRuntimeData.getRemoteSolar1Wh());
        tsDTO.setRemoteSolar2Wh(userRuntimeData.getRemoteSolar2Wh());
        tsDTO.setRemoteSolar3Wh(userRuntimeData.getRemoteSolar3Wh());
        tsDTO.setMeterkitPvWh(userRuntimeData.getMeterkitPvWh());
        tsDTO.setSecondaryPvWh(userRuntimeData.getSecondaryPvWh());

        if (handlePSunJudge(iotGatewayProtocoVerDTO)) {
            Float pNemp = userRuntimeData.getDSPNEMPVPower() == null ? 0 : Float.valueOf(userRuntimeData.getDSPNEMPVPower()) / 10f;
            tsDTO.setPSun(ToolUtils.addBigDecimal(userRuntimeData.getpSun(), ToolUtils.convertFloatToBigDecimal(pNemp)));
        } else {
            tsDTO.setPSun(ToolUtils.convertBigDecimalScale(userRuntimeData.getpSun()));
        }
        tsDTO.setPGen(ToolUtils.convertBigDecimalScale(userRuntimeData.getpGen()));
        tsDTO.setPUti(ToolUtils.convertBigDecimalScale(userRuntimeData.getpUti()));
        tsDTO.setPFhp(userRuntimeData.getRunStatus() != 0 ? ToolUtils.convertBigDecimalScale(userRuntimeData.getpFhp()) : BigDecimal.ZERO);
        tsDTO.setPLoad(ToolUtils.convertBigDecimalScale(userRuntimeData.getpLoad()));
        tsDTO.setSoc(ToolUtils.convertBigDecimalScale(userRuntimeData.getSoc()));

        // 计算 kwhTotal - 优先使用 rtgMaxWh,如果未找到则使用旧方法
        if (rtgMaxWh != null && rtgMaxWh > 0) {
            tsDTO.setKwhTotal(ToolUtils.calKwhTotal(rtgMaxWh, userRuntimeData.getSoc()));
        } else {
            // 如果未找到 rtgMaxWh,使用旧方法(基于 fhpSn 数量)
            tsDTO.setKwhTotal(ToolUtils.calKwhTotal(userRuntimeData.getFhpSn(), userRuntimeData.getSoc()));
        }

        tsDTO.setRunStatus(userRuntimeData.getRunStatus());
        tsDTO.setDeviceTime(deviceTime);
        tsDTO.setUtcTime(DateUtils.format(new Timestamp(mqtt.getTimeStamp() * 1000L), defaultFormat));
        tsDTO.setProcessTime(DateUtils.nowUtc());
        tsDTO.setTimeStamp(mqtt.getTimeStamp());
        tsDTO.setCmdType(cmdType);
        tsDTO.setIsRepaired(0);
        tsDTO.setProtocolVer(iotGatewayProtocoVerDTO.getProtocolVer());
        tsDTO.setAcPower(userRuntimeData.getAcPower());
        tsDTO.setPeStat(userRuntimeData.getPeStat());
        tsDTO.setBmsWork(userRuntimeData.getBmsWork());

        // 补充其他字段
        tsDTO.setZoneInfo(zoneInfo);
        tsDTO.setName(userRuntimeData.getName());
        tsDTO.setMainSW(userRuntimeData.getMainSw());
        tsDTO.setElectricityType(userRuntimeData.getElectricityType());
        tsDTO.setGridRelay2(userRuntimeData.getGridRelay2());
        tsDTO.setPvRelay2(userRuntimeData.getPvRelay2());
        tsDTO.setBlackStartRelay(userRuntimeData.getBlackStartRelay());
        tsDTO.setGenVoltage(userRuntimeData.getGenVoltage());
        tsDTO.setGridPhaseConSet(userRuntimeData.getGridPhaseConSet());
        tsDTO.setReportType(userRuntimeData.getReportType());
        tsDTO.setInfiStatus(userRuntimeData.getInfiStatus());
        tsDTO.setFhpSn(userRuntimeData.getFhpSn());
        tsDTO.setKwhIqLoad1(userRuntimeData.getKwhIqLoad1());
        tsDTO.setMpptActPower(userRuntimeData.getMpptActPower());
        tsDTO.setMpptSta(userRuntimeData.getMpptSta());
        tsDTO.settAmb(userRuntimeData.gettAmb());
        tsDTO.setProLoad(userRuntimeData.getProLoad());
        tsDTO.setDoStatus(userRuntimeData.getDoStatus());
        tsDTO.setBmsHeatState(userRuntimeData.getBmsHeatState());
        tsDTO.setDi(userRuntimeData.getDi());
        tsDTO.setSignal(userRuntimeData.getSignal());
        tsDTO.setSlaverStat(userRuntimeData.getSlaverStat());
        tsDTO.setSolarSupply(userRuntimeData.getSolarSupply());
        tsDTO.setPUse(userRuntimeData.getpUse());
        tsDTO.setFhpSoc(userRuntimeData.getFhpSoc());
        tsDTO.setFhpPower(userRuntimeData.getFhpPower());
        tsDTO.setGenEn(userRuntimeData.getGenEn());
        tsDTO.setWifiSignal(userRuntimeData.getWifiSignal());
        tsDTO.setConnType(userRuntimeData.getConnType());
        tsDTO.setSolarPower(userRuntimeData.getSolarPower());
        tsDTO.setDspNemPvPower(userRuntimeData.getDSPNEMPVPower());
        tsDTO.setRemoteSolar1Power(userRuntimeData.getRemoteSolar1Power());
        tsDTO.setRemoteSolar2Power(userRuntimeData.getRemoteSolar2Power());
        tsDTO.setRemoteSolarEn(userRuntimeData.getRemoteSolarEn());
        tsDTO.setSinHTemp(userRuntimeData.getSinHTemp());
        tsDTO.setSinLTemp(userRuntimeData.getSinLTemp());
        tsDTO.setThreePhasePvPower(userRuntimeData.getThreePhasePvPower());
        tsDTO.setBfpvApboxRelay(userRuntimeData.getBfpvApboxRelay());
        tsDTO.setOffGridReason(userRuntimeData.getOffGridReason());
        tsDTO.setV2lModeEnable(userRuntimeData.getV2lModeEnable());
        tsDTO.setV2lRunState(userRuntimeData.getV2lRunState());
        tsDTO.setApbox20Pv(userRuntimeData.getApbox20Pv());
        tsDTO.setmPanPv1Power(userRuntimeData.getmPanPv1Power());
        tsDTO.setmPanPv2Power(userRuntimeData.getmPanPv2Power());
        tsDTO.setMPanPv1Wh(userRuntimeData.getMPanPv1Wh());
        tsDTO.setMPanPv2Wh(userRuntimeData.getMPanPv2Wh());
        tsDTO.setKwhIqLoadGen(userRuntimeData.getKwhIqLoadGen());
        tsDTO.setCsipAuxMdLinkStatus(userRuntimeData.getCsipAuxMdLinkStatus());

        tsDTO.setMpptEngyArry(userRuntimeData.getMpptEngyArry());
        tsDTO.setAhubRelaySta(userRuntimeData.getAhubRelaySta());
        tsDTO.setBatHeatPwr(userRuntimeData.getBatHeatPwr());
        tsDTO.setBatHeatEngy(userRuntimeData.getBatHeatEngy());
        tsDTO.setFhpActPwr(userRuntimeData.getFhpActPwr());
        tsDTO.setFhpActChEngy(userRuntimeData.getFhpActChEngy());
        tsDTO.setFhpActDischEngy(userRuntimeData.getFhpActDischEngy());
        tsDTO.setBpsRunStatus(userRuntimeData.getBpsRunStatus());

        if (userRuntimeData.getAggAcPvPower() != null) {
            tsDTO.setAggAcPvPower(userRuntimeData.getAggAcPvPower().compareTo(BigDecimal.ZERO) > 0 ? userRuntimeData.getAggAcPvPower() : BigDecimal.ZERO);
        }
        tsDTO.setMpptAllPower(userRuntimeData.getMpptAllPower());
        boolean v2lOpen = userRuntimeData.getV2lModeEnable() != null && userRuntimeData.getV2lModeEnable() != 0;

        Integer[] disGenerator = {0, 1, 4, 5, 6};
        boolean genOpen = userRuntimeData.getGenStat() != null && !Arrays.asList(disGenerator).contains(userRuntimeData.getGenStat());
        if (v2lOpen) {
            //v2l使能
            tsDTO.setEvPower(userRuntimeData.getpGen());
            tsDTO.setPGen(new BigDecimal("0.0"));
        }
        if (genOpen) {
            // 发电机使能
            tsDTO.setEvPower(null);
            tsDTO.setPGen(userRuntimeData.getpGen());
        }
        if (!genOpen && !v2lOpen) {
            tsDTO.setEvPower(null);
            tsDTO.setPGen(new BigDecimal("0.0"));
        }
        return tsDTO;
    }


    private boolean handlePSunJudge(IotGatewayProtocoVerDTO deviceInfo) {
        boolean result = false;
        if (deviceInfo == null || StringUtils.isEmpty(deviceInfo.getAwsVersion()) || deviceInfo.getDspNemPvEn() == null) {
            return result;
        }
        if (deviceInfo.getAwsVersion().contains("V10R06B00D00") && Integer.valueOf(1).equals(deviceInfo.getDspNemPvEn())) {
            result = true;
        }
        return result;
    }

    public LocalDateTime fixedSlotTime(LocalDateTime localDateTime, UserRunTimeTSDTO userRunTimeTSDTO,
                                       UserRunTimeTSDTO lastUserRunTime) {
        LocalDateTime fixLocalDateTime = localDateTime;
        // 判断 localDateTime 对象是否是 [00:00:00, 00:02:30]之间， 如果是的话判断该条201报文是否大于设备昨天上报的最后的一条201数据
        // 如果大于的话，说明该条201是昨天的最后一条201数据
        LocalTime firstTimeFlag = LocalTime.of(0, 2, 30);
        if (localDateTime.toLocalTime().isBefore(firstTimeFlag)) {
            // 需要判断该条userRunTimeTSDTO对应的数据是否大于前一天后台获取的设备对应的201数据
            if (confirmLast201(lastUserRunTime, userRunTimeTSDTO)) {
                LocalDateTime tempTime = localDateTime.minusDays(1);
                fixLocalDateTime = tempTime.withHour(23).withMinute(55).withSecond(6).withNano(6);
            }
            // 打印日志看看时间纠正效果
            if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(userRunTimeTSDTO.getGatewayId())) {
                log.info(">>>userRunTimeTSDTO={}", userRunTimeTSDTO);
                log.info(">>>lastUserRunTime={}", lastUserRunTime);
                log.info(">>>fixLocalDateTime={}", fixLocalDateTime);
            }
        }
        return fixLocalDateTime;
    }

    public boolean confirmLast201(UserRunTimeTSDTO dayElectricDay, UserRunTimeTSDTO currentData) {
        boolean result = true;
        if (dayElectricDay == null || currentData == null) {
            return false;
        }
        if (currentData.getKwhSun() != null && dayElectricDay.getKwhSun() != null) {
            result &= currentData.getKwhSun().compareTo(dayElectricDay.getKwhSun()) >= 0;
        }
        if (!result) {
            return false;
        }
        if (currentData.getKwhUtiIn() != null && dayElectricDay.getKwhUtiIn() != null) {
            result = currentData.getKwhUtiIn().compareTo(dayElectricDay.getKwhUtiIn()) >= 0;
        }
        if (!result) {
            return false;
        }
        if (currentData.getKwhUtiOut() != null && dayElectricDay.getKwhUtiOut() != null) {
            result = currentData.getKwhUtiOut().compareTo(dayElectricDay.getKwhUtiOut()) >= 0;
        }
        if (!result) {
            return false;
        }
        if (currentData.getKwhFhpChg() != null && dayElectricDay.getKwhFhpChg() != null) {
            result = currentData.getKwhFhpChg().compareTo(dayElectricDay.getKwhFhpChg()) >= 0;
        }
        if (!result) {
            return false;
        }
        if (currentData.getKwhFhpDi() != null && dayElectricDay.getKwhFhpDi() != null) {
            result = currentData.getKwhFhpDi().compareTo(dayElectricDay.getKwhFhpDi()) >= 0;
        }
        if (!result) {
            return false;
        }
        return result;
    }

    public UserRuntimeOps fix201DataElectricityData(String gatewayId, LocalDateTime fixedDeviceTime, Integer fixedSlotIndex,
                                                    String fixedDeviceDateStr, UserRunTimeTSDTO userRunTimeTSDTO,
                                                    Integer sysHdVersion, String protocolVer, Cache5MinutesElectricDTO cacheDTO,
                                                    Map<String, String> touSetting, Map<String, String> eDispatch, String zoneInfo) {

        try {
            return handleOneSlotData(gatewayId, fixedDeviceTime, fixedDeviceDateStr, fixedSlotIndex, userRunTimeTSDTO,
                    sysHdVersion, protocolVer, cacheDTO, touSetting, eDispatch, zoneInfo);
        } catch (Exception e) {
            log.error("修复201电量数据错误userRunTimeTSDTO={} \n touSetting={} \n eDispatch={}",
                    userRunTimeTSDTO, touSetting, eDispatch, e);
            throw new RuntimeException("修复201电量数据错误userRunTimeTSDTO：" + userRunTimeTSDTO, e);
        }
    }


    /**
     * 修复一个点的数据
     */
    private UserRuntimeOps handleOneSlotData(String gatewayId, LocalDateTime fixedDeviceTime, String fixedDeviceDateStr,
                                             Integer fixedSlotIndex, UserRunTimeTSDTO userRunTimeTSDTO,
                                             Integer sysHdVersion, String protocolVer, Cache5MinutesElectricDTO cacheDTO,
                                             Map<String, String> touSetting, Map<String, String> eDispatch, String zoneInfo) {
        // 获取正在处理的原点位信息（纠正前），用于打印日志
        String deviceTime = DateUtils.format(userRunTimeTSDTO.getDeviceTime(), defaultFormat);
        String deviceDateStr = DateUtils.format(userRunTimeTSDTO.getDeviceTime(), "yyyyMMdd");
        LocalDateTime deviceDateTime = userRunTimeTSDTO.getDeviceTime().withSecond(0).withNano(0);
        Integer slotIndex = DateUtils.calIndexMinute(deviceDateTime);

        // 4. 更新5分钟电量到缓存中
        cacheDTO = setOrginalData(userRunTimeTSDTO, cacheDTO, fixedSlotIndex);
        // 根据缓存数据修复数据
        boolean checkTodayFlag = false;
        if (!CollectionUtils.isEmpty(cacheDTO.getModifyFlag()) && fixedSlotIndex > 0) {
            // 当前的点位存在修复标记
            // 升级前数据有问题的话，升级后还是按照升级前的数据累加的，只需要处理升级当天数据就可以
            for (Integer modifyFlag : cacheDTO.getModifyFlag()) {
                if (SystemTureIntegerEnums.YES.getStatus().equals(modifyFlag)) {
                    checkTodayFlag = true;
                    break;
                }
            }
        }
        boolean checkSysHdVersionFlag = checkSysHdVersionNeedFix(gatewayId, sysHdVersion, protocolVer);
        if (!checkSysHdVersionFlag && !checkTodayFlag) {
            if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
                log.info(">>>gatewayId:{}, deviceDateStr={}, slotIndex={}, deviceTime={}, fixedSlotIndex={}, 开始纠正点位数据, 硬件版本不满足，无需修正",
                        gatewayId, deviceDateStr, slotIndex, deviceTime, fixedSlotIndex);
            }
            return UserRuntimeOps.of(userRunTimeTSDTO, cacheDTO, true, false);
        }

        // 3. 当天是否存在需要修复的点位
        boolean checkProtocolFlag = FHPVersionTools.lessThanLow(userRunTimeTSDTO.getProtocolVer(), globalAnalyzeConstantConfig.getFixDataProtocolVer());
        if (!checkProtocolFlag && !checkTodayFlag) {
            // 软件版本不满足 且 当天不存在需要修复的点位
            if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
                log.info(">>>gatewayId:{}, deviceDateStr={}, slotIndex={}, deviceTime={}, fixedSlotIndex={}, 开始纠正点位数据, 软件协议版本不满足，无需修正",
                        gatewayId, deviceDateStr, slotIndex, deviceTime, fixedSlotIndex);
            }
            return UserRuntimeOps.of(userRunTimeTSDTO, cacheDTO, true, false);
        }
        if (fixedSlotIndex == 0) {
            return UserRuntimeOps.of(userRunTimeTSDTO, cacheDTO, true, false);
        }
        // 检查修正点
        boolean checkErrorPointTimeFlag = false;
        boolean repairFlag = false;
        if (checkSysHdVersionFlag && checkProtocolFlag) {
            //协议版本号限制
            Map<String, List<Integer>> eDispatchListMap = new HashMap<>();
            checkErrorPointTimeFlag = checkErrorPointTime(gatewayId, userRunTimeTSDTO, fixedDeviceTime, fixedSlotIndex,
                    eDispatchListMap, touSetting, eDispatch, fixedDeviceDateStr, deviceDateStr, slotIndex, deviceTime);
            if (checkErrorPointTimeFlag) {
                if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
                    log.info(">>>gatewayId:{}，deviceDateStr:{}，slotIndex:{}, deviceTime:{}, fixedSlotIndex={}，" +
                                    "checkProtocolFlag:{}，满足所有修复条件，开始纠正当前点位",
                            gatewayId, deviceDateStr, slotIndex, deviceTime, fixedSlotIndex, true);
                }
                // 类型一：错误点位修复，按照公式修复
                cacheDTO.getModifyFlag().set(fixedSlotIndex, SystemTureIntegerEnums.YES.getStatus());
                repairFlag = true;
                //  A. 根据公式修复当前点位数据
                calAccordingToFormula(gatewayId, fixedDeviceDateStr, cacheDTO, fixedSlotIndex);
            }
        }
        if (!checkErrorPointTimeFlag && checkTodayFlag) {
            repairFlag = true;
            // 当天存在错误点位数据
            // 类型二：累计电量修复
            if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
                log.info("gatewayId:{}，当天存在错误点位数据，开始纠正当前点位，deviceDateStr:{}，slotIndex:{}, deviceTime:{}, " +
                                "fixedSlotIndex={}",
                        gatewayId, deviceDateStr, slotIndex, deviceTime, fixedSlotIndex);
            }
            if (SystemTureIntegerEnums.YES.getStatus().equals(cacheDTO.getModifyFlag().get(fixedSlotIndex))) {
                calAccordingToFormula(gatewayId, fixedDeviceDateStr, cacheDTO, fixedSlotIndex);
            } else {
                calAccordingToFixed(gatewayId, fixedDeviceDateStr, cacheDTO, fixedSlotIndex);
            }
        }
        // 计算后将5分钟电量缓存修复的数据，放到userRunTimeTSDTO 中
        userRunTimeTSDTO = calAfterFixedDataSetting(repairFlag, userRunTimeTSDTO, cacheDTO, fixedSlotIndex);
        List<UserRunTimeTSDTO> afterList = null;
        // 当前点位数据被修过了，才处理后面点位大的；如果当前点位数据都没动，后面的也不用动
        if (repairFlag) {
            // 修复比当前点位大的点位数据（由乱序产生：先处理了点位大的数据，才处理到当前点位）
            afterList = afterFixData(gatewayId, cacheDTO, fixedSlotIndex, fixedDeviceDateStr, zoneInfo);
        }
        // 更新缓存
        return new UserRuntimeOps(userRunTimeTSDTO, cacheDTO, true, repairFlag, afterList);
    }

    /**
     * 修复数据的先决条件
     */
    public boolean checkSysHdVersionNeedFix(String gatewayId, Integer sysHdVersion, String protocolVer) {
        // 1.判断当前点位是否需要修复
        // 1.1 设备限制
        if (!Boolean.TRUE.equals(globalAnalyzeConstantConfig.getFixOpenAllFlag())) {
            return false;
        }
        if (sysHdVersion < 0) {
            return false;
        }
        // 1.3 aGate1.0 且 协议版本号<= 1.11.01
        boolean checkSysHdFlag = FHPVersionTools.checkFHP1(sysHdVersion);
        if (!checkSysHdFlag) {
            // 硬件版本不满足
            log.debug("gatewayId:{},开始纠正点位数据,硬件版本不满足无需修正", gatewayId);
            return false;
        }
        return true;
    }


    /**
     * 计算后将5分钟电量缓存修复的数据，放到userRunTimeTSDTO 中
     */
    private UserRunTimeTSDTO calAfterFixedDataSetting(boolean repairFlag, UserRunTimeTSDTO userRunTimeTSDTO,
                                                      Cache5MinutesElectricDTO cacheDTO, Integer slotIndex) {
        if (!repairFlag) {
            return userRunTimeTSDTO;
        }
        // 对如下7项数据进行修正
        if (cacheDTO.getKwhSolarLoadFixed().get(slotIndex) != null) {
            userRunTimeTSDTO.setKwhSolarLoad(cacheDTO.getKwhSolarLoadFixed().get(slotIndex));
        }
        if (cacheDTO.getKwhGridLoadFixed().get(slotIndex) != null) {
            userRunTimeTSDTO.setKwhGridLoad(cacheDTO.getKwhGridLoadFixed().get(slotIndex));
        }
        if (cacheDTO.getKwhFhpLoadFixed().get(slotIndex) != null) {
            userRunTimeTSDTO.setKwhFhpLoad(cacheDTO.getKwhFhpLoadFixed().get(slotIndex));
        }
        if (cacheDTO.getSoOutGridFixed().get(slotIndex) != null) {
            userRunTimeTSDTO.setSoOutGrid(cacheDTO.getSoOutGridFixed().get(slotIndex));
        }
        if (cacheDTO.getSoChBatFixed().get(slotIndex) != null) {
            userRunTimeTSDTO.setSoChBat(cacheDTO.getSoChBatFixed().get(slotIndex));
        }
        if (cacheDTO.getGridChBatFixed().get(slotIndex) != null) {
            userRunTimeTSDTO.setGridChBat(cacheDTO.getGridChBatFixed().get(slotIndex));
        }
        if (cacheDTO.getBatOutGridFixed().get(slotIndex) != null) {
            userRunTimeTSDTO.setBatOutGrid(cacheDTO.getBatOutGridFixed().get(slotIndex));
        }
        userRunTimeTSDTO.setIsRepaired(1);
        return userRunTimeTSDTO;
    }

    /**
     * 修复当前的存在错误数据的其他数据点
     */
    private boolean calAccordingToFixed(String gatewayId, String deviceDateStr, Cache5MinutesElectricDTO cacheDTO, Integer slotIndex) {
        // 找到最近的不为空的点位
        Integer nearestIndex = ToolUtils.calNearestIndex(cacheDTO.getHaveFlag(), slotIndex);
        if (nearestIndex == null) {
            log.info("修复当前的存在错误数据的其他数据点,未找到前一个点,gatewayId:{},deviceDateStr:{},slotIndex:{}", gatewayId, deviceDateStr, slotIndex);
            return false;
        }
        // 1 修复 kwhSolarLoad
        // a. 原始值相减
        BigDecimal kwhSolarLoadDiff = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhSolarLoad().get(slotIndex), cacheDTO.getKwhSolarLoad().get(nearestIndex));
        BigDecimal beforeKwhSolarLoadFixed = cacheDTO.getKwhSolarLoadFixed().get(nearestIndex) != null ? cacheDTO.getKwhSolarLoadFixed().get(nearestIndex) : cacheDTO.getKwhSolarLoad().get(nearestIndex);
        // b. 差值+ 上一笔的修正值
        BigDecimal kwhSolarLoadFixed = max(ToolUtils.addCalBigCheckNull(kwhSolarLoadDiff, beforeKwhSolarLoadFixed), BigDecimal.ZERO);
        cacheDTO.getKwhSolarLoadFixed().set(slotIndex, kwhSolarLoadFixed);
        // 2 修复 kwhGridLoad
        // a. 原始值相减
        BigDecimal kwhGridLoadDiff = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhGridLoad().get(slotIndex), cacheDTO.getKwhGridLoad().get(nearestIndex));
        BigDecimal beforekwhGridLoadFixed = cacheDTO.getKwhGridLoadFixed().get(nearestIndex) != null ? cacheDTO.getKwhGridLoadFixed().get(nearestIndex) : cacheDTO.getKwhGridLoad().get(nearestIndex);
        // b. 差值+ 上一笔的修正值
        BigDecimal kwhGridLoadFixed = max(ToolUtils.addCalBigCheckNull(kwhGridLoadDiff, beforekwhGridLoadFixed), BigDecimal.ZERO);
        cacheDTO.getKwhGridLoadFixed().set(slotIndex, kwhGridLoadFixed);
        // 3 修复 KwhFhpLoad
        // a. 原始值相减
        BigDecimal kwhFhpLoadDiff = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhFhpLoad().get(slotIndex), cacheDTO.getKwhFhpLoad().get(nearestIndex));
        BigDecimal beforeKwhFhpLoadFixed = cacheDTO.getKwhFhpLoadFixed().get(nearestIndex) != null ? cacheDTO.getKwhFhpLoadFixed().get(nearestIndex) : cacheDTO.getKwhFhpLoad().get(nearestIndex);
        // b. 差值+ 上一笔的修正值
        BigDecimal kwhFhpLoadFixed = max(ToolUtils.addCalBigCheckNull(kwhFhpLoadDiff, beforeKwhFhpLoadFixed), BigDecimal.ZERO);
        cacheDTO.getKwhFhpLoadFixed().set(slotIndex, kwhFhpLoadFixed);
        // 4 修复 SoOutGrid
        // a. 原始值相减
        BigDecimal soOutGridDiff = ToolUtils.subCalBigCheckNull(cacheDTO.getSoOutGrid().get(slotIndex), cacheDTO.getSoOutGrid().get(nearestIndex));
        BigDecimal beforeSoOutGridFixed = cacheDTO.getSoOutGridFixed().get(nearestIndex) != null ? cacheDTO.getSoOutGridFixed().get(nearestIndex) : cacheDTO.getSoOutGrid().get(nearestIndex);
        // b. 差值+ 上一笔的修正值
        BigDecimal soOutGridFixed = max(ToolUtils.addCalBigCheckNull(soOutGridDiff, beforeSoOutGridFixed), BigDecimal.ZERO);
        cacheDTO.getSoOutGridFixed().set(slotIndex, soOutGridFixed);
        // 5 修复 SoChBat
        // a. 原始值相减
        BigDecimal soChBatDiff = ToolUtils.subCalBigCheckNull(cacheDTO.getSoChBat().get(slotIndex), cacheDTO.getSoChBat().get(nearestIndex));
        BigDecimal beforeSoChBatFixed = cacheDTO.getSoChBatFixed().get(nearestIndex) != null ? cacheDTO.getSoChBatFixed().get(nearestIndex) : cacheDTO.getSoChBat().get(nearestIndex);
        // b. 差值+ 上一笔的修正值
        BigDecimal soChBatFixed = max(ToolUtils.addCalBigCheckNull(soChBatDiff, beforeSoChBatFixed), BigDecimal.ZERO);
        cacheDTO.getSoChBatFixed().set(slotIndex, soChBatFixed);
        // 6 修复 GridChBat
        // a. 原始值相减
        BigDecimal gridChBatDiff = ToolUtils.subCalBigCheckNull(cacheDTO.getGridChBat().get(slotIndex), cacheDTO.getGridChBat().get(nearestIndex));
        BigDecimal beforeGridChBatFixed = cacheDTO.getGridChBatFixed().get(nearestIndex) != null ? cacheDTO.getGridChBatFixed().get(nearestIndex) : cacheDTO.getGridChBat().get(nearestIndex);
        // b. 差值+ 上一笔的修正值
        BigDecimal gridChBatFixed = max(ToolUtils.addCalBigCheckNull(gridChBatDiff, beforeGridChBatFixed), BigDecimal.ZERO);
        cacheDTO.getGridChBatFixed().set(slotIndex, gridChBatFixed);
        // 7 修复 BatOutGrid
        // a. 原始值相减
        BigDecimal batOutGridDiff = ToolUtils.subCalBigCheckNull(cacheDTO.getBatOutGrid().get(slotIndex), cacheDTO.getBatOutGrid().get(nearestIndex));
        BigDecimal beforeBatOutGridFixed = cacheDTO.getBatOutGridFixed().get(nearestIndex) != null ? cacheDTO.getBatOutGridFixed().get(nearestIndex) : cacheDTO.getBatOutGrid().get(nearestIndex);
        // b. 差值+ 上一笔的修正值
        BigDecimal batOutGridFixed = max(ToolUtils.addCalBigCheckNull(batOutGridDiff, beforeBatOutGridFixed), BigDecimal.ZERO);
        cacheDTO.getBatOutGridFixed().set(slotIndex, batOutGridFixed);

        // 判断数值是否变化
        return !cacheDTO.getKwhSolarLoad().get(slotIndex).equals(cacheDTO.getKwhSolarLoadFixed().get(slotIndex))
                || !cacheDTO.getKwhGridLoad().get(slotIndex).equals(cacheDTO.getKwhGridLoadFixed().get(slotIndex))
                || !cacheDTO.getKwhFhpLoad().get(slotIndex).equals(cacheDTO.getKwhFhpLoadFixed().get(slotIndex))
                || !cacheDTO.getSoOutGrid().get(slotIndex).equals(cacheDTO.getSoOutGridFixed().get(slotIndex))
                || !cacheDTO.getSoChBat().get(slotIndex).equals(cacheDTO.getSoChBatFixed().get(slotIndex))
                || !cacheDTO.getGridChBat().get(slotIndex).equals(cacheDTO.getGridChBatFixed().get(slotIndex))
                || !cacheDTO.getBatOutGrid().get(slotIndex).equals(cacheDTO.getBatOutGridFixed().get(slotIndex));
    }

    /**
     * 根据错误点位修复，按照公式修复
     */
    private void calAccordingToFormula(String gatewayId, String deviceDateStr, Cache5MinutesElectricDTO cacheDTO, Integer slotIndex) {
        // 找到最近的不为空的点位
        Integer nearestIndex = ToolUtils.calNearestIndex(cacheDTO.getHaveFlag(), slotIndex);
        if (nearestIndex == null) {
            log.info("1修复当前的存在错误数据的其他数据点,未找到前一个点,gatewayId:{},deviceDateStr:{},slotIndex:{}", gatewayId, deviceDateStr, slotIndex);
            return;
        }
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info("<<<deviceDate={},slotIndex={}: nearestIndex={}", deviceDateStr, slotIndex, nearestIndex);
        }
        //1. fhp差值
        // fhp = fhp_di - fhp_chg，fhp_di 表示前后两笔201 kwh_fhp_di差值，fhp_chg表示前后两笔201 kwh_fhp_chg差值；fhp充电为负，放电为正
        BigDecimal fhpDi = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhFhpDi().get(slotIndex), cacheDTO.getKwhFhpDi().get(nearestIndex));
        BigDecimal fhpChg = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhFhpChg().get(slotIndex), cacheDTO.getKwhFhpChg().get(nearestIndex));
        BigDecimal fhp = ToolUtils.subCalBigCheckNull(fhpDi, fhpChg);
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info("<<<deviceDate={},slotIndex={}: fhpDi=kwhFhpDi({}) - kwhFhpDi({})={}-{}={}", deviceDateStr, slotIndex,
                    slotIndex, nearestIndex, cacheDTO.getKwhFhpDi().get(slotIndex), cacheDTO.getKwhFhpDi().get(nearestIndex), fhpDi);
            log.info("<<<deviceDate={},slotIndex={}: fhpChg=kwhFhpChg({}) - kwhFhpChg({})={}-{}={}", deviceDateStr, slotIndex,
                    slotIndex, nearestIndex, cacheDTO.getKwhFhpChg().get(slotIndex), cacheDTO.getKwhFhpChg().get(nearestIndex), fhpChg);
            log.info("<<<deviceDate={},slotIndex={}: fhp=fhpDi - fhpChg={}", deviceDateStr, slotIndex, fhp);
        }
        // 2. grid 差值
        //grid = uti_in - uti_out，uti_in 表示前后两笔201 kwh_uti_in差值，uti_out表示前后两笔201 kwh_uti_out差值；grid输入为正，输出为负
        BigDecimal gridIn = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhUtiIn().get(slotIndex), cacheDTO.getKwhUtiIn().get(nearestIndex));
        BigDecimal gridOut = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhUtiOut().get(slotIndex), cacheDTO.getKwhUtiOut().get(nearestIndex));
        BigDecimal grid = ToolUtils.subCalBigCheckNull(gridIn, gridOut);
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info("<<<deviceDate={},slotIndex={}: gridIn=KwhUtiIn({}) - KwhUtiIn({})={}-{}={}", deviceDateStr, slotIndex,
                    slotIndex, nearestIndex, cacheDTO.getKwhUtiIn().get(slotIndex), cacheDTO.getKwhUtiIn().get(nearestIndex), gridIn);
            log.info("<<<deviceDate={},slotIndex={}: gridOut=KwhUtiOut({}) - KwhUtiOut({})={}-{}={}", deviceDateStr, slotIndex,
                    slotIndex, nearestIndex, cacheDTO.getKwhUtiOut().get(slotIndex), cacheDTO.getKwhUtiOut().get(nearestIndex), gridOut);
            log.info("<<<deviceDate={},slotIndex={}: grid=gridIn - gridOut={}", deviceDateStr, slotIndex, grid);
        }
        // 3. solar差值
        // solar 前后两笔201 kwh_sun差值
        BigDecimal solar = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhSun().get(slotIndex), cacheDTO.getKwhSun().get(nearestIndex));
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info("<<<deviceDate={},slotIndex={}: solar=KwhSun({}) - KwhSun({})={}-{}={}", deviceDateStr, slotIndex,
                    slotIndex, nearestIndex, cacheDTO.getKwhSun().get(slotIndex), cacheDTO.getKwhSun().get(nearestIndex), solar);
        }
        // 4. load 前后两笔201 kwh_load差值
        BigDecimal load = ToolUtils.subCalBigCheckNull(cacheDTO.getKwhLoad().get(slotIndex), cacheDTO.getKwhLoad().get(nearestIndex));
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info("<<<deviceDate={},slotIndex={}: load=KwhLoad({}) - KwhLoad({})={}-{}={}", deviceDateStr, slotIndex,
                    slotIndex, nearestIndex, cacheDTO.getKwhLoad().get(slotIndex), cacheDTO.getKwhLoad().get(nearestIndex), load);
        }
        // 计算差值
        CalElectricDiffData calElectricDiffData = calElectricDiffDataFunction(fhp, load, grid, solar);
        BigDecimal kwhSolarLoadFixedLast = cacheDTO.getKwhSolarLoadFixed() != null && cacheDTO.getKwhSolarLoadFixed().get(nearestIndex) != null ?
                cacheDTO.getKwhSolarLoadFixed().get(nearestIndex) : cacheDTO.getKwhSolarLoad().get(nearestIndex);
        BigDecimal kwhGridLoadFixedLast = cacheDTO.getKwhGridLoadFixed() != null && cacheDTO.getKwhGridLoadFixed().get(nearestIndex) != null ?
                cacheDTO.getKwhGridLoadFixed().get(nearestIndex) : cacheDTO.getKwhGridLoad().get(nearestIndex);
        BigDecimal kwhFhpLoadFixedLast = cacheDTO.getKwhFhpLoadFixed() != null && cacheDTO.getKwhFhpLoadFixed().get(nearestIndex) != null ?
                cacheDTO.getKwhFhpLoadFixed().get(nearestIndex) : cacheDTO.getKwhFhpLoad().get(nearestIndex);
        BigDecimal soOutGridFixedLast = cacheDTO.getSoOutGridFixed() != null && cacheDTO.getSoOutGridFixed().get(nearestIndex) != null ?
                cacheDTO.getSoOutGridFixed().get(nearestIndex) : cacheDTO.getSoOutGrid().get(nearestIndex);
        BigDecimal soChBatFixedLast = cacheDTO.getSoChBatFixed() != null && cacheDTO.getSoChBatFixed().get(nearestIndex) != null ?
                cacheDTO.getSoChBatFixed().get(nearestIndex) : cacheDTO.getSoChBat().get(nearestIndex);
        BigDecimal gridChBatFixedLast = cacheDTO.getGridChBatFixed() != null && cacheDTO.getGridChBatFixed().get(nearestIndex) != null ?
                cacheDTO.getGridChBatFixed().get(nearestIndex) : cacheDTO.getGridChBat().get(nearestIndex);
        BigDecimal batOutGridFixedLast = cacheDTO.getBatOutGridFixed() != null && cacheDTO.getBatOutGridFixed().get(nearestIndex) != null ?
                cacheDTO.getBatOutGridFixed().get(nearestIndex) : cacheDTO.getBatOutGrid().get(nearestIndex);
        // 差值加上前一个点的修正值
        cacheDTO.getKwhSolarLoadFixed().set(slotIndex,
                ToolUtils.addBigDecimal(kwhSolarLoadFixedLast, calElectricDiffData.getKwhSolarLoadFixedDiff()));
        cacheDTO.getKwhGridLoadFixed().set(slotIndex, ToolUtils.addBigDecimal(kwhGridLoadFixedLast, calElectricDiffData.getKwhGridLoadFixedDiff()));
        cacheDTO.getKwhFhpLoadFixed().set(slotIndex, ToolUtils.addBigDecimal(kwhFhpLoadFixedLast, calElectricDiffData.getKwhFhpLoadFixedDiff()));
        cacheDTO.getSoOutGridFixed().set(slotIndex, ToolUtils.addBigDecimal(soOutGridFixedLast, calElectricDiffData.getSoOutGridFixedDiff()));
        cacheDTO.getSoChBatFixed().set(slotIndex, ToolUtils.addBigDecimal(soChBatFixedLast, calElectricDiffData.getSoChBatFixedDiff()));
        cacheDTO.getGridChBatFixed().set(slotIndex, ToolUtils.addBigDecimal(gridChBatFixedLast, calElectricDiffData.getGridChBatFixedDiff()));
        cacheDTO.getBatOutGridFixed().set(slotIndex, ToolUtils.addBigDecimal(batOutGridFixedLast, calElectricDiffData.getBatOutGridFixedDiff()));
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info("<<<deviceDate={},slotIndex={}: kwhSolarLoadFixedLast={}, KwhGridLoadFixed({})={}, KwhGridLoad({})={}", deviceDateStr, slotIndex,
                    kwhGridLoadFixedLast, nearestIndex, cacheDTO.getKwhGridLoadFixed().get(nearestIndex), nearestIndex, cacheDTO.getKwhGridLoad().get(nearestIndex));
            log.info("<<<deviceDate={},slotIndex={}: KwhGridLoadFixed=kwhGridLoadFixedLast + KwhGridLoadFixedDiff={} + {} ={}", deviceDateStr, slotIndex,
                    kwhGridLoadFixedLast, calElectricDiffData.getKwhGridLoadFixedDiff(), cacheDTO.getKwhGridLoadFixed().get(slotIndex));
        }
    }

    /**
     * 计算差值
     */
    private CalElectricDiffData calElectricDiffDataFunction(BigDecimal fhp, BigDecimal load,
                                                            BigDecimal grid, BigDecimal solar) {
        BigDecimal kwhSolarLoadFixedDiff;
        BigDecimal kwhGridLoadFixedDiff;
        BigDecimal kwhFhpLoadFixedDiff;
        BigDecimal soOutGridFixedDiff;
        BigDecimal soChBatFixedDiff;
        BigDecimal gridChBatFixedDiff;
        BigDecimal batOutGridFixedDiff;
        // 电量（无论是各类供负载电量、充电电量还是输出到电网的电量）都应该是往上涨的，因此增量不能为负数
        if (fhp.compareTo(BigDecimal.ZERO) >= 0) {
            // fhp≥0
            if (fhp.compareTo(load) <= 0) {
                // fhp≤load
                if (grid.compareTo(BigDecimal.ZERO) <= 0) {
                    // grid≤0
                    // wayType=1
                    kwhSolarLoadFixedDiff = max(ToolUtils.subCalBigCheckNull(load, fhp), BigDecimal.ZERO);
                    kwhGridLoadFixedDiff = BigDecimal.ZERO;
                    kwhFhpLoadFixedDiff = max(fhp, BigDecimal.ZERO);
                    // 求反
                    soOutGridFixedDiff = max(ToolUtils.negateBigCheckNull(grid), BigDecimal.ZERO);
                    soChBatFixedDiff = BigDecimal.ZERO;
                    gridChBatFixedDiff = BigDecimal.ZERO;
                    batOutGridFixedDiff = BigDecimal.ZERO;
                } else {
                    // grid>0
                    //wayType = 2;
                    kwhSolarLoadFixedDiff = max(solar, BigDecimal.ZERO);
                    kwhGridLoadFixedDiff = max(grid, BigDecimal.ZERO);
                    kwhFhpLoadFixedDiff = max(fhp, BigDecimal.ZERO);
                    // 求反
                    soOutGridFixedDiff = BigDecimal.ZERO;
                    soChBatFixedDiff = BigDecimal.ZERO;
                    gridChBatFixedDiff = BigDecimal.ZERO;
                    batOutGridFixedDiff = BigDecimal.ZERO;
                }
            } else {
                // fhp＞load
                // wayType = 3;
                kwhSolarLoadFixedDiff = BigDecimal.ZERO;
                kwhGridLoadFixedDiff = BigDecimal.ZERO;
                kwhFhpLoadFixedDiff = max(load, BigDecimal.ZERO);
                soOutGridFixedDiff = max(solar, BigDecimal.ZERO);
                soChBatFixedDiff = BigDecimal.ZERO;
                gridChBatFixedDiff = BigDecimal.ZERO;
                batOutGridFixedDiff = max(ToolUtils.subCalBigCheckNull(fhp, load), BigDecimal.ZERO);
            }
        } else {
            BigDecimal fhpAbs = fhp.abs();
            if (solar.compareTo(fhpAbs) > 0) {
                // solar＞|fhp|
                BigDecimal temp = load.add(fhpAbs);
                if (solar.compareTo(temp) <= 0) {
                    // solar≤load+|fhp|
                    // wayType = 4;
                    kwhSolarLoadFixedDiff = max(ToolUtils.subCalBigCheckNull(solar, fhpAbs), BigDecimal.ZERO);
                    kwhGridLoadFixedDiff = max(grid, BigDecimal.ZERO);
                    kwhFhpLoadFixedDiff = BigDecimal.ZERO;
                    soOutGridFixedDiff = BigDecimal.ZERO;
                    soChBatFixedDiff = max(fhpAbs, BigDecimal.ZERO);
                    gridChBatFixedDiff = BigDecimal.ZERO;
                    batOutGridFixedDiff = BigDecimal.ZERO;
                } else {
                    // wayType = 5;
                    kwhSolarLoadFixedDiff = max(load, BigDecimal.ZERO);
                    kwhGridLoadFixedDiff = BigDecimal.ZERO;
                    kwhFhpLoadFixedDiff = BigDecimal.ZERO;
                    soOutGridFixedDiff = max(ToolUtils.negateBigCheckNull(grid), BigDecimal.ZERO);
                    soChBatFixedDiff = max(fhpAbs, BigDecimal.ZERO);
                    gridChBatFixedDiff = BigDecimal.ZERO;
                    batOutGridFixedDiff = BigDecimal.ZERO;
                }
            } else {
                // wayType = 6;
                kwhSolarLoadFixedDiff = BigDecimal.ZERO;
                kwhGridLoadFixedDiff = max(load, BigDecimal.ZERO);
                kwhFhpLoadFixedDiff = BigDecimal.ZERO;
                soOutGridFixedDiff = BigDecimal.ZERO;
                soChBatFixedDiff = max(solar, BigDecimal.ZERO);
                gridChBatFixedDiff = max(ToolUtils.subCalBigCheckNull(fhpAbs, solar), BigDecimal.ZERO);
                batOutGridFixedDiff = BigDecimal.ZERO;
            }
        }

        return new CalElectricDiffData(kwhSolarLoadFixedDiff, kwhGridLoadFixedDiff, kwhFhpLoadFixedDiff,
                soOutGridFixedDiff, soChBatFixedDiff, gridChBatFixedDiff, batOutGridFixedDiff);
    }

    private BigDecimal max(BigDecimal a, BigDecimal b) {
        return a.compareTo(b) > 0? a: b;
    }


    private Cache5MinutesElectricDTO setOrginalData(UserRunTimeTSDTO userRunTimeTSDTO, Cache5MinutesElectricDTO cacheDTO, Integer slotIndex) {
        cacheDTO = ifNullInitDTO(cacheDTO);
        if (slotIndex == 0) {
            settingFirstData(cacheDTO);
            cacheDTO.getModifyFlag().set(slotIndex, SystemTureIntegerEnums.NO.getStatus());
            cacheDTO.getHaveFlag().set(slotIndex, SystemTureIntegerEnums.YES.getStatus());
        } else {
            // 公式计算时的原始值
            cacheDTO.getKwhLoad().set(slotIndex, userRunTimeTSDTO.getKwhLoad());
            cacheDTO.getKwhUtiIn().set(slotIndex, userRunTimeTSDTO.getKwhUtiIn());
            cacheDTO.getKwhUtiOut().set(slotIndex, userRunTimeTSDTO.getKwhUtiOut());
            cacheDTO.getKwhSun().set(slotIndex, userRunTimeTSDTO.getKwhSun());
            cacheDTO.getKwhFhpDi().set(slotIndex, userRunTimeTSDTO.getKwhFhpDi());
            cacheDTO.getKwhFhpChg().set(slotIndex, userRunTimeTSDTO.getKwhFhpChg());
            // 需要纠正的字段的原始值
            cacheDTO.getKwhSolarLoad().set(slotIndex, userRunTimeTSDTO.getKwhSolarLoad());
            cacheDTO.getKwhGridLoad().set(slotIndex, userRunTimeTSDTO.getKwhGridLoad());
            cacheDTO.getKwhFhpLoad().set(slotIndex, userRunTimeTSDTO.getKwhFhpLoad());
            cacheDTO.getSoChBat().set(slotIndex, userRunTimeTSDTO.getSoChBat());
            cacheDTO.getSoOutGrid().set(slotIndex, userRunTimeTSDTO.getSoOutGrid());
            cacheDTO.getGridChBat().set(slotIndex, userRunTimeTSDTO.getGridChBat());
            cacheDTO.getBatOutGrid().set(slotIndex, userRunTimeTSDTO.getBatOutGrid());
            cacheDTO.getModifyFlag().set(slotIndex, SystemTureIntegerEnums.NO.getStatus());
            cacheDTO.getHaveFlag().set(slotIndex, SystemTureIntegerEnums.YES.getStatus());
        }
        return cacheDTO;
    }

    /**
     * 初始化
     */
    private Cache5MinutesElectricDTO ifNullInitDTO(Cache5MinutesElectricDTO cacheDTO) {
        if (cacheDTO == null) {
            cacheDTO = ToolUtils.initDTO(new Cache5MinutesElectricDTO(), AnalyzeConstants.MAX_LEN);
            settingFirstData(cacheDTO);
        }
        return cacheDTO;
    }

    private void settingFirstData(Cache5MinutesElectricDTO cacheDTO) {
        cacheDTO.getKwhLoad().set(0, BigDecimal.ZERO);
        cacheDTO.getKwhUtiIn().set(0, BigDecimal.ZERO);
        cacheDTO.getKwhUtiOut().set(0, BigDecimal.ZERO);
        cacheDTO.getKwhSun().set(0, BigDecimal.ZERO);
        cacheDTO.getKwhFhpDi().set(0, BigDecimal.ZERO);
        cacheDTO.getKwhFhpChg().set(0, BigDecimal.ZERO);
        // 需要纠正的字段的原始值
        cacheDTO.getKwhSolarLoad().set(0, BigDecimal.ZERO);
        cacheDTO.getKwhGridLoad().set(0, BigDecimal.ZERO);
        cacheDTO.getKwhFhpLoad().set(0, BigDecimal.ZERO);
        cacheDTO.getSoChBat().set(0, BigDecimal.ZERO);
        cacheDTO.getSoOutGrid().set(0, BigDecimal.ZERO);
        cacheDTO.getGridChBat().set(0, BigDecimal.ZERO);
        cacheDTO.getBatOutGrid().set(0, BigDecimal.ZERO);
    }

    /**
     * 校验是否满足a-e的条件
     */
    private boolean checkErrorPointTime(String gatewayId, UserRunTimeTSDTO userRunTimeTSDTO, LocalDateTime fixedDeviceTime,
                                        Integer fixedSlotIndex, Map<String, List<Integer>> eDispatchListMap, Map<String, String> touSetting,
                                        Map<String, String> eDispatch, String fixedDeviceDateStr,
                                        String deviceDateStr, Integer slotIndex, String deviceTime) {
        // 1.2   4. 没有光伏输入（< 100W）时，数据不用处理,5. 市电没有输入（< 100W，包括负值）时，数据不用处理
        BigDecimal lowTarget = new BigDecimal("0.1").setScale(3, RoundingMode.HALF_DOWN);
        if (userRunTimeTSDTO.getPSun() == null || userRunTimeTSDTO.getPUti() == null) {
            return false;
        }
        if (userRunTimeTSDTO.getPSun().compareTo(lowTarget) < 0 || userRunTimeTSDTO.getPUti().compareTo(lowTarget) < 0) {
            if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
                log.info(">>>设备gatewayId:{}, deviceDateStr:{}, slotIndex:{}, deviceTime:{}, fixedSlotIndex={}，" +
                                "PSun,PUti不满足无需修复，info:{}",
                        gatewayId, deviceDateStr, slotIndex, deviceTime, fixedSlotIndex, userRunTimeTSDTO);
            }
            return false;
        }
        // 1.5 mode
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info(">>>设备gatewayId:{}, deviceDateStr:{}, slotIndex:{}, deviceTime:{}, fixedSlotIndex={}，" +
                            "检测mode是否满足条件，mode:{}, touSetting:{}",
                    gatewayId, deviceDateStr, slotIndex, deviceTime, fixedSlotIndex, userRunTimeTSDTO.getMode(), touSetting);
        }
        Tuple2<Boolean, Byte> modeFlagMap = checkMode(userRunTimeTSDTO.getMode(), touSetting);
        if (Boolean.FALSE.equals(modeFlagMap.f0)) {
            if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
                log.info(">>>设备gatewayId:{}, deviceDateStr:{}, slotIndex:{}, deviceTime:{}, fixedSlotIndex={}，" +
                                "mode不满足无需修复，mode:{}, touSetting:{}",
                        gatewayId, deviceDateStr, slotIndex, deviceTime, fixedSlotIndex, userRunTimeTSDTO.getMode(), touSetting);
            }
            return false;
        }
        // 1.4 E调度
        boolean eDispatchFlag = this.getEDispatchFlagCacheOrDBByMap(modeFlagMap.f1, fixedSlotIndex, eDispatchListMap,
                eDispatch, fixedDeviceTime);
        if (!eDispatchFlag) {
            if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
                log.info(">>>设备gatewayId:{}, deviceDateStr:{}, slotIndex:{}, deviceTime:{}，fixedDeviceDateStr:{}, fixedSlotIndex:{}, " +
                                "eDispatchFlag不满足无需修复，showWorkMode:{}, eDispatch:{}",
                        gatewayId, deviceDateStr, slotIndex, deviceTime, fixedDeviceDateStr, fixedSlotIndex, modeFlagMap.f1, eDispatch);
            }
            return false;
        }
        return true;
    }

    public boolean getEDispatchFlagCacheOrDBByMap(Byte showWorkMode, Integer fixedSlotIndex, Map<String, List<Integer>> eDispatchListMap,
                                                  Map<String, String> eDispatch, LocalDateTime fixedDeviceTime) {
        String fixedDeviceDateStr = DateUtils.format(fixedDeviceTime, defaultFormat)
                .substring(0, 10) + " 00:00:00";
        List<Integer> list;
        if (!CollectionUtils.isEmpty(eDispatchListMap) && eDispatchListMap.containsKey(fixedDeviceDateStr)) {
            list = eDispatchListMap.get(fixedDeviceDateStr);
        } else {
            list = getListByDB(showWorkMode, fixedDeviceDateStr, eDispatch);
            if (!CollectionUtils.isEmpty(list)) {
                eDispatchListMap.put(fixedDeviceDateStr, list);
            }
        }
        if (!CollectionUtils.isEmpty(list)) {
            Integer val = fixedSlotIndex < list.size() ? list.get(fixedSlotIndex) : null;
            return val != null && SystemTureIntegerEnums.YES.getStatus().intValue() == val;
        }
        return false;
    }

    private static List<Integer> getListByDB(Byte showWorkMode, String fixedDeviceDateStr, Map<String, String> eDispatch) {
        String key = showWorkMode + ":" + fixedDeviceDateStr;
        String flag = eDispatch.get(key);
        if (flag != null) {
            return JSON.parseArray(flag, Integer.class);
        }
        return null;
    }

    /**
     * 查询是否是TOU模式
     * key= 是否是TOU模式，Ture:是  false:不是
     * val=是否是新TOU
     */
    private Tuple2<Boolean, Byte> checkMode(Integer mode, Map<String, String> touSetting) {
        boolean modeCheckFlag = false;
        Byte showWorkMode = null;
        if (mode != null) {
            if (mode < TouTemplateConstant.startIdIndex) {
                List<Integer> modeList = Arrays.asList(3, 4, 20, 21, 22);
                modeCheckFlag = modeList.contains(mode);
                if (modeCheckFlag) {
                    showWorkMode = mode == 3 || mode == 4 ?
                            TouTemplateConstant.ShowWorkModeListEnums.TOU.getIndex() : TouTemplateConstant.ShowWorkModeListEnums.BB.getIndex();
                }
            } else {
                // TOU全部的工作模式【普通TOU、BB、SDCP】
                return this.checkAllCacheWorkModeTou(mode.longValue(), touSetting);
            }
        }
        return Tuple2.of(modeCheckFlag, showWorkMode);
    }

    public Tuple2<Boolean, Byte> checkAllCacheWorkModeTou(Long mode, Map<String, String> touSetting) {
        boolean flag = false;
        if (mode == null) {
            return Tuple2.of(flag, null);
        }
        // VPP 相关
        if (TouTemplateConstant.VPPID == mode) {
            flag = true;
            return Tuple2.of(flag, TouTemplateConstant.ShowWorkModeListEnums.VPP.getIndex());
        }
        if (touSetting != null) {
            CachedTouSettingIdInfoItem item = of(touSetting);
            // flag = TouTemplateConstant.WorkModeEnums.TOU.getType().equals(item.getWorkMode());
            TouTemplateConstant.ShowWorkModeListEnums showWorkModeListEnums
                    = TouTemplateConstant.ShowWorkModeListEnums.convertEnums(item.getWorkMode(), item.getEnergyIncentivesType());
            if (showWorkModeListEnums == null) {
                showWorkModeListEnums = TouTemplateConstant.ShowWorkModeListEnums.TOU;
            }
            flag = true;
            return Tuple2.of(flag, showWorkModeListEnums.getIndex());
        }
        return Tuple2.of(flag, null);
    }

    public CachedTouSettingIdInfoItem of(Map<String, String> touSetting) {
        return new CachedTouSettingIdInfoItem(Long.parseLong(touSetting.get("id")),
                Byte.parseByte(touSetting.get("work_mode")),
                Byte.parseByte(touSetting.get("electricity_type")),
                Byte.parseByte(touSetting.get("energy_incentives_type")));
    }

    /**
     * slotIndex:当前点位 修复之后的点位
     */
    private List<UserRunTimeTSDTO> afterFixData(String gatewayId, Cache5MinutesElectricDTO cacheDTO,
                              Integer slotIndex, String deviceDateStr, String zoneInfo) {
        List<Integer> nearestFutureIndexList = ToolUtils.calNearestIndexFuture(cacheDTO.getHaveFlag(), slotIndex, AnalyzeConstants.MAX_LEN);
        if (CollectionUtils.isEmpty(nearestFutureIndexList)) {
            return new ArrayList<>(1);
        }
        if (StringUtils.isNotEmpty(this.gatewayId) && this.gatewayId.equals(gatewayId)) {
            log.info(">>>gatewayId={}，deviceDateStr={}， 当前点位slotIndex={}存在后续点位{}，逐一修复", gatewayId, deviceDateStr,
                    slotIndex, nearestFutureIndexList);
        }
        // 修复比当前点位大的点位,累计电量修复
        List<UserRunTimeTSDTO> afterList = new ArrayList<>(nearestFutureIndexList.size());
        for (Integer tempIndex : nearestFutureIndexList) {
            boolean isChanged;
            if (SystemTureIntegerEnums.YES.getStatus().equals(cacheDTO.getModifyFlag().get(tempIndex))) {
                isChanged = true;
                calAccordingToFormula(gatewayId, deviceDateStr, cacheDTO, tempIndex);
            } else {
                isChanged = calAccordingToFixed(gatewayId, deviceDateStr, cacheDTO, tempIndex);
            }
            if (isChanged) {
                // 计算后将5分钟电量缓存修复的数据，放到userRunTimeTSDTO 中
                UserRunTimeTSDTO afterDTO = new UserRunTimeTSDTO();
                LocalDateTime deviceLocalTime = DateUtils.calSlotTime(deviceDateStr, DateUtils.shortDayFormat, tempIndex);
                afterDTO.setGatewayId(gatewayId);
                afterDTO.setDeviceTime(deviceLocalTime);
                String deviceTime = DateUtils.format(deviceLocalTime, defaultFormat);
                afterDTO.setUtcTime(DateUtils.convert(deviceTime, defaultFormat, zoneInfo, "UTC"));
                afterDTO.setProcessTime(DateUtils.nowUtc());
                afterDTO.setSlotIndex(tempIndex);
                calAfterFixedDataSetting(true, afterDTO, cacheDTO, tempIndex);

                afterList.add(afterDTO);
            }
        }

        return afterList;
    }

}
