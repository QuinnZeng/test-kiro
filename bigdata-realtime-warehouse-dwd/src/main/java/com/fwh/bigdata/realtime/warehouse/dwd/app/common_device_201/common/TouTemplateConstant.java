package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common;

import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.util.*;

public class TouTemplateConstant {
    /**
     * 默认电力公司id 为-1
     */
    public static Integer defaultElectricalCompanyId = -1;

    public static String defaultDerScheduleName = "Other";

    public static String splitStrTime = "~";

    public static Integer maxOldWorkModeCount = 3;

    /**
     * 时间段的<=10
     */
    public static int maxTimeCount = 11;

    /**
     * load_priority
     * solar_priority 数组大小
     */
    public static int priorityArrLen = 3;

    public static int powerArrLen = 15;

    public static Integer MAX_SOC = 100;

    public static Integer MIN_SOC = 5;

    /** 智能调度模式的mode值 */
    public static Integer SMART_SCHEDULE_MODE = 1088;

    public static Float SDCP_DISCHARGE_SOC = 50f;

    public static String version = "V1.09.11";
    public static String fhp102version = "V1.11.01";

    /**
     * 非102硬件版本支持的最低的345协议，PCS版本
     */
    public static String PCS_VERSION = "V1.12.44";

    public static long startIdIndex = 1024;
    /**
     * 澳大利亚
     */
    public static Integer AustraliaCountryId = 3;
    public static Integer NewZealandCountryId = 6;
    public static Integer UnitedStatesCountryId = 2;
    /**
     * VPP调度ID
     */
    public static long VPPID = 1066;
    /**
     * STRATEGY_ID
     * 357 VPP调度ID 1066 的年策略只有一种，固定成 1
     */
    public static long STRATEGY_ID = 1;
    /**
     * sunrunTOU注意  specialIdFlag校验一下
     */
    public static Long SUNRUNTOU = 1067L;
    public static int DEFAULT_SOC_GIVE_APP = 0;
    /**
     * 需要 2.5*N  的这种算法的
     */
    public static Integer needMultiFLag = -2;
    public static String DEFAULT_TOU_NAME = "TOU";

    public static Integer defaultModeChoose = 14;
    public static Float backUpSoc = 100f;

    public static final Long AI_SCHEDULE_ID = 1088L;

    public interface SgipConstant {
        Integer CaliforniaProvinceId = 39;
        List<String> derScheduleList = Arrays.asList("NEM2.0", "Net billing");
    }

    public enum TouSendEnums {

        newVersion(1, "新版TOU"),
        oldNormal(2, "旧版319"),
        oldBb(3, "旧版BB套餐"),
        oldOther(4, "旧版自发自用、仅备电");

        private Integer code;

        private String name;

        TouSendEnums(Integer code, String name) {
            this.code = code;
            this.name = name;
        }

        public Integer getCode() {
            return code;
        }

        public String getName() {
            return name;
        }
    }

    public enum ReviewStatusEnums {

        // 审核状态（0-待审核 1-通过 2-不通过）
        INIT((byte) 0, "待审核"),
        PAS((byte) 1, "通过"),
        FAIL((byte) 2, "不通过"),
        ;
        private Byte val;

        private String desc;

        ReviewStatusEnums(Byte val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        public Byte getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum SeasonTypeEnums {

        WINTER(1, "Winter", "冬天"),
        SUMMER(2, "Summer", "夏天"),
        ALL(3, "Full year", "全年"),
        ;
        private Integer val;

        private String name;

        private String desc;

        SeasonTypeEnums(Integer val, String name, String desc) {
            this.val = val;
            this.name = name;
            this.desc = desc;
        }

        public Integer getVal() {
            return val;
        }

        public String getName() {
            return name;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum PolicyEnums {

        OTHERCSS(1000001, "CSS"),
        CSS(1010001, "CSS"),
        NEMPLUS(1010003, "NEM+"),
        CGS(1010004, "CGS"),
        CGSPLUS(1010005, "CGS+"),
        ;

        PolicyEnums(int val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        private int val;

        private String desc;

        public static PolicyEnums convert(Integer policy) {
            if (policy == null) {
                return null;
            }
            for (PolicyEnums itemEnum : PolicyEnums.values()) {
                if (policy.equals(itemEnum.val)) {
                    return itemEnum;
                }
            }
            return null;
        }

        public int getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum EleCompanyNameType {

        other(0, "Other", "其他"),
        HECO(1, "Hawaii Electric Light Company, Inc.", "HECO 夏威夷电力公司"),
        SDGE(2, "SDGE", "SDGE 加州电力公司"),
        SCE(3, "SCE", "SCE 加州电力公司"),
        PGE(4, "PG&E", "PG&E 加州电力公司"),
        M(5, "Maui Electric Company, Limited.", "毛伊电力公司"),
        H(6, "Hawaiian Electric Company, Inc.", "夏威夷电力照明公司");

        private Integer val;

        private String cnName;

        private String zhName;

        EleCompanyNameType(Integer val, String cnName, String zhName) {
            this.val = val;
            this.cnName = cnName;
            this.zhName = zhName;
        }

        public static EleCompanyNameType convert(Integer policy) {
            if (policy == null) {
                return null;
            }
            for (EleCompanyNameType itemEnum : EleCompanyNameType.values()) {
                if (policy.equals(itemEnum.val)) {
                    return itemEnum;
                }
            }
            return null;
        }

        public static EleCompanyNameType convertBB(Integer policy) {
            if (policy == null) {
                return null;
            }
            if (policy.equals(HECO.val)) {
                return HECO;
            }
            if (policy.equals(M.val)) {
                return M;
            }
            if (policy.equals(H.val)) {
                return H;
            }
            return null;
        }

        public Integer getVal() {
            return val;
        }

        public String getCnName() {
            return cnName;
        }

        public String getZhName() {
            return zhName;
        }
    }

    public enum DayTypeEnums {

        WORKDAY(1, "Weekdays", "工作日"),
        WEEKENDDAY(2, "Weekends,Holidays", "周末"),
        EVERYDAY(3, "Every day", "每天"),
        ;
        private Integer val;

        private String name;

        private String desc;

        DayTypeEnums(Integer val, String name, String desc) {
            this.val = val;
            this.name = name;
            this.desc = desc;
        }

        public static Map<Byte, String> getMap() {
            Map<Byte, String> map = new HashMap<>();
            for (DayTypeEnums item : DayTypeEnums.values()) {
                map.put(item.getVal().byteValue(), item.getName());
            }
            return map;
        }

        public Integer getVal() {
            return val;
        }

        public String getName() {
            return name;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum SDCPDayTypeEnums {

        WORKDAY((byte) 1, "Weekdays", "工作日"),
        EVERYDAY((byte) 2, "Every day", "每天"),
        ;
        private Byte val;

        private String name;

        private String desc;

        SDCPDayTypeEnums(Byte val, String name, String desc) {
            this.val = val;
            this.name = name;
            this.desc = desc;
        }

        public Byte getVal() {
            return val;
        }

        public String getName() {
            return name;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum SocTypeEnums {

        BACKUP_STANDBY(0, "仅备电"),
        SELF_POWERED(1, "自发自用"),
        TOU(2, "tou的SCO"),
        BB(3, "BB"),
        ;
        private Integer val;

        private String desc;

        SocTypeEnums(Integer val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        public Integer getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum BitOptEnums {

        BACKUP_STANDBY(0x00000002, 0, 1, WorkModeEnums.BACKUP_POWER.getType(),
                ElectricityTypeEnums.TIME.getType(), "Emergency Backup", "仅备电", "Emergency Backup"),
        SELF_POWERED(0x00000004, 0, 2, WorkModeEnums.SELF_USE.getType(),
                ElectricityTypeEnums.TIME.getType(), "Self-Consumption", "自发自用", "Self-Consumption"),
        TOU(0x00000008, 0, 3, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.TIME.getType(), "Time Of Use", "Tou", "TOU"),
        GRID_MODE_BB_AMP_NEM(1 << 5, 1010006, 5, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "BB&NEM", "BB&NEM", "BB&NEM"),
        GRID_MODE_BB_AMP_CSS(1 << 6, 1010007, 6, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "BB&CSS", "BB&CSS", "BB&CSS"),
        GRID_MODE_BB_AMP_CGS_PLUS(1 << 7, 1010008, 7, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "BB&CGS+", "BB&CGS+", "BB&CGS+"),
        GRID_MODE_BB_AMP_NEM_BYOD(1 << 8, 1010006, 8, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "NEM+ & BYOD", "NEM+ & BYOD", "NEM+ & BYOD"),
        GRID_MODE_BB_AMP_SDN_BYOD(1 << 9, 1010007, 9, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "SDN & BYOD", "SDN & BYOD", "SDN & BYOD"),
        GRID_MODE_BB_AMP_CGS_SDE_BYOD(1 << 10, 1010008, 10, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "SDE & BYOD", "SDE & BYOD", "SDE & BYOD"),
        GRID_MODE_BB_AMP_NEM_BYOD_PLUS(1 << 11, 1010006, 11, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "NEM+ & BYOD+", "NEM+ & BYOD+", "NEM+ & BYOD+"),
        GRID_MODE_BB_AMP_SDN_BYOD_PLUS(1 << 12, 1010007, 12, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "SDN & BYOD+", "SDN & BYOD+", "SDN & BYOD+"),
        GRID_MODE_BB_AMP_CGS_SDE_BYOD_PLUS(1 << 13, 1010008, 13, WorkModeEnums.TOU.getType(),
                ElectricityTypeEnums.BB.getType(), "SDE & BYOD+", "SDE & BYOD+", "SDE & BYOD+");;

        private int val;

        private Integer policy;

        private Integer oldIndex;

        private Byte workMode;

        private Byte eleType;

        private String cnName;

        private String zhName;

        private String systemName;


        BitOptEnums(int val, Integer policy, Integer oldIndex, Byte workMode, Byte eleType, String cnName, String zhName, String systemName) {
            this.val = val;
            this.policy = policy;
            this.oldIndex = oldIndex;
            this.workMode = workMode;
            this.eleType = eleType;
            this.cnName = cnName;
            this.zhName = zhName;
            this.systemName = systemName;
        }

        public int getVal() {
            return val;
        }

        public Integer getPolicy() {
            return policy;
        }

        public Integer getOldIndex() {
            return oldIndex;
        }

        public Byte getWorkMode() {
            return workMode;
        }

        public Byte getEleType() {
            return eleType;
        }

        public String getCnName() {
            return cnName;
        }

        public String getZhName() {
            return zhName;
        }

        public String getSystemName() {
            return systemName;
        }

        public static BitOptEnums convertBYWorkMode(Byte workMode) {
            if (workMode.equals(BACKUP_STANDBY.getWorkMode())) {
                return BACKUP_STANDBY;
            } else if (workMode.equals(SELF_POWERED.getWorkMode())) {
                return SELF_POWERED;
            } else {
                return TOU;
            }
        }

        public static BitOptEnums covertBbTypeBYOldIndex(Integer oldIndex) {
            if (oldIndex == null || oldIndex < 0) {
                return null;
            }
            if (oldIndex > 3) {
                for (BitOptEnums item : BitOptEnums.values()) {
                    if (item.getOldIndex().equals(oldIndex)) {
                        return item;
                    }
                }
            }
            return null;
        }

        public static BitOptEnums covertBbTypeBYPolicy(Integer policy) {
            if (policy == null || policy < 0) {
                return null;
            }
            if (GRID_MODE_BB_AMP_NEM.getPolicy().equals(policy)) {
                return GRID_MODE_BB_AMP_NEM;
            }
            if (GRID_MODE_BB_AMP_CSS.getPolicy().equals(policy)) {
                return GRID_MODE_BB_AMP_CSS;
            }
            if (GRID_MODE_BB_AMP_CGS_PLUS.getPolicy().equals(policy)) {
                return GRID_MODE_BB_AMP_CGS_PLUS;
            }
            if (GRID_MODE_BB_AMP_NEM_BYOD.getPolicy().equals(policy)) {
                return GRID_MODE_BB_AMP_NEM_BYOD;
            }
            if (GRID_MODE_BB_AMP_SDN_BYOD.getPolicy().equals(policy)) {
                return GRID_MODE_BB_AMP_NEM_BYOD;
            }
            if (GRID_MODE_BB_AMP_CGS_SDE_BYOD.getPolicy().equals(policy)) {
                return GRID_MODE_BB_AMP_CGS_SDE_BYOD;
            }
            return null;
        }

        public static Integer convertOldIndexBYWorkMode(Byte workMode) {
            if (workMode.equals(BACKUP_STANDBY.getWorkMode())) {
                return BACKUP_STANDBY.getOldIndex();
            } else if (workMode.equals(SELF_POWERED.getWorkMode())) {
                return SELF_POWERED.getOldIndex();
            } else {
                return TOU.getOldIndex();
            }
        }

        public static BitOptEnums convertBYNum(Integer oldIndex) {
            if (oldIndex == null) {
                return null;
            }
            for (BitOptEnums resEnum : BitOptEnums.values()) {
                if (resEnum.getOldIndex().equals(oldIndex)) {
                    // 包含此模式
                    return resEnum;
                }
            }
            return null;
        }

        public static List<BitOptEnums> convertBYInt(Integer modeChoose) {
            if (modeChoose == null || modeChoose == 0) {
                return new ArrayList<>();
            }
            List<BitOptEnums> rsList = new ArrayList<>();
            for (BitOptEnums resEnum : BitOptEnums.values()) {
                if ((resEnum.getVal() | modeChoose) == modeChoose) {
                    // 包含此模式
                    rsList.add(resEnum);
                }
            }
            return rsList;
        }

        public static BitOptEnums convertBbModeChoose(Integer modeChoose) {
            if (modeChoose == null || modeChoose == 0) {
                return null;
            }
            List<BitOptEnums> rsList = new ArrayList<>();
            for (BitOptEnums resEnum : BitOptEnums.values()) {
                if ((resEnum.getVal() | modeChoose) == modeChoose) {
                    // 不包含此模式
                    if (GRID_MODE_BB_AMP_NEM.getVal() == resEnum.getVal() ||
                            GRID_MODE_BB_AMP_CSS.getVal() == resEnum.getVal() ||
                            GRID_MODE_BB_AMP_CGS_PLUS.getVal() == resEnum.getVal() ||
                            GRID_MODE_BB_AMP_NEM_BYOD.getVal() == resEnum.getVal() ||
                            GRID_MODE_BB_AMP_SDN_BYOD.getVal() == resEnum.getVal() ||
                            GRID_MODE_BB_AMP_CGS_SDE_BYOD.getVal() == resEnum.getVal()
                    ) {
                        return resEnum;
                    }
                }
            }
            return null;
        }

        /**
         * 将数组转为modeChoose
         *
         * @param list
         * @return
         */
        public static Integer convertList(List<BitOptEnums> list) {
            Integer rs = 0;
            for (BitOptEnums resEnum : list) {
                // 包含此模式
                if (resEnum == null) {
                    continue;
                }
                rs = rs | resEnum.val;
            }
            return rs;
        }

        /**
         * 根据gridType找到对应的类型
         *
         * @param gridType
         * @return
         */
        public static BitOptEnums convertGripType(String gridType) {
            if (StringUtils.isEmpty(gridType)) {
                return null;
            }
            gridType = gridType.trim();
            gridType = gridType.toUpperCase();
            //优先查相等
            for (BitOptEnums resEnum : BitOptEnums.values()) {
                if (gridType.equalsIgnoreCase(resEnum.getSystemName())) {
                    return resEnum;
                }
            }
            // 相等没查到，再查别的
            for (BitOptEnums resEnum : BitOptEnums.values()) {
                if (gridType.startsWith(resEnum.getSystemName())) {
                    return resEnum;
                }
            }
            return null;
        }

        public static boolean isByodType(Integer bbType) {
            if (bbType == null) {
                return false;
            }
            return bbType.equals(TouTemplateConstant.BitOptEnums.GRID_MODE_BB_AMP_NEM_BYOD.getOldIndex())
                    || bbType.equals(TouTemplateConstant.BitOptEnums.GRID_MODE_BB_AMP_SDN_BYOD.getOldIndex())
                    || bbType.equals(TouTemplateConstant.BitOptEnums.GRID_MODE_BB_AMP_CGS_SDE_BYOD.getOldIndex());
        }

        public static boolean isByodTypePlus(Integer bbType) {
            if (bbType == null) {
                return false;
            }
            return bbType.equals(TouTemplateConstant.BitOptEnums.GRID_MODE_BB_AMP_NEM_BYOD_PLUS.getOldIndex())
                    || bbType.equals(TouTemplateConstant.BitOptEnums.GRID_MODE_BB_AMP_SDN_BYOD_PLUS.getOldIndex())
                    || bbType.equals(TouTemplateConstant.BitOptEnums.GRID_MODE_BB_AMP_CGS_SDE_BYOD_PLUS.getOldIndex());
        }
    }

    public enum GridChargeenEnums {

        INIT(0, "未设置"),
        CLOSE(1, "未使能"),
        OPEN(2, "使能"),
        ;
        private Integer val;

        private String desc;

        GridChargeenEnums(Integer val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        public Integer getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }
    }
    // 0：谷；1：平；2：峰  3：尖峰 4：超级谷期

    public enum WaveTypeEnums {

        // rank 排序 高到底，峰期、平期、谷期、低谷期
        OTHER(-1, "Other", "其他", 0),
        OFF_PEAK(0, "off-peak", "谷期", 2),
        MID_PEAK(1, "mid-peak", "平期", 3),
        ON_PEAK(2, "on-peak", "峰期", 4),
        SUPER_ON_PEAK(3, "super-on-peak ", "尖峰期", 5),
        SUPER_OFF_PEAK(4, "super-off-peak", "超级低谷期", 1),
        ;

        private Integer val;

        private String name;

        private String desc;

        private int rank;

        WaveTypeEnums(Integer val, String name, String desc, int rank) {
            this.val = val;
            this.name = name;
            this.desc = desc;
            this.rank = rank;
        }

        public Integer getVal() {
            return val;
        }

        public String getName() {
            return name;
        }

        public String getDesc() {
            return desc;
        }

        public int getRank() {
            return rank;
        }

        public static Map<Byte, String> getMap() {
            Map<Byte, String> map = new HashMap<>();
            for (WaveTypeEnums item : WaveTypeEnums.values()) {
                map.put(item.getVal().byteValue(), item.getName());
            }
            return map;
        }

        public static Map<Byte, WaveTypeEnums> getAllMap() {
            Map<Byte, WaveTypeEnums> map = new HashMap<>();
            for (WaveTypeEnums item : WaveTypeEnums.values()) {
                map.put(item.getVal().byteValue(), item);
            }
            return map;
        }

        public static WaveTypeEnums convertByVal(Byte val) {
            Map<Byte, WaveTypeEnums> map = getAllMap();
            return map.containsKey(val) ? map.get(val) : null;
        }

        /**
         * 旧协议转换
         *
         * @param val
         * @return
         */
        public static Integer convertBYOldVer(Integer val) {
            if (SUPER_ON_PEAK.getVal().equals(val)) {
                return ON_PEAK.getVal();
            }
            if (SUPER_OFF_PEAK.getVal().equals(val)) {
                return OFF_PEAK.getVal();
            }
            return val;
        }

        /**
         * 根据code查询枚举值
         *
         * @param code 枚举code
         * @return
         */
        public static WaveTypeEnums findByCode(Integer code) {
            if (code == null) {
                return null;
            }
            for (WaveTypeEnums typeEnums : values()) {
                if (typeEnums.getVal().equals(code)) {
                    return typeEnums;
                }
            }
            return null;
        }
    }

    public enum SolarChargeMinEnums {

        OPEN(100, "ITC开"),
        CLOSE(75, "ITC关"),
        ;

        private Integer val;

        private String desc;

        SolarChargeMinEnums(Integer val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        public Integer getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }
    }


    public enum DerscheduleEnums {

        NEM("NEM2.0", "NEM 2.0"),
        GATEWAY("Netbilling", "Net billing"),
        ;

        private String type;

        private String desc;

        DerscheduleEnums(String type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public static boolean contains(String str) {
            if (StringUtils.isEmpty(str)) {
                return false;
            }
            //去除所有空格，包括首尾、中间
            str = str.replace(" ", "");
            for (DerscheduleEnums resEnum : DerscheduleEnums.values()) {
                if (resEnum.getType().equals(str)) {
                    return true;
                }
            }
            return false;
        }

        public String getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum ChargePowerEnums {

        NOT_LIMIT(new BigDecimal(5), "1. 界面允许充电功率为-1不限制，则电池充电功率下发为5kW"),
        DEFUALT_VAL(new BigDecimal(-1), "3. 电池充电功率，默认未设置-1"),
        ;

        private BigDecimal val;

        private String desc;

        ChargePowerEnums(BigDecimal val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        public BigDecimal getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }
    }

    public static String personLibLogo = "https://oms-file.s3.us-west-2.amazonaws.com/common/elec_company.png";

    public enum ElectricityTypeEnums {

        BACk((byte) -3, "仅备电", "Emergency Backup"),
        SELF((byte) -2, "自发自用", "Self-Consumption"),
        OTHER((byte) 0, "其他", "Other"),
        TIME((byte) 1, "分时电价", "Time of use"),
        LADDER((byte) 2, "阶梯电价", "Tiered"),
        FIXED((byte) 3, "固定电价", "Fixed"),
        TIME_LADDER((byte) 4, "分时&阶梯", "Time of use & Tiered"),
        BB((byte) 5, "BB套餐", "Battery Bonus"),
        PEAK((byte) 6, "peak demand", "peak demand"),
        VPP((byte) 7, "vpp", "vpp"),
        GRID_SUPPORT((byte)8, "grid suppor", "Australia grid suppor"),
        AUSTRALIA_PEAK((byte)9, "Australia peak demand", "Australia peak demand"),
        ;

        private Byte type;

        private String desc;

        private String descEn;

        ElectricityTypeEnums(Byte type, String desc, String descEn) {
            this.type = type;
            this.desc = desc;
            this.descEn = descEn;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }

        public String getDescEn() {
            return descEn;
        }

        /**
         * 对于扩展信息，只对BB信息存储
         *
         * @param targetType
         * @return
         */
        public static boolean bBFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return targetType.equals(BB.getType());
        }

        public static boolean peakDemandFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return targetType.equals(PEAK.getType());
        }

        public static ElectricityTypeEnums findByType(Byte type) {
            if (type == null) {
                return null;
            }
            for (ElectricityTypeEnums typeEnums : values()) {
                if (typeEnums.getType().equals(type)) {
                    return typeEnums;
                }
            }
            return null;
        }
    }

    public enum StrategyDetailField {

        LoadPriority("loadPriority", ""),
        SolarPriority("solarPriority", ""),
        PowerOffApower("powerOffApower", "");

        private String name;

        private String desc;

        StrategyDetailField(String name, String desc) {
            this.name = name;
            this.desc = desc;
        }

        public String getName() {
            return name;
        }

        public String getDesc() {
            return desc;
        }
    }


    /**
     * 策略表中得来源方式
     */
    public enum FromTypeEnums {

        SYS_TEMPLATE((byte) 0, "系统模板"),
        GATEWAY((byte) 1, "设备自定义"),
        LIB((byte) 2, "个人下的模板库"),
        LIB_REVIEW((byte) 3, "个人推荐模板");

        private Byte type;

        private String desc;

        FromTypeEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }

        public static FromTypeEnums convertByType(Byte type) {
            for (FromTypeEnums resEnum : FromTypeEnums.values()) {
                if (resEnum.getType().equals(type)) {
                    return resEnum;
                }
            }
            return null;
        }
    }


    /**
     * 模板表中模板的来源方式
     */
    public enum SourceTypeEnums {

        SYS_TEMPLATE((byte) 0, "web自定义系统模板"),
        API((byte) 1, "API接口模板,OPenEI接口"),
        PERSONAL_RECOMMEND((byte) 2, "个人推荐模板"),
        RA_API((byte) 3, "RateAcuity API模板");

        private Byte type;

        private String desc;

        SourceTypeEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }



    /**
     * 调度类型 scheduling_type
     */
    public enum SchedulingTypeEnums {
        TOU(1, "TOU"),
        SELF_USE(2, "自发自用"),
        BACKUP_POWER(3, "仅备电"),
        VPP(4, "VPP工作模式"),
        SMART_DISPATCH(5, "智能调度"),
        ;

        private final int val;
        private final String desc;

        SchedulingTypeEnums(int val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        public static SchedulingTypeEnums convertByVal(int val) {
            for (SchedulingTypeEnums item : SchedulingTypeEnums.values()) {
                if (item.getVal() == val) {
                    return item;
                }
            }
            return null;
        }

        public int getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }


    }

    /**
     * 模板的工作模式
     */
    public enum WorkModeEnums {
        SDCP((byte) 6, "SDCP", "SDCP", "SDCP", 6),
        VPP((byte) 4, "VPP", "VPP", "VPP", 4),
        TOU((byte) 1, "电网套餐模板", "Tou", "TOU", 3),
        SELF_USE((byte) 2, "自发自用类型", "Self-Consumption", "自发自用", 2),
        BACKUP_POWER((byte) 3, "紧急备电", "Emergency Backup", "紧急备电", 1),
        AI((byte) 7, "智能调度", "Smart Energy Dispatch", "智能调度", 7),
        ;

        private Byte type;

        private Integer sort;

        private String desc;

        private String workModeZHName;

        private String workModeENName;

        WorkModeEnums(Byte type, String desc, String workModeENName, String workModeZHName, Integer sort) {
            this.type = type;
            this.desc = desc;
            this.workModeZHName = workModeZHName;
            this.workModeENName = workModeENName;
            this.sort = sort;
        }

        public Byte getType() {
            return type;
        }

        public Integer getSort() {
            return sort;
        }

        public String getDesc() {
            return desc;
        }

        public String getWorkModeZHName() {
            return workModeZHName;
        }

        public String getWorkModeENName() {
            return workModeENName;
        }

        public static WorkModeEnums convertEnum(Byte targetType) {
            if (targetType == null) {
                return null;
            }
            for (WorkModeEnums resEnum : WorkModeEnums.values()) {
                if (resEnum.getType().equals(targetType)) {
                    return resEnum;
                }
            }
            return null;
        }

        public static boolean specialFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return SELF_USE.getType().equals(targetType)
                    || BACKUP_POWER.getType().equals(targetType);
        }

        public static boolean backFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return BACKUP_POWER.getType().equals(targetType);
        }

        public static boolean touFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return TOU.getType().equals(targetType);
        }

        public static boolean selfUseFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return SELF_USE.getType().equals(targetType);
        }

    }

    public enum DefualtTypeEnums {

        // 类型 1：套餐  2：策略  3：策略详情  4：高级设置 5：扩展设置
        GRID(1, "电网套餐"),
        STRATEGY(2, "策略"),
        STRATEGY_DETAIL(3, "策略详情"),
        ADVANCE(4, "高级设置"),
        EXTAIL(5, "扩展设置"),
        BB_DEFAULT(6, "BB套餐的默认值"),
        TOU_APP_DEFAULT(7, "tou电网套餐APP需要的默认值"),
        TOU_SOC_DEFAULT(8, "SOC相关的默认值"),
        TOU_SOC_DEFAULT_6(20, "澳洲SOC相关的默认值"),
        OPENEI_TOU_FLAG(9, "是否使用openEI的接口"),
        SGIP_DEFAULT(10, "SGIP相关参数"),
        TOU_PERSON_DEFAULT(11, "个人推荐模板库默认值"),
        NPS_DEFAULT(12, "nps相关默认值"),
        UPGRADE_DEFAULT(13, "升级相关默认值"),
        YEAR_STRAETEGY(14, "年策略表的开关"),
        YEAR_STRAETEGY_TIME(15, "年策略表的发送时间，小时 MM:HH"),
        DER_NAME_CONVERT(16, "der名字的转换规则，key:val , 旧名字：新名字"),
        DER_HINT_DESC(17, "选择某个der计划后，下面的提示文案"),
        NEM_3_DER_NAME(18, "NEM3.0包含有的der name list"),
        VPP_ESS_CONFIG(19, "ESS项目的相关配置"),
        PEAK_DEMAND_TARIFF(21, "peak Demand套餐名称后面增加 (Peak Demand)"),
        BB_BYOD_DEFAULT(22, "BB BYOD套餐的默认值"),
        BB_BYOD_PLUS_DEFAULT(23, "BB BYOD+套餐的默认值"),
        ;
        private Integer type;

        private String desc;

        DefualtTypeEnums(Integer type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Integer getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }

        public static DefualtTypeEnums convertByType(Integer type) {
            for (DefualtTypeEnums resEnum : DefualtTypeEnums.values()) {
                if (resEnum.getType().equals(type)) {
                    return resEnum;
                }
            }
            return null;
        }
    }

    public enum UpdateTypeEnums {
        NEW_TEMPLATE((byte) 0, "人工录入或openEi的系统模板的相关操作"),
        SETTING((byte) 1, "设备自定义相关操作"),
        APPLY_GATEWAY((byte) 2, "直接应用系统模板"),
        LIB_PERSON((byte) 3, "个人下的模板库"),
        LIB_REVIEW((byte) 4, "设备模板"),
        APPLY_GATEWAY_V2((byte) 5, "直接应用系统模板"),
        BONUS_GATEWAY((byte) 6, "APP或web端设备BB套餐"),
        SDCP_GATEWAY((byte) 7, "APP或web端设备SDCP套餐");
        private Byte type;
        private String desc;

        UpdateTypeEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum IncentiveTypeEnums {
        SGIP((byte) 1, "SGIP"),
        BB((byte) 2, "Battery Bonus"),
        ;
        private Byte type;
        private String desc;

        IncentiveTypeEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum TouComponentEnums {
        APP_TEMPLATE((byte) 0, "app对操作人工录入或openEi的系统模板的相关操作"),
        SETTING((byte) 1, "设备自定义"),
        LIB_PERSON((byte) 2, "个人模板的相关操作"),
        LIB_REVIEW((byte) 3, "设备模板"),
        TEMPLATE((byte) 4, "web端操作人工录入或openEi的系统模板相关操作"),
        BONUS_APP_TEMPLATE((byte) 5, "APP对BB套餐相关的查询或操作"),
        SDCP_APP_TEMPLATE((byte) 6, "APP对SDCP套餐相关的查询或操作"),
        SYSTEM_DEVICE_TEMPLATE((byte)7, "设备针对系统模板设置的参数")
        ;
        private Byte type;
        private String desc;

        TouComponentEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum BackupForeverFlagEnums {
        FOREVER((byte) 1, "永久，默认值"),
        CUSTOMIZE((byte) 0, "自定义"),
        OTHER((byte) 2, "其他选择  1天  2天  3天");
        private Byte type;
        private String desc;

        BackupForeverFlagEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum EnergyIncentivesTypeEnums {
        INIT((byte) 0, "默认值"),
        BB((byte) 1, "BB"),
        SDCP((byte) 2, "SDCP"),
        // 注意要3+type
        ;
        private Byte type;
        private String desc;

        EnergyIncentivesTypeEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public static EnergyIncentivesTypeEnums convertIncentivesByBbEleType(Byte eleType) {
        if (eleType == null) {
            return EnergyIncentivesTypeEnums.INIT;
        }
        if (eleType.equals(ElectricityTypeEnums.BB.getType())) {
            return EnergyIncentivesTypeEnums.BB;
        }
        return EnergyIncentivesTypeEnums.INIT;
    }

    public enum ShowWorkModeListEnums {
        TOU((byte) 1, WorkModeEnums.TOU, EnergyIncentivesTypeEnums.INIT, "电网套餐模板普通", 1,"TOU"),
        SELF_USE((byte) 2, WorkModeEnums.SELF_USE, EnergyIncentivesTypeEnums.INIT, "自发自用", 2,"Self-Consumption"),
        BACKUP_POWER((byte) 3, WorkModeEnums.BACKUP_POWER, EnergyIncentivesTypeEnums.INIT, "仅备电", 3,"Emergency Backup"),
        BB((byte) 4, WorkModeEnums.TOU, EnergyIncentivesTypeEnums.BB, "电网套餐BB", 4, "BB"),
        VPP((byte) 5, WorkModeEnums.VPP, EnergyIncentivesTypeEnums.INIT, "VPP", 5,"VPP"),
        SDCP((byte) 6, WorkModeEnums.TOU, EnergyIncentivesTypeEnums.SDCP, "SDCP", 6,"SDCP"),
        AI((byte) 7, WorkModeEnums.AI, EnergyIncentivesTypeEnums.INIT, "AI智能调度", 0,"AI智能调度"),
        ;
        // // 注意要3+EnergyIncentivesTypeEnums = index

        private Byte index;
        private String name;
        private WorkModeEnums workModeEnums;
        private EnergyIncentivesTypeEnums energyIncentivesTypeEnums;
        private String desc;
        private Integer sort;

        ShowWorkModeListEnums(Byte index, WorkModeEnums workModeEnums,
                              EnergyIncentivesTypeEnums energyIncentivesTypeEnums, String desc, Integer sort,String name) {
            this.index = index;
            this.workModeEnums = workModeEnums;
            this.energyIncentivesTypeEnums = energyIncentivesTypeEnums;
            this.desc = desc;
            this.sort = sort;
            this. name = name;
        }

        public Byte getIndex() {
            return index;
        }

        public String getName() {
            return name;
        }

        public WorkModeEnums getWorkModeEnums() {
            return workModeEnums;
        }

        public EnergyIncentivesTypeEnums getEnergyIncentivesTypeEnums() {
            return energyIncentivesTypeEnums;
        }

        public String getDesc() {
            return desc;
        }

        public Integer getSort() {
            return sort;
        }

        public static ShowWorkModeListEnums convertEnums(Byte workMode, EnergyIncentivesTypeEnums energyIncentivesTypeEnum) {
            Byte energyIncentivesType = null;
            if (energyIncentivesTypeEnum == null) {
                energyIncentivesType = EnergyIncentivesTypeEnums.INIT.getType();
            } else {
                energyIncentivesType = energyIncentivesTypeEnum.getType();
            }
            Integer index = Integer.valueOf(workMode);
            if (energyIncentivesType > 0) {
                index = energyIncentivesType + maxOldWorkModeCount;
            }
            return convertByIndex(index.byteValue());
        }

        public static ShowWorkModeListEnums convertEnums(Byte workMode, Byte energyIncentivesType) {
            if (energyIncentivesType == null) {
                energyIncentivesType = EnergyIncentivesTypeEnums.INIT.getType();
            }
            if (BB.getIndex().equals(workMode)) {
                return BB;
            }
            if (EnergyIncentivesTypeEnums.SDCP.getType().equals(energyIncentivesType)) {
                return SDCP;
            }
            if (WorkModeEnums.AI.getType().equals(workMode)) {
                return AI;
            }
            Integer index = Integer.valueOf(workMode);
            if (energyIncentivesType > 0) {
                index = energyIncentivesType + maxOldWorkModeCount;
            }
            return convertByIndex(index.byteValue());
        }

        public static ShowWorkModeListEnums convertByIndex(Byte index) {
            for (ShowWorkModeListEnums item : ShowWorkModeListEnums.values()) {
                if (item.getIndex().equals(index)) {
                    return item;
                }
            }
            return null;
        }

        public static ShowWorkModeListEnums convertEnumsByBitOptEnums(TouTemplateConstant.BitOptEnums bitOptEnums) {
            if (bitOptEnums == null) {
                return TOU;
            }
            if (BB.getIndex().equals(bitOptEnums.getEleType())) {
                return BB;
            }
            Boolean flag = TouTemplateConstant.ElectricityTypeEnums.bBFlag(bitOptEnums.getEleType());
            return flag ? convertEnums(bitOptEnums.getWorkMode(), (byte) 1) : convertEnums(bitOptEnums.getWorkMode(), (byte) 0);
        }

        public static boolean specialFlagIndex(Byte index) {
            if (index == null) {
                return false;
            }
            return SELF_USE.getIndex().equals(index)
                    || BACKUP_POWER.equals(index);
        }

        public static boolean specialFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return SELF_USE.getWorkModeEnums().getType().equals(targetType)
                    || BACKUP_POWER.getWorkModeEnums().getType().equals(targetType);
        }

        public static boolean backFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return BACKUP_POWER.getWorkModeEnums().getType().equals(targetType);
        }

        public static boolean backFlagByIndex(Byte index) {
            if (index == null) {
                return false;
            }
            return BACKUP_POWER.getIndex().equals(index);
        }

        public static boolean touFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return TOU.getWorkModeEnums().getType().equals(targetType);
        }

        public static boolean selfUseFlag(Byte targetType) {
            if (targetType == null) {
                return false;
            }
            return SELF_USE.getWorkModeEnums().getType().equals(targetType);
        }

    }


    public enum DemandUnitEnums {
        // 1. Daily 2:monthly
        DAILy((byte) 1, "Daily"),
        MONTHLY((byte) 2, "monthly"),
        ;
        private Byte type;
        private String desc;

        DemandUnitEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum DimensionEnums {
        // 1:wh  2: 百分比
        WH((byte) 1, "WH"),
        PERCENT((byte) 2, "百分比"),
        ;
        private Byte type;
        private String desc;

        DimensionEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    /**
     * 套餐模板是否预览
     */
    public enum DisplayEnums {

        NOT_DISPLAY((byte) 0, "不显示"),
        DISPLAY((byte) 1, "显示");

        private Byte type;

        private String desc;

        DisplayEnums(Byte type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Byte getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum NemTypeEnums {

        NEM3(3, "nem3.0"),
        INIT(1,"非nem3.0")
        ;

        private Integer type;

        private String desc;

        NemTypeEnums(Integer type, String desc) {
            this.type = type;
            this.desc = desc;
        }

        public Integer getType() {
            return type;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum PCSHintEnums {

        PCS_HINE_1(1,"The tariff you selected needs to allow grid charging, but the current restriction does not allow it, do you want to modify it?", "您选择的资费需要允许电网充电，但目前限制了不允许，是否去修改？"),
        PCS_HINT_2(2,"The tariff you selected needs to allow aPower export to grid, but the current settings does not allow it. Do you want to change to allow export?", "您选择的资费需要允许aPower馈网，但目前限制了不允许，是否去修改？"),
        PCS_HINT_3(3,"The tariff you selected needs to allow grid charging and aPower export to grid, but the current settings does not allow it. Do you want to modify settings? ", "您选择的资费需要允许电网充电和aPower馈网，但目前限制了不允许，是否去修改？")
        ;

        private Integer flag;

        private String descEn;

        private String descZh;

        PCSHintEnums(Integer flag, String descEn, String descZh) {
            this.flag = flag;
            this.descEn = descEn;
            this.descZh = descZh;
        }

        public Integer getFlag() {
            return flag;
        }

        public String getDescEn() {
            return descEn;
        }

        public String getDescZh() {
            return descZh;
        }

        public static String getHintDesc(Integer flag, String lang) {
            String result = null;

            for (PCSHintEnums item : PCSHintEnums.values()) {
                if (flag.equals(item.getFlag())) {
                    result = "ZH_CN".equals(lang)?item.getDescZh():item.getDescEn();
                    break;
                }
            }
            return result;

        }


    }

    /**
     * * <p>
     * * Storage mode：
     * * Self-Consumption：mode= 2;
     * * FranklinWH TOU：mode= 3,4;
     * * SUNRUN TOU：SUNRUN通过这个项目设置了他们格式的TOU
     * * Backup Only：mode=5;
     * * Storm Watch：mode=6;
     * * Off-grid：mode=7,8,26,27;
     * * Fail-safe：mode=10,11,12,17;
     * * Upgrade：mode= 16;
     * * <p>
     */
    public enum Mode201Enums {
        SELF_CONSUMPTION(Arrays.asList(2), "Self-Consumption", ShowWorkModeListEnums.SELF_USE),
        FRANKLIN_TOU(Arrays.asList(3, 4), "FranklinWH TOU", ShowWorkModeListEnums.TOU),
        SUNRUN_TOU(Arrays.asList(SUNRUNTOU.intValue()), "SUNRUN TOU", null),
        BACKUP_ONLY(Arrays.asList(5), "Backup Only", ShowWorkModeListEnums.BACKUP_POWER),
        STORM_WATCH(Arrays.asList(6), "Storm Watch", null),
        OFF_GRID(Arrays.asList(7, 8, 26, 27), "Off-grid", null),
        FAIL_SAFE(Arrays.asList(10, 11, 12, 17), "Fail-safe", null),
        UPGRADE(Arrays.asList(16), "Upgrade", null),
        OTHER(Arrays.asList(-1), "Other", null);
        private List<Integer> values;

        private String desc;

        private TouTemplateConstant.ShowWorkModeListEnums showWorkModeListEnums;

        Mode201Enums(List<Integer> values, String desc, TouTemplateConstant.ShowWorkModeListEnums showWorkModeListEnums) {
            this.values = values;
            this.desc = desc;
            this.showWorkModeListEnums = showWorkModeListEnums;
        }

        public List<Integer> getValues() {
            return values;
        }

        public String getDesc() {
            return desc;
        }

        public ShowWorkModeListEnums getShowWorkModeListEnums() {
            return showWorkModeListEnums;
        }
    }

    public static Mode201Enums convertMode201EnumsByMode(Integer mode) {
        for (Mode201Enums item : Mode201Enums.values()) {
            if (item.getValues().contains(mode)) {
                return item;
            }
        }
        return Mode201Enums.OTHER;
    }

    public static Mode201Enums convertMode201EnumsByShowWorkModeListEnums(ShowWorkModeListEnums showWorkModeListEnums) {
        if (ShowWorkModeListEnums.BB.equals(showWorkModeListEnums)
                || ShowWorkModeListEnums.SDCP.equals(showWorkModeListEnums)) {
            return Mode201Enums.FRANKLIN_TOU;
        }
        for (Mode201Enums item : Mode201Enums.values()) {
            if (item.getShowWorkModeListEnums() == null) {
                continue;
            }
            if (item.getShowWorkModeListEnums().equals(showWorkModeListEnums)) {
                return item;
            }
        }
        return Mode201Enums.OTHER;
    }


    public static Integer NotLimit = -1;
    public static Integer NotAllow = 0;

    public enum GridExportFlag {
        OnlySolar(1, "only solar"),
        SolarPower(2, "solar + apower"),
        NoExport(3, "no export")
        ;

        private Integer flag;

        private String desc;

        GridExportFlag(Integer flag, String desc) {
            this.flag = flag;
            this.desc = desc;
        }

        public Integer getFlag() {
            return flag;
        }

        public String getDesc() {
            return desc;
        }

        public static Integer convertGridFeedMaxFlag(Integer gridDischargeMax, Integer gridFeedMax) {
            Integer result = null;
            if (NotLimit.equals(gridDischargeMax)) {
                result = SolarPower.getFlag();
            }else {
                if (NotAllow.equals(gridFeedMax)) {
                    result = NoExport.getFlag();
                }else{
                    result = OnlySolar.getFlag();
                }
            }
            return result;
        }

    }


    public enum TemplateParamLevelEnums {
        TEMPLATE_PARAM((byte)1, "template param level"),
        STRATEGY_PARAM((byte)2, "strategy param level"),
        STRATEGY_DETAIL_PARAM((byte)3, "strategy detail param level"),
        ;

        private Byte level;

        private String desc;

        TemplateParamLevelEnums(Byte level, String desc) {
            this.level = level;
            this.desc = desc;
        }

        public Byte getLevel() {
            return level;
        }

        public String getDesc() {
            return desc;
        }
    }

}
