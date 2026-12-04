package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util;

import org.apache.commons.lang3.StringUtils;

public class FHPVersionTools {

    public static final String SOLAR_VERSION = "FranklinWH System1.2";

    public static final String SOLAR_VERSION13 = "FranklinWH System1.3";

    public static final String SOLAR_VERSION15 = "FranklinWH System1.5";
    public static final String MSA_VERSION = "FranklinWH System1.4";
    public static final String MSA_VERSION_20 = "FranklinWH System1.6";

    public static final String AGATE = "aGate";
    public static final String MAC = "MAC";

    // 未知版本（设备列表搜索时，若搜索内容匹配不到任何一个版本，则返回未知版本）
    public static final Integer UNKNOWN = -1;

    public static final Integer V0 = 0;
    public static final Integer V1 = 100;
    public static final Integer V102 = 102;
    public static final Integer V2 = 101;
    public static final Integer V3 = 103;
    public static final Integer V4 = 104;
    public static final Integer V5 = 105;
    public static final Integer V6 = 106;

    public static final String B18 = "V1.00.15";

    public static final String Fix201Version = "V1.11.01";

    /**
     * agate硬件版本号SysHdVersion
     * 0/null， 显示为aGate1.0
     * 100显示为aGate1.0
     * 101显示为aGate1.1
     * 102显示为aGate1.2
     * 103显示为aGate1.3
     * 104显示为aGate1.4
     *
     * @param sysHdVersion
     * @return
     */
    public static String showVersion(Integer sysHdVersion) {
        if (sysHdVersion == null || sysHdVersion == 0) {
            sysHdVersion = V1;
        }
        return "FranklinWH System" + ((sysHdVersion + "").replaceFirst("0", "."));
    }

    /**
     * 将 102 转换  FHP1.2
     * 将 103 转换  FHP1.3
     * 将 104 转换  FHP1.4
     *
     * @param sysHdVersionStr
     * @return
     */
    public static String showVersionStr(String sysHdVersionStr) {
        if (StringUtils.isEmpty(sysHdVersionStr) || V0.toString().equals(sysHdVersionStr)) {
            sysHdVersionStr = V1 + "";
        }
        return "FranklinWH System" + ((sysHdVersionStr + "").replaceFirst("0", "."));
    }

    public static boolean solorFlagVersion(Integer sysHdVersion) {
        return V102.equals(getRealSysVersion(sysHdVersion));
    }

    public static boolean solorFlagVersion13(Integer sysHdVersion) {
        return V3.equals(getRealSysVersion(sysHdVersion));
    }

    public static boolean solorFlagVersion15(Integer sysHdVersion) {
        return V5.equals(getRealSysVersion(sysHdVersion));
    }

    /**
     * 是否是1.2版本
     *
     * @param sysHdVersion
     * @return
     */
    public static boolean fhp12FlagVersion(Integer sysHdVersion) {
        return V102.equals(getRealSysVersion(sysHdVersion));
    }

    /**
     * 判断是否是MAC型号对应的版本
     */
    public static boolean isMacVersion(Integer sysHdVersion) {
        return V4.equals(sysHdVersion) || V6.equals(sysHdVersion);
    }

    /**
     * 0、100、101、null 转成0
     * 其他则直接返回
     * 无感升级时的硬件版本转换
     *
     * @param sysHdVersion
     * @return
     */
    public static int convertUpgradeSysVersion(Integer sysHdVersion) {
        if (sysHdVersion == null) {
            // 0
            return V0;
        }
        if (V1.equals(sysHdVersion) || V2.equals(sysHdVersion)) {
            // 100   ||   101  转成0
            return V0;
        }
        return sysHdVersion;
    }

    /**
     * aGate1.0 则 true
     * 不是：  false
     *
     * @param sysHdVersion
     * @return
     */
    public static boolean checkFHP1(Integer sysHdVersion) {
        return V0.equals(convertUpgradeSysVersion(sysHdVersion));
    }

    /**
     * 是大于等于lowVer版本
     *
     * @param protocolVer
     * @param lowVer
     * @return
     */
    public static boolean greaterThanLow(String protocolVer, String lowVer) {
        if (StringUtils.isEmpty(protocolVer) || StringUtils.isEmpty(lowVer)) {
            return false;
        }
        if (protocolVer.compareTo(lowVer) >= 0) {
            return true;
        }
        return false;
    }


    /**
     * 是小于等于lowVer版本
     *
     * @param protocolVer
     * @param targetVer
     * @return
     */
    public static boolean lessThanLow(String protocolVer, String targetVer) {
        if (StringUtils.isEmpty(protocolVer) || StringUtils.isEmpty(targetVer)) {
            return false;
        }
        if (protocolVer.compareTo(targetVer) <= 0) {
            return true;
        }
        return false;
    }

    /**
     * 是小于等于lowVer版本(不等于)
     * @param nowProtocolVer
     * @param targetVer
     * @return
     */
    public static boolean lessThanLowNotEqual(String nowProtocolVer, String targetVer) {
        if (StringUtils.isEmpty(nowProtocolVer) || StringUtils.isEmpty(targetVer)) {
            return false;
        }
        if (nowProtocolVer.compareTo(targetVer) < 0) {
            return true;
        }
        return false;
    }

    /**
     * 判断是否是B18
     *
     * @param protocolVer
     * @return
     */
    public static boolean checkB18(String protocolVer) {
        return B18.equals(protocolVer);
    }


    /*
     * 0 或 null 转换100
     * 其他值还是其他值
     *
     * @param sysHdVersion
     * @return
     */
    public static int getRealSysVersion(Integer sysHdVersion) {
        if (sysHdVersion == null || sysHdVersion == 0) {
            return V1;
        }
        return sysHdVersion;
    }

    /*
     * 0 或 null 转换100
     * 其他值还是其他值
     *
     * @param sysHdVersion
     * @return
     */
    public static String getRealStrSysVersion(Integer sysHdVersion) {
        return getRealSysVersion(sysHdVersion) + "";
    }

    /**
     * 将 '102' 转换‘102’
     * 0 或 null 转换100
     * 其他值还是其他值
     *
     * @param sysHdVersionStr
     * @return
     */
    public static String getRealSysVersionStr(String sysHdVersionStr) {
        if (StringUtils.isEmpty(sysHdVersionStr) || V0.toString().equals(sysHdVersionStr)) {
            sysHdVersionStr = V1 + "";
        }
        return sysHdVersionStr;
    }

    /**
     * 当为null时转换成默认值
     *
     * @param sourceStr
     * @return
     */
    public static Integer showEmsDeviceVersion(Integer sourceStr) {
        if (sourceStr == null) {
            // 0,默认值 1.0设备类型
            return 0;
        }
        return sourceStr;
    }

    /**
     * AWS截取亲12位
     *
     * @param awsVersionFullName aws版本全名
     * @return 返回截取的
     */

    public static String convertAwsVersionDeal(String awsVersionFullName) {
        String awsVersion = "";
        int len = 12;
        if (StringUtils.isNotEmpty(awsVersionFullName)) {
            if (awsVersionFullName.length() >= len) {
                return awsVersionFullName.substring(0, len);
            } else {
                return awsVersionFullName;
            }
        }
        return awsVersion;
    }

    /**
     * 根据硬件版本号获取对应的硬件版本名称 "MAC" 或者 "aGate"
     *
     * @param sysHdVersion 硬件版本号
     * @return 对应的硬件版本名称
     */
    public static String getHardwareVersionName(Integer sysHdVersion) {
        if (isMacVersion(sysHdVersion)) {
            return MAC;
        }
        return AGATE;
    }

    /**
     * 比较协议版本号
     * 将 V1.12.44 格式去掉 V 和 1，得到 12.44，然后与目标版本比较
     * @param protocolVer 协议版本号，如 V1.12.44
     * @param targetVer 目标版本号，如 12.43
     * @return true 如果协议版本 >= 目标版本
     */
    public static boolean compareProtocolVersion(String protocolVer, String targetVer) {
        if (StringUtils.isEmpty(protocolVer) || StringUtils.isEmpty(targetVer)) {
            return false;
        }

        // 去掉 V 前缀
        String version = protocolVer;
        if (version.startsWith("V")) {
            version = version.substring(1);
        }

        // 去掉第一个数字和点，V1.12.44 -> 12.44
        int firstDotIndex = version.indexOf('.');
        if (firstDotIndex > 0) {
            version = version.substring(firstDotIndex + 1);
        }

        // 比较版本号
        return compareVersionNumbers(version, targetVer) >= 0;
    }

    /**
     * 比较两个版本号
     * @param v1 版本1
     * @param v2 版本2
     * @return 0相等，>0 v1>v2，<0 v1<v2
     */
    private static int compareVersionNumbers(String v1, String v2) {
        String[] arr1 = v1.split("\\.");
        String[] arr2 = v2.split("\\.");
        int len = Math.max(arr1.length, arr2.length);

        for (int i = 0; i < len; i++) {
            int n1 = i < arr1.length ? Integer.parseInt(arr1[i]) : 0;
            int n2 = i < arr2.length ? Integer.parseInt(arr2[i]) : 0;

            if (n1 > n2) return 1;
            if (n1 < n2) return -1;
        }
        return 0;
    }

}