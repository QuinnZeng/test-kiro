package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common;

import org.apache.commons.lang3.StringUtils;

/**
 * @author Jessica.Zhang
 * @description
 * @date 2024-05-04 11:29
 */
public class AnalyzeConstants {
    public enum CmdType {
        CODE_201(201, "c2s", "rt", "用户实时数据"),
        CODE_209(209, "c2s", "rt", "用户实时数据离线后补传命令"),
        CODE_210(210, "s2c", "rt", "用户实时数据离线后补传应答"),
        CODE_231(231, "c2s", "rt", "电池实时数据上报"),
        CODE_233(233, "c2s", "rt", "实时数据补传通知上行数据"),
        ;
        private int code;

        private String direct;

        private String thirdTopic;

        private String desc;

        CmdType(int code, String direct, String thirdTopic, String desc) {
            this.code = code;
            this.direct = direct;
            this.thirdTopic = thirdTopic;
            this.desc = desc;
        }

        public int getCode() {
            return code;
        }

        public String getDirect() {
            return direct;
        }

        public String getThirdTopic() {
            return thirdTopic;
        }

        public String getDesc() {
            return desc;
        }
    }

    public interface EquipType {
        int NONE_MARK = 0;

        int SUNNOVA_MARK = 2;

        int OPEN_MARK = 3;
    }

    public interface ReportType {
        //0：周期；1：召唤；2：事件变化
        Integer CYFLE = 0;
        Integer CALL = 1;
        Integer EVENT_CHANGE = 2;
    }

    /**
     * 请注意，不要随意改动type,会影响实现类的调用顺序
     */

    public enum CalculateType {
        DAY(1, "一天"),
        WEEK_DAY(2, "一周展示每天的数据"),
        MONTH_DAY(3, "一个月展示每天的数据"),
        YEAR_MONTH(4, "一年展示每个月的数据"),
        ALL(5, "全部");
        Integer type;
        String desc;

        CalculateType(Integer type, String desc) {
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

    public enum VersionEnums {
        oldest(1, "小于V1.08.02"),
        middle(2, "[8.2,9.01)"),
        newver(3, "≥9.01"),
        ;
        private Integer val;
        private String desc;

        VersionEnums(Integer val, String desc) {
            this.val = val;
            this.desc = desc;
        }

        public static VersionEnums convertVersion(String protocolVer) {
            if (StringUtils.isEmpty(protocolVer)) {
                return VersionEnums.oldest;
            }
            if (protocolVer.compareTo("V1.08.02") < 0) {
                return VersionEnums.oldest;
            }
            if (protocolVer.compareTo("V1.08.02") >= 0 && protocolVer.compareTo("V1.09.01") < 0) {
                //  V1.07.07<=X >V1.09.10
                return VersionEnums.middle;
            }
            return VersionEnums.newver;
        }

        public Integer getVal() {
            return val;
        }

        public String getDesc() {
            return desc;
        }
    }

    public enum PushStatusEnums {
        INIT(0, "初始化"),
        SUCCESS(1, "成功"),
        MISSDATA(2, "数据缺失"),
        FAIL(5, "失败");
        Integer type;
        String desc;

        PushStatusEnums(Integer type, String desc) {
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

    public static final int MAX_LEN = 288;

    public enum PushTypeEnums {
        REAL_TIME(0, "实时数据"),
        BACKFULL_DATA(1, "补报数据"),
        ;
        /**
         * type是按照索引取值
         */
        Integer type;
        String desc;

        PushTypeEnums(Integer type, String desc) {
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

}
