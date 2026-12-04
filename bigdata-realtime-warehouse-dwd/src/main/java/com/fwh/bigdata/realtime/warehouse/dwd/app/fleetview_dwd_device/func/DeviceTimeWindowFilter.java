package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * 设备事件/告警数据时间窗口校验：晚于当前时间 futureLimitDays 天
 * 或早于当前时间 pastLimitDays 天的数据直接忽略，不做处理。两个边界均可配置。
 */
public final class DeviceTimeWindowFilter {

    private static final Logger LOG = LoggerFactory.getLogger(DeviceTimeWindowFilter.class);

    private static final ZoneId ZONE = ZoneId.of("UTC");
    private static final DateTimeFormatter DT_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** 早于当前时间天数的默认值 */
    public static final long DEFAULT_PAST_LIMIT_DAYS = 2L;
    /** 晚于当前时间天数的默认值 */
    public static final long DEFAULT_FUTURE_LIMIT_DAYS = 33L;

    private DeviceTimeWindowFilter() {
    }

    /**
     * 判断时间字符串是否在有效窗口内：[当前时间 - pastLimitDays 天, 当前时间 + futureLimitDays 天]。
     * 时间为空或解析失败时放行，交由上游必填字段校验兜底。
     */
    public static boolean isWithinValidRange(String timeStr, long pastLimitDays, long futureLimitDays) {
        if (timeStr == null || timeStr.trim().length() < 19) {
            return true;
        }
        LocalDateTime time;
        try {
            time = LocalDateTime.parse(timeStr.trim().substring(0, 19), DT_FMT);
        } catch (Exception e) {
            LOG.debug("[TimeWindowFilter] 时间解析失败，放行: {}", timeStr);
            return true;
        }
        LocalDateTime now = LocalDateTime.now(ZONE);
        return !time.isBefore(now.minusDays(pastLimitDays)) && !time.isAfter(now.plusDays(futureLimitDays));
    }
}
