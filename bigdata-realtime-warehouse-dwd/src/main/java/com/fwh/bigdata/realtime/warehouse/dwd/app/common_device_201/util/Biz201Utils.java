package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util;

import com.fwh.bigdata.realtime.warehouse.common.utils.ToolUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.LookupResult;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.UserRunTimeTSDTO;
import org.apache.flink.streaming.api.functions.async.AsyncRetryStrategy;
import org.apache.flink.streaming.util.retryable.AsyncRetryStrategies;
import org.apache.flink.streaming.util.retryable.RetryPredicates;

import java.io.Serializable;
import java.util.Collection;

/**
 * 201数据静态工具类
 *
 * @author soren.huang
 * @date  2026-07-09
 */
public class Biz201Utils implements Serializable {

    public static AsyncRetryStrategy<LookupResult> getAsyncRetryStrategy(int maxAttempts, int retryInterval) {
        return new AsyncRetryStrategies.FixedDelayRetryStrategyBuilder<LookupResult>(maxAttempts, retryInterval)
                        .ifResult(Biz201Utils::containsRetryableResult)
                        .ifException(RetryPredicates.HAS_EXCEPTION_PREDICATE)
                        .build();
    }

    private static boolean containsRetryableResult(
            Collection<LookupResult> results) {
        if (results == null || results.isEmpty()) {
            return false;
        }
        for (LookupResult result : results) {
            if (result != null && result.isRetryable()) {
                return true;
            }
        }
        return false;
    }

    public static UserRunTimeTSDTO copyFromOld(UserRunTimeTSDTO data, UserRunTimeTSDTO old) {
        // 从旧值对象是复制属性值
        UserRunTimeTSDTO newData = ToolUtils.classCopy(old, UserRunTimeTSDTO.class);
        // 设置基本信息
        newData.setGatewayId(data.getGatewayId());
        newData.setDeviceTime(data.getDeviceTime());
        newData.setSlotIndex(data.getSlotIndex());
        newData.setUtcTime(data.getUtcTime());
        newData.setLogVersion(data.getLogVersion());
        newData.setIsRepaired(data.getIsRepaired());
        newData.setProcessTime(data.getProcessTime());
        // 再补充修复后的电量字段
        newData.setKwhSolarLoad(data.getKwhSolarLoad());
        newData.setKwhGridLoad(data.getKwhGridLoad());
        newData.setKwhFhpLoad(data.getKwhFhpLoad());
        newData.setSoOutGrid(data.getSoOutGrid());
        newData.setSoChBat(data.getSoChBat());
        newData.setGridChBat(data.getGridChBat());
        newData.setBatOutGrid(data.getBatOutGrid());
        newData.setKwhGridLoad(data.getKwhGridLoad());
        return newData;
    }
}
