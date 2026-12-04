package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.fwh.bigdata.realtime.warehouse.common.bean.common.LookupStatus;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.LookupResult;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;

/**
 * 处理Lookup生成CDC日志的状态，看是否要抛出异常来触发作业重启
 *
 * @author soren.huang
 * @date 2026-07-29
 */
public class CdcLookupStatusHandleFunction implements FlatMapFunction<LookupResult, String> {

    private int maxAttempts;

    public CdcLookupStatusHandleFunction() {
    }

    public CdcLookupStatusHandleFunction(int maxAttempts) {
        this.maxAttempts = maxAttempts;
    }

    @Override
    public void flatMap(LookupResult result, Collector<String> collector) throws Exception {
        LookupStatus status = result.getStatus();
        switch (status) {
            case SUCCESS:
                collector.collect(result.getData());
                return;
            case RETRYABLE:
                throw new RuntimeException("首次查询并间隔重试 " + maxAttempts + " 次后，StarRocks 仍未达到期望旧版本。" +
                        "相关信息=" + result.getMessage());
            case FATAL:
                throw new RuntimeException("StarRocks 版本不可恢复地不一致。" +
                        "相关信息=" + result.getMessage());
            default:
                throw new IllegalStateException("未知 LookupStatus：" + status);
        }
    }
}
