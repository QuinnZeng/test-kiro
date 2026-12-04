package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import com.fwh.bigdata.realtime.warehouse.common.bean.common.LookupStatus;

import java.io.Serializable;

/**
 * Async I/O 输出；RETRYABLE 会触发 Flink 内置间隔重试
 *
 *@author soren.huang
 *@date 2026-07-27
 */
public class LookupResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private LookupStatus status;
    private String data;
    private String message;

    public LookupResult() {
    }

    public static LookupResult success(String obj) {
        LookupResult result = new LookupResult();
        result.status = LookupStatus.SUCCESS;
        result.data = obj;
        result.message = "success";
        return result;
    }

    public static LookupResult retryable(String message, String obj) {
        LookupResult result = new LookupResult();
        result.status = LookupStatus.RETRYABLE;
        result.data = obj;
        result.message = message;
        return result;
    }

    public static LookupResult duplicate(String message, String obj) {
        LookupResult result = new LookupResult();
        result.status = LookupStatus.DUPLICATE;
        result.data = obj;
        result.message = message;
        return result;
    }

    public static LookupResult fatal(String message, String obj) {
        LookupResult result = new LookupResult();
        result.status = LookupStatus.FATAL;
        result.data = obj;
        result.message = message;
        return result;
    }

    public LookupStatus getStatus() {
        return status;
    }

    public void setStatus(LookupStatus status) {
        this.status = status;
    }

    public String getData() {
        return data;
    }

    public void setData(String data) {
        this.data = data;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public boolean isRetryable() {
        return status == LookupStatus.RETRYABLE;
    }

    @Override
    public String toString() {
        return "LookupResult{" +
                "status=" + status +
                ", data=" + data +
                ", message='" + message + '\'' +
                '}';
    }
}
