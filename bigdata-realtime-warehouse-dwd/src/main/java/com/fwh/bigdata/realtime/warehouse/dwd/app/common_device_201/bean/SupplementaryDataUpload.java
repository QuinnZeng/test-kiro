package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean;

import java.io.Serializable;

/**
 * 补用户实时数据(cmdType=209)
 *
 * @author soren.huang
 * &#064;date  2026-07-24
 */
public class SupplementaryDataUpload implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * “2020-10-10”不超过 20 字节
     */
    private String date;

    /**
     * 上传文件
     */
    private String UsrRtFile;

    /**
     * 上传文件MD5签名
     */
    private String sign;

    public String getDate() {
        return date;
    }

    public void setDate(String date) {
        this.date = date;
    }

    public String getUsrRtFile() {
        return UsrRtFile;
    }

    public void setUsrRtFile(String usrRtFile) {
        UsrRtFile = usrRtFile;
    }

    public String getSign() {
        return sign;
    }

    public void setSign(String sign) {
        this.sign = sign;
    }

    @Override
    public String toString() {
        return "SupplementaryDataUpload{" +
                "date='" + date + '\'' +
                ", UsrRtFile='" + UsrRtFile + '\'' +
                ", sign='" + sign + '\'' +
                '}';
    }
}
