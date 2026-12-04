package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import cn.hutool.core.io.FileUtil;
import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.GlobalAnalyzeConstantConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.constant.LogConstant;
import com.fwh.bigdata.realtime.warehouse.common.utils.AwsS3LibraryTools;
import com.fwh.bigdata.realtime.warehouse.common.utils.BizUtil;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.Mqtt201WithDim;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.SupplementaryDataUpload;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.common.AnalyzeConstants;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * 根据209日志，下载s3补传文件，从中提取出201数据
 *
 * @author soren.huang
 */
public class Extract201From209Function implements FlatMapFunction<Mqtt201WithDim, Mqtt201WithDim> {

    private static final Logger LOG = LoggerFactory.getLogger(Extract201From209Function.class);

    private GlobalAnalyzeConstantConfig constantConfig;

    public Extract201From209Function() {

    }

    public Extract201From209Function(GlobalAnalyzeConstantConfig constantConfig) {
        this.constantConfig = constantConfig;
    }

    @Override
    public void flatMap(Mqtt201WithDim a, Collector<Mqtt201WithDim> collector) throws Exception {
        Mqtt mqtt = a.getMqtt();
        if (mqtt == null) {
            return;
        }
        String gatewayId = mqtt.getEquipNo();
        String dataArea = mqtt.getDataArea();
        // LOG.info("209补传时数据gatewayId:{}, dataArea:{}", gatewayId, dataArea);
        SupplementaryDataUpload supplementaryDataUpload = JSON.parseObject(dataArea, SupplementaryDataUpload.class);
        String usrRtFile = supplementaryDataUpload.getUsrRtFile();
        if (StringUtils.isEmpty(usrRtFile)) {
            return;
        }
        String fileName = usrRtFile.substring(usrRtFile.lastIndexOf("/") + 1);
        Optional<String> localFileOpt = downloadFileByUrl(fileName, gatewayId);
        if (localFileOpt.isEmpty()) {
            LOG.warn("209在S3文件不存在，usrRtFile={}", usrRtFile);
            return;
        }
        // Files.lines() 惰性加载
        String localFile = localFileOpt.get();
        try (Stream<String> lines = Files.lines(Paths.get(localFile))) {
            // 当 forEach 开始执行时，驱动底层逐行读取
            lines.forEach(line -> {
                Mqtt mqtt201 = BizUtil.jsonToMqtt(line);
                if (mqtt201 != null) {
                    JSONObject da = JSON.parseObject(mqtt201.getDataArea());
                    // 只要周期性数据和mode不为0（初始化状态，电量值都为0）
                    int reportType = da.containsKey("report_type") ? da.getInteger("report_type") : -1;
                    int mode = da.containsKey("mode") ? da.getInteger("mode") : 0;
                    if (AnalyzeConstants.ReportType.CYFLE.equals(reportType) && mode != 0) {
                        Mqtt201WithDim bean = new Mqtt201WithDim(mqtt201, gatewayId, a.getRtgMaxWh(), a.getZoneInfo(),
                                a.getGateway(), a.getTouSetting(), a.getEDispatch(), 209);
                        bean.setUsrRtFile(usrRtFile);
                        collector.collect(bean);
                    }
                }
            });
        } catch (Exception e) {
            LOG.error("根据209日志，读取已下载到本地的文件时发生异常，fileName={}", localFile, e);
        } finally {
            try {
                FileUtil.del(localFile);
            } catch (Exception ex) {
                LOG.info("209日志处理结束，删除本地文件发生异常，fileName={}", localFile, ex);
            }
        }
    }

    public Optional<String> downloadFileByUrl(String fileName, String gatewayId) {
        String filePath = LogConstant.DEFAULT_SENCOND_FOLDER + "/" + gatewayId + "/" + fileName;
        String sourceDir = filePath.substring(0, filePath.lastIndexOf("/"));
        String localDir = constantConfig.getLocalTempPath() + File.separator + fileName;
        if (!new File(constantConfig.getLocalTempPath()).exists()) {
            new File(constantConfig.getLocalTempPath()).mkdirs();
        }
        try {
            boolean success = AwsS3LibraryTools.downloadFile(constantConfig.getBucketName(), sourceDir, fileName,
                    constantConfig.getLocalTempPath());
            // result = FileUtil.readLines(localDir, "UTF-8");
            return success? Optional.of(localDir): Optional.empty();
        } catch (Exception e) {
            LOG.error("根据209日志，下载S3补传文件时发生异常，fileName={}", filePath, e);
            try {
                FileUtil.del(localDir);
            } catch (Exception ex) {
                LOG.info("209日志处理结束，删除本地文件发生异常，fileName={}", localDir, ex);
            }
        }

        return Optional.empty();
    }
}
