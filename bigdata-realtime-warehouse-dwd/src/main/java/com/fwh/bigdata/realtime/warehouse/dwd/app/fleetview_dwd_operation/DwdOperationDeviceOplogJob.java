package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdOperationDeviceOplogBean;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层设备操作日志明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则: {"subject": "operation", "project": "fv2.0", 
 *                  "source_name": "home_energy_storage_server.operation_log", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_device_oplog_si
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_device_oplog_si")
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_operation_device_oplog_si
 * SELECT 
 *     id, user_id, opt_account, device_id, equip_type,
 *     CASE equip_type WHEN 0 THEN '未选择' WHEN 1 THEN 'FWH' WHEN 2 THEN 'sunnova' END AS equip_type_desc,
 *     opt_records_type,
 *     CASE opt_records_type 
 *         WHEN 0 THEN '未知' WHEN 1 THEN '修改或删除站点' WHEN 2 THEN '编辑设备信息'
 *         WHEN 3 THEN '设置能源管理参数' WHEN 4 THEN '设置TOU参数' WHEN 5 THEN '设置aPower开关'
 *         WHEN 6 THEN '设置智能电路' WHEN 7 THEN '设置电网事件' WHEN 8 THEN '查询升级记录列表'
 *         WHEN 9 THEN '设置电网参数' WHEN 10 THEN '设置电网互连合规' WHEN 11 THEN '调试参数'
 *         ELSE CONCAT('类型', opt_records_type) 
 *     END AS opt_records_type_desc,
 *     opt_source,
 *     CASE opt_source WHEN 1 THEN 'APP-MQTT' WHEN 2 THEN 'APP-Socket' WHEN 3 THEN 'APP-HTTP' WHEN 4 THEN 'WEB-HTTP' END AS opt_source_desc,
 *     ip, result,
 *     CASE result WHEN 0 THEN '失败' WHEN 1 THEN '成功' WHEN -1 THEN '进行中' END AS result_desc,
 *     distributor_id, installer_id, software_version, opt_time, create_time
 * FROM ods_hes_rds_operation_log_si
 * </pre>
 * <p>
 * 特点: 无 JOIN 操作，纯 ODS → DWD 转换
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdOperationDeviceOplogJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdOperationDeviceOplogJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_operation_device_oplog_group_0001";

    /** ODS 层 RDS 数据源名称 (Header source_name 过滤) */
    private static final String RDS_SOURCE_NAME = "home_energy_storage_server.operation_log";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_device_oplog_si";

    public static void main(String[] args) throws Exception {
        new DwdOperationDeviceOplogJob().start("DWD-Operation-Device-Oplog", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名（支持覆盖）
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Operation Device Oplog Job");
        LOG.info("ODS Source: bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建 Kafka Source (统一 ODS topic + Header 过滤) ==========
        LOG.info("Creating Kafka Source with Header filter, groupId={}", GROUP_ID);
        KafkaSource<String> kafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID, RDS_SOURCE_NAME);
        DataStreamSource<String> sourceStream = env.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME);

        // ========== 2. 数据转换 (解析 + 枚举值映射) ==========
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new OperationLogTransformMapper())
                .filter(value -> value != null)
                .name("Transform-OperationLog");

        // ========== 3. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(transformedStream, envConfig, sinkTable);

        // ========== 4. 写入 Kafka 统一 DWD topic (带 Header) ==========
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Operation Device Oplog Job configured successfully");
    }

    /**
     * 操作日志数据转换 Mapper
     * <p>
     * 解析 CDC 格式数据，提取 data 部分，计算派生字段，输出为 DWD 标准格式：
     * - op=r/c: {"op":"...", "data":{...}}
     * - op=u/d: {"op":"...", "data":{...}, "before":{...}}
     */
    private static class OperationLogTransformMapper implements MapFunction<String, String> {

        private static final Logger LOG = LoggerFactory.getLogger(OperationLogTransformMapper.class);

        @Override
        public String map(String value) throws Exception {
            try {
                JSONObject cdcMessage = JSON.parseObject(value);
                String op = cdcMessage.getString("op");
                JSONObject data = cdcMessage.getJSONObject("data");
                JSONObject before = cdcMessage.getJSONObject("before");

                if (data == null) {
                    LOG.warn("Received CDC message with null data: op={}", op);
                    return null;
                }

                LOG.debug("Processing operation log: id={}, op={}", data.getLong("id"), op);

                // 解析为 Bean 对象
                DwdOperationDeviceOplogBean bean = DwdOperationDeviceOplogBean.fromJsonObject(data);

                // 计算所有派生字段 (CASE WHEN 转换)
                bean.computeDerivedFields();

                LOG.debug("Transformed operation log: {}", bean);

                // 输出为 DWD 标准格式（包含 before 字段仅当 op=u/d）
                return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, bean.toJsonObject(), before);

            } catch (Exception e) {
                LOG.error("Failed to transform operation log: {}", value, e);
                throw e;
            }
        }
    }

    /**
     * 将转换后的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     * <p>
     * 通过 __op 列支持 PRIMARY_KEY 表的 upsert + delete：
     * - op=d → __op=1（删除）
     * - 其他 → __op=0（upsert）
     */
    private void toStreamLoadSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        stream
                .filter(value -> value != null)
                .name("Filter-Null-" + tableName)
                .map(new MapFunction<String, String>() {
                    @Override
                    public String map(String value) throws Exception {
                        JSONObject message = JSON.parseObject(value);
                        String op = message.getString("op");
                        JSONObject data = message.getJSONObject("data");
                        if (data == null) {
                            data = new JSONObject();
                        }
                        // __op: 0=upsert, 1=delete
                        data.put("__op", "d".equals(op) ? 1 : 0);
                        return data.toJSONString();
                    }
                })
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-Sink-" + tableName);
    }
}
