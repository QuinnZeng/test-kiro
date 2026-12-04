package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdOperationAlarmConfigDetailBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.func.CtTestDetailTransformFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdOperationDeviceOplogBean;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdOperationSysModuleOplogBean;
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
 * DWD 层运维域纯 ETL 明细合并作业
 * <p>
 * 本作业合并了以下 4 个纯 ETL 作业：
 * <ul>
 *   <li>DwdOperationAlarmConfigDetailJob - 告警配置明细</li>
 *   <li>DwdOperationDeviceOplogJob - 设备操作日志</li>
 *   <li>DwdOperationSysModuleOplogJob - 系统模块操作日志</li>
 *   <li>DwdOperationCtTestDetailJob - CT测试明细</li>
 * </ul>
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则:
 * <ul>
 *   <li>告警配置: source_name = "home_energy_storage_server.iot_alarm"</li>
 *   <li>设备操作日志: source_name = "home_energy_storage_server.operation_log"</li>
 *   <li>系统模块日志: source_name = "home_energy_storage_server.system_module_opt_log"</li>
 *   <li>CT测试明细: source_name = "home_energy_storage_server.ct_test_report"</li>
 * </ul>
 * <p>
 * 数据写入:
 * <ul>
 *   <li>StarRocks 表: dwd_operation_alarm_config_detail_si, dwd_operation_device_oplog_si, dwd_operation_sys_module_oplog_si,
 *       dwd_operation_ct_test_detail_si</li>
 *   <li>Kafka topic: bigdata_dwd_operation (带 Header)</li>
 * </ul>
 * <p>
 * 合并优势:
 * <ul>
 *   <li>减少 Flink Job 数量: 4 → 1</li>
 *   <li>共享 Kafka Consumer 资源</li>
 *   <li>统一运维管理</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdOperationEtlDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdOperationEtlDetailJob.class);

    // ==================== Consumer Group IDs ====================

    /** 告警配置消费者组 */
    private static final String GROUP_ID_ALARM_CONFIG = "dwd_operation_etl_alarm_config_group_0001";

    /** 设备操作日志消费者组 */
    private static final String GROUP_ID_DEVICE_OPLOG = "dwd_operation_etl_device_oplog_group_0001";

    /** 系统模块操作日志消费者组 */
    private static final String GROUP_ID_SYS_MODULE_OPLOG = "dwd_operation_etl_sys_module_oplog_group_0001";

    /** CT测试明细消费者组 */
    private static final String GROUP_ID_CT_TEST = "dwd_operation_etl_ct_test_group_0001";

    // ==================== RDS Source Names ====================

    /** ODS 层数据源名称 - 告警配置 */
    private static final String RDS_SOURCE_NAME_ALARM_CONFIG = "home_energy_storage_server.iot_alarm";

    /** ODS 层数据源名称 - 设备操作日志 */
    private static final String RDS_SOURCE_NAME_DEVICE_OPLOG = "home_energy_storage_server.operation_log";

    /** ODS 层数据源名称 - 系统模块操作日志 */
    private static final String RDS_SOURCE_NAME_SYS_MODULE_OPLOG = "home_energy_storage_server.system_module_opt_log";

    /** ODS 层数据源名称 - CT测试报告 */
    private static final String RDS_SOURCE_NAME_CT_TEST = "home_energy_storage_server.ct_test_report";

    // ==================== DWD Table Names ====================

    /** DWD 层表名 - 告警配置明细 */
    private static final String DWD_TABLE_ALARM_CONFIG = "dwd_operation_alarm_config_detail_si";

    /** DWD 层表名 - 设备操作日志 */
    private static final String DWD_TABLE_DEVICE_OPLOG = "dwd_operation_device_oplog_si";

    /** DWD 层表名 - 系统模块操作日志 */
    private static final String DWD_TABLE_SYS_MODULE_OPLOG = "dwd_operation_sys_module_oplog_si";

    /** DWD 层表名 - CT测试明细 */
    private static final String DWD_TABLE_CT_TEST = "dwd_operation_ct_test_detail_si";

    public static void main(String[] args) throws Exception {
        new DwdOperationEtlDetailJob().start("DWD-Operation-ETL-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("Starting DWD Operation ETL Detail Job (Merged Job)");
        LOG.info("This job merges 4 ETL jobs: AlarmConfigDetail, DeviceOplog, SysModuleOplog, CtTestDetail");

        // ========== 1. 告警配置明细分支 ==========
        processAlarmConfigBranch(env, envConfig);

        // ========== 2. 设备操作日志分支 ==========
        processDeviceOplogBranch(env, envConfig);

        // ========== 3. 系统模块操作日志分支 ==========
        processSysModuleOplogBranch(env, envConfig);

        // ========== 4. CT测试明细分支 (新增分支放在最后，不影响已有分支的算子顺序) ==========
        processCtTestBranch(env, envConfig);

        LOG.info("DWD Operation ETL Detail Job configured successfully");
    }

    // ==================== 分支1: 告警配置明细 ====================

    /**
     * 处理告警配置明细分支
     */
    private void processAlarmConfigBranch(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Processing Alarm Config Branch ===");
        LOG.info("ODS Source: bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_ALARM_CONFIG);
        LOG.info("Sink table: {}", DWD_TABLE_ALARM_CONFIG);

        // 创建 Kafka Source
        KafkaSource<String> kafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_ALARM_CONFIG, RDS_SOURCE_NAME_ALARM_CONFIG);
        DataStreamSource<String> sourceStream = env.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_ALARM_CONFIG);

        // 数据转换
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new AlarmConfigTransformFunction())
                .filter(value -> value != null)
                .name("Transform-AlarmConfig");

        // 写入 StarRocks
        toStreamLoadSink(transformedStream, envConfig, DWD_TABLE_ALARM_CONFIG);

        // 写入 Kafka DWD topic
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, DWD_TABLE_ALARM_CONFIG))
                .name("Kafka-DWD-WithHeader-" + DWD_TABLE_ALARM_CONFIG);

        LOG.info("Alarm Config Branch configured successfully");
    }

    // ==================== 分支2: 设备操作日志 ====================

    /**
     * 处理设备操作日志分支
     */
    private void processDeviceOplogBranch(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Processing Device Oplog Branch ===");
        LOG.info("ODS Source: bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_DEVICE_OPLOG);
        LOG.info("Sink table: {}", DWD_TABLE_DEVICE_OPLOG);

        // 创建 Kafka Source
        KafkaSource<String> kafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_DEVICE_OPLOG, RDS_SOURCE_NAME_DEVICE_OPLOG);
        DataStreamSource<String> sourceStream = env.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_DEVICE_OPLOG);

        // 数据转换
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new DeviceOplogTransformFunction())
                .filter(value -> value != null)
                .name("Transform-DeviceOplog");

        // 写入 StarRocks
        toStreamLoadSink(transformedStream, envConfig, DWD_TABLE_DEVICE_OPLOG);

        // 写入 Kafka DWD topic
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, DWD_TABLE_DEVICE_OPLOG))
                .name("Kafka-DWD-WithHeader-" + DWD_TABLE_DEVICE_OPLOG);

        LOG.info("Device Oplog Branch configured successfully");
    }

    // ==================== 分支3: 系统模块操作日志 ====================

    /**
     * 处理系统模块操作日志分支
     */
    private void processSysModuleOplogBranch(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Processing SysModule Oplog Branch ===");
        LOG.info("ODS Source: bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_SYS_MODULE_OPLOG);
        LOG.info("Sink table: {}", DWD_TABLE_SYS_MODULE_OPLOG);

        // 创建 Kafka Source
        KafkaSource<String> kafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_SYS_MODULE_OPLOG, RDS_SOURCE_NAME_SYS_MODULE_OPLOG);
        DataStreamSource<String> sourceStream = env.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_SYS_MODULE_OPLOG);

        // 数据转换
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new SysModuleOplogTransformFunction())
                .filter(value -> value != null)
                .name("Transform-SysModuleOplog");

        // 写入 StarRocks
        toStreamLoadSink(transformedStream, envConfig, DWD_TABLE_SYS_MODULE_OPLOG);

        // 写入 Kafka DWD topic
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, DWD_TABLE_SYS_MODULE_OPLOG))
                .name("Kafka-DWD-WithHeader-" + DWD_TABLE_SYS_MODULE_OPLOG);

        LOG.info("SysModule Oplog Branch configured successfully");
    }

    // ==================== 分支4: CT测试明细 ====================

    /**
     * 处理 CT 测试明细分支 (ct_test_report → dwd_operation_ct_test_detail_si)
     * <p>
     * 下游: DWS dws_operation_ct_test_agg_dd_si 消费本分支写入 bigdata_dwd_operation 的数据。
     */
    private void processCtTestBranch(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== Processing CT Test Branch ===");
        LOG.info("ODS Source: bigdata_ods_operation with Header filter: source_name={}", RDS_SOURCE_NAME_CT_TEST);
        LOG.info("Sink table: {}", DWD_TABLE_CT_TEST);

        // 创建 Kafka Source
        KafkaSource<String> kafkaSource = FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_OPERATION, FlinkKafkaConnectorUtils.LAYER_ODS,
                GROUP_ID_CT_TEST, RDS_SOURCE_NAME_CT_TEST);
        DataStreamSource<String> sourceStream = env.fromSource(
                kafkaSource, WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-HeaderFilter-" + RDS_SOURCE_NAME_CT_TEST);

        // 数据转换 (与独立作业 DwdOperationCtTestDetailJob 共用同一转换函数)
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new CtTestDetailTransformFunction())
                .filter(value -> value != null)
                .name("Transform-CtTest");

        // 写入 StarRocks
        toStreamLoadSink(transformedStream, envConfig, DWD_TABLE_CT_TEST);

        // 写入 Kafka DWD topic
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, DWD_TABLE_CT_TEST))
                .name("Kafka-DWD-WithHeader-" + DWD_TABLE_CT_TEST);

        LOG.info("CT Test Branch configured successfully");
    }

    // ==================== 转换函数 ====================

    /**
     * 告警配置数据转换函数
     */
    private static class AlarmConfigTransformFunction implements MapFunction<String, String> {
        private static final Logger LOG = LoggerFactory.getLogger(AlarmConfigTransformFunction.class);

        @Override
        public String map(String value) throws Exception {
            try {
                JSONObject cdcJson = JSON.parseObject(value);
                String op = cdcJson.getString("op");
                JSONObject before = cdcJson.getJSONObject("before");

                // 获取数据部分
                JSONObject data;
                if ("d".equals(op)) {
                    data = cdcJson.getJSONObject("before");
                } else {
                    data = cdcJson.getJSONObject("data");
                    if (data == null) {
                        data = cdcJson.getJSONObject("after");
                    }
                }

                if (data == null) {
                    LOG.warn("CDC message has no data, op={}", op);
                    return null;
                }

                // 构建 Bean 并计算派生字段
                DwdOperationAlarmConfigDetailBean bean = buildAlarmConfigBean(data);
                bean.computeDerivedFields();

                // 输出为 DWD 标准格式
                return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, bean.toJsonObject(), before);
            } catch (Exception e) {
                LOG.error("Failed to transform alarm config data, raw={}", value, e);
                return null;
            }
        }

        private DwdOperationAlarmConfigDetailBean buildAlarmConfigBean(JSONObject data) {
            DwdOperationAlarmConfigDetailBean bean = new DwdOperationAlarmConfigDetailBean();
            bean.setId(data.getLong("id"));
            bean.setAlarmCode(data.getString("alarm_code"));
            bean.setAlarmNameZh(data.getString("alarm_name_zh"));
            bean.setAlarmNameEn(data.getString("alarm_name_en"));
            bean.setCommonAlarmCode(data.getString("common_alarm_code"));
            bean.setAlarmLevel(data.getInteger("alarm_level"));
            bean.setAlarmType(data.getInteger("alarm_type"));
            bean.setApprovalStatus(data.getInteger("approval_status"));
            bean.setEnableStatus(data.getInteger("enable_status"));
            bean.setCountryId(data.getLong("country_id"));
            bean.setSysHdVersion(data.getString("sys_hd_version"));
            bean.setRoleScope(data.getString("role_scope"));
            bean.setDevelopmentUserName(data.getString("development_user_name"));
            bean.setServiceUserName(data.getString("service_user_name"));
            bean.setApprovalUserName(data.getString("approval_user_name"));
            bean.setCreateTime(data.getString("create_time"));
            bean.setUpdateTime(data.getString("update_time"));
            return bean;
        }
    }

    /**
     * 设备操作日志数据转换函数
     */
    private static class DeviceOplogTransformFunction implements MapFunction<String, String> {
        private static final Logger LOG = LoggerFactory.getLogger(DeviceOplogTransformFunction.class);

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

                // 解析为 Bean 对象
                DwdOperationDeviceOplogBean bean = DwdOperationDeviceOplogBean.fromJsonObject(data);
                bean.computeDerivedFields();

                // 输出为 DWD 标准格式
                return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, bean.toJsonObject(), before);
            } catch (Exception e) {
                LOG.error("Failed to transform device oplog: {}", value, e);
                throw e;
            }
        }
    }

    /**
     * 系统模块操作日志数据转换函数
     */
    private static class SysModuleOplogTransformFunction implements MapFunction<String, String> {
        private static final Logger LOG = LoggerFactory.getLogger(SysModuleOplogTransformFunction.class);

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

                // 解析为 Bean 对象
                DwdOperationSysModuleOplogBean bean = DwdOperationSysModuleOplogBean.fromJsonObject(data);
                bean.computeDerivedFields();

                // 输出为 DWD 标准格式
                return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, bean.toJsonObject(), before);
            } catch (Exception e) {
                LOG.error("Failed to transform sys module oplog: {}", value, e);
                throw e;
            }
        }
    }

    // ==================== 通用 Sink 方法 ====================

    /**
     * 将转换后的数据写入 StarRocks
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
