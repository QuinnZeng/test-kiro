package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_operation.bean.DwdOperationAlarmConfigDetailBean;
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
 * DWD 层运营告警配置明细作业
 * <p>
 * 数据源: 统一 ODS Kafka topic (bigdata_ods_operation)，通过 Header 过滤
 * Header 过滤规则: {"subject": "operation", "project": "fv2.0", 
 *                  "source_name": "home_energy_storage_server.iot_alarm", "layer": "ods"}
 * <p>
 * 数据写入:
 * - StarRocks 表: dwd_operation_alarm_config_detail_si
 * - Kafka topic: bigdata_dwd_operation (Header: source_name = "fwh_bigdata.dwd_operation_alarm_config_detail_si")
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_operation_alarm_config_detail_si
 * SELECT
 *     a.id, a.alarm_code, a.alarm_name_zh, a.alarm_name_en, a.common_alarm_code, a.alarm_level,
 *     a.alarm_type, CASE a.alarm_type ... END AS alarm_type_desc,
 *     a.approval_status, CASE a.approval_status ... END AS approval_status_desc,
 *     a.enable_status, CASE a.enable_status ... END AS enable_status_desc,
 *     a.country_id, a.sys_hd_version, a.role_scope,
 *     a.development_user_name, a.service_user_name, a.approval_user_name,
 *     a.create_time, a.update_time
 * FROM ods_hes_rds_iot_alarm_si a
 * </pre>
 * <p>
 * 作业特点:
 * - 简单 ETL 作业，无 JOIN 操作
 * - 枚举字段翻译: alarm_type, approval_status, enable_status
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdOperationAlarmConfigDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdOperationAlarmConfigDetailJob.class);

    /** 消费者组 */
    private static final String GROUP_ID = "dwd_operation_alarm_config_detail_group_0001";

    /** ODS 层 RDS 数据源名称 (Header source_name 过滤) */
    private static final String RDS_SOURCE_NAME = "home_energy_storage_server.iot_alarm";

    /** DWD 层表名 */
    private static final String DWD_TABLE_NAME = "dwd_operation_alarm_config_detail_si";

    public static void main(String[] args) throws Exception {
        new DwdOperationAlarmConfigDetailJob().start("DWD-Operation-Alarm-Config-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名（支持覆盖）
        String sinkTable = envConfig.getStr("starrocks.sink.table", DWD_TABLE_NAME);

        LOG.info("Starting DWD Operation Alarm Config Detail Job");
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

        // ========== 2. 数据转换: CDC JSON -> Bean -> 目标 JSON ==========
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new AlarmConfigTransformFunction())
                .filter(value -> value != null)
                .name("Transform-AlarmConfig");

        // ========== 3. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(transformedStream, envConfig, sinkTable);

        // ========== 4. 写入 Kafka 统一 DWD topic (带 Header) ==========
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeader(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Operation Alarm Config Detail Job configured successfully");
    }

    /**
     * 告警配置数据转换函数
     * <p>
     * 输入: CDC JSON 格式 {"op":"c/u/d", "data":{...}, "before":{...}}
     * 输出: DWD 标准格式
     * - op=r/c: {"op":"...", "data":{...}}
     * - op=u/d: {"op":"...", "data":{...}, "before":{...}}
     */
    private static class AlarmConfigTransformFunction implements MapFunction<String, String> {

        private static final Logger LOG = LoggerFactory.getLogger(AlarmConfigTransformFunction.class);

        @Override
        public String map(String value) throws Exception {
            try {
                JSONObject cdcJson = JSON.parseObject(value);
                String op = cdcJson.getString("op");
                JSONObject before = cdcJson.getJSONObject("before");

                // 获取数据部分: INSERT/UPDATE 取 data, DELETE 取 before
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
                    LOG.warn("CDC message has no data, op={}, raw={}", op, value);
                    return null;
                }

                // 构建 Bean 并计算派生字段
                DwdOperationAlarmConfigDetailBean bean = buildBean(data);
                bean.computeDerivedFields();

                LOG.debug("Transformed alarm config: id={}, alarmCode={}, alarmType={}, alarmTypeDesc={}",
                        bean.getId(), bean.getAlarmCode(), bean.getAlarmType(), bean.getAlarmTypeDesc());

                // 输出为 DWD 标准格式（包含 before 字段仅当 op=u/d）
                return FlinkKafkaConnectorUtils.buildDwdOutputMessage(op, bean.toJsonObject(), before);

            } catch (Exception e) {
                LOG.error("Failed to transform alarm config data, raw={}", value, e);
                return null;
            }
        }

        /**
         * 从 CDC JSON 构建 Bean 对象
         */
        private DwdOperationAlarmConfigDetailBean buildBean(JSONObject data) {
            DwdOperationAlarmConfigDetailBean bean = new DwdOperationAlarmConfigDetailBean();

            // 主键与基础信息
            bean.setId(data.getLong("id"));
            bean.setAlarmCode(data.getString("alarm_code"));
            bean.setAlarmNameZh(data.getString("alarm_name_zh"));
            bean.setAlarmNameEn(data.getString("alarm_name_en"));
            bean.setCommonAlarmCode(data.getString("common_alarm_code"));
            bean.setAlarmLevel(data.getInteger("alarm_level"));

            // 告警类型
            bean.setAlarmType(data.getInteger("alarm_type"));

            // 审核状态
            bean.setApprovalStatus(data.getInteger("approval_status"));

            // 启用状态
            bean.setEnableStatus(data.getInteger("enable_status"));

            // 维度信息
            bean.setCountryId(data.getLong("country_id"));
            bean.setSysHdVersion(data.getString("sys_hd_version"));
            bean.setRoleScope(data.getString("role_scope"));

            // 责任人信息
            bean.setDevelopmentUserName(data.getString("development_user_name"));
            bean.setServiceUserName(data.getString("service_user_name"));
            bean.setApprovalUserName(data.getString("approval_user_name"));

            // 时间字段
            bean.setCreateTime(data.getString("create_time"));
            bean.setUpdateTime(data.getString("update_time"));

            return bean;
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
                }).name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-" + tableName);
    }
}
