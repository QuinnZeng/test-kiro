package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.CompanyDetailJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层管理后台公司明细宽表作业
 * <p>
 * 消费 Kafka topic: bigdata_ods_customer (source_name = om_user_center.t_company)
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_man_company_detail_si
 * SELECT 
 *     -- 公司基础信息
 *     tc.id, tc.name, tc.company_code,
 *     -- 公司类型信息
 *     tc.type AS company_type,
 *     CASE tc.type WHEN 1 THEN '分销商' WHEN 2 THEN '安装商' WHEN 4 THEN '金融商' 
 *         ELSE CONCAT('类型', tc.type) END AS company_type_desc,
 *     -- 国家信息
 *     tc.country_id, tc.country AS country_name,
 *     -- 认证状态信息
 *     cc.status AS certification_status,
 *     CASE cc.status WHEN 1 THEN '待审核' WHEN 2 THEN '已认证' WHEN 3 THEN '已拒绝' 
 *         ELSE '未认证' END AS certification_status_desc,
 *     -- 联系信息
 *     tc.email, tc.phone, tc.street_address, tc.city, tc.post_code, tc.website,
 *     -- 代表人信息
 *     tc.company_representative, tc.company_representative_email, tc.company_representative_phone,
 *     -- 其他业务信息
 *     tc.distributor_code, tc.service_area, tc.employee_number,
 *     -- 时间信息
 *     tc.create_time AS creation_time, tc.update_time AS turnover_time
 * FROM ods_hes_rds_t_company_si tc
 * LEFT JOIN ods_hes_rds_t_company_certification_si cc ON tc.certification_id = cc.id
 * WHERE tc.del_flag = 0 OR tc.del_flag IS NULL;
 * </pre>
 * <p>
 * JOIN 策略 (认证表 < 10K，使用广播流):
 * <ul>
 *   <li>ods_hes_rds_t_company_certification_si: 广播流 Broadcast State</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerManCompanyDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerManCompanyDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_man_company_detail_group_0001";

    /** 广播流消费者组 */
    private static final String GROUP_ID_BROADCAST = "dwd_customer_man_company_detail_broadcast_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_COMPANY = "om_user_center.t_company";
    private static final String ODS_SOURCE_CERTIFICATION = "om_user_center.t_company_certification";

    /** 广播状态描述符 - 公司认证表 */
    private static final MapStateDescriptor<String, JSONObject> CERTIFICATION_STATE_DESC =
            new MapStateDescriptor<>("certificationBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    public static void main(String[] args) throws Exception {
        new DwdCustomerManCompanyDetailJob().start("DWD-Customer-ManCompany-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_man_company_detail_si");

        LOG.info("Starting DWD Customer ManCompany Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_COMPANY);
        LOG.info("ODS Source (dim - certification): {}", ODS_SOURCE_CERTIFICATION);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating main stream Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_COMPANY),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Company-Main");

        // ========== 2. 创建广播流 (认证表 < 10K, 从 ODS 客户域 topic 消费) ==========
        LOG.info("Creating broadcast stream for certification table, groupId={}", GROUP_ID_BROADCAST);

        DataStreamSource<String> certificationBroadcastStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_BROADCAST,
                        ODS_SOURCE_CERTIFICATION),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Certification-Broadcast");

        // ========== 3. 创建广播流 (设置 parallelism=1 确保广播状态一致性) ==========
        BroadcastStream<String> broadcastStream = certificationBroadcastStream
                .setParallelism(1)
                .broadcast(CERTIFICATION_STATE_DESC);

        // ========== 4. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new CompanyDetailJoinFunction(CERTIFICATION_STATE_DESC))
                .name("DWD-Join-CustomerManCompanyDetail");

        // ========== 5. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 6. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer ManCompany Detail Job configured successfully");
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     * <p>
     * Stream Load 格式:
     * - upsert: {"__op": 0, ...data}
     * - delete: {"__op": 1, ...data}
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
