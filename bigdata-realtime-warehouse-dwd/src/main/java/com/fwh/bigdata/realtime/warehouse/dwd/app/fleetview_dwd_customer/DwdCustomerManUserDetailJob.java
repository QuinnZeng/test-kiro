package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.ManUserJoinFunction;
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
 * DWD 层管理后台用户明细宽表作业
 * <p>
 * 消费 Kafka topic: bigdata_ods_customer (source_name = home_energy_storage_server.man_user)
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_man_user_detail_si
 * SELECT 
 *     u.id, u.account,
 *     u.parent_admin_id, p.account AS parent_account,
 *     u.status, status_desc,
 *     u.account_type, account_type_desc,
 *     u.level, level_desc,
 *     u.company_id, c.name AS company_name,
 *     u.installer_status, installer_status_desc,
 *     r.id AS role_id, r.name AS role_name,
 *     u.is_admin, is_admin_desc,
 *     u.nickname, u.linkman_name, u.email, u.contact_way, u.address, u.position, u.remark,
 *     u.login_count, u.login_finally_time,
 *     u.creation_time, u.turnover_time, DATE(u.creation_time) AS register_date
 * FROM ods_hes_rds_man_user_si u
 * LEFT JOIN ods_hes_rds_man_user_si p ON u.parent_admin_id = p.id
 * LEFT JOIN ods_hes_rds_man_company_si c ON u.company_id = c.id
 * LEFT JOIN ods_hes_rds_man_user_role_si ur ON u.id = ur.user_id
 * LEFT JOIN ods_hes_rds_man_role_si r ON ur.role_id = r.id;
 * </pre>
 * <p>
 * JOIN 策略 (所有维度表 < 10K，全部使用广播流):
 * <ul>
 *   <li>ods_hes_rds_man_user_si (自关联): 广播流 Broadcast State</li>
 *   <li>ods_hes_rds_man_company_si: 广播流 Broadcast State</li>
 *   <li>ods_hes_rds_man_user_role_si: 广播流 Broadcast State</li>
 *   <li>ods_hes_rds_man_role_si: 广播流 Broadcast State</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerManUserDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerManUserDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_man_user_detail_group_0001";
 
    /** 广播流消费者组 */
    private static final String GROUP_ID_BROADCAST = "dwd_customer_man_user_detail_broadcast_group_0001";
 
    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_MAN_USER = "home_energy_storage_server.man_user";
    private static final String ODS_SOURCE_MAN_COMPANY = "home_energy_storage_server.man_company";
    private static final String ODS_SOURCE_MAN_USER_ROLE = "home_energy_storage_server.man_user_role";
    private static final String ODS_SOURCE_MAN_ROLE = "home_energy_storage_server.man_role";

    /** 广播状态描述符 */
    private static final MapStateDescriptor<String, JSONObject> MAN_USER_STATE_DESC =
            new MapStateDescriptor<>("manUserBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    private static final MapStateDescriptor<String, JSONObject> COMPANY_STATE_DESC =
            new MapStateDescriptor<>("companyBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    private static final MapStateDescriptor<String, JSONObject> USER_ROLE_STATE_DESC =
            new MapStateDescriptor<>("userRoleBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    private static final MapStateDescriptor<String, JSONObject> ROLE_STATE_DESC =
            new MapStateDescriptor<>("roleBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    public static void main(String[] args) throws Exception {
        new DwdCustomerManUserDetailJob().start("DWD-Customer-ManUser-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_man_user_detail_si");

        LOG.info("Starting DWD Customer ManUser Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_MAN_USER);
        LOG.info("ODS Source (dim - company): {}", ODS_SOURCE_MAN_COMPANY);
        LOG.info("ODS Source (dim - user_role): {}", ODS_SOURCE_MAN_USER_ROLE);
        LOG.info("ODS Source (dim - role): {}", ODS_SOURCE_MAN_ROLE);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating main stream Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_MAN_USER),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-ManUser-Main");

        // ========== 2. 创建广播流 (所有维度表都 < 10K, 从 ODS 客户域 topic 消费) ==========
        LOG.info("Creating broadcast streams for dimension tables, groupId={}", GROUP_ID_BROADCAST);

        // 2.1 man_user 广播流 (用于自关联获取父级账号)
        DataStreamSource<String> manUserBroadcastStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_BROADCAST + "_man_user",
                        ODS_SOURCE_MAN_USER),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-ManUser-Broadcast");

        // 2.2 man_company 广播流
        DataStreamSource<String> companyBroadcastStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_BROADCAST + "_company",
                        ODS_SOURCE_MAN_COMPANY),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Company-Broadcast");

        // 2.3 man_user_role 广播流
        DataStreamSource<String> userRoleBroadcastStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_BROADCAST + "_user_role",
                        ODS_SOURCE_MAN_USER_ROLE),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-UserRole-Broadcast");

        // 2.4 man_role 广播流
        DataStreamSource<String> roleBroadcastStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_BROADCAST + "_role",
                        ODS_SOURCE_MAN_ROLE),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Role-Broadcast");

        // ========== 3. 合并所有广播流并添加 source_name 标识 ==========
        // 给每个广播流添加 source_name 以便在 processBroadcastElement 中区分
        SingleOutputStreamOperator<String> manUserWithSource = manUserBroadcastStream
                .map(new AddSourceNameMapper(ODS_SOURCE_MAN_USER))
                .setParallelism(1)
                .name("AddSourceName-ManUser");

        SingleOutputStreamOperator<String> companyWithSource = companyBroadcastStream
                .map(new AddSourceNameMapper(ODS_SOURCE_MAN_COMPANY))
                .setParallelism(1)
                .name("AddSourceName-Company");

        SingleOutputStreamOperator<String> userRoleWithSource = userRoleBroadcastStream
                .map(new AddSourceNameMapper(ODS_SOURCE_MAN_USER_ROLE))
                .setParallelism(1)
                .name("AddSourceName-UserRole");

        SingleOutputStreamOperator<String> roleWithSource = roleBroadcastStream
                .map(new AddSourceNameMapper(ODS_SOURCE_MAN_ROLE))
                .setParallelism(1)
                .name("AddSourceName-Role");

        // 合并所有广播流
        DataStream<String> combinedBroadcastStream = manUserWithSource
                .union(companyWithSource, userRoleWithSource, roleWithSource);

        // ========== 4. 创建广播流 ==========
        BroadcastStream<String> broadcastStream = combinedBroadcastStream
                .broadcast(MAN_USER_STATE_DESC, COMPANY_STATE_DESC, USER_ROLE_STATE_DESC, ROLE_STATE_DESC);

        // ========== 5. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new ManUserJoinFunction(
                        MAN_USER_STATE_DESC,
                        COMPANY_STATE_DESC,
                        USER_ROLE_STATE_DESC,
                        ROLE_STATE_DESC))
                .name("DWD-Join-CustomerManUserDetail");

        // ========== 6. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 7. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer ManUser Detail Job configured successfully");
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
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

    /**
     * 给消息添加 source_name 字段的 MapFunction
     */
    static class AddSourceNameMapper implements MapFunction<String, String> {
        private final String sourceName;

        public AddSourceNameMapper(String sourceName) {
            this.sourceName = sourceName;
        }

        @Override
        public String map(String value) throws Exception {
            if (value == null || value.isEmpty()) {
                return value;
            }
            JSONObject message = JSON.parseObject(value);
            message.put("source_name", sourceName);
            return message.toJSONString();
        }
    }
}
