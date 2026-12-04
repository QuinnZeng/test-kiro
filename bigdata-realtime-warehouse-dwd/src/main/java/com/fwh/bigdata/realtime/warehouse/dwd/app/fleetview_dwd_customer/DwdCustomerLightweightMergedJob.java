package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;

// 复用原有的各个 Function
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.FeedbackRecordMapFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.ConsentJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.ActivityJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.FeedbackDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.FeedbackJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.ManUserJoinFunction;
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
 * DWD 客户域轻量级全合并作业
 * <p>
 * 合并以下 6 个原始 Job:
 * <ol>
 *   <li>DwdCustomerFeedbackRecordDetailJob - 反馈记录明细 (纯ETL) → dwd_customer_feedback_record_detail_si</li>
 *   <li>DwdCustomerConsentRecordDetailJob - 同意记录明细 (LRU JOIN ter_user) → dwd_customer_consent_record_detail_si</li>
 *   <li>DwdCustomerActivityJoinDetailJob - 活动参与明细 (LRU JOIN ter_user) → dwd_customer_activity_join_detail_si</li>
 *   <li>DwdCustomerFeedbackDetailJob - 反馈明细 (本地缓存 JOIN ter_user + feedback_detail) → dwd_customer_feedback_detail_si</li>
 *   <li>DwdCustomerManUserDetailJob - 安装商用户明细 (广播流 JOIN 多表) → dwd_customer_man_user_detail_si</li>
 *   <li>DwdCustomerManCompanyDetailJob - 安装商公司明细 (广播流 JOIN certification) → dwd_customer_man_company_detail_si</li>
 * </ol>
 * <p>
 * <h3>合并收益</h3>
 * <ul>
 *   <li>减少 Yarn Application 数量: 6 → 1</li>
 *   <li>共享 ter_user 维表 LRU 缓存</li>
 *   <li>统一运维管理</li>
 * </ul>
 */
public class DwdCustomerLightweightMergedJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerLightweightMergedJob.class);

    // ==================== Consumer Group IDs ====================
    // 分支1: 反馈记录明细 (纯ETL)
    private static final String GROUP_ID_FEEDBACK_RECORD = "dwd_cust_lw_merged_feedback_record_0001";
    // 分支2: 同意记录明细
    private static final String GROUP_ID_CONSENT_RECORD = "dwd_cust_lw_merged_consent_record_0001";
    // 分支3: 活动参与明细
    private static final String GROUP_ID_ACTIVITY_NPS = "dwd_cust_lw_merged_activity_nps_0001";
    private static final String GROUP_ID_ACTIVITY_COMMON = "dwd_cust_lw_merged_activity_common_0001";
    // 分支4: 反馈明细
    private static final String GROUP_ID_FEEDBACK = "dwd_cust_lw_merged_feedback_0001";
    // 分支5: 安装商用户明细
    private static final String GROUP_ID_MAN_USER = "dwd_cust_lw_merged_man_user_0001";
    private static final String GROUP_ID_MAN_USER_BC = "dwd_cust_lw_merged_man_user_bc_0001";
    private static final String GROUP_ID_MAN_COMPANY_BC = "dwd_cust_lw_merged_man_company_bc_0001";
    private static final String GROUP_ID_MAN_USER_ROLE_BC = "dwd_cust_lw_merged_man_user_role_bc_0001";
    private static final String GROUP_ID_MAN_ROLE_BC = "dwd_cust_lw_merged_man_role_bc_0001";
    // 分支6: 安装商公司明细
    private static final String GROUP_ID_COMPANY = "dwd_cust_lw_merged_company_0001";
    private static final String GROUP_ID_CERTIFICATION_BC = "dwd_cust_lw_merged_certification_bc_0001";

    // ==================== ODS Source Names ====================
    private static final String ODS_FEEDBACK_RECORD = "home_energy_storage_server.ter_feedback_record";
    private static final String ODS_CONSENT_RECORD = "home_energy_storage_server.consent_record";
    private static final String ODS_NPS_ACTIVITY = "home_energy_storage_server.nps_activity_join_record";
    private static final String ODS_COMMON_ACTIVITY = "home_energy_storage_server.common_activity_join_record";
    private static final String ODS_FEEDBACK = "home_energy_storage_server.ter_feedback";
    private static final String ODS_MAN_USER = "home_energy_storage_server.man_user";
    private static final String ODS_MAN_COMPANY = "home_energy_storage_server.man_company";
    private static final String ODS_MAN_USER_ROLE = "home_energy_storage_server.man_user_role";
    private static final String ODS_MAN_ROLE = "home_energy_storage_server.man_role";
    private static final String ODS_T_COMPANY = "om_user_center.t_company";
    private static final String ODS_T_CERTIFICATION = "om_user_center.t_company_certification";

    // ==================== Sink Table Names ====================
    private static final String SINK_FEEDBACK_RECORD = "dwd_customer_feedback_record_detail_si";
    private static final String SINK_CONSENT_RECORD = "dwd_customer_consent_record_detail_si";
    private static final String SINK_ACTIVITY_JOIN = "dwd_customer_activity_join_detail_si";
    private static final String SINK_FEEDBACK = "dwd_customer_feedback_detail_si";
    private static final String SINK_MAN_USER = "dwd_customer_man_user_detail_si";
    private static final String SINK_MAN_COMPANY = "dwd_customer_man_company_detail_si";

    // ==================== Broadcast State Descriptors ====================
    private static final MapStateDescriptor<String, JSONObject> MAN_USER_STATE_DESC =
            new MapStateDescriptor<>("manUserBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    private static final MapStateDescriptor<String, JSONObject> COMPANY_STATE_DESC =
            new MapStateDescriptor<>("companyBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    private static final MapStateDescriptor<String, JSONObject> USER_ROLE_STATE_DESC =
            new MapStateDescriptor<>("userRoleBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    private static final MapStateDescriptor<String, JSONObject> ROLE_STATE_DESC =
            new MapStateDescriptor<>("roleBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));
    private static final MapStateDescriptor<String, JSONObject> CERTIFICATION_STATE_DESC =
            new MapStateDescriptor<>("certificationBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerLightweightMergedJob().start("DWD-Customer-Lightweight-Merged", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        LOG.info("========================================");
        LOG.info("启动 DWD 客户域轻量级全合并作业");
        LOG.info("合并了以下6个原始Job:");
        LOG.info("  1. FeedbackRecordDetail -> {}", SINK_FEEDBACK_RECORD);
        LOG.info("  2. ConsentRecordDetail  -> {}", SINK_CONSENT_RECORD);
        LOG.info("  3. ActivityJoinDetail   -> {}", SINK_ACTIVITY_JOIN);
        LOG.info("  4. FeedbackDetail       -> {}", SINK_FEEDBACK);
        LOG.info("  5. ManUserDetail        -> {}", SINK_MAN_USER);
        LOG.info("  6. ManCompanyDetail     -> {}", SINK_MAN_COMPANY);
        LOG.info("========================================");

        // ========== 分支1: 反馈记录明细 (纯ETL) ==========
        processFeedbackRecord(env, envConfig);

        // ========== 分支2: 同意记录明细 ==========
        processConsentRecord(env, envConfig);

        // ========== 分支3: 活动参与明细 ==========
        processActivityJoin(env, envConfig);

        // ========== 分支4: 反馈明细 ==========
        processFeedback(env, envConfig);

        // ========== 分支5: 安装商用户明细 ==========
        processManUser(env, envConfig);

        // ========== 分支6: 安装商公司明细 ==========
        processManCompany(env, envConfig);

        LOG.info("DWD 客户域轻量级全合并作业配置完成，共6个输出分支");
    }

    // ==================== 分支1: 反馈记录明细 (纯ETL) ====================
    private void processFeedbackRecord(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [1/6] Processing Feedback Record Detail (纯ETL) ===");

        DataStreamSource<String> sourceStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_FEEDBACK_RECORD, ODS_FEEDBACK_RECORD),
                WatermarkStrategy.noWatermarks(), "Kafka-FeedbackRecord");

        SingleOutputStreamOperator<String> resultStream = sourceStream
                .map(new FeedbackRecordMapFunction())
                .name("Map-FeedbackRecord")
                .filter(value -> value != null)
                .name("Filter-FeedbackRecord");

        toSink(resultStream, envConfig, SINK_FEEDBACK_RECORD);
        LOG.info("Feedback Record Detail -> {}", SINK_FEEDBACK_RECORD);
    }

    // ==================== 分支2: 同意记录明细 ====================
    private void processConsentRecord(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [2/6] Processing Consent Record Detail ===");

        DataStreamSource<String> sourceStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_CONSENT_RECORD, ODS_CONSENT_RECORD),
                WatermarkStrategy.noWatermarks(), "Kafka-ConsentRecord");

        SingleOutputStreamOperator<String> resultStream = sourceStream
                .map(new ConsentJoinFunction(envConfig))
                .name("Join-ConsentRecord")
                .filter(value -> value != null)
                .name("Filter-ConsentRecord");

        toSink(resultStream, envConfig, SINK_CONSENT_RECORD);
        LOG.info("Consent Record Detail -> {}", SINK_CONSENT_RECORD);
    }

    // ==================== 分支3: 活动参与明细 ====================
    private void processActivityJoin(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [3/6] Processing Activity Join Detail ===");

        // NPS活动流
        DataStreamSource<String> npsStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_ACTIVITY_NPS, ODS_NPS_ACTIVITY),
                WatermarkStrategy.noWatermarks(), "Kafka-NpsActivity");

        SingleOutputStreamOperator<String> npsResult = npsStream
                .map(new ActivityJoinFunction(envConfig, "nps"))
                .name("Join-NpsActivity")
                .filter(value -> value != null)
                .name("Filter-NpsActivity");

        // 通用活动流
        DataStreamSource<String> commonStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_ACTIVITY_COMMON, ODS_COMMON_ACTIVITY),
                WatermarkStrategy.noWatermarks(), "Kafka-CommonActivity");

        SingleOutputStreamOperator<String> commonResult = commonStream
                .map(new ActivityJoinFunction(envConfig, "common"))
                .name("Join-CommonActivity")
                .filter(value -> value != null)
                .name("Filter-CommonActivity");

        // UNION ALL
        DataStream<String> unionStream = npsResult.union(commonResult);
        toSink(unionStream, envConfig, SINK_ACTIVITY_JOIN);
        LOG.info("Activity Join Detail -> {}", SINK_ACTIVITY_JOIN);
    }

    // ==================== 分支4: 反馈明细 ====================
    private void processFeedback(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [4/6] Processing Feedback Detail ===");

        // 创建维表广播流
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new FeedbackDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1).name("FeedbackDimRefresh-Source");

        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(FeedbackJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_FEEDBACK, ODS_FEEDBACK),
                WatermarkStrategy.noWatermarks(), "Kafka-Feedback");

        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(broadcastStream)
                .process(new FeedbackJoinFunction(envConfig))
                .name("Join-Feedback")
                .filter(value -> value != null)
                .name("Filter-Feedback");

        toSink(resultStream, envConfig, SINK_FEEDBACK);
        LOG.info("Feedback Detail -> {}", SINK_FEEDBACK);
    }

    // ==================== 分支5: 安装商用户明细 ====================
    private void processManUser(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [5/6] Processing ManUser Detail ===");

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_MAN_USER, ODS_MAN_USER),
                WatermarkStrategy.noWatermarks(), "Kafka-ManUser-Main");

        // 广播流: man_user (自关联)
        SingleOutputStreamOperator<String> manUserBc = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_MAN_USER_BC, ODS_MAN_USER),
                WatermarkStrategy.noWatermarks(), "Kafka-ManUser-BC")
                .map(v -> addSourceName(v, ODS_MAN_USER)).setParallelism(1);

        // 广播流: man_company
        SingleOutputStreamOperator<String> manCompanyBc = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_MAN_COMPANY_BC, ODS_MAN_COMPANY),
                WatermarkStrategy.noWatermarks(), "Kafka-ManCompany-BC")
                .map(v -> addSourceName(v, ODS_MAN_COMPANY)).setParallelism(1);

        // 广播流: man_user_role
        SingleOutputStreamOperator<String> userRoleBc = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_MAN_USER_ROLE_BC, ODS_MAN_USER_ROLE),
                WatermarkStrategy.noWatermarks(), "Kafka-UserRole-BC")
                .map(v -> addSourceName(v, ODS_MAN_USER_ROLE)).setParallelism(1);

        // 广播流: man_role
        SingleOutputStreamOperator<String> roleBc = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_MAN_ROLE_BC, ODS_MAN_ROLE),
                WatermarkStrategy.noWatermarks(), "Kafka-Role-BC")
                .map(v -> addSourceName(v, ODS_MAN_ROLE)).setParallelism(1);

        // 合并广播流
        DataStream<String> combinedBc = manUserBc.union(manCompanyBc, userRoleBc, roleBc);
        BroadcastStream<String> broadcastStream = combinedBc
                .broadcast(MAN_USER_STATE_DESC, COMPANY_STATE_DESC, USER_ROLE_STATE_DESC, ROLE_STATE_DESC);

        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(broadcastStream)
                .process(new ManUserJoinFunction(MAN_USER_STATE_DESC, COMPANY_STATE_DESC, USER_ROLE_STATE_DESC, ROLE_STATE_DESC))
                .name("Join-ManUser")
                .filter(value -> value != null)
                .name("Filter-ManUser");

        toSink(resultStream, envConfig, SINK_MAN_USER);
        LOG.info("ManUser Detail -> {}", SINK_MAN_USER);
    }

    // ==================== 分支6: 安装商公司明细 ====================
    private void processManCompany(StreamExecutionEnvironment env, EnvConfig envConfig) {
        LOG.info("=== [6/6] Processing ManCompany Detail ===");

        // 主流
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_COMPANY, ODS_T_COMPANY),
                WatermarkStrategy.noWatermarks(), "Kafka-Company-Main");

        // 广播流: certification
        DataStreamSource<String> certificationBc = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig, FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS, GROUP_ID_CERTIFICATION_BC, ODS_T_CERTIFICATION),
                WatermarkStrategy.noWatermarks(), "Kafka-Certification-BC");

        BroadcastStream<String> broadcastStream = certificationBc
                .setParallelism(1)
                .broadcast(CERTIFICATION_STATE_DESC);

        SingleOutputStreamOperator<String> resultStream = mainStream
                .connect(broadcastStream)
                .process(new CompanyDetailJoinFunction(CERTIFICATION_STATE_DESC))
                .name("Join-ManCompany")
                .filter(value -> value != null)
                .name("Filter-ManCompany");

        toSink(resultStream, envConfig, SINK_MAN_COMPANY);
        LOG.info("ManCompany Detail -> {}", SINK_MAN_COMPANY);
    }

    // ==================== 工具方法 ====================

    private static String addSourceName(String value, String sourceName) {
        if (value == null || value.isEmpty()) return value;
        try {
            JSONObject json = JSON.parseObject(value);
            json.put("source_name", sourceName);
            return json.toJSONString();
        } catch (Exception e) {
            return value;
        }
    }

    private void toSink(DataStream<String> stream, EnvConfig envConfig, String tableName) {
        // 写入 StarRocks
        stream.map(new ToStreamLoadMapFunction())
                .name("ToStreamLoad-" + tableName)
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
                .name("StarRocks-" + tableName);

        // 写入 Kafka DWD
        stream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, tableName))
                .name("Kafka-DWD-" + tableName);
    }

    private static class ToStreamLoadMapFunction implements MapFunction<String, String> {
        @Override
        public String map(String value) throws Exception {
            JSONObject message = JSON.parseObject(value);
            String op = message.getString("op");
            JSONObject data = message.getJSONObject("data");
            if (data == null) data = new JSONObject();
            data.put("__op", "d".equals(op) ? 1 : 0);
            return data.toJSONString();
        }
    }
}
