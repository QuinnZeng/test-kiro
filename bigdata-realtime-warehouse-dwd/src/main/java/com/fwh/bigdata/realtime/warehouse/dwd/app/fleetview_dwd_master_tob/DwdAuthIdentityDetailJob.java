package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthIdentityDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.AuthIdentityJoinFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层身份明细宽表作业
 * <p>
 * 消费 Kafka topic: bigdata_ods_master (source_name = authorization.identity)
 * 关联维度表后输出到 bigdata_dwd_master (source_name = fwh_bigdata.dwd_auth_identity_detail_si)
 * <p>
 * <h3>数据流</h3>
 * <pre>
 * Kafka: bigdata_ods_master (Header过滤: source_name = authorization.identity)
 *   → 关联维度表（本地缓存 + 广播流定时刷新）:
 *     - ods_auth_rds_account_si (账号信息, < 10K)
 *     - ods_auth_rds_tenant_si (租户信息, < 10K)
 *     - ods_auth_rds_application_si (应用信息, < 10K)
 *     - ods_auth_rds_identity_extension_si (身份扩展, < 10K)
 *   → 计算派生字段 (identity_type_desc, status_desc)
 *   → 写入 StarRocks: dwd_auth_identity_detail_si
 *   → 写入 Kafka: bigdata_dwd_master (Header: source_name = fwh_bigdata.dwd_auth_identity_detail_si)
 * </pre>
 * <p>
 * <h3>JOIN 策略</h3>
 * <ul>
 *   <li>所有维表数据量 < 10K，采用本地缓存 + 广播流定时刷新</li>
 *   <li>广播流每 2 分钟从 StarRocks 全量加载维表数据</li>
 *   <li>冷启动时从 StarRocks 加载初始数据到本地缓存</li>
 * </ul>
 * <p>
 * StarRocks 写入方式：Stream Load（通过 __op 列支持 upsert + delete）
 * <p>
 * 消费者组：dwd_auth_identity_detail_group_0000001
 */
public class DwdAuthIdentityDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdAuthIdentityDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_auth_identity_detail_group_0000001";

    /** ODS 层数据源名称 (Header 中的 source_name) */
    private static final String ODS_SOURCE_IDENTITY = "authorization.identity";

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdAuthIdentityDetailJob().start("DWD-Auth-Identity-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr("starrocks.sink.table", "dwd_auth_identity_detail_si");

        LOG.info("Starting DWD Auth Identity Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_IDENTITY);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 0. 创建维表定时刷新广播流 ==========
        LOG.info("创建维表定时刷新广播流, refreshInterval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new AuthIdentityDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        // 创建广播流
        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(AuthIdentityJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 1. 创建主流 Kafka Source (从统一 ODS Master topic 消费，通过 Header 过滤) ==========
        LOG.info("Creating main stream Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_IDENTITY),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Identity-Main");

        // ========== 2. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new AuthIdentityJoinFunction(envConfig))
                .name("DWD-Join-AuthIdentityDetail");

        // ========== 3. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 4. 写入 Kafka 统一 DWD Master topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForMaster(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Auth Identity Detail Job configured successfully");
    }

    /**
     * 将 ProcessFunction 输出的 {"op":"c/u/d", "data":{...}} 格式数据
     * 转换为 Stream Load 格式并写入 StarRocks。
     * <p>
     * 通过 __op 列支持 PRIMARY_KEY 表的 upsert + delete：
     * <ul>
     *   <li>op=d → __op=1（删除）</li>
     *   <li>其他 → __op=0（upsert）</li>
     * </ul>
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
                        if (data == null) data = new JSONObject();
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
