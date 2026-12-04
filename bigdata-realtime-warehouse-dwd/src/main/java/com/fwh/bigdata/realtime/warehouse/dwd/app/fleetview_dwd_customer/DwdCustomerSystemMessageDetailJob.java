package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SystemMessageDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func.SystemMessageJoinFunction;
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
 * DWD 层系统消息明细宽表作业
 * <p>
 * 消费 Kafka topic: ods_hes_rds_message_user_si
 * <p>
 * SQL 逻辑:
 * <pre>
 * INSERT INTO dwd_customer_system_message_detail_si
 * SELECT
 *     mu.id, mu.message_id, mu.user_id, mu.user_type, user_type_desc,
 *     COALESCE(tu.account, manu.account) AS user_account,
 *     mu.gateway_id, mu.read AS read_status, read_status_desc,
 *     mu.closed, closed_desc, mu.priority, mu.expire_time,
 *     m.msg_name, m.msg_title, m.msg_content, m.url, m.priority AS msg_priority,
 *     m.allow_close, allow_close_desc,
 *     m.created_time AS msg_created_time, m.expire_time AS msg_expire_time,
 *     mu.created_time AS user_created_time, mu.updated_time AS user_updated_time,
 *     DATE(mu.created_time) AS created_date
 * FROM ods_hes_rds_message_user_si mu
 * LEFT JOIN ods_hes_rds_message_si m ON mu.message_id = m.id
 * LEFT JOIN ods_hes_rds_ter_user_si tu ON mu.user_type = 1 AND mu.user_id = tu.id
 * LEFT JOIN ods_hes_rds_man_user_si manu ON mu.user_type = 2 AND mu.user_id = manu.id;
 * </pre>
 * <p>
 * JOIN 策略:
 * <ul>
 *   <li>ods_hes_rds_man_user_si (< 10K): 广播流 Broadcast State</li>
 *   <li>ods_hes_rds_message_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 *   <li>ods_hes_rds_ter_user_si (> 100K): 本地缓存 + 广播流触发刷新</li>
 * </ul>
 * <p>
 * StarRocks 写入方式: Stream Load (支持 upsert + delete)
 */
public class DwdCustomerSystemMessageDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCustomerSystemMessageDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_customer_system_message_detail_group_0001";

    /** 广播流消费者组 */
    private static final String GROUP_ID_MAN_USER = "dwd_customer_system_message_detail_man_user_group_0001";

    /** ODS 层数据源名称 */
    private static final String ODS_SOURCE_MAIN = "home_energy_storage_server.message_user";
    private static final String ODS_SOURCE_MAN_USER = "home_energy_storage_server.man_user";

    /** 广播状态描述符: 安装商用户表 */
    private static final MapStateDescriptor<String, JSONObject> MAN_USER_STATE_DESC =
            new MapStateDescriptor<>("manUserBroadcastState", Types.STRING, Types.GENERIC(JSONObject.class));

    /** 维表缓存刷新间隔（毫秒）：2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    public static void main(String[] args) throws Exception {
        new DwdCustomerSystemMessageDetailJob().start("DWD-Customer-System-Message-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr(
                "starrocks.sink.table",
                "dwd_customer_system_message_detail_si");

        LOG.info("Starting DWD Customer System Message Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_MAIN);
        LOG.info("ODS Source (man_user): {}", ODS_SOURCE_MAN_USER);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建主流 Kafka Source (从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating main stream Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> mainStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_MAIN),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Main");

        // ========== 2. 创建广播流 (安装商用户表, 从统一 ODS 客户域 topic 消费) ==========
        LOG.info("Creating broadcast stream for man_user, groupId={}", GROUP_ID_MAN_USER);
        DataStreamSource<String> manUserStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_CUSTOMER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID_MAN_USER,
                        ODS_SOURCE_MAN_USER),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-ManUser");

        // ========== 3. 创建维表缓存刷新广播流 ==========
        LOG.info("Creating dimension cache refresh broadcast source, interval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new SystemMessageDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source");

        // ========== 4. 合并两个广播流 ==========
        // 安装商用户广播流 + 维表缓存刷新广播流
        DataStream<String> combinedBroadcastStream = manUserStream
                .map(value -> value).setParallelism(1)
                .union(dimRefreshStream);

        BroadcastStream<String> broadcastStream = combinedBroadcastStream
                .broadcast(MAN_USER_STATE_DESC, SystemMessageJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 5. 主流 connect 广播流，进行关联处理 ==========
        SingleOutputStreamOperator<String> joinedStream = mainStream
                .connect(broadcastStream)
                .process(new SystemMessageJoinFunction(envConfig, MAN_USER_STATE_DESC))
                .name("DWD-Join-CustomerSystemMessageDetail");

        // ========== 6. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(joinedStream, envConfig, sinkTable);

        // ========== 7. 写入 Kafka 统一 DWD 客户域 topic (带 Header) ==========
        joinedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForCustomer(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Customer System Message Detail Job configured successfully");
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
}
