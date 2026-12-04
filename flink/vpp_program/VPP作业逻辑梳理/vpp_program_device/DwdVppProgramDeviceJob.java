package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func.DwdProgramDeviceJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func.DwdHistorySnapshotSplitFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func.DwdProgramDeviceTop1Filter;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func.ProgramDeviceDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func.ProgramDeviceResyncSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

/**
 * DWD 层 VPP 项目设备明细作业
 * <p>
 * 消费 Kafka ods_hes_rds_program_device_unify_si topic，
 * 关联维度表后输出 dwd_vpp_program_device_detail_si 和 dwd_vpp_program_device_history_detail_si。
 * <p>
 * <h3>数据流</h3>
 * <pre>
 * Kafka: ods_hes_rds_program_device_unify_si
 *   ∪ 定时校正流 (ProgramDeviceResyncSource)
 *   → keyBy(gateway_id) → Top1 过滤（等价 ROW_NUMBER rn=1）
 *   → 关联维度表
 *     - ods_hes_rds_program_unify_si (项目信息, < 10K, LRU缓存 + 启动预热)
 *     - ods_hes_rds_iot_gateway_si (网关信息, > 100K, 本地缓存 + 定时全量刷新)
 *     - ods_hes_rds_program_device_cap_si (设备容量, > 100K, 本地缓存 + 定时全量刷新)
 *   → 写入 StarRocks: dwd_vpp_program_device_detail_si
 *   → 写入 Kafka: dwd_vpp_program_device_detail_si
 * </pre>
 * <p>
 * <h3>Top1 去重</h3>
 * {@link DwdProgramDeviceTop1Filter} 在 gateway_id 下用 MapState 保存该网关当前
 * 所有行的排序键，每条消息后重算 Top1，等价于：
 * <pre>
 * ROW_NUMBER() OVER (PARTITION BY gateway_id
 *                    ORDER BY enroll_commit_time DESC, id DESC) = 1
 * </pre>
 * 该算子置于 join <b>之前</b>，这样删除后提升次优行时无需重做维表关联。
 * <p>
 * {@link ProgramDeviceResyncSource} 启动 10 分钟后首轮执行，之后每 8 小时比对一次 ODS 与结果表，对不一致的
 * gateway 发 resync 消息，连同算子状态一起修正——兜住上游丢消息的场景。
 * <p>
 * <h3>history_detail 表处理</h3>
 * <ul>
 *   <li>op=c 或 op=r: 写入历史表</li>
 *   <li>op=u 且 program_attending_status 或任一状态时间字段变更: 写入历史表
 *       （状态时间字段见 {@link #HISTORY_TRIGGER_FIELDS}；上游重推时状态不变、只刷新时间，也视为一次新的状态变化）</li>
 * </ul>
 * <p>
 * StarRocks 写入方式：Stream Load（通过 __op 列支持 upsert + delete）
 * <p>
 * 消费者组：
 * <ul>
 *   <li>detail 表: dwd_vpp_program_device_detail_group_0000001</li>
 *   <li>history_detail 表: dwd_vpp_program_device_history_detail_group_0000001</li>
 * </ul>
 */
public class DwdVppProgramDeviceJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdVppProgramDeviceJob.class);

    /** detail 表消费者组 */
    private static final String GROUP_ID_DETAIL = "dwd_vpp_program_device_detail_group_0000001";

    /** history_detail 表消费者组 */
    private static final String GROUP_ID_HISTORY = "dwd_vpp_program_device_history_detail_group_0000001";

    /** 维表缓存刷新间隔（毫秒）: 2 分钟 */
    private static final long DIM_REFRESH_INTERVAL_MS = 120_000L;

    /** 定时校正间隔（毫秒）: 8 小时 */
    private static final long RESYNC_INTERVAL_MS = 8 * 60 * 60 * 1000L;

    /** 定时校正首轮延迟（毫秒）: 10 分钟，给冷启动追数留时间 */
    private static final long RESYNC_INITIAL_DELAY_MS = 10 * 60 * 1000L;

    /**
     * op=u 时，以下任一字段新旧值不同即写入历史表。
     * 时间字段与状态的映射与 {@link DwdHistorySnapshotSplitFunction} 一致：
     * enroll_commit_time→1, enroll_approved_time→2, rejected_time→3, re_submit_time→4, un_enroll_completed_time→5
     */
    private static final String[] HISTORY_TRIGGER_FIELDS = {
            "program_attending_status",
            "enroll_commit_time",
            "enroll_approved_time",
            "rejected_time",
            "re_submit_time",
            "un_enroll_completed_time"
    };

    public static void main(String[] args) throws Exception {
        new DwdVppProgramDeviceJob().start("DWD-Program-Device-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String sourceTopic = envConfig.getTopicOdsHesRdsProgramDeviceUnifySi();
        String sinkTableDetail = envConfig.getTopicDwdVppProgramDeviceDetailSi();
        String sinkTableDetailHistory = envConfig.getTopicDwdVppProgramDeviceHistoryDetailSi();

        LOG.info("启动 DWD VPP Program Device 作业, sourceTopic={}", sourceTopic);

        // ========== 0. 创建维表定时刷新广播流 ==========
        LOG.info("创建维表定时刷新广播流, refreshInterval={}ms", DIM_REFRESH_INTERVAL_MS);
        @SuppressWarnings("deprecation")
        DataStreamSource<String> dimRefreshStream = env.addSource(
                new ProgramDeviceDimBroadcastSource(envConfig, DIM_REFRESH_INTERVAL_MS));
        dimRefreshStream.setParallelism(1);
        dimRefreshStream.name("DimCacheRefresh-Source").uid("dim-cache-refresh-source");

        // 创建广播流
        BroadcastStream<String> broadcastStream = dimRefreshStream
                .broadcast(DwdProgramDeviceJoinFunction.DIM_LOCAL_CACHE_STATE_DESC);

        // ========== 1. detail 表处理链路 ==========
        LOG.info("创建 detail 表 Kafka Source, groupId={}", GROUP_ID_DETAIL);
        KafkaSource<String> detailKafkaSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, sourceTopic, GROUP_ID_DETAIL);
        DataStreamSource<String> detailKafkaStream = env.fromSource(
                detailKafkaSource, WatermarkStrategy.noWatermarks(), "Kafka-Detail-" + sourceTopic);
        detailKafkaStream.uid("detail-kafka-source");

        // 定时校正源：按 rn=1 比对 ODS 与结果表，对不一致的 gateway 发 resync 消息
        LOG.info("创建定时校正源, interval={}ms, initialDelay={}ms",
                RESYNC_INTERVAL_MS, RESYNC_INITIAL_DELAY_MS);
        @SuppressWarnings("deprecation")
        // 首轮全量回灌默认关闭：DWS 侧已有自己的引导源（EnrollAnalysisBootstrapSource），
        // 重建下游聚合状态不再需要 DWD 推 5000 条。改 true 可在 DWD 侧强制全量重刷。
        DataStreamSource<String> resyncStream = env.addSource(new ProgramDeviceResyncSource(
                envConfig, sinkTableDetail, RESYNC_INTERVAL_MS, RESYNC_INITIAL_DELAY_MS, false));
        resyncStream.setParallelism(1);
        resyncStream.name("Resync-Source").uid("detail-resync-source");

        // CDC 主流 union 校正流 → 按 gateway_id 取 Top1（等价 ROW_NUMBER rn=1）
        SingleOutputStreamOperator<String> detailTop1Stream = detailKafkaStream
                .union(resyncStream)
                .keyBy(value -> {
                    if (value == null || value.isEmpty()) return "";
                    JSONObject msg = JSON.parseObject(value);
                    if (msg == null) return "";
                    JSONObject data = msg.getJSONObject("data");
                    if (data == null) return "";
                    String gid = data.getString("gateway_id");
                    return gid != null ? gid : "";
                })
                .process(new DwdProgramDeviceTop1Filter(envConfig))
                .name("Top1-Filter")
                .uid("detail-top1-filter");

        // Top1 结果 → connect 广播流 → 关联维度表 → detail 表
        SingleOutputStreamOperator<String> detailStream = detailTop1Stream
                .connect(broadcastStream)
                .process(new DwdProgramDeviceJoinFunction(envConfig))
                .name("DWD-Join-Detail")
                .uid("detail-join");

        // 写入 StarRocks
        toStreamLoadSink(detailStream, envConfig, sinkTableDetail);

        // 写入 Kafka
        // 按 gateway_id 做分区键：同一设备的消息落同一分区，分区内有序，
        // 下游 DWS 不必再用版本过滤器兜乱序（版本过滤会误杀合法的时间回退修正）
        detailStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkKeyedBy(
                        envConfig, sinkTableDetail, "gateway_id"))
                .name("Kafka-" + sinkTableDetail)
                .uid("detail-kafka-sink");

        // ========== 2. history_detail 表处理链路 ==========
        LOG.info("创建 history_detail 表 Kafka Source, groupId={}", GROUP_ID_HISTORY);
        KafkaSource<String> historyKafkaSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, sourceTopic, GROUP_ID_HISTORY);
        DataStreamSource<String> historyKafkaStream = env.fromSource(
                historyKafkaSource, WatermarkStrategy.noWatermarks(), "Kafka-History-" + sourceTopic);
        historyKafkaStream.uid("history-kafka-source");

        // 过滤出需要写 history 的消息
        DataStream<String> historyFilteredStream = historyKafkaStream.filter(new FilterFunction<String>() {
            @Override
            public boolean filter(String value) throws Exception {
                if (value == null || value.isEmpty()) return false;
                JSONObject message = JSON.parseObject(value);
                if (message == null) return false;
                String op = message.getString("op");

                // op=c 或 op=r: 写入历史表
                if ("c".equals(op) || "r".equals(op)) return true;

                // op=u 且 program_attending_status 或任一状态时间字段变更: 写入历史表
                // 上游重推时状态可能不变(如 3→3)，只刷新对应时间字段，业务上视为一次新的状态变化
                if ("u".equals(op)) {
                    JSONObject data = message.getJSONObject("data");
                    JSONObject before = message.getJSONObject("before");
                    if (data != null && before != null) {
                        for (String field : HISTORY_TRIGGER_FIELDS) {
                            if (!Objects.equals(data.getString(field), before.getString(field))) {
                                return true;
                            }
                        }
                    }
                }
                return false;
            }
        }).name("Filter-History").uid("history-filter");

        // 关联维度表 → history_detail 表（复用同一个广播流）
        SingleOutputStreamOperator<String> detailHistoryStream = historyFilteredStream
                .connect(broadcastStream)
                .process(new DwdProgramDeviceJoinFunction(envConfig))
                .name("DWD-Join-Detail-History")
                .uid("history-join");

        // 按状态时间字段拆分为多条历史记录
        DataStream<String> detailHistorySplitStream = detailHistoryStream
                .flatMap(new DwdHistorySnapshotSplitFunction())
                .name("History-Snapshot-Split")
                .uid("history-split");

        // 写入 StarRocks
        toStreamLoadSink(detailHistorySplitStream, envConfig, sinkTableDetailHistory);

        // 写入 Kafka
        detailHistorySplitStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSink(envConfig, sinkTableDetailHistory))
                .name("Kafka-" + sinkTableDetailHistory)
                .uid("history-kafka-sink");

        LOG.info("DWD VPP Program Device 作业配置完成");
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
        stream.map(new MapFunction<String, String>() {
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
        }).name("ToStreamLoad-" + tableName)
          .uid("to-stream-load-" + tableName)
          .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
          .name("StarRocks-" + tableName)
          .uid("starrocks-sink-" + tableName);
    }
}
