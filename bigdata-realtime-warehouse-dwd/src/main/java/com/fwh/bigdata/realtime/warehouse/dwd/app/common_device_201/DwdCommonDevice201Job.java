package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201;

import com.alibaba.fastjson.JSON;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.GlobalAnalyzeConstantConfig;
import com.fwh.bigdata.realtime.warehouse.common.bean.common.Mqtt;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicDim;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfigLoader;
import com.fwh.bigdata.realtime.warehouse.common.config.LogConfig;
import com.fwh.bigdata.realtime.warehouse.common.func.DynamicDimBroadcastFunction;
import com.fwh.bigdata.realtime.warehouse.common.func.DynamicDimBroadcastSource;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.D201JoinEvent;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.LookupResult;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.Mqtt201WithDim;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.UserRuntimeRowKind;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func.*;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util.Device201RepairUtil;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.*;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.async.AsyncRetryStrategy;
import org.apache.flink.streaming.util.retryable.AsyncRetryStrategies;
import org.apache.flink.streaming.util.retryable.RetryPredicates;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.io.Serializable;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * DWD 201/209 实时上报日志清洗 Job：
 * 主流：消费 Log_Topic，筛选 cmdType=201和209
 * 输出：写入 Kafka dwd_common_device_201_si topic
 */
public class DwdCommonDevice201Job implements Serializable {

    private static final Logger LOG = LoggerFactory.getLogger(DwdCommonDevice201Job.class);

    private static final String APP_NAME = "DwdCommonDevice201Job";

    public static void main(String[] args) throws Exception {
        EnvConfig envConfig = EnvConfigLoader.loadFromArgs(args);
        // 2. 初始化 Flink 环境
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // 设置 RocksDB 状态后端，启用增量 checkpoint
        Configuration config = new Configuration();
        config.set(StateBackendOptions.STATE_BACKEND, "rocksdb");
        config.set(CheckpointingOptions.INCREMENTAL_CHECKPOINTS, true);
        // 设置 FileSystemCheckpointStorage，将 checkpoint 快照持久化到文件系统
        config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
        config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, envConfig.getFlinkCheckpointDir());
        env.configure(config);
        env.enableCheckpointing(1000L * 60 * envConfig.getFlinkCheckpointInterval());
        env.getCheckpointConfig().setCheckpointingConsistencyMode("AT_LEAST_ONCE".equals(envConfig.getFlinkCheckpointMode())?
                CheckpointingMode.AT_LEAST_ONCE: CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(300000); // 5分钟超时 (大State场景友好)
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(60000); // 两次checkpoint最少间隔60秒
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1); // 同时只允许1个checkpoint
        // 关键: cancel时保留checkpoint，确保任何停止方式都能恢复
        env.getCheckpointConfig().setExternalizedCheckpointRetention(ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);

        // ==================== 重启策略 ====================
        // 失败后最多重试6次，每次间隔30秒
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(6, Time.seconds(30)));

        ParameterTool pt = ParameterTool.fromArgs(args);
        // 本次执行初始化的表（源表名，多个表名用英文逗号分隔）
        int sp = pt.getInt("read_parallelism", 2);
        int wp = pt.getInt("write_parallelism", 1);
        String gatewayId = pt.get("gateway_id", "");
        String logTopic = envConfig.getStr("kafka.topic.log_topic", "Log_Topic");
        String eDispatchTopic = envConfig.getStr("kafka.topic.e_dispatch", "");
//        Integer sp = envConfig.getInt("flink.read.parallelism", 2);
//        Integer wp = envConfig.getInt("flink.write.parallelism", 1);
        Boolean fixOpenAllFlag = envConfig.getBool("fix.open.all.flag", true);
        String fixDataProtocolVer = envConfig.getStr("fix.data.protocol.ver", "");
        String bucketName = envConfig.getStr("aws.s3.bucketname", "");
        String sqsRegionName = envConfig.getStr("aws.sqs.region", "");
        String localTempPath = envConfig.getStr("aws.local.temp-url", "");

        int retryMaxRetries = envConfig.getInt("lookup.retry.max.retries", 5);
        int retryInterval = envConfig.getInt("lookup.retry.interval", 10);
        int asyncTimeoutMs = envConfig.getInt("lookup.timeout.ms", 50000);

        String sinkTable = envConfig.getStr("flink.sink.table", "");
        String electricCacheTable = envConfig.getStr("flink.electric.cache.table", "");
        long cacheOutputInterval = envConfig.getLong("cache.output.interval.ms", 60 * 60 * 1000L);
        String sinkTopic = envConfig.getStr("flink.sink.topic", "");
        String raw209Table = envConfig.getStr("flink.209.raw.table", "ods_device_raw_log_201_from_209_si");


        GlobalAnalyzeConstantConfig constantConfig = new GlobalAnalyzeConstantConfig(fixOpenAllFlag, fixDataProtocolVer,
                bucketName, sqsRegionName, localTempPath);
        Device201RepairUtil util = new Device201RepairUtil(constantConfig, gatewayId);

        LOG.info("启动设备协议201/209日志数据修复作业, logTopic={}", logTopic);

        // 主流：消费 Log_Topic
        KafkaSource<String> logSource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, logTopic, APP_NAME + "_group", OffsetsInitializer.latest());
        DataStreamSource<String> logStream = env.fromSource(
                        logSource, WatermarkStrategy.noWatermarks(), "kafka-" + logTopic)
                .setParallelism(sp);

        // 冷启动加载E调度日志数据
        DataStream<D201JoinEvent> eDispatchColdStream = env.addSource(new EDispatchColdSourceFunction(envConfig, 3))
                .setParallelism(1).uid("e-dispatch-cold").name("e-dispatch-cold");
        // 从kafka消费E调度日志的CDC数据
        KafkaSource<D201JoinEvent> eDispatchCdcSource = FlinkKafkaConnectorUtils.getIamKafkaSource(envConfig, eDispatchTopic,
                APP_NAME + "_group", OffsetsInitializer.latest(), new EDispatchCdcDeserializer(envConfig));
        DataStreamSource<D201JoinEvent> eDispatchCdcStream = env.fromSource(
                        eDispatchCdcSource, WatermarkStrategy.noWatermarks(), "kafka-" + eDispatchTopic)
                .setParallelism(1);

        // 主流过滤出设备协议为201和209且report_type=0的数据 // 201, 209
        List<Integer> expectedTypes = Arrays.asList(201, 209);
        SingleOutputStreamOperator<Mqtt> filteredStream = logStream
                .flatMap(new Device201ParseFunction(expectedTypes, util, gatewayId))
                .returns(TypeInformation.of(Mqtt.class))
                .setParallelism(sp).name("filter-201&209").uid("filter-201&209");

        // 广播关联gateway信息（含时区信息）等数据
        Dwd201DimBroadcastFunction dimFunc = new Dwd201DimBroadcastFunction(envConfig);
        DataStream<DynamicDim> dimRefreshStream = env
                .addSource(new DynamicDimBroadcastSource(envConfig, dimFunc.getTableConfigs(), 120_000L))
                .setParallelism(1).name("dim-source").uid("dim-source");
        BroadcastStream<DynamicDim> broadcastDim =
                dimRefreshStream.broadcast(DynamicDimBroadcastFunction.DIM_STATE_DESC);
        SingleOutputStreamOperator<Mqtt201WithDim> enrichedStream = filteredStream
                .connect(broadcastDim)
                .process(dimFunc)
                .name("broadcast-join-dim").uid("broadcast-join-dim");

        // 给数据打上是否待修复的标记
        OutputTag<Mqtt201WithDim> mayRepair201Tag = new OutputTag<Mqtt201WithDim>("tag-repair-201"){};
        OutputTag<Mqtt201WithDim> mayRepair209Tag = new OutputTag<Mqtt201WithDim>("tag-repair-209"){};
        OutputTag<Mqtt201WithDim> noRepair201Tag = new OutputTag<Mqtt201WithDim>("tag-no-repair-201"){};
        OutputTag<Mqtt201WithDim> noRepair209Tag = new OutputTag<Mqtt201WithDim>("tag-no-repair-209"){};
        SingleOutputStreamOperator<Mqtt201WithDim> withRepairFlagStream = enrichedStream
                .process(new Device201RepairFlagFunction(util, mayRepair201Tag, mayRepair209Tag, noRepair201Tag, noRepair209Tag))
                .setParallelism(sp).name("with-repair-flag").uid("with-repair-flag");

        // 从主流拆分出待修复的数据流（再分201和209）
        SideOutputDataStream<Mqtt201WithDim> mayRepair201Stream = withRepairFlagStream.getSideOutput(mayRepair201Tag);
        SideOutputDataStream<Mqtt201WithDim> mayRepair209Stream = withRepairFlagStream.getSideOutput(mayRepair209Tag);
        // 从主流拆分出不需要修复的数据流（再分201和209），不需要修复的不用关联e_dispatch_log
        SideOutputDataStream<Mqtt201WithDim> noRepair201Stream = withRepairFlagStream.getSideOutput(noRepair201Tag);
        SideOutputDataStream<Mqtt201WithDim> noRepair209Stream = withRepairFlagStream.getSideOutput(noRepair209Tag);


        // 对于待修复设备的209数据，用lookup join（理由：待修复设备+209，流量少。如放状态join，至少需存放30天e调度日志，占大量状态）
        EDispatchLookupFunction eDispatchLookupFunc = new EDispatchLookupFunction(envConfig, 5);
        SingleOutputStreamOperator<Mqtt201WithDim> mayRepair209WithEDispatchStream = AsyncDataStream
                .unorderedWait(mayRepair209Stream, eDispatchLookupFunc, asyncTimeoutMs, TimeUnit.MILLISECONDS, 8)
                .setParallelism(1).name("209-lookup-join").uid("209-lookup-join");

        // 209数据完成join后，从中提取出多条201数据
        SingleOutputStreamOperator<Mqtt201WithDim> device209JoinedStream = mayRepair209WithEDispatchStream
                .union(noRepair209Stream)
                .flatMap(new Extract201From209Function(constantConfig))
                .setParallelism(Math.max(sp - 1, 1)).name("extract-201-from-209").uid("extract-201-from-209");

        // 输出209解析出来的数据到另一张starrocks表（方便排查问题）
        device209JoinedStream.map(new Device209RawLogSerializeFunction())
                .returns(Types.STRING).setParallelism(wp).name("209-raw-map").uid("209-raw-map")
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, raw209Table, true, 5000))
                .setParallelism(wp).name("starrocks-" + raw209Table).uid("starrocks-" + raw209Table);

        // 对于可能要修复的201数据，通过状态来关联e_dispatch_log
        // 注意：跑历史数据时，可能会遇到iot_tou_setting_log（从2025年开始才有）和e_dispatch_log（只保留一个月）缺数问题，需要从357协议解析计算出这些日志数据
        SingleOutputStreamOperator<D201JoinEvent> mayRepair201UnionStream = mayRepair201Stream
                .map(D201JoinEvent::of)
                .setParallelism(sp).name("as-join-event").uid("as-join-event")
                .union(eDispatchColdStream)
                .union(eDispatchCdcStream)
                .process(new ColdFlagProcessFunction())
                .setParallelism(1).name("process-cold-flag").uid("process-cold-flag");
        SingleOutputStreamOperator<Mqtt201WithDim> mayRepair201JoinedStream =
                mayRepair201UnionStream.keyBy(a -> a.gatewayId)
                        .process(new Device201JoinFunction(gatewayId))
                        .setParallelism(sp).name("201-state-join").uid("201-state-join");

        // 修正201数据
        final OutputTag<String> cacheOutputTag = new OutputTag<String>("electric-cache"){};
        SingleOutputStreamOperator<UserRuntimeRowKind> repairedStream = mayRepair201JoinedStream
                .union(noRepair201Stream)
                .union(device209JoinedStream)
                .keyBy((KeySelector<Mqtt201WithDim, String>) Mqtt201WithDim::getGatewayId)
                .process(new DwdRepair201Function(util, cacheOutputTag, envConfig, cacheOutputInterval, gatewayId))
                .setParallelism(sp).name("201-repair-data").uid("201-repair-data");
        // 将缓存电量数据旁路输出到starrocks
        SideOutputDataStream<String> electricCacheStream = repairedStream.getSideOutput(cacheOutputTag);
        electricCacheStream.addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, electricCacheTable, true, 60000))
                .setParallelism(wp).name("starrocks-" + electricCacheTable).uid("starrocks-" + electricCacheTable);

        // 异步Lookup查询SR方式补充cdc日志中的before部分
        int maxAttempts = retryMaxRetries + 1;
        AsyncRetryStrategy<LookupResult> retryStrategy = new AsyncRetryStrategies
                .FixedDelayRetryStrategyBuilder<LookupResult>(maxAttempts, retryInterval * 1000L) // 配置单位为秒，Flink 需要毫秒
                .ifResult(new RetryableResultPredicate())
                .ifException(RetryPredicates.HAS_EXCEPTION_PREDICATE)
                .build();
        UserRuntimeCdcLookupFunction asyncFunction = new UserRuntimeCdcLookupFunction(envConfig, 5, sinkTable);
        // 每个异步算子 Subtask 最多保留8个未完成（在途）请求，超过这个数会产生反压
        SingleOutputStreamOperator<String> cdcLogStream = AsyncDataStream
                .orderedWaitWithRetry(repairedStream, asyncFunction, asyncTimeoutMs, TimeUnit.MILLISECONDS, 8, retryStrategy)
                .setParallelism(Math.max(sp - 1, 1)).name("async-lookup-cdc").uid("async-lookup-cdc")
                .flatMap(new CdcLookupStatusHandleFunction(maxAttempts))
                .setParallelism(Math.max(sp - 2, 1)).name("process-lookup-result").uid("process-lookup-result");

        // 写starrocks
        cdcLogStream.map(new RichMapFunction<String, String>() {
                    @Override
                    public String map(String s) {
                        return JSON.toJSONString(JSON.parseObject(s).get("after"));
                    }
                    @Override
                    public void open(OpenContext openContext) {
                        LogConfig.disableStarRocksLog();
                    }
                })
                .returns(Types.STRING).setParallelism(wp).name("cdc-map-result").uid("cdc-map-result")
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSink(envConfig, sinkTable, true, 10000))
                .setParallelism(wp).name("starrocks-" + sinkTable).uid("starrocks-" + sinkTable);

        // 写kafka
        cdcLogStream
                .sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSink(envConfig, sinkTopic))
                .setParallelism(Math.max(wp - 1, 1)).name("sink-to-kafka").uid("sink-to-kafka");

        env.execute(APP_NAME);
    }

    public static class RetryableResultPredicate
            implements Predicate<Collection<LookupResult>>, Serializable {

        @Serial
        private static final long serialVersionUID = 1L;

        @Override
        public boolean test(Collection<LookupResult> results) {
            if (results == null || results.isEmpty()) {
                return false;
            }
            for (LookupResult result : results) {
                if (result != null && result.isRetryable()) {
                    return true;
                }
            }
            return false;
        }
    }


}
