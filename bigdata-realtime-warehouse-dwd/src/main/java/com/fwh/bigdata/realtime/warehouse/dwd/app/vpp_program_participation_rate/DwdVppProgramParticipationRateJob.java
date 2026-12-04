package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkMysqlCdcConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate.func.ParticipationRateJoinFunction;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate.func.ParticipationRateInitSource;
import com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_participation_rate.func.ParticipationRateDimCdcTriggerFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层 VPP 项目参与率作业：
 * <p>
 * 数据源：
 *   1. Kafka: ods_hes_rds_program_device_unify_si (设备项目关联表)
 *   2. Kafka: ods_hes_rds_iot_gateway_si (网关表)
 *   3. MySQL CDC: program_unify / iot_gateway / program_device_unify (维度表变更触发)
 *   4. 全量初始化 Source: 作业启动时扫描所有激活设备
 * <p>
 * 输出：dwd_vpp_program_participation_rate_si (StarRocks Stream Load)
 * <p>
 * 处理逻辑：
 *   - 同时处理 device_unify 和 gateway 两种消息来源
 *   - 按 postcode(condition_type=1) 和 state(condition_type=2) 两个分支输出
 *   - CROSS JOIN + LEFT JOIN 多张维度表
 */
public class DwdVppProgramParticipationRateJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdVppProgramParticipationRateJob.class);

    public static void main(String[] args) throws Exception {
        new DwdVppProgramParticipationRateJob().start("DWD-VPP-Program-Participation-Rate", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        String deviceUnifyTopic = envConfig.getTopicOdsHesRdsProgramDeviceUnifySi();
        String gatewayTopic = envConfig.getTopicOdsHesRdsIotGatewaySi();
        String sinkTable = envConfig.getTopicDwdVppProgramParticipationRateSi();

        LOG.info("Starting DWD VPP Program Participation Rate Job, deviceUnifyTopic={}, gatewayTopic={}, sinkTable={}",
                deviceUnifyTopic, gatewayTopic, sinkTable);

        // ========== 1. Consume Kafka: device_unify topic ==========
        KafkaSource<String> deviceUnifySource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, deviceUnifyTopic, "dwd-participation-rate-device-consumer");
        DataStreamSource<String> deviceUnifyStream = env.fromSource(
                deviceUnifySource, WatermarkStrategy.noWatermarks(), "Kafka-" + deviceUnifyTopic);

        // ========== 2. Consume Kafka: gateway topic ==========
        KafkaSource<String> gatewaySource = FlinkKafkaConnectorUtils.getIamKafkaSource(
                envConfig, gatewayTopic, "dwd-participation-rate-gateway-consumer");
        DataStreamSource<String> gatewayStream = env.fromSource(
                gatewaySource, WatermarkStrategy.noWatermarks(), "Kafka-" + gatewayTopic);

        // ========== 3. MySQL CDC: Listen to dimension table changes ==========
        String mysqlDatabase = envConfig.getMysqlBusinessDatabase();
        MySqlSource<String> dimCdcSource = FlinkMysqlCdcConnectorUtils.getMySqlSource(
                envConfig, mysqlDatabase,
                new String[]{
                    mysqlDatabase + ".program_unify",
                    mysqlDatabase + ".iot_gateway",
                    mysqlDatabase + ".program_device_unify"
                });
        DataStreamSource<String> dimCdcStream = env.fromSource(
                dimCdcSource, WatermarkStrategy.noWatermarks(), "MySQL-CDC-Dim");

        // Transform dimension table changes to trigger messages
        SingleOutputStreamOperator<String> dimTriggerStream = dimCdcStream
                .flatMap(new ParticipationRateDimCdcTriggerFunction(envConfig))
                .name("Dim-CDC-Trigger");

        // ========== 4. Full initialization Source ==========
        // Scan all active devices at job startup to ensure participation_rate table is complete
        @SuppressWarnings("deprecation")
        DataStream<String> initStream = env
                .addSource(new ParticipationRateInitSource(envConfig))
                .setParallelism(1)
                .name("ParticipationRate-Init-Source");

        // ========== 5. Union all streams ==========
        DataStream<String> allStream = deviceUnifyStream
                .union(gatewayStream)
                .union(dimTriggerStream)
                .union(initStream);
        LOG.info("Created unified stream from device_unify, gateway, dim CDC trigger, and init source");

        // ========== 6. Process and join ==========
        SingleOutputStreamOperator<String> participationRateStream = allStream
                .process(new ParticipationRateJoinFunction(envConfig))
                .name("DWD-Join-ParticipationRate");

        // ========== 7. Write to StarRocks via Stream Load ==========
        toStreamLoadSink(participationRateStream, envConfig, sinkTable);

        LOG.info("DWD VPP Program Participation Rate Job configured successfully");
    }

    /**
     * Convert ProcessFunction output {"op":"c/u/d", "data":{...}} to Stream Load format
     * and write to StarRocks.
     * <p>
     * Uses __op column for PRIMARY_KEY table upsert + delete:
     * - op=d → __op=1 (delete)
     * - others → __op=0 (upsert)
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
          .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, tableName))
          .name("StarRocks-" + tableName);
    }
}
