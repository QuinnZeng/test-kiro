package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_energy;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfigLoader;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.List;
import java.util.StringJoiner;

/**
 * 日功率表冷启动批处理任务
 * <p>
 * 从 StarRocks dwd_device_power_detail_si 全量查询数据，
 * ETL 转换后写入 dwd_energy_day_power_detail_si
 * <p>
 * 使用场景：
 * 1. 首次部署 DwdEnergyDetailJob 前，运行此任务初始化数据
 * 2. 数据修复时，重新全量同步
 * <p>
 * 运行方式：
 * flink run -c com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_energy.DayPowerColdStartJob \
 *   bigdata-realtime-warehouse-dwd.jar --env=prod
 * <p>
 * 注意：此任务运行完成后会自动结束，不是常驻流式任务
 */
public class DayPowerColdStartJob {

    private static final Logger LOG = LoggerFactory.getLogger(DayPowerColdStartJob.class);

    /** 目标表名 */
    private static final String DWD_TABLE_DAY_POWER = "dwd_energy_day_power_detail_si";

    public static void main(String[] args) throws Exception {
        LOG.info("========== DayPower Cold Start Job ==========");

        // 解析参数
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        String env = parameterTool.get("env", "test");
        LOG.info("Environment: {}", env);

        // 加载配置
        EnvConfig envConfig = EnvConfigLoader.loadConfig(env);

        // 创建执行环境
        StreamExecutionEnvironment execEnv = StreamExecutionEnvironment.getExecutionEnvironment();
        execEnv.setParallelism(1); // 批量加载使用单并行度，避免重复查询

        // 创建数据源：从 StarRocks 全量查询
        DataStream<String> sourceStream = execEnv
                .addSource(new DayPowerBatchSourceFunction(envConfig))
                .name("StarRocks-Query-Source");

        // 写入 StarRocks
        sourceStream
                .map(new ToStreamLoadFormat())
                .name("ToStreamLoad")
                .addSink(FlinkStarRocksConnectorUtils.getStarRocksSinkWithDelete(envConfig, DWD_TABLE_DAY_POWER))
                .name("StarRocks-Sink");

        // 写入 Kafka
        sourceStream
                .sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForLayer(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_DWD_ENERGY,
                        FlinkKafkaConnectorUtils.LAYER_DWD,
                        DWD_TABLE_DAY_POWER))
                .name("Kafka-Sink");

        // 执行
        execEnv.execute("DayPower-ColdStart-Batch");
        LOG.info("========== DayPower Cold Start Job Completed ==========");
    }

    /**
     * 批量数据源：从 StarRocks 全量查询 dwd_device_power_detail_si
     */
    private static class DayPowerBatchSourceFunction extends RichParallelSourceFunction<String> {

        private final EnvConfig envConfig;
        private volatile boolean running = true;

        public DayPowerBatchSourceFunction(EnvConfig envConfig) {
            this.envConfig = envConfig;
        }

        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            LOG.info("[ColdStart] Starting full load from StarRocks dwd_device_power_detail_si");

            try {
                // 全量查询
                String sql = "SELECT gateway_id, day_time, p_sun_array, p_gen_array, p_uti_array, p_fhp_array, p_load_array " +
                        "FROM dwd_device_power_detail_si";
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);

                LOG.info("[ColdStart] Loaded {} rows from StarRocks", rows.size());

                int count = 0;
                for (JSONObject row : rows) {
                    if (!running) {
                        break;
                    }

                    // ETL 转换
                    JSONObject output = transformRow(row);
                    String message = buildOutputMessage("c", output);

                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(message);
                    }

                    count++;
                    if (count % 10000 == 0) {
                        LOG.info("[ColdStart] Processed {} / {} rows", count, rows.size());
                    }
                }

                LOG.info("[ColdStart] Completed, total {} rows processed", count);
            } catch (Exception e) {
                LOG.error("[ColdStart] Failed to load data from StarRocks", e);
                throw e;
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        private JSONObject transformRow(JSONObject row) {
            JSONObject output = new JSONObject();
            output.put("gateway_id", row.getString("gateway_id"));
            output.put("day", row.getString("day_time"));
            output.put("rec_time", null);

            output.put("power_sun", convertArrayField(row.get("p_sun_array")));
            output.put("power_gen", convertArrayField(row.get("p_gen_array")));
            output.put("power_uti", convertArrayField(row.get("p_uti_array")));
            output.put("power_fhp", convertArrayField(row.get("p_fhp_array")));
            output.put("power_load", convertArrayField(row.get("p_load_array")));
            output.put("power_data", null);

            return output;
        }

        private String convertArrayField(Object value) {
            if (value == null) {
                return null;
            }
            if (value instanceof JSONArray) {
                return arrayToString((JSONArray) value);
            }
            if (value instanceof String) {
                String str = (String) value;
                if (str.startsWith("[") && str.endsWith("]")) {
                    try {
                        JSONArray arr = JSON.parseArray(str);
                        return arrayToString(arr);
                    } catch (Exception e) {
                        return str.substring(1, str.length() - 1);
                    }
                }
                return str;
            }
            return value.toString();
        }

        private String arrayToString(JSONArray array) {
            if (array == null || array.isEmpty()) {
                return null;
            }
            StringJoiner joiner = new StringJoiner(",");
            for (int i = 0; i < array.size(); i++) {
                Object val = array.get(i);
                if (val != null) {
                    if (val instanceof BigDecimal) {
                        joiner.add(((BigDecimal) val).toPlainString());
                    } else {
                        joiner.add(val.toString());
                    }
                } else {
                    joiner.add("");
                }
            }
            return joiner.toString();
        }

        private String buildOutputMessage(String op, JSONObject data) {
            JSONObject output = new JSONObject();
            output.put("op", op);
            output.put("data", data);
            return output.toJSONString();
        }
    }

    /**
     * 转换为 Stream Load 格式
     */
    private static class ToStreamLoadFormat implements MapFunction<String, String> {
        @Override
        public String map(String value) throws Exception {
            JSONObject message = JSON.parseObject(value);
            String op = message.getString("op");
            JSONObject data = message.getJSONObject("data");
            if (data == null) {
                data = new JSONObject();
            }
            data.put("__op", "d".equals(op) ? 1 : 0);
            return data.toJSONString();
        }
    }
}
