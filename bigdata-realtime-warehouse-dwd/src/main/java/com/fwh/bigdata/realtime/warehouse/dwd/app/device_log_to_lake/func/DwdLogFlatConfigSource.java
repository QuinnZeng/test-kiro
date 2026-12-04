package com.fwh.bigdata.realtime.warehouse.dwd.app.device_log_to_lake.func;

import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicDim;
import com.fwh.bigdata.realtime.warehouse.common.bean.dim.DynamicRow;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.ToolUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.util.List;
import java.util.Map;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;
import static com.fwh.bigdata.realtime.warehouse.common.utils.ToolUtils.rowToMap;

/**
 * 日志数据打平配置动态加载 Source
 */
public class DwdLogFlatConfigSource extends RichSourceFunction<DynamicDim> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DwdLogFlatConfigSource.class);

    private final EnvConfig envConfig;
    private final String configTable;
    private final long refreshIntervalMs;
    private volatile boolean running = true;
    private long lastUpdateTs;

    public DwdLogFlatConfigSource(EnvConfig envConfig, String configTable, long refreshIntervalMs) {
        this.envConfig = envConfig;
        this.configTable = configTable;
        this.refreshIntervalMs = refreshIntervalMs;
        this.lastUpdateTs = 0;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void run(SourceContext<DynamicDim> ctx) throws Exception {
        while (running) {
            try {
                String lastUpdateTime = DateUtils.format(lastUpdateTs, defaultFormat);
                String sql = String.format("SELECT * FROM fwh_bigdata.%s WHERE update_time > '%s'", configTable,
                        lastUpdateTime);
                List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig, sql);
                String keyField = "cmd_type";
                long maxTs = 0;
                int rowNum = 0;
                for (JSONObject row : rows) {
                    String key = ToolUtils.buildKey(row, keyField);
                    if (key != null) {
                        DynamicDim dim = new DynamicDim("log_flat_config", key, DynamicRow.of(rowToMap(row)));
                        Map<String, String> data = dim.getRow().getData();
                        String updateTime = data.get("update_time").substring(0, defaultFormat.length());
                        maxTs = Math.max(maxTs, DateUtils.parseInstant(updateTime, defaultFormat).toEpochMilli());
                        ctx.collect(dim);
                        rowNum++;
                    }
                }
                this.lastUpdateTs = Math.max(maxTs, lastUpdateTs);
                LOG.info("加载日志数据打平配置完成, 总配置数: {}",  rowNum);
            } catch (Exception e) {
                LOG.error("加载日志数据打平配置", e);
            }

            long slept = 0;
            while (running && slept < refreshIntervalMs) {
                long chunk = Math.min(1000L, refreshIntervalMs - slept);
                Thread.sleep(chunk);
                slept += chunk;
            }
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

}
