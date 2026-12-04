package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.base.BaseFlinkApp;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkKafkaConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.FlinkStarRocksConnectorUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_tob.func.TenantTransformFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 层租户明细宽表作业
 * <p>
 * 消费 Kafka topic: bigdata_ods_master (source_name = authorization.tenant)
 * 转换后输出到 bigdata_dwd_master (source_name = fwh_bigdata.dwd_auth_tenant_detail_si)
 * <p>
 * <h3>数据流</h3>
 * <pre>
 * Kafka: bigdata_ods_master (Header过滤: source_name = authorization.tenant)
 *   → 计算派生字段:
 *     - tenant_type_desc (租户类型描述)
 *     - full_address (完整地址)
 *     - certification_status_desc (认证状态描述)
 *     - status_desc (状态描述)
 *   → 写入 StarRocks: dwd_auth_tenant_detail_si
 *   → 写入 Kafka: bigdata_dwd_master (Header: source_name = fwh_bigdata.dwd_auth_tenant_detail_si)
 * </pre>
 * <p>
 * <h3>特点</h3>
 * <ul>
 *   <li>无 JOIN 操作，纯 ETL 转换作业</li>
 *   <li>计算多个派生字段</li>
 *   <li>支持 upsert + delete 操作</li>
 * </ul>
 * <p>
 * StarRocks 写入方式：Stream Load（通过 __op 列支持 upsert + delete）
 * <p>
 * 消费者组：dwd_auth_tenant_detail_group_0000001
 */
public class DwdAuthTenantDetailJob extends BaseFlinkApp {

    private static final Logger LOG = LoggerFactory.getLogger(DwdAuthTenantDetailJob.class);

    /** 主流消费者组 */
    private static final String GROUP_ID = "dwd_auth_tenant_detail_group_0000001";

    /** ODS 层数据源名称 (Header 中的 source_name) */
    private static final String ODS_SOURCE_TENANT = "authorization.tenant";

    public static void main(String[] args) throws Exception {
        new DwdAuthTenantDetailJob().start("DWD-Auth-Tenant-Detail", args);
    }

    @Override
    protected void handle(StreamExecutionEnvironment env, EnvConfig envConfig, String[] args) throws Exception {
        // 从配置文件读取表名
        String sinkTable = envConfig.getStr("starrocks.sink.table", "dwd_auth_tenant_detail_si");

        LOG.info("Starting DWD Auth Tenant Detail Job");
        LOG.info("ODS Source (main): {}", ODS_SOURCE_TENANT);
        LOG.info("Sink table: {}", sinkTable);

        // ========== 1. 创建 Kafka Source (从统一 ODS Master topic 消费，通过 Header 过滤) ==========
        LOG.info("Creating Kafka Source, groupId={}", GROUP_ID);
        DataStreamSource<String> sourceStream = env.fromSource(
                FlinkKafkaConnectorUtils.getLayeredKafkaSourceWithHeaderFilter(
                        envConfig,
                        FlinkKafkaConnectorUtils.TOPIC_ODS_MASTER,
                        FlinkKafkaConnectorUtils.LAYER_ODS,
                        GROUP_ID,
                        ODS_SOURCE_TENANT),
                WatermarkStrategy.noWatermarks(),
                "Kafka-ODS-Tenant-Main");

        // ========== 2. 数据转换（计算派生字段） ==========
        SingleOutputStreamOperator<String> transformedStream = sourceStream
                .map(new TenantTransformFunction())
                .filter(value -> value != null)
                .name("DWD-Transform-AuthTenantDetail");

        // ========== 3. 写入 StarRocks (Stream Load with delete support) ==========
        toStreamLoadSink(transformedStream, envConfig, sinkTable);

        // ========== 4. 写入 Kafka 统一 DWD Master topic (带 Header) ==========
        transformedStream.sinkTo(FlinkKafkaConnectorUtils.getIamKafkaSinkWithHeaderForMaster(envConfig, sinkTable))
                .name("Kafka-DWD-WithHeader-" + sinkTable);

        LOG.info("DWD Auth Tenant Detail Job configured successfully");
    }

    /**
     * 将转换后的 {"op":"c/u/d", "data":{...}} 格式数据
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
