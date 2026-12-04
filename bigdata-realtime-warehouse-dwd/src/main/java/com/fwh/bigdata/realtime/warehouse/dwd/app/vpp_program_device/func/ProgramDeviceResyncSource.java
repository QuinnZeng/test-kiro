package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * DWD Program Device 定时校正源。
 * <p>
 * 定期在 StarRocks 侧比对「ODS 按 rn=1 算出的正确结果」与「DWD 结果表当前内容」，
 * 对不一致的 gateway 发出 resync 消息，由 {@link DwdProgramDeviceTop1Filter}
 * 重建状态并重新下发。
 *
 * <h3>为什么需要这一层</h3>
 * Top1 算子本身是幂等的，但它依赖「消息完整到达」这个前提。一旦上游丢消息
 * （Kafka 写入失败、binlog 空洞、全量快照未回灌 Kafka 等），算子无从知晓。
 * 定时校正不依赖任何消息流，直接以 ODS 表为准做比对，是最后一道防线。
 *
 * <h3>与只改结果表的区别</h3>
 * 这里发出的 resync 消息会流经 Top1 算子，<b>连同算子状态一起修正</b>。
 * 如果只在 StarRocks 里 UPDATE 结果表，下一条 CDC 消息又会把错误状态写回去。
 *
 * <h3>输出格式</h3>
 * <pre>
 * {"op":"resync",
 *  "data":{"gateway_id":"..."},
 *  "rows":[{"id":"101","enroll_commit_time":"2026-11-03 17:39:29"}, ...]}
 * </pre>
 * rows 为空数组表示该 gateway 在 ODS 已无任何行，下游会下发删除。
 */
@SuppressWarnings("deprecation")
public class ProgramDeviceResyncSource extends RichSourceFunction<String> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ProgramDeviceResyncSource.class);

    private static final String SOURCE_TABLE = "ods_hes_rds_program_device_unify_si";

    /** 单轮最多校正的 gateway 数，防止异常情况下打爆下游 */
    private static final int MAX_GATEWAYS_PER_ROUND = 5000;
    /** 批量查询行集合时的分批大小 */
    private static final int FETCH_BATCH_SIZE = 500;

    private final EnvConfig envConfig;
    private final String sinkTable;
    private final long intervalMs;
    /** 首轮延迟，给作业冷启动留出追数时间 */
    private final long initialDelayMs;
    /** 首轮是否全量回灌（不比对，直接下发所有 gateway） */
    private final boolean fullResyncOnStart;

    private volatile boolean running = true;

    public ProgramDeviceResyncSource(EnvConfig envConfig, String sinkTable,
                                     long intervalMs, long initialDelayMs,
                                     boolean fullResyncOnStart) {
        this.envConfig = envConfig;
        this.sinkTable = sinkTable;
        this.intervalMs = intervalMs;
        this.initialDelayMs = initialDelayMs;
        this.fullResyncOnStart = fullResyncOnStart;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        sleepInterruptibly(initialDelayMs);

        boolean full = fullResyncOnStart;
        while (running) {
            long start = System.currentTimeMillis();
            try {
                int corrected = runOnce(ctx, full);
                LOG.info("{}完成: 下发 {} 个 gateway, 耗时 {} ms",
                        full ? "首轮全量回灌" : "定时校正",
                        corrected, System.currentTimeMillis() - start);
                full = false;
            } catch (Exception e) {
                LOG.error("{}执行失败，本轮跳过", full ? "首轮全量回灌" : "定时校正", e);
                // 全量回灌失败不降级为增量：下一轮重试，否则下游永远补不齐
            }
            sleepInterruptibly(intervalMs);
        }
    }

    /**
     * 执行一轮校正。
     *
     * @param full true 时不做比对，直接下发 ODS 里的全部 gateway
     * @return 本轮发出 resync 的 gateway 数
     */
    private int runOnce(SourceContext<String> ctx, boolean full) {
        List<String> diffGateways = full ? findAllGateways() : findDiffGateways();
        if (diffGateways.isEmpty()) {
            return 0;
        }

        if (full) {
            LOG.warn("首轮全量回灌: 下发 {} 个 gateway，用于重建下游聚合状态", diffGateways.size());
        } else if (diffGateways.size() > MAX_GATEWAYS_PER_ROUND) {
            LOG.warn("检测到 {} 个不一致 gateway，超过单轮上限 {}，本轮只处理前 {} 个",
                    diffGateways.size(), MAX_GATEWAYS_PER_ROUND, MAX_GATEWAYS_PER_ROUND);
            diffGateways = diffGateways.subList(0, MAX_GATEWAYS_PER_ROUND);
        } else {
            LOG.warn("检测到 {} 个 gateway 的 DWD 结果与 ODS 不一致，开始校正", diffGateways.size());
        }

        // gateway_id -> 该网关在 ODS 的全部行（排序键）
        Map<String, JSONArray> rowsByGateway = fetchRows(diffGateways);

        int count = 0;
        for (String gatewayId : diffGateways) {
            JSONArray rows = rowsByGateway.get(gatewayId);
            if (rows == null) {
                // ODS 已无该网关的任何行 → 空数组，下游下发删除
                rows = new JSONArray();
            }

            JSONObject data = new JSONObject();
            data.put("gateway_id", gatewayId);

            JSONObject msg = new JSONObject();
            msg.put("op", "resync");
            msg.put("data", data);
            msg.put("rows", rows);

            synchronized (ctx.getCheckpointLock()) {
                ctx.collect(msg.toJSONString());
            }
            count++;
        }
        return count;
    }

    /**
     * 取出 ODS 里的全部 gateway_id，用于首轮全量回灌。
     * <p>
     * 下游 DWS 的 distinct 集合只存在于 Flink state 中，重启后只有被消息触达的
     * 分组才会被重算；没有 CDC 活动的分组会保留重启前的旧值。全量回灌让每个
     * 分组都被触达一次，配合 DWS 侧的冷启动播种，一轮即可重建整张汇总表。
     */
    private List<String> findAllGateways() {
        String sql = "SELECT DISTINCT gateway_id FROM " + SOURCE_TABLE
                + " WHERE gateway_id IS NOT NULL AND gateway_id <> ''";
        List<String> result = new ArrayList<>();
        for (JSONObject row : StarRocksQueryUtils.executeQuery(envConfig, sql)) {
            String gatewayId = row.getString("gateway_id");
            if (gatewayId != null && !gatewayId.isEmpty()) {
                result.add(gatewayId);
            }
        }
        return result;
    }

    /**
     * 找出 DWD 结果表与 ODS rn=1 结果不一致的 gateway_id。
     * <p>
     * 比对三个关键字段：来源行主键 id、参与状态、注册提交时间。这三者一致即认为
     * 选中的是同一行且内容已同步；维表字段的新鲜度由另外的机制保证。
     * <p>
     * 以 ODS 为驱动表做 LEFT JOIN，只覆盖「ODS 变了但 DWD 没跟上」这一个方向，
     * 包括 DWD 完全没有该网关（{@code d.gateway_id IS NULL}）的情况。
     * 唯一不覆盖的场景是某网关在 ODS 的所有行都已删除、而 DWD 仍留有残行——
     * 这类需要 FULL OUTER JOIN 才能发现，当前按低概率事件取舍掉了。
     */
    private List<String> findDiffGateways() {
        String sql =
                "SELECT s.gateway_id AS gateway_id "
              + "FROM ( "
              + "    SELECT gateway_id, id, enroll_commit_time, program_attending_status "
              + "    FROM ( "
              + "        SELECT t.gateway_id, t.id, t.enroll_commit_time, t.program_attending_status, "
              + "               ROW_NUMBER() OVER (PARTITION BY t.gateway_id "
              + "                                  ORDER BY t.enroll_commit_time DESC, t.id DESC) AS rn "
              + "        FROM " + SOURCE_TABLE + " t "
              + "        WHERE t.gateway_id IS NOT NULL AND t.gateway_id <> '' "
              + "    ) x WHERE x.rn = 1 "
              + ") s "
              + "LEFT JOIN ( "
              + "    SELECT gateway_id, id, enroll_commit_time, program_attending_status "
              + "    FROM " + sinkTable + " "
              + ") d ON s.gateway_id = d.gateway_id "
              + "WHERE d.gateway_id IS NULL "
              + "   OR COALESCE(CAST(s.id AS STRING), '') "
              + "      <> COALESCE(CAST(d.id AS STRING), '') "
              + "   OR COALESCE(CAST(s.program_attending_status AS STRING), '') "
              + "      <> COALESCE(CAST(d.program_attending_status AS STRING), '') "
              + "   OR COALESCE(CAST(s.enroll_commit_time AS STRING), '') "
              + "      <> COALESCE(CAST(d.enroll_commit_time AS STRING), '')";

        List<String> result = new ArrayList<>();
        List<JSONObject> rows = StarRocksQueryUtils.executeQuery(envConfig, sql);
        for (JSONObject row : rows) {
            String gatewayId = row.getString("gateway_id");
            if (gatewayId != null && !gatewayId.isEmpty()) {
                result.add(gatewayId);
            }
        }
        return result;
    }

    /**
     * 批量取出这些 gateway 在 ODS 的全部行（只取排序键）。
     */
    private Map<String, JSONArray> fetchRows(List<String> gatewayIds) {
        Map<String, JSONArray> result = new LinkedHashMap<>();

        for (int from = 0; from < gatewayIds.size(); from += FETCH_BATCH_SIZE) {
            int to = Math.min(from + FETCH_BATCH_SIZE, gatewayIds.size());
            List<String> batch = gatewayIds.subList(from, to);

            StringBuilder placeholders = new StringBuilder();
            for (int i = 0; i < batch.size(); i++) {
                if (i > 0) placeholders.append(',');
                placeholders.append('?');
            }

            String sql = "SELECT gateway_id, id, enroll_commit_time FROM " + SOURCE_TABLE
                    + " WHERE id IS NOT NULL AND gateway_id IN (" + placeholders + ")";

            List<JSONObject> rows = StarRocksQueryUtils.executeQuery(
                    envConfig, sql, batch.toArray());

            for (JSONObject row : rows) {
                String gatewayId = row.getString("gateway_id");
                String id = row.getString("id");
                if (gatewayId == null || gatewayId.isEmpty() || id == null || id.isEmpty()) continue;

                JSONObject item = new JSONObject();
                item.put("id", id);
                item.put("enroll_commit_time", row.getString("enroll_commit_time"));

                result.computeIfAbsent(gatewayId, k -> new JSONArray()).add(item);
            }
        }
        return result;
    }

    private void sleepInterruptibly(long totalMs) throws InterruptedException {
        long slept = 0;
        while (running && slept < totalMs) {
            long chunk = Math.min(1000L, totalMs - slept);
            Thread.sleep(chunk);
            slept += chunk;
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

    @Override
    public void close() throws Exception {
        running = false;
        super.close();
    }
}
