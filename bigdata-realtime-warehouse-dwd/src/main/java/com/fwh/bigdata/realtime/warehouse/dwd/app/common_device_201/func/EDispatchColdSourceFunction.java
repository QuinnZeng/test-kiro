package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.IOUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.D201JoinEvent;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

import java.io.Serial;
import java.io.Serializable;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;
import static com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils.getConnection;

/**
 * TOU设置日志数据冷启动source
 *
 * @author soren.huang
 */
@SuppressWarnings("deprecation")
public class EDispatchColdSourceFunction extends RichSourceFunction<D201JoinEvent> implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final EnvConfig envConfig;

    private final Integer loadDays;

    private final String startDate;

    private final String endDate;

    private volatile boolean running = true;

    private transient Connection conn;

    public EDispatchColdSourceFunction(EnvConfig envConfig, String startDate, String endDate) {
        this.envConfig = envConfig;
        this.startDate = startDate;
        this.endDate = endDate;
        this.loadDays = 3;
    }

    public EDispatchColdSourceFunction(EnvConfig envConfig, int loadDays) {
        this.envConfig = envConfig;
        this.startDate = null;
        this.endDate = null;
        this.loadDays = loadDays;
    }

    @Override
    public void run(SourceContext<D201JoinEvent> ctx) throws Exception {
        String db = this.envConfig.getStarrocksDatabase();
        LocalDateTime now = LocalDateTime.now();
        // 先查询e_dispatch_log
        String eDispatchSql = String.format("SELECT a.id, a.gateway_id, a.show_work_mode, a.day_time, a.flag, a.update_time " +
                "FROM ( " +
                "    SELECT id, gateway_id, show_work_mode, day_time, flag, update_time " +
                "    FROM %s.ods_hes_rds_iot_tou_e_dispatch_log_si " +
                (StringUtils.isEmpty(startDate)? "    WHERE day_time >= ? ": "    WHERE day_time >= ? AND day_time < ? ") +
                ") AS a " +
                "JOIN %s.dwd_201_repair_device_di AS b " +
                "ON a.gateway_id = b.gateway_id", db, db);
        try (PreparedStatement stmt = conn.prepareStatement(eDispatchSql)) {
            if (StringUtils.isEmpty(startDate)) {
                stmt.setString(1, DateUtils.format(now.minusDays(loadDays), defaultFormat));
            } else {
                stmt.setString(1, startDate + " 00:00:00");
                stmt.setString(2, DateUtils.plus(endDate, 1) + " 00:00:00");
            }
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next() && running) {
                    String id = rs.getString("id");
                    String gatewayId = rs.getString("gateway_id");
                    String showWorkMode = rs.getString("show_work_mode");
                    String dayTime = rs.getString("day_time").substring(0, defaultFormat.length());
                    String updateTime = rs.getString("update_time").substring(0, defaultFormat.length());
                    String flag = rs.getString("flag");
                    Map<String, String> bean = new HashMap<>();
                    bean.put("id", id);
                    bean.put("gateway_id", gatewayId);
                    bean.put("show_work_mode", showWorkMode);
                    bean.put("day_time", dayTime);
                    bean.put("update_time", updateTime);
                    bean.put("flag", flag);
                    collect(ctx, D201JoinEvent.ofEDispatch(bean));
                }
            }
        }
        ctx.collect(D201JoinEvent.endOfEDispatch("end-flag"));
    }

    private void collect(SourceContext<D201JoinEvent> ctx, D201JoinEvent row) {
        synchronized (ctx.getCheckpointLock()) {
            if (running) {
                ctx.collect(row);
            }
        }
    }


    @Override
    public void cancel() {
        running = false;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        conn = getConnection(envConfig);
    }

    @Override
    public void close() throws Exception {
        super.close();
        IOUtils.closeQuietly(conn);
    }
}
