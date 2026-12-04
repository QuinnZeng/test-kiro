package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.IOUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.D201JoinEvent;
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
 * 201数据冷启动source，用于排查问题
 *
 * @author soren.huang
 */
@SuppressWarnings("deprecation")
public class Log201ColdSourceFunction extends RichSourceFunction<String> implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private final EnvConfig envConfig;

    private final String gatewayId;

    private final String startTime;

    private final String endTime;

    private volatile boolean running = true;

    private transient Connection conn;

    public Log201ColdSourceFunction(EnvConfig envConfig, String gatewayId, String startTime, String endTime) {
        this.envConfig = envConfig;
        this.gatewayId = gatewayId;
        this.startTime = startTime;
        this.endTime = endTime;
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        String utcStartTime = DateUtils.plus(startTime.substring(0, 10), -1) + startTime.substring(10);
        String utcEndTime = DateUtils.plus(endTime.substring(0, 10), 1) + endTime.substring(10);
        String sql = "SELECT * FROM ( " +
                "SELECT equip_no,utc_time,device_time,cmd_type,snno,crc,type,len,time_stamp,data_area " +
                " FROM fwh_bigdata.ods_device_protocol_raw_log_si t " +
                "WHERE equip_no = ? AND cmd_type=201 " +
                "AND utc_time >= ? " +
                "AND utc_time < ? " +
                "AND t.device_time >= ? " +
                "AND t.device_time < ? " +
                "UNION ALL " +
                "SELECT gateway_id AS equip_no,utc_time,device_time,cmd_type,snno,crc,type,len,time_stamp,data_area " +
                " FROM fwh_bigdata.ods_device_raw_log_201_from_209_si tt " +
                "WHERE gateway_id = ? " +
                "AND tt.device_time >= ? " +
                "AND tt.device_time < ?) AS a " +
                "ORDER BY device_time LIMIT 10000";
        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, gatewayId);
            stmt.setString(2, utcStartTime);
            stmt.setString(3, utcEndTime);
            stmt.setString(4, startTime);
            stmt.setString(5, endTime);
            stmt.setString(6, gatewayId);
            stmt.setString(7, startTime);
            stmt.setString(8, endTime);
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next() && running) {
                    String equip_no = rs.getString("equip_no");
                    String utc_time = rs.getString("utc_time").substring(0, defaultFormat.length());
                    String device_time = rs.getString("device_time").substring(0, defaultFormat.length());
                    int cmd_type = rs.getInt("cmd_type");
                    int snno = rs.getInt("snno");
                    String crc = rs.getString("crc");
                    int type = rs.getInt("type");
                    long time_stamp = rs.getLong("time_stamp");
                    int len = rs.getInt("len");
                    String data_area = rs.getString("data_area");
                    Map<String, Object> bean = new HashMap<>();
                    bean.put("equipNo", equip_no);
                    bean.put("utcTime", utc_time);
                    bean.put("deviceTime", device_time);
                    bean.put("cmdType", cmd_type);
                    bean.put("snno", snno);
                    bean.put("crc", crc);
                    bean.put("type", type);
                    bean.put("len", len);
                    bean.put("timeStamp", time_stamp);
                    bean.put("dataArea", data_area);
                    collect(ctx, JSON.toJSONString(bean));
                }
            }
        }
    }

    private void collect(SourceContext<String> ctx, String row) {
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
