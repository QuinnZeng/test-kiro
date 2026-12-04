package com.fwh.bigdata.realtime.warehouse.dwd.app.vpp_program_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.util.*;

public class DwdStarRocksSinkFunction extends RichSinkFunction<String> implements CheckpointedFunction {

    private static final Logger LOG = LoggerFactory.getLogger(DwdStarRocksSinkFunction.class);

    private static final int BATCH_SIZE = 500;
    private static final long BATCH_INTERVAL_MS = 5_000L;

    private final EnvConfig envConfig;
    private transient Connection connection;
    private final String sinkTable;
    private Set<String> tableColumns;
    private String primaryKey;

    private final List<JSONObject> upsertBuffer = new ArrayList<>();
    private final List<JSONObject> deleteBuffer = new ArrayList<>();
    private long lastFlushTime;

    public DwdStarRocksSinkFunction(EnvConfig envConfig, String sinkTable) {
        this.envConfig = envConfig;
        this.sinkTable = sinkTable;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        connection = DriverManager.getConnection(
                envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
        LOG.info("StarRocks JDBC 连接建立成功, sinkTable={}", sinkTable);
        loadTableSchema();
        lastFlushTime = System.currentTimeMillis();
    }

    private void loadTableSchema() throws SQLException {
        tableColumns = new LinkedHashSet<>();
        String sql = "SELECT COLUMN_NAME, COLUMN_KEY FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, envConfig.getStarrocksDatabase());
            ps.setString(2, sinkTable);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    tableColumns.add(rs.getString("COLUMN_NAME"));
                    if ("PRI".equals(rs.getString("COLUMN_KEY")) && primaryKey == null) {
                        primaryKey = rs.getString("COLUMN_NAME");
                    }
                }
            }
        }
        LOG.info("表 {} 字段加载完成: 字段数={}, 主键={}", sinkTable, tableColumns.size(), primaryKey);
    }

    @Override
    public void invoke(String value, Context context) throws Exception {
        if (value == null || value.isEmpty()) return;
        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        JSONObject filteredData = new JSONObject();
        for (String col : tableColumns) {
            if (data.containsKey(col)) filteredData.put(col, data.get(col));
        }
        if (filteredData.isEmpty()) return;

        if ("d".equals(op)) {
            deleteBuffer.add(filteredData);
        } else {
            upsertBuffer.add(filteredData);
        }

        if (upsertBuffer.size() >= BATCH_SIZE || deleteBuffer.size() >= BATCH_SIZE
                || (System.currentTimeMillis() - lastFlushTime) >= BATCH_INTERVAL_MS) {
            flush();
        }
    }

    private void flush() throws Exception {
        try {
            if (!upsertBuffer.isEmpty()) {
                batchUpsert();
                upsertBuffer.clear();
            }
            if (!deleteBuffer.isEmpty()) {
                batchDelete();
                deleteBuffer.clear();
            }
            lastFlushTime = System.currentTimeMillis();
        } catch (Exception e) {
            LOG.error("批量写入 StarRocks 表 {} 失败: {}", sinkTable, e.getMessage(), e);
            reconnect();
            throw e;
        }
    }

    private void batchUpsert() throws SQLException {
        List<String> colList = new ArrayList<>(tableColumns);
        StringBuilder sql = new StringBuilder();
        sql.append("INSERT INTO `").append(sinkTable).append("` (");
        for (int i = 0; i < colList.size(); i++) {
            if (i > 0) sql.append(",");
            sql.append("`").append(colList.get(i)).append("`");
        }
        sql.append(") VALUES ");
        StringBuilder rowPlaceholder = new StringBuilder("(");
        for (int i = 0; i < colList.size(); i++) {
            if (i > 0) rowPlaceholder.append(",");
            rowPlaceholder.append("?");
        }
        rowPlaceholder.append(")");
        StringJoiner joiner = new StringJoiner(",");
        for (int i = 0; i < upsertBuffer.size(); i++) {
            joiner.add(rowPlaceholder.toString());
        }
        sql.append(joiner);

        LOG.info("批量写入 {} 条数据到表 {}", upsertBuffer.size(), sinkTable);
        try (PreparedStatement ps = connection.prepareStatement(sql.toString())) {
            int paramIndex = 1;
            for (JSONObject row : upsertBuffer) {
                for (String col : colList) {
                    Object val = row.get(col);
                    if (val == null) {
                        ps.setNull(paramIndex++, Types.VARCHAR);
                    } else {
                        ps.setString(paramIndex++, val.toString());
                    }
                }
            }
            int rows = ps.executeUpdate();
            LOG.info("批量写入完成, 影响行数: {}", rows);
        }
    }

    private void batchDelete() throws SQLException {
        String keyField = primaryKey != null ? primaryKey : deleteBuffer.get(0).keySet().iterator().next();
        StringBuilder sql = new StringBuilder();
        sql.append("DELETE FROM `").append(sinkTable).append("` WHERE `").append(keyField).append("` IN (");
        StringJoiner joiner = new StringJoiner(",");
        List<Object> values = new ArrayList<>();
        for (JSONObject row : deleteBuffer) {
            if (row.containsKey(keyField)) {
                joiner.add("?");
                values.add(row.get(keyField));
            }
        }
        if (values.isEmpty()) return;
        sql.append(joiner).append(")");

        LOG.info("批量删除 {} 条数据从表 {}", values.size(), sinkTable);
        try (PreparedStatement ps = connection.prepareStatement(sql.toString())) {
            for (int i = 0; i < values.size(); i++) {
                Object val = values.get(i);
                if (val == null) {
                    ps.setNull(i + 1, Types.VARCHAR);
                } else {
                    ps.setString(i + 1, val.toString());
                }
            }
            ps.executeUpdate();
        }
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception { flush(); }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {}

    @Override
    public void finish() throws Exception { flush(); }

    private void reconnect() {
        try { if (connection != null && !connection.isClosed()) connection.close(); } catch (Exception ignored) {}
        try {
            connection = DriverManager.getConnection(
                    envConfig.getStarrocksJdbcUrl(), envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
            LOG.info("StarRocks JDBC 重连成功");
            loadTableSchema();
        } catch (Exception e) { LOG.error("StarRocks JDBC 重连失败", e); }
    }

    @Override
    public void close() throws Exception {
        try { flush(); } catch (Exception e) { LOG.error("关闭前刷数据失败", e); }
        if (connection != null && !connection.isClosed()) connection.close();
    }
}
