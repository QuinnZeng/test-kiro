package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.IOUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.Mqtt201WithDim;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

/**
 * 处理Lookup生成CDC日志的状态，看是否要抛出异常来触发作业重启
 *
 * @author soren.huang
 */
public class EDispatchLookupFunction extends RichAsyncFunction<Mqtt201WithDim, Mqtt201WithDim> {
    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String db;

    /**
     * 每个 AsyncFunction Subtask 的 JDBC 并发数。
     */
    private final int dbConcurrency;

    private transient HikariDataSource dataSource;
    private transient ExecutorService executorService;

    public EDispatchLookupFunction(EnvConfig envConfig, int dbConcurrency) {
        this.jdbcUrl = envConfig.getStarrocksJdbcUrl();
        this.username = envConfig.getStarrocksUsername();
        this.password = envConfig.getStarrocksPassword();
        this.db = envConfig.getStarrocksDatabase();
        this.dbConcurrency = dbConcurrency;
    }

    @Override
    public void asyncInvoke(Mqtt201WithDim input, ResultFuture<Mqtt201WithDim> resultFuture) throws Exception {
        try {
            CompletableFuture
                    .supplyAsync(() -> queryDatabase(input), executorService)
                    .whenComplete((result, throwable) -> {
                        if (throwable != null) {
                            resultFuture.completeExceptionally(
                                    unwrapException(throwable)
                            );
                        } else {
                            resultFuture.complete(
                                    Collections.singletonList(result)
                            );
                        }
                    });

        } catch (RejectedExecutionException e) {
            /*
             * 正常情况下，AsyncDataStream 的 capacity 会先产生反压，
             * 不应频繁进入这里。
             */
            resultFuture.completeExceptionally(e);
        }
    }

    private Mqtt201WithDim queryDatabase(Mqtt201WithDim input) {
        String gatewayId = input.getGatewayId();
        Long timeStamp = input.getMqtt().getTimeStamp();
        LocalDateTime deviceUtcTime = DateUtils.timeStamp2LocalDateTime(timeStamp, "UTC");
        String utcTime = DateUtils.format(deviceUtcTime, defaultFormat);


        PreparedStatement stmt = null;
        ResultSet rs = null;
        try (Connection conn = dataSource.getConnection()) {
            // 先查询e_dispatch_log
            String eDispatchSql = String.format("SELECT show_work_mode, day_time, flag " +
                    "FROM %s.ods_hes_rds_iot_tou_e_dispatch_log_si " +
                    "WHERE gateway_id = ? AND day_time >= ? AND day_time <= ? ", db);
            stmt = conn.prepareStatement(eDispatchSql);
            stmt.setString(1, gatewayId);
            stmt.setString(2, DateUtils.format(deviceUtcTime.minusDays(5), defaultFormat));
            stmt.setString(3, DateUtils.format(deviceUtcTime.plusDays(5), defaultFormat));

            stmt.setQueryTimeout(8);
            Map<String, String> eDispatch = new HashMap<>();
            rs = stmt.executeQuery();
            List<JSONObject> jos = StarRocksQueryUtils.resultSetToJson(rs);
            for (JSONObject jo : jos) {
                String showWorkMode = jo.getString("show_work_mode");
                String dayTime = jo.getString("day_time").substring(0, defaultFormat.length());
                String flag = jo.getString("flag");
                String key = showWorkMode + ":" + dayTime;
                eDispatch.put(key, flag);
            }
            input.setEDispatch(eDispatch);

            IOUtils.closeQuietly(rs, stmt);

//            // 再查询tou_setting_log
//            String touSettingSql = String.format("SELECT content, create_time " +
//                    "FROM %s.ods_hes_rds_iot_tou_setting_log_si " +
//                    "WHERE gateway_id = ? AND work_mode = 1 AND create_time <= ?" +
//                    "ORDER BY create_time DESC LIMIT 1 ", db);
//            stmt = conn.prepareStatement(touSettingSql);
//            stmt.setString(1, gatewayId);
//            stmt.setString(2, utcTime);
//
//            stmt.setQueryTimeout(8);
//            Map<String, String> touSetting = new HashMap<>();
//            rs = stmt.executeQuery();
//            jos = StarRocksQueryUtils.resultSetToJson(rs);
//            for (JSONObject jo : jos) {
//                String content = jo.getString("content");
//                String createTime = jo.getString("create_time");
//                JSONObject co = JSON.parseObject(content);
//                JSONObject tou = co.getJSONObject("iotTouSetting");
//                String id = tou.containsKey("oldId") && tou.getLong("oldId") != null? tou.getLong("oldId") + "":
//                        tou.getLong("id") + "";
//
//                touSetting.put("gateway_id", gatewayId);
//                touSetting.put("id", id);
//                touSetting.put("create_time", createTime);
////                touSetting.put("oid", tou.getLong("oldId") + "");
////                touSetting.put("nid", tou.getLong("id") + "");
//                touSetting.put("work_mode", tou.getInteger("workMode") + "");
//                touSetting.put("energy_incentives_type", tou.getInteger("energyIncentivesType") + "");
//                touSetting.put("electricity_type", tou.getInteger("electricityType") + "");
//            }
//            input.setTouSetting(touSetting);

        } catch (Exception e) {
            // CompletableFuture 中的异常需要包装为运行时异常
            throw new CompletionException(e);
        } finally {
            IOUtils.closeQuietly(rs, stmt);
        }
        return input;
    }

    @Override
    public void timeout(Mqtt201WithDim input, ResultFuture<Mqtt201WithDim> resultFuture) throws Exception {
        resultFuture.completeExceptionally(
                new RuntimeException("StarRocks Async I/O 总超时，info=" + input));
    }

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        int subtaskIndex = getRuntimeContext().getIndexOfThisSubtask();

        // 每个 AsyncFunction Subtask 创建一个独立连接池
        HikariConfig hikariConfig = getHikariConfig(subtaskIndex);

        dataSource = new HikariDataSource(hikariConfig);

        AtomicInteger threadIndex = new AtomicInteger(0);

        // 每个 Subtask 独立创建线程池
        executorService = new ThreadPoolExecutor(
                dbConcurrency,
                dbConcurrency,
                0L,
                TimeUnit.MILLISECONDS,

                // 有界队列，防止数据库变慢时无限堆积
                new ArrayBlockingQueue<>(dbConcurrency * 2 + 2),

                runnable -> {
                    Thread thread = new Thread(
                            runnable,
                            "tou-jdbc-async-" + subtaskIndex + "-"
                                    + threadIndex.incrementAndGet()
                    );
                    thread.setDaemon(true);
                    return thread;
                },

                // 队列满时拒绝，而不是让 Flink 主线程执行 JDBC 查询
                new ThreadPoolExecutor.AbortPolicy()
        );

    }

    private Throwable unwrapException(Throwable throwable) {
        if (throwable instanceof CompletionException
                && throwable.getCause() != null) {
            return throwable.getCause();
        }

        return throwable;
    }

    @Override
    public void close() throws Exception {
        if (executorService != null) {
            executorService.shutdownNow();
            executorService.awaitTermination(5, TimeUnit.SECONDS);
        }

        if (dataSource != null) {
            dataSource.close();
        }
    }

    private HikariConfig getHikariConfig(int subtaskIndex) {
        HikariConfig hikariConfig = new HikariConfig();
        hikariConfig.setJdbcUrl(jdbcUrl);
        hikariConfig.setUsername(username);
        hikariConfig.setPassword(password);

        hikariConfig.setPoolName("tou-dim-pool-" + subtaskIndex);

        // 最大连接数建议与线程池并发数一致
        hikariConfig.setMaximumPoolSize(dbConcurrency + 1);
        hikariConfig.setMinimumIdle(3);

        // 获取连接最多等待3秒
        hikariConfig.setConnectionTimeout(3000L);

        // 验证连接最多等待1秒
        hikariConfig.setValidationTimeout(1000L);

        // 空闲连接保留1分钟
        hikariConfig.setIdleTimeout(60_000L);

        // 连接最大生命周期
        hikariConfig.setMaxLifetime(30 * 60_000L);
        return hikariConfig;
    }

    private Integer getInteger(ResultSet rs, String columnName) throws SQLException {
        int value = rs.getInt(columnName);
        return rs.wasNull() ? null : value;
    }

    private List<Integer> parseIntegerList(String json) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        return JSON.parseArray(json, Integer.class);
    }

    private List<BigDecimal> parseBigDecimalList(String json) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        return JSON.parseArray(json, BigDecimal.class);
    }

    private List<String> parseStringList(String json) {
        if (json == null || json.isEmpty()) {
            return null;
        }
        return JSON.parseArray(json, String.class);
    }
}
