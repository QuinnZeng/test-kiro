package com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils;
import com.fwh.bigdata.realtime.warehouse.common.utils.Ops;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.LookupResult;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.UserRunTimeTSDTO;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.bean.UserRuntimeRowKind;
import com.fwh.bigdata.realtime.warehouse.dwd.app.common_device_201.util.Biz201Utils;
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static com.fwh.bigdata.realtime.warehouse.common.utils.DateUtils.defaultFormat;

/**
 * 异步Lookup方式补充before部分，生成CDC日志
 *
 * @author soren.huang
 */
public class UserRuntimeCdcLookupFunction extends RichAsyncFunction<UserRuntimeRowKind, LookupResult> {

    /**
     * 明细表仅保留最近 31 天数据，超过 28 天的历史数据需查 S3 Table 归档表（即库名.表名前加 s3tables_catalog）。
     */
    private static final int ARCHIVE_THRESHOLD_DAYS = 28;
    private static final String ARCHIVE_CATALOG = "s3tables_catalog";

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String db;
    private final String table;

    /**
     * 每个 AsyncFunction Subtask 的 JDBC 并发数。
     */
    private final int dbConcurrency;

    private transient HikariDataSource dataSource;
    private transient ExecutorService executorService;

    public UserRuntimeCdcLookupFunction(EnvConfig envConfig, int dbConcurrency, String table) {
        this.jdbcUrl = envConfig.getStarrocksJdbcUrl();
        this.username = envConfig.getStarrocksUsername();
        this.password = envConfig.getStarrocksPassword();
        this.db = envConfig.getStarrocksDatabase();
        this.table = table;
        this.dbConcurrency = dbConcurrency;
    }

    @Override
    public void asyncInvoke(UserRuntimeRowKind input, ResultFuture<LookupResult> resultFuture) throws Exception {
        if (!input.isLookupRequired()) {
            String cdcJson = buildCdcJson(input.getData(), input.getOld(), input.getOp());
            resultFuture.complete(Collections.singleton(LookupResult.success(cdcJson)));
            return;
        }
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

    private LookupResult queryDatabase(UserRuntimeRowKind input) {
        UserRunTimeTSDTO data = input.getData();
        String pk = data.getGatewayId() + "_" + DateUtils.format(data.getDeviceTime(), defaultFormat);

        // 明细表仅保留最近31天数据，超过28天的历史数据需改查S3 Table归档表
        boolean isArchived = data.getDeviceTime() != null
                && data.getDeviceTime().isBefore(java.time.LocalDateTime.now().minusDays(ARCHIVE_THRESHOLD_DAYS));
        String fromTable = isArchived ? ARCHIVE_CATALOG + "." + db + "." + table : db + "." + table;

        String sql = String.format("SELECT * FROM %s " +
                "WHERE gateway_id = ? AND device_time = ? ORDER BY log_version DESC NULLS LAST ", fromTable);
        try (
                Connection connection = dataSource.getConnection();
                PreparedStatement statement =
                        connection.prepareStatement(sql)
        ) {
            statement.setString(1, data.getGatewayId());
            statement.setString(2, DateUtils.format(data.getDeviceTime(), defaultFormat));

            /*
             * JDBC 查询自身的超时。
             * 单位是秒，建议小于 AsyncDataStream 的总超时时间。
             */
            statement.setQueryTimeout(5);

            List<UserRunTimeTSDTO> list = new ArrayList<>();
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    UserRunTimeTSDTO old = new UserRunTimeTSDTO();
                    old.setGatewayId(resultSet.getString("gateway_id"));
                    old.setUtcTime(resultSet.getString("utc_time"));
                    old.setTimeStamp(resultSet.getObject("time_stamp") != null ? resultSet.getLong("time_stamp") : null);
                    old.setLogVersion(Ops.of(getInteger(resultSet, "log_version"), 1));
                    old.setZoneInfo(resultSet.getString("zone_info"));
//                    old.setDt(resultSet.getString("dt"));
                    old.setSlotIndex(getInteger(resultSet, "slot_index"));
                    old.setCmdType(getInteger(resultSet, "cmd_type"));
                    old.setIsRepaired(getInteger(resultSet, "is_repaired"));
                    // 从JDBC读到的是UTC时间，需结合zoneInfo转为设备本地时间
                    if (resultSet.getTimestamp("device_time") != null) {
                        java.time.LocalDateTime utcDateTime = resultSet.getTimestamp("device_time").toLocalDateTime();
                        String zone = old.getZoneInfo();
                        if (zone != null && !zone.isEmpty()) {
                            java.time.ZonedDateTime utcZoned = utcDateTime.atZone(java.time.ZoneOffset.UTC);
                            java.time.ZonedDateTime localZoned = utcZoned.withZoneSameInstant(java.time.ZoneId.of(zone));
                            old.setDeviceTime(localZoned.toLocalDateTime());
                        } else {
                            old.setDeviceTime(utcDateTime);
                        }
                    }
                    if (resultSet.getTimestamp("process_time") != null) {
                        old.setProcessTime(resultSet.getTimestamp("process_time").toLocalDateTime());
                    }
                    old.setMode(getInteger(resultSet, "mode"));
                    old.setName(resultSet.getString("name"));
                    old.setMainSW(parseIntegerList(resultSet.getString("main_sw")));
                    old.setElecnetState(getInteger(resultSet, "elecnet_state"));
                    old.setKwhSun(resultSet.getBigDecimal("kwh_sun"));
                    old.setKwhGen(resultSet.getBigDecimal("kwh_gen"));
                    old.setKwhUtiIn(resultSet.getBigDecimal("kwh_uti_in"));
                    old.setKwhUtiOut(resultSet.getBigDecimal("kwh_uti_out"));
                    old.setKwhFhpChg(resultSet.getBigDecimal("kwh_fhp_chg"));
                    old.setKwhFhpDi(resultSet.getBigDecimal("kwh_fhp_di"));
                    old.setKwhLoad(resultSet.getBigDecimal("kwh_load"));
                    old.setKwhGridLoad(resultSet.getBigDecimal("kwh_grid_load"));
                    old.setKwhSolarLoad(resultSet.getBigDecimal("kwh_solar_load"));
                    old.setKwhFhpLoad(resultSet.getBigDecimal("kwh_fhp_load"));
                    old.setKwhV2l(resultSet.getBigDecimal("kwh_v2l"));
                    old.setKwhV2lToFhp(resultSet.getBigDecimal("kwh_v2l_to_fhp"));
                    old.setKwhGenLoad(resultSet.getBigDecimal("kwh_gen_load"));
                    old.setGridChBat(resultSet.getBigDecimal("grid_ch_bat"));
                    old.setBatOutGrid(resultSet.getBigDecimal("bat_out_grid"));
                    old.setGenChBat(resultSet.getBigDecimal("gen_ch_bat"));
                    old.setSoChBat(resultSet.getBigDecimal("so_ch_bat"));
                    old.setSoOutGrid(resultSet.getBigDecimal("so_out_grid"));
                    old.setPSun(resultSet.getBigDecimal("p_sun"));
                    old.setPGen(resultSet.getBigDecimal("p_gen"));
                    old.setPUti(resultSet.getBigDecimal("p_uti"));
                    old.setPFhp(resultSet.getBigDecimal("p_fhp"));
                    old.setPLoad(resultSet.getBigDecimal("p_load"));
                    old.setSoc(resultSet.getBigDecimal("soc"));
                    old.setKwhTotal(resultSet.getBigDecimal("kwh_total"));
                    old.setRunStatus(getInteger(resultSet, "run_status"));
                    old.setProtocolVer(resultSet.getString("protocol_ver"));
                    old.setProximalSolarWh(resultSet.getBigDecimal("proximal_solar_wh"));
                    old.setMpptWh(resultSet.getBigDecimal("mppt_wh"));
                    old.setRemoteSolar1Wh(resultSet.getBigDecimal("remote_solar1_wh"));
                    old.setRemoteSolar2Wh(resultSet.getBigDecimal("remote_solar2_wh"));
                    old.setRemoteSolar3Wh(resultSet.getBigDecimal("remote_solar3_wh"));
                    old.setMeterkitPvWh(resultSet.getBigDecimal("meterkit_pv_wh"));
                    old.setSecondaryPvWh(resultSet.getBigDecimal("secondary_pv_wh"));
                    old.setMPanPv1Wh(resultSet.getBigDecimal("m_pan_pv1_wh"));
                    old.setMPanPv2Wh(resultSet.getBigDecimal("m_pan_pv2_wh"));
                    old.setEvPower(resultSet.getBigDecimal("ev_power"));
                    old.setAcPower(resultSet.getBigDecimal("ac_power"));
                    old.setAggAcPvPower(resultSet.getBigDecimal("agg_ac_pv_power"));
                    old.setPeStat(parseIntegerList(resultSet.getString("pe_stat")));
                    old.setBmsWork(parseIntegerList(resultSet.getString("bms_work")));
                    old.setKwhV2lToHome(resultSet.getBigDecimal("kwh_v2l_to_home"));
                    old.setElectricityType(getInteger(resultSet, "electricity_type"));
                    old.setGridRelay2(getInteger(resultSet, "grid_relay2"));
                    old.setPvRelay2(getInteger(resultSet, "pv_relay2"));
                    old.setBlackStartRelay(getInteger(resultSet, "black_start_relay"));
                    old.setGenVoltage(getInteger(resultSet, "gen_voltage"));
                    old.setGridPhaseConSet(getInteger(resultSet, "grid_phase_con_set"));
                    old.setReportType(getInteger(resultSet, "report_type"));
                    old.setInfiStatus(parseIntegerList(resultSet.getString("infi_status")));
                    old.setFhpSn(parseStringList(resultSet.getString("fhp_sn")));
                    old.setKwhIqLoad1(parseBigDecimalList(resultSet.getString("kwh_iq_load1")));
                    old.setMpptAllPower(resultSet.getBigDecimal("mppt_all_power"));
                    old.setMpptActPower(parseBigDecimalList(resultSet.getString("mppt_act_power")));
                    old.setMpptSta(parseIntegerList(resultSet.getString("mppt_sta")));
                    old.settAmb(resultSet.getBigDecimal("t_amb"));
                    old.setProLoad(parseIntegerList(resultSet.getString("pro_load")));
                    old.setDoStatus(parseIntegerList(resultSet.getString("do_status")));
                    old.setBmsHeatState(parseIntegerList(resultSet.getString("bms_heat_state")));
                    old.setDi(parseIntegerList(resultSet.getString("di")));
                    old.setSignal(getInteger(resultSet, "signal"));
                    old.setSlaverStat(getInteger(resultSet, "slaver_stat"));
                    old.setSolarSupply(resultSet.getBigDecimal("solar_supply"));
                    old.setPUse(resultSet.getBigDecimal("p_use"));
                    old.setFhpSoc(parseBigDecimalList(resultSet.getString("fhp_soc")));
                    old.setFhpPower(parseBigDecimalList(resultSet.getString("fhp_power")));
                    old.setGenEn(getInteger(resultSet, "gen_en"));
                    old.setGenStat(getInteger(resultSet, "gen_stat"));
                    old.setWifiSignal(getInteger(resultSet, "wifi_signal"));
                    old.setConnType(getInteger(resultSet, "conn_type"));
                    old.setSolarPower(getInteger(resultSet, "solar_power"));
                    old.setDspNemPvPower(getInteger(resultSet, "dsp_nem_pv_power"));
                    old.setRemoteSolar1Power(getInteger(resultSet, "remote_solar1_power"));
                    old.setRemoteSolar2Power(getInteger(resultSet, "remote_solar2_power"));
                    old.setRemoteSolarEn(getInteger(resultSet, "remote_solar_en"));
                    old.setSinHTemp(resultSet.getBigDecimal("sin_h_temp"));
                    old.setSinLTemp(resultSet.getBigDecimal("sin_l_temp"));
                    old.setThreePhasePvPower(getInteger(resultSet, "three_phase_pv_power"));
                    old.setBfpvApboxRelay(getInteger(resultSet, "bfpv_apbox_relay"));
                    old.setOffGridReason(getInteger(resultSet, "off_grid_reason"));
                    old.setV2lModeEnable(getInteger(resultSet, "v2l_mode_enable"));
                    old.setV2lRunState(getInteger(resultSet, "v2l_run_state"));
                    old.setApbox20Pv(resultSet.getString("apbox20_pv"));
                    old.setmPanPv1Power(resultSet.getBigDecimal("m_pan_pv1_power"));
                    old.setmPanPv2Power(resultSet.getBigDecimal("m_pan_pv2_power"));
                    old.setKwhIqLoadGen(resultSet.getBigDecimal("kwh_iq_load_gen"));
                    old.setCsipAuxMdLinkStatus(getInteger(resultSet, "csip_aux_md_link_status"));

                    old.setMpptEngyArry(resultSet.getString("mppt_engy_arry"));
                    old.setAhubRelaySta(resultSet.getString("ahub_relay_sta"));
                    old.setBatHeatPwr(resultSet.getBigDecimal("bat_heat_pwr"));
                    old.setBatHeatEngy(resultSet.getBigDecimal("bat_heat_engy"));
                    old.setFhpActPwr(resultSet.getBigDecimal("fhp_act_pwr"));
                    old.setFhpActChEngy(resultSet.getBigDecimal("fhp_act_ch_engy"));
                    old.setFhpActDischEngy(resultSet.getBigDecimal("fhp_act_disch_engy"));
                    old.setBpsRunStatus(getInteger(resultSet, "bps_run_status"));

                    list.add(old);
                }
            }
            if (list.isEmpty()) {// 没有查到对应记录，重试
                String cdcJson = buildCdcJson(data, null, "u");
                return LookupResult.retryable(String.format("StarRocks 中不存在记录(pk=%s)，expectedVersion=%d", pk, data.getLogVersion() - 1),
                        cdcJson);
            } else {
                UserRunTimeTSDTO newData = data;
                UserRunTimeTSDTO old = list.get(0);
                // 如果是在修复后面的点位，需要用old对象来补充缺失的字段数据
                if (input.isPointAfter()) {
                    newData = Biz201Utils.copyFromOld(data, old);
                }
                String cdcJson = buildCdcJson(newData, old, "u");
                return LookupResult.success(cdcJson);
            }
        } catch (Exception e) {
            // CompletableFuture 中的异常需要包装为运行时异常
            throw new CompletionException(e);
        }
    }

    private String buildCdcJson(UserRunTimeTSDTO data, UserRunTimeTSDTO old, String op) {
        // 在生成cdc json字符串之前，将apbox20Pv字段从字符串转为json对象
        if (data != null) {
            if (data.getApbox20Pv() != null) {
                String strApBox20Pv = data.getApbox20Pv().toString();
                data.setApbox20Pv(JSONObject.parse(strApBox20Pv));
            }
            if (data.getMpptEngyArry() != null) {
                String json = data.getMpptEngyArry().toString();
                data.setMpptEngyArry(JSONObject.parse(json));
            }
            if (data.getAhubRelaySta() != null) {
                String json = data.getAhubRelaySta().toString();
                data.setAhubRelaySta(JSONObject.parse(json));
            }
        }
        if (old != null) {
            if (old.getApbox20Pv() != null) {
                String strApBox20Pv = old.getApbox20Pv().toString();
                old.setApbox20Pv(JSONObject.parse(strApBox20Pv));
            }
            if (old.getMpptEngyArry() != null) {
                String json = old.getMpptEngyArry().toString();
                old.setMpptEngyArry(JSONObject.parse(json));
            }
            if (old.getAhubRelaySta() != null) {
                String json = old.getAhubRelaySta().toString();
                old.setAhubRelaySta(JSONObject.parse(json));
            }
        }

        JSONObject jo = new JSONObject();
        jo.put("op", op);
        jo.put("before", old);
        jo.put("after", data);
        return JSON.toJSONString(jo);
    }

    @Override
    public void timeout(UserRuntimeRowKind input, ResultFuture<LookupResult> resultFuture) throws Exception {
        UserRunTimeTSDTO data = input.getData();
        String pk = data.getGatewayId() + "_" + DateUtils.format(data.getDeviceTime(), defaultFormat);
        resultFuture.completeExceptionally(
                new RuntimeException("StarRocks Async I/O 总超时，info=" + pk));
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
                            "jdbc-async-" + subtaskIndex + "-"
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

        hikariConfig.setPoolName("device-dim-pool-" + subtaskIndex);

        // 驱动层兜底超时（毫秒）：socketTimeout 略大于 setQueryTimeout(5s)，避免 KILL QUERY 不生效时一直挂起
        hikariConfig.addDataSourceProperty("connectTimeout", "3000");
        hikariConfig.addDataSourceProperty("socketTimeout", "8000");

        // 最大连接数建议与线程池并发数一致
        hikariConfig.setMaximumPoolSize(dbConcurrency + 1);
        hikariConfig.setMinimumIdle(1);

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
