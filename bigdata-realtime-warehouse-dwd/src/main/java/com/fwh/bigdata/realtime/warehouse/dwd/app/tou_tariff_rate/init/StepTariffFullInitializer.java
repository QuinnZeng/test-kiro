package com.fwh.bigdata.realtime.warehouse.dwd.app.tou_tariff_rate.init;

import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;

/**
 * 阶梯电价全量初始化器。
 * <p>
 * 在 DwdTouTariffRateJob 启动时执行一次全量初始化：
 * 直接在 StarRocks 内部执行 INSERT INTO ... SELECT，
 * 从 ODS 表关联计算后写入 dim_device_step_tariff_price_rate_hi。
 * <p>
 * 无需 Java 层处理，SQL 在 StarRocks 内部完成所有计算。
 */
public class StepTariffFullInitializer {

    private static final Logger LOG = LoggerFactory.getLogger(StepTariffFullInitializer.class);

    private final EnvConfig envConfig;
    private final String sinkTable;

    public StepTariffFullInitializer(EnvConfig envConfig, String sinkTable) {
        this.envConfig = envConfig;
        this.sinkTable = sinkTable;
    }

    /**
     * 执行全量初始化，同步阻塞直到完成。
     * 直接在 StarRocks 内部通过 INSERT INTO ... SELECT 完成，无需 Java 层中转。
     */
    public void run() {
        LOG.info("开始阶梯电价全量初始化，目标表: {}", sinkTable);
        long startTime = System.currentTimeMillis();

        String initSql = "INSERT INTO " + sinkTable
                + " (gateway_id, ranking, month, day_type, template_id, strategy_id,"
                + "  dimension, demand_unit, baseline_wh, sell_rate, buy_rate,"
                + "  percent_start, percent_end, wh_start, wh_end)"
                + " SELECT"
                + "   t1.gateway_id,"
                + "   CAST(COALESCE(t3.ranking, 0) AS VARCHAR) AS ranking,"
                + "   t2.month,"
                + "   CAST(t2.day_type AS VARCHAR) AS day_type,"
                + "   t3.template_id,"
                + "   t3.strategy_id,"
                + "   t3.dimension,"
                + "   t3.demand_unit,"
                + "   t3.baseline_wh,"
                + "   t3.sell_rate,"
                + "   t3.buy_rate,"
                + "   t3.percent_start,"
                + "   t3.percent_end,"
                + "   t3.wh_start,"
                + "   t3.wh_end"
                + " FROM ("
                + "   SELECT tb2.*"
                + "   FROM ("
                + "     SELECT gateway_id,"
                + "       CASE WHEN runing_mode > 1024 THEN runing_mode END AS iot_id,"
                + "       CASE WHEN runing_mode <= 1024 THEN"
                + "         CASE WHEN runing_mode = 1 THEN 3"
                + "              WHEN runing_mode = 2 THEN 2"
                + "              WHEN runing_mode = 3 THEN 1"
                + "              ELSE 1 END"
                + "       END AS workmode"
                + "     FROM ods_hes_rds_iot_gateway_property_mode_si"
                + "   ) tb1"
                + "   LEFT JOIN ods_hes_rds_iot_tou_setting_si tb2"
                + "     ON tb1.gateway_id = tb2.gateway_id"
                + "     AND (tb1.iot_id = tb2.id OR tb1.workmode = tb2.work_mode)"
                + "   WHERE tb2.gateway_id IS NOT NULL"
                + "     AND tb2.template_from_type != 0"
                + "     AND tb2.electricity_type = 2"
                + " ) t1"
                + " LEFT JOIN ods_hes_rds_iot_tou_template_strategy_si t2"
                + "   ON t1.id = t2.template_id"
                + " LEFT JOIN ods_hes_rds_iot_tou_template_strategy_rate_si t3"
                + "   ON t2.id = t3.strategy_id";

        String jdbcUrl = StarRocksQueryUtils.buildJdbcUrl(envConfig);
        try (Connection conn = DriverManager.getConnection(jdbcUrl,
                envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());
             Statement stmt = conn.createStatement()) {
            int rows = stmt.executeUpdate(initSql);
            long duration = System.currentTimeMillis() - startTime;
            LOG.info("阶梯电价全量初始化完成，写入 {} 条，耗时 {}ms", rows, duration);
        } catch (Exception e) {
            LOG.error("阶梯电价全量初始化失败", e);
            throw new RuntimeException("阶梯电价全量初始化失败", e);
        }
    }
}
