package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_energy.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.ChatbiEnumTranslator;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_energy.DwdEnergyDetailJob;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;

/**
 * 能源域 DWD 路由处理函数
 * <p>
 * 严格按照 ETL 设计文档 02_energy_domain_etl.sql 实现 6 张 DWD 表的处理逻辑
 * <p>
 * 使用 Flink KeyedState 而非内存 Map
 */
public class EnergyRouterFunction extends KeyedProcessFunction<String, Tuple2<String, String>, String> {

    private static final Logger LOG = LoggerFactory.getLogger(EnergyRouterFunction.class);

    // ODS 源表名常量
    private static final String TABLE_TOU_SETTING = "home_energy_storage_server.iot_tou_setting";
    private static final String TABLE_TOU_ADVANCE = "home_energy_storage_server.iot_tou_setting_advance";
    private static final String TABLE_TOU_AI = "home_energy_storage_server.iot_tou_setting_ai";
    private static final String TABLE_TOU_EXTRA = "home_energy_storage_server.iot_tou_setting_extra";
    private static final String TABLE_TOU_SDCP = "home_energy_storage_server.iot_tou_setting_sdcp";
    private static final String TABLE_ELECTRIC_COMPANY = "home_energy_storage_server.iot_electric_company";
    private static final String TABLE_SYSTEM_TEMPLATE = "home_energy_storage_server.iot_tou_system_template";
    private static final String TABLE_PROPERTY_MODE = "home_energy_storage_server.iot_gateway_property_mode";  // 新增：运行模式表
    private static final String TABLE_PRICE_STRATEGY = "home_energy_storage_server.iot_gateway_price_strategy";
    private static final String TABLE_OFFLINE_RECORD = "home_energy_storage_server.iot_gateway_offline_record";
    private static final String TABLE_DISPATCH_LOG = "home_energy_storage_server.iot_tou_e_dispatch_log";
    private static final String TABLE_LIB_REVIEW = "home_energy_storage_server.iot_tou_setting_lib_review";
    // [新增] TOU策略相关表 - 旧模板路径
    private static final String TABLE_TEMPLATE_STRATEGY = "home_energy_storage_server.iot_tou_template_strategy";
    private static final String TABLE_TEMPLATE_STRATEGY_DETAIL = "home_energy_storage_server.iot_tou_template_strategy_detail";
    // [新增] TOU策略相关表 - 新模板路径
    private static final String TABLE_NEW_TEMPLATE = "home_energy_storage_server.iot_tou_new_template";
    private static final String TABLE_NEW_TEMPLATE_STRATEGY = "home_energy_storage_server.iot_tou_new_template_strategy";
    private static final String TABLE_NEW_TEMPLATE_STRATEGY_DETAIL = "home_energy_storage_server.iot_tou_new_template_strategy_detail";
    
    // iot_gateway 表用于触发日功率查询
    private static final String TABLE_IOT_GATEWAY = "home_energy_storage_server.iot_gateway";

    private final EnvConfig envConfig;
    
    /** 更新间隔（毫秒），从配置读取，同一 gateway_id 在此间隔内只更新一次 */
    private long updateIntervalMs;

    // ========== Flink KeyedState ==========
    /** 主表状态: gateway_id -> tou_setting 数据 */
    private transient MapState<String, JSONObject> mainTableState;
    /** TOU子表状态 */
    private transient MapState<String, JSONObject> advanceState;
    private transient MapState<String, JSONObject> aiState;
    private transient MapState<String, JSONObject> extraState;
    private transient MapState<String, JSONObject> sdcpState;
    private transient MapState<String, JSONObject> propertyModeState;  // 新增：运行模式状态
    
    // [新增] TOU策略相关状态（旧模板路径）
    private transient MapState<Long, JSONObject> templateStrategyState;       // template_id -> strategy
    private transient MapState<Long, JSONObject> templateStrategyDetailState; // strategy_id -> detail
    // [新增] TOU策略相关状态（新模板路径）
    private transient MapState<Long, JSONObject> newTemplateState;            // template_id -> new_template
    private transient MapState<Long, JSONObject> newTemplateStrategyState;    // template_id -> strategy
    private transient MapState<Long, JSONObject> newTemplateStrategyDetailState; // strategy_id -> detail

    /** 冷启动预加载数据 */
    private transient Map<String, Map<String, JSONObject>> preloadedData;
    private transient Map<Long, String> companyCache;
    private transient Map<Long, String> templateCache;
    
    /** 节流状态: gateway_id 最后更新时间戳（毫秒） */
    private transient ValueState<Long> lastUpdateTimeState;

    public EnergyRouterFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // 初始化 KeyedState
        mainTableState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("main-tou-setting", Types.STRING, Types.GENERIC(JSONObject.class)));
        advanceState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-advance", Types.STRING, Types.GENERIC(JSONObject.class)));
        aiState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-ai", Types.STRING, Types.GENERIC(JSONObject.class)));
        extraState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-extra", Types.STRING, Types.GENERIC(JSONObject.class)));
        sdcpState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-sdcp", Types.STRING, Types.GENERIC(JSONObject.class)));
        propertyModeState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-property-mode", Types.STRING, Types.GENERIC(JSONObject.class)));  // 新增
        
        // [新增] TOU策略相关State
        templateStrategyState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("tou-template-strategy", Types.LONG, Types.GENERIC(JSONObject.class)));
        templateStrategyDetailState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("tou-template-strategy-detail", Types.LONG, Types.GENERIC(JSONObject.class)));
        newTemplateState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("tou-new-template", Types.LONG, Types.GENERIC(JSONObject.class)));
        newTemplateStrategyState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("tou-new-template-strategy", Types.LONG, Types.GENERIC(JSONObject.class)));
        newTemplateStrategyDetailState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("tou-new-template-strategy-detail", Types.LONG, Types.GENERIC(JSONObject.class)));
        
        // 节流状态: 记录每个 gateway_id 最后更新时间
        lastUpdateTimeState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("last-update-time", Types.LONG));
        
        // 读取配置的更新间隔（分钟转毫秒）
        int updateIntervalMinutes = envConfig.getInt("day_power.update_interval_minutes", 10);
        updateIntervalMs = updateIntervalMinutes * 60 * 1000L;

        // 冷启动预加载维表
        preloadedData = new HashMap<>();
        companyCache = new HashMap<>();
        templateCache = new HashMap<>();
        preloadDimTables();

        LOG.info("[EnergyRouterFunction] Initialized with Flink KeyedState, day_power update interval={}min", 
                updateIntervalMinutes);
    }

    private void preloadDimTables() {
        try {
            // 预加载电力公司
            List<JSONObject> companies = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                    "SELECT id, lse_name FROM ods_hes_rds_iot_electric_company_si", 3);
            for (JSONObject row : companies) {
                Long id = row.getLong("id");
                if (id != null) {
                    companyCache.put(id, row.getString("lse_name"));
                }
            }

            // 预加载系统模板
            List<JSONObject> templates = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                    "SELECT id, name FROM ods_hes_rds_iot_tou_system_template_si", 3);
            for (JSONObject row : templates) {
                Long id = row.getLong("id");
                if (id != null) {
                    templateCache.put(id, row.getString("name"));
                }
            }

            // 预加载子表 - 修正：advance添加work_mode=1条件，扩展字段
            preloadSubTable("advance", 
                "SELECT gateway_id, sgip_flag, itc_flag, signing_date, " +
                "global_grid_charge_max, global_grid_discharge_max, grid_feed_max, grid_max " +
                "FROM ods_hes_rds_iot_tou_setting_advance_si WHERE work_mode = 1");
            preloadSubTable("ai", "SELECT gateway_id, ai_dispatch_enable, send_strategy_status FROM ods_hes_rds_iot_tou_setting_ai_si");
            // 修正：extra添加current_type=1条件，扩展字段
            preloadSubTable("extra", 
                "SELECT gateway_id, current_type, bb_type, bb_template_id, bb_company_full_name, " +
                "discharge_start_hour_time, discharge_end_hour_time, discharge_power, ramp_time, " +
                "min_discharge_soc, grid_feed_max, grid_max " +
                "FROM ods_hes_rds_iot_tou_setting_extra_si WHERE current_type = 1");
            preloadSubTable("sdcp", "SELECT gateway_id, id FROM ods_hes_rds_iot_tou_setting_sdcp_si");
            // 新增：property_mode 用于获取 grid_charge_en 和 SOC 配置
            preloadSubTable("propertyMode", 
                "SELECT gateway_id, grid_charge_en, tou_min_soc, self_min_soc, backup_max_soc, bb_backup_soc " +
                "FROM ods_hes_rds_iot_gateway_property_mode_si");

            LOG.info("[EnergyRouterFunction] Preloaded {} companies, {} templates", companyCache.size(), templateCache.size());
        } catch (Exception e) {
            LOG.warn("[EnergyRouterFunction] Failed to preload dim tables: {}", e.getMessage());
        }
    }

    private void preloadSubTable(String tableName, String sql) {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            Map<String, JSONObject> tableData = new HashMap<>(rows.size() * 2);
            for (JSONObject row : rows) {
                String key = row.getString("gateway_id");
                if (key != null) {
                    tableData.put(key, row);
                }
            }
            preloadedData.put(tableName, tableData);
        } catch (Exception e) {
            LOG.warn("[EnergyRouterFunction] Failed to preload {}: {}", tableName, e.getMessage());
        }
    }

    @Override
    public void processElement(Tuple2<String, String> input, Context ctx, Collector<String> out) throws Exception {
        String sourceName = input.f0;
        String message = input.f1;

        try {
            JSONObject cdcJson = JSON.parseObject(message);
            String op = cdcJson.getString("op");
            JSONObject data = getDataFromCdc(cdcJson, op);
            JSONObject before = cdcJson.getJSONObject("before");

            if (data == null) return;

            switch (sourceName) {
                case TABLE_TOU_SETTING:
                    processTouSetting(ctx, op, data, before);
                    break;
                case TABLE_TOU_ADVANCE:
                    processSubTable(ctx, op, data, advanceState, "advance");
                    break;
                case TABLE_TOU_AI:
                    processSubTable(ctx, op, data, aiState, "ai");
                    break;
                case TABLE_TOU_EXTRA:
                    processSubTable(ctx, op, data, extraState, "extra");
                    break;
                case TABLE_TOU_SDCP:
                    processSubTable(ctx, op, data, sdcpState, "sdcp");
                    break;
                case TABLE_PROPERTY_MODE:
                    processSubTable(ctx, op, data, propertyModeState, "propertyMode");
                    break;
                case TABLE_PRICE_STRATEGY:
                    processPriceStrategy(ctx, op, data, before);
                    break;
                case TABLE_OFFLINE_RECORD:
                    processOfflineRecord(ctx, op, data, before);
                    break;
                case TABLE_DISPATCH_LOG:
                    processDispatchLog(ctx, op, data, before);
                    break;
                case TABLE_LIB_REVIEW:
                    processLibReview(ctx, op, data, before);
                    break;
                // [新增] TOU策略相关表处理
                case TABLE_TEMPLATE_STRATEGY:
                    processTemplateStrategy(ctx, op, data, before);
                    break;
                case TABLE_TEMPLATE_STRATEGY_DETAIL:
                    processTemplateStrategyDetail(ctx, op, data, before);
                    break;
                case TABLE_NEW_TEMPLATE:
                    processNewTemplate(ctx, op, data, before);
                    break;
                case TABLE_NEW_TEMPLATE_STRATEGY:
                    processNewTemplateStrategy(ctx, op, data, before);
                    break;
                case TABLE_NEW_TEMPLATE_STRATEGY_DETAIL:
                    processNewTemplateStrategyDetail(ctx, op, data, before);
                    break;
                case TABLE_IOT_GATEWAY:
                    processIotGatewayTrigger(ctx, op, data, before);
                    break;
                default:
                    LOG.debug("Unhandled source table: {}", sourceName);
            }
        } catch (Exception e) {
            LOG.error("Failed to process message, sourceName={}", sourceName, e);
        }
    }

    // ==================== TOU配置宽表 6表JOIN ====================

    private void processTouSetting(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        String gatewayId = data.getString("gateway_id");
        if (gatewayId == null || gatewayId.isEmpty()) return;

        if ("d".equals(op)) {
            mainTableState.remove(gatewayId);
            JSONObject deleteData = new JSONObject();
            deleteData.put("gateway_id", gatewayId);
            ctx.output(DwdEnergyDetailJob.TAG_TOU_SETTING, buildOutputMessage("d", deleteData, before));
            return;
        }

        mainTableState.put(gatewayId, data);
        JSONObject joinedResult = doTouSettingJoin(gatewayId, data);
        ctx.output(DwdEnergyDetailJob.TAG_TOU_SETTING, buildOutputMessage(op, joinedResult, before));
    }

    private void processSubTable(Context ctx, String op, JSONObject data, MapState<String, JSONObject> state, 
                                  String tableName) throws Exception {
        String gatewayId = data.getString("gateway_id");
        if (gatewayId == null) return;

        if ("d".equals(op)) {
            state.remove(gatewayId);
        } else {
            state.put(gatewayId, data);
        }

        // 触发主表重新JOIN
        JSONObject mainData = mainTableState.get(gatewayId);
        if (mainData != null) {
            JSONObject joinedResult = doTouSettingJoin(gatewayId, mainData);
            ctx.output(DwdEnergyDetailJob.TAG_TOU_SETTING, buildOutputMessage("u", joinedResult, null));
        }
    }

    private JSONObject doTouSettingJoin(String gatewayId, JSONObject mainData) throws Exception {
        JSONObject result = new JSONObject();

        // 主键字段
        result.put("gateway_id", gatewayId);
        result.put("tou_setting_id", mainData.getLong("id"));

        // 电力公司维度退化
        Long companyId = mainData.getLong("eletric_company_id");
        result.put("eletric_company_id", companyId);
        String companyName = companyCache.get(companyId);
        result.put("electric_company", companyName != null ? companyName : mainData.getString("electric_company"));
        result.put("grid_type", mainData.getString("grid_type"));

        // 模板维度退化
        Long templateId = mainData.getLong("template_id");
        result.put("template_id", templateId);
        result.put("template_name", templateCache.get(templateId));

        // 枚举翻译
        Integer electricityType = mainData.getInteger("electricity_type");
        result.put("electricity_type", electricityType);
        result.put("electricity_type_desc", ChatbiEnumTranslator.translateElectricityType(electricityType));

        // [修正] work_mode需要结合energy_incentives_type一起判断
        Integer workModeRaw = mainData.getInteger("work_mode");
        Integer energyIncentivesType = mainData.getInteger("energy_incentives_type");
        result.put("work_mode_raw", workModeRaw);
        result.put("energy_incentives_type", energyIncentivesType);
        
        // work_mode_code 派生: ETL报告2.1
        // 1=TOU(work_mode=1且energy_incentives_type!=1)
        // 2=Self(work_mode=2)
        // 3=Backup(work_mode=3)
        // 4=BB(work_mode=1且energy_incentives_type=1)
        Integer workModeCode = null;
        String workModeDesc = "未知";
        if (workModeRaw != null) {
            if (workModeRaw == 1 && (energyIncentivesType == null || energyIncentivesType != 1)) {
                workModeCode = 1;
                workModeDesc = "TOU";
            } else if (workModeRaw == 2) {
                workModeCode = 2;
                workModeDesc = "Self-Consumption";
            } else if (workModeRaw == 3) {
                workModeCode = 3;
                workModeDesc = "Emergency Backup";
            } else if (workModeRaw == 1 && energyIncentivesType != null && energyIncentivesType == 1) {
                workModeCode = 4;
                workModeDesc = "BB";
            }
        }
        result.put("work_mode_code", workModeCode);
        result.put("work_mode_desc", workModeDesc);

        Integer templateFromType = mainData.getInteger("template_from_type");
        result.put("template_from_type", templateFromType);
        result.put("template_from_type_desc", ChatbiEnumTranslator.translateTemplateFromType(templateFromType));

        // 地区维度
        result.put("country_id", mainData.getInteger("country_id"));
        result.put("country_zh", mainData.getString("country_zh"));
        result.put("province_id", mainData.getInteger("province_id"));

        // LEFT JOIN advance 子表（修正：只取work_mode=1的数据，预加载已过滤）
        JSONObject advance = lookupDim(advanceState, "advance", gatewayId);
        if (advance != null) {
            result.put("sgip_flag", advance.getInteger("sgip_flag"));
            result.put("itc_flag", advance.getInteger("itc_flag"));
            result.put("signing_date", advance.getString("signing_date"));
            // 新增：PCS设置字段（来自advance）
            result.put("global_grid_charge_max", advance.getInteger("global_grid_charge_max"));
            result.put("global_grid_discharge_max", advance.getInteger("global_grid_discharge_max"));
            result.put("grid_feed_max", advance.getInteger("grid_feed_max"));
            result.put("grid_max", advance.getInteger("grid_max"));
        }

        // LEFT JOIN ai 子表
        JSONObject ai = lookupDim(aiState, "ai", gatewayId);
        if (ai != null) {
            result.put("ai_dispatch_enable", ai.getInteger("ai_dispatch_enable"));
            result.put("send_strategy_status", ai.getInteger("send_strategy_status"));
        }

        // LEFT JOIN extra 子表（修正：current_type=1 表示当前生效，预加载已过滤）
        JSONObject extra = lookupDim(extraState, "extra", gatewayId);
        if (extra != null) {
            Integer currentType = extra.getInteger("current_type");
            // 修正：current_type=1 表示当前生效
            result.put("bb_enable", currentType != null && currentType == 1 ? 1 : 0);
            Integer bbType = extra.getInteger("bb_type");
            result.put("bb_type", bbType);
            result.put("bb_type_desc", ChatbiEnumTranslator.translateBbType(bbType));
            // 新增：BB设置字段
            result.put("discharge_start_hour_time", extra.getString("discharge_start_hour_time"));
            result.put("discharge_end_hour_time", extra.getString("discharge_end_hour_time"));
            result.put("discharge_power", extra.getInteger("discharge_power"));
            result.put("ramp_time", extra.getInteger("ramp_time"));
            result.put("min_discharge_soc", extra.getInteger("min_discharge_soc"));
            // 新增：BB专用的grid字段（与advance区分，加bb_前缀）
            result.put("bb_grid_feed_max", extra.getInteger("grid_feed_max"));
            result.put("bb_grid_max", extra.getInteger("grid_max"));
            result.put("bb_template_id", extra.getLong("bb_template_id"));
            result.put("bb_company_full_name", extra.getString("bb_company_full_name"));
        } else {
            result.put("bb_enable", 0);
        }

        // LEFT JOIN sdcp 子表
        JSONObject sdcp = lookupDim(sdcpState, "sdcp", gatewayId);
        result.put("sdcp_enable", sdcp != null ? 1 : 0);

        // LEFT JOIN property_mode 子表（新增）
        JSONObject propertyMode = lookupDim(propertyModeState, "propertyMode", gatewayId);
        if (propertyMode != null) {
            // 新增：grid_charge_en（来自property_mode，与源表一致）
            result.put("grid_charge_en", propertyMode.getInteger("grid_charge_en"));
            
            // 新增：backup_reserve_soc（根据工作模式动态取值）
            Integer backupReserveSoc = null;
            if (workModeCode != null) {
                if (workModeCode == 1) {  // TOU
                    backupReserveSoc = propertyMode.getInteger("tou_min_soc");
                } else if (workModeCode == 2) {  // Self
                    backupReserveSoc = propertyMode.getInteger("self_min_soc");
                } else if (workModeCode == 3) {  // Backup
                    backupReserveSoc = propertyMode.getInteger("backup_max_soc");
                } else if (workModeCode == 4) {  // BB
                    backupReserveSoc = propertyMode.getInteger("bb_backup_soc");
                }
            }
            result.put("backup_reserve_soc", backupReserveSoc);
        }

        // 其他字段
        result.put("priority", mainData.getInteger("priority"));
        result.put("create_time", mainData.getString("create_time"));
        result.put("update_time", mainData.getString("update_time"));
        
        // [新增] 基础信息字段（ETL报告2.5）
        result.put("tou_setting_name", mainData.getString("name"));
        result.put("ele_company_full_name", mainData.getString("ele_company_full_name"));
        result.put("der_schdule", mainData.getString("der_schdule"));
        result.put("tariff_change_send_flag", mainData.getInteger("tariff_change_send_flag"));
        result.put("old_version_template_id", mainData.getLong("old_version_template_id"));

        return result;
    }

    private JSONObject lookupDim(MapState<String, JSONObject> state, String tableName, String key) throws Exception {
        JSONObject data = state.get(key);
        if (data != null) return data;
        Map<String, JSONObject> preloaded = preloadedData.get(tableName);
        return preloaded != null ? preloaded.get(key) : null;
    }

    // ==================== 其他独立表处理 ====================

    private void processPriceStrategy(Context ctx, String op, JSONObject data, JSONObject before) {
        String gatewayId = data.getString("gateway_id");
        if (gatewayId == null) return;

        JSONObject output = new JSONObject();
        output.put("gateway_id", gatewayId);

        Integer dateType = data.getInteger("date_type");
        output.put("date_type", dateType);
        output.put("date_type_desc", ChatbiEnumTranslator.translateDateType(dateType));

        Integer touStrategy = data.getInteger("tou_strategy");
        output.put("tou_strategy", touStrategy);
        output.put("tou_strategy_desc", ChatbiEnumTranslator.translateTouStrategy(touStrategy));

        output.put("time_segment", data.getString("time_segment"));
        output.put("type_segment", data.getString("type_segment"));
        output.put("create_time", data.getString("create_time"));
        output.put("update_time", data.getString("turnover_time"));

        ctx.output(DwdEnergyDetailJob.TAG_PRICE_STRATEGY, buildOutputMessage(op, output, before));
    }

    private void processOfflineRecord(Context ctx, String op, JSONObject data, JSONObject before) {
        Long id = data.getLong("id");
        if (id == null) return;

        JSONObject output = new JSONObject();
        output.put("id", id);
        output.put("gateway_id", data.getString("gateway_id"));

        Integer type = data.getInteger("type");
        output.put("type", type);
        output.put("type_desc", ChatbiEnumTranslator.translateOfflineEventType(type));

        Integer connType = data.getInteger("conn_type");
        output.put("conn_type", connType);
        output.put("conn_type_desc", ChatbiEnumTranslator.translateConnType(connType));

        output.put("create_time", data.getString("create_time"));

        ctx.output(DwdEnergyDetailJob.TAG_OFFLINE_RECORD, buildOutputMessage(op, output, before));
    }

    private void processDispatchLog(Context ctx, String op, JSONObject data, JSONObject before) {
        Long id = data.getLong("id");
        if (id == null) return;

        JSONObject output = new JSONObject();
        output.put("id", id);
        output.put("gateway_id", data.getString("gateway_id"));

        Integer showWorkMode = data.getInteger("show_work_mode");
        output.put("dispatch_type", showWorkMode);
        output.put("dispatch_type_desc", ChatbiEnumTranslator.translateTouWorkMode(showWorkMode));

        String flag = data.getString("flag");
        boolean hasSent = flag != null && !flag.isEmpty() && !"[]".equals(flag);
        output.put("send_status", hasSent ? 1 : 0);
        output.put("send_status_desc", hasSent ? "已发送" : "未发送");

        String createTime = data.getString("create_time");
        String updateTime = data.getString("update_time");
        boolean executed = updateTime != null && createTime != null && !updateTime.equals(createTime);
        output.put("execute_status", executed ? 1 : 0);
        output.put("execute_status_desc", executed ? "已执行" : "待执行");

        output.put("error_msg", null);
        output.put("create_time", createTime);
        output.put("send_time", createTime);
        output.put("execute_time", updateTime);

        ctx.output(DwdEnergyDetailJob.TAG_DISPATCH_LOG, buildOutputMessage(op, output, before));
    }

    private void processLibReview(Context ctx, String op, JSONObject data, JSONObject before) {
        Long id = data.getLong("id");
        if (id == null) return;

        JSONObject output = new JSONObject();
        output.put("id", id);
        output.put("account_id", data.getLong("account_id"));
        output.put("account_type", data.getInteger("account_type"));
        output.put("name", data.getString("name"));
        output.put("eletric_company_id", data.getLong("eletric_company_id"));
        output.put("electric_company", data.getString("electric_company"));
        output.put("electricity_type", data.getInteger("electricity_type"));

        Integer workMode = data.getInteger("work_mode");
        output.put("work_mode", workMode);
        output.put("work_mode_desc", ChatbiEnumTranslator.translateTouWorkMode(workMode));

        output.put("country_id", data.getInteger("country_id"));
        output.put("province_id", data.getInteger("province_id"));
        output.put("post_code", data.getString("post_code"));

        Integer reviewStatus = data.getInteger("review_status");
        output.put("review_status", reviewStatus);
        output.put("review_status_desc", ChatbiEnumTranslator.translateTouReviewStatus(reviewStatus));

        output.put("reviewer", null);
        output.put("review_time", null);
        output.put("reject_reason", null);
        output.put("create_time", data.getString("create_time"));

        ctx.output(DwdEnergyDetailJob.TAG_LIB_REVIEW, buildOutputMessage(op, output, before));
    }

    // ==================== 日功率表处理（由 iot_gateway 触发查询 StarRocks） ====================

    /**
     * 处理 iot_gateway 消息触发查询 StarRocks dwd_device_power_detail_si
     * 节流逻辑：同一 gateway_id 在配置的时间间隔内只查询一次
     * 冷启动：首次收到消息时全量查询该 gateway_id 的所有日功率数据
     */
    private void processIotGatewayTrigger(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        // iot_gateway 表的主键是 id，即为 gateway_id
        String gatewayId = data.getString("id");
        if (gatewayId == null || gatewayId.isEmpty()) return;

        // 删除操作不触发查询
        if ("d".equals(op)) {
            return;
        }

        // 节流检查：同一 gateway_id 在间隔时间内只查询一次
        long currentTime = System.currentTimeMillis();
        Long lastUpdateTime = lastUpdateTimeState.value();
        if (lastUpdateTime != null && (currentTime - lastUpdateTime) < updateIntervalMs) {
            LOG.debug("[DayPower] Throttled gateway_id={}, last_update={}ms ago",
                    gatewayId, currentTime - lastUpdateTime);
            return;
        }

        // 更新最后处理时间
        lastUpdateTimeState.update(currentTime);

        // 查询 StarRocks dwd_device_power_detail_si 表
        try {
            String sql = "SELECT gateway_id, day_time, p_sun_array, p_gen_array, p_uti_array, p_fhp_array, p_load_array " +
                    "FROM dwd_device_power_detail_si WHERE gateway_id = '" + gatewayId + "'";
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);

            if (rows.isEmpty()) {
                LOG.debug("[DayPower] No data found for gateway_id={}", gatewayId);
                return;
            }

            // ETL 转换并输出
            for (JSONObject row : rows) {
                JSONObject output = transformDayPowerRow(row);
                ctx.output(DwdEnergyDetailJob.TAG_DAY_POWER, buildOutputMessage("u", output, null));
            }

            LOG.info("[DayPower] Processed gateway_id={}, rows={}", gatewayId, rows.size());
        } catch (Exception e) {
            LOG.error("[DayPower] Failed to query StarRocks for gateway_id={}", gatewayId, e);
        }
    }

    /**
     * 转换单行日功率数据
     * ETL: 数组字段转逗号分隔字符串
     */
    private JSONObject transformDayPowerRow(JSONObject row) {
        JSONObject output = new JSONObject();
        output.put("gateway_id", row.getString("gateway_id"));
        output.put("day", row.getString("day_time"));
        output.put("rec_time", null);

        // 数组转字符串（StarRocks 返回的可能是 String 或 JSONArray）
        output.put("power_sun", convertArrayField(row.get("p_sun_array")));
        output.put("power_gen", convertArrayField(row.get("p_gen_array")));
        output.put("power_uti", convertArrayField(row.get("p_uti_array")));
        output.put("power_fhp", convertArrayField(row.get("p_fhp_array")));
        output.put("power_load", convertArrayField(row.get("p_load_array")));
        output.put("power_data", null);

        return output;
    }

    /**
     * 转换数组字段（处理 StarRocks 返回的不同格式）
     */
    private String convertArrayField(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof JSONArray) {
            return arrayToString((JSONArray) value);
        }
        if (value instanceof String) {
            String str = (String) value;
            // StarRocks ARRAY 类型可能返回 "[1,2,3]" 格式
            if (str.startsWith("[") && str.endsWith("]")) {
                try {
                    JSONArray arr = JSON.parseArray(str);
                    return arrayToString(arr);
                } catch (Exception e) {
                    // 去掉首尾括号返回
                    return str.substring(1, str.length() - 1);
                }
            }
            return str;
        }
        return value.toString();
    }

    /**
     * 将 JSONArray 转换为逗号分隔字符串
     * 如果数组为 null 或空，返回 null
     */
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

    // ==================== 工具方法 ====================

    private JSONObject getDataFromCdc(JSONObject cdcJson, String op) {
        if ("d".equals(op)) {
            return cdcJson.getJSONObject("before");
        }
        JSONObject data = cdcJson.getJSONObject("after");
        if (data == null) {
            data = cdcJson.getJSONObject("data");
        }
        return data;
    }

    private String buildOutputMessage(String op, JSONObject data, JSONObject before) {
        JSONObject output = new JSONObject();
        output.put("op", op);
        output.put("data", data);
        if (before != null) {
            output.put("before", before);
        }
        return output.toJSONString();
    }
    
    // ==================== [新增] TOU策略明细宽表处理（UNION ALL逻辑） ====================
    
    /**
     * 处理旧模板策略表 iot_tou_template_strategy
     * ETL: 旧模板路径的第二层（setting -> strategy -> detail）
     */
    private void processTemplateStrategy(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long strategyId = data.getLong("id");
        Long templateId = data.getLong("template_id");
        if (strategyId == null || templateId == null) return;
        
        if ("d".equals(op)) {
            templateStrategyState.remove(strategyId);
        } else {
            templateStrategyState.put(strategyId, data);
        }
        
        // 当策略变更时，查找关联的detail并输出
        triggerOldTemplatePathOutput(ctx, templateId);
    }
    
    /**
     * 处理旧模板策略详情表 iot_tou_template_strategy_detail
     */
    private void processTemplateStrategyDetail(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long detailId = data.getLong("id");
        Long strategyId = data.getLong("strategy_id");
        if (detailId == null || strategyId == null) return;
        
        if ("d".equals(op)) {
            templateStrategyDetailState.remove(detailId);
        } else {
            templateStrategyDetailState.put(detailId, data);
        }
        
        // 查找策略对应的template_id
        JSONObject strategy = templateStrategyState.get(strategyId);
        if (strategy != null) {
            Long templateId = strategy.getLong("template_id");
            if (templateId != null) {
                triggerOldTemplatePathOutput(ctx, templateId);
            }
        }
    }
    
    /**
     * 处理新模板表 iot_tou_new_template
     */
    private void processNewTemplate(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long templateId = data.getLong("id");
        if (templateId == null) return;
        
        if ("d".equals(op)) {
            newTemplateState.remove(templateId);
        } else {
            newTemplateState.put(templateId, data);
        }
        
        triggerNewTemplatePathOutput(ctx, templateId);
    }
    
    /**
     * 处理新模板策略表 iot_tou_new_template_strategy
     */
    private void processNewTemplateStrategy(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long strategyId = data.getLong("id");
        Long templateId = data.getLong("template_id");
        if (strategyId == null || templateId == null) return;
        
        if ("d".equals(op)) {
            newTemplateStrategyState.remove(strategyId);
        } else {
            newTemplateStrategyState.put(strategyId, data);
        }
        
        triggerNewTemplatePathOutput(ctx, templateId);
    }
    
    /**
     * 处理新模板策略详情表 iot_tou_new_template_strategy_detail
     */
    private void processNewTemplateStrategyDetail(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long detailId = data.getLong("id");
        Long strategyId = data.getLong("strategy_id");
        if (detailId == null || strategyId == null) return;
        
        if ("d".equals(op)) {
            newTemplateStrategyDetailState.remove(detailId);
        } else {
            newTemplateStrategyDetailState.put(detailId, data);
        }
        
        // 查找策略对应的template_id
        JSONObject strategy = newTemplateStrategyState.get(strategyId);
        if (strategy != null) {
            Long templateId = strategy.getLong("template_id");
            if (templateId != null) {
                triggerNewTemplatePathOutput(ctx, templateId);
            }
        }
    }
    
    /**
     * 触发旧模板路径输出（device路径）
     * ETL条件: energy_incentives_type = 0 AND template_from_type != 0 AND electricity_type != 2
     */
    private void triggerOldTemplatePathOutput(Context ctx, Long templateId) throws Exception {
        // 这里简化处理：当模板相关数据变更时，从StarRocks查询完整数据并输出
        // 实际生产中可能需要更复杂的增量处理
        try {
            String sql = "SELECT ts.gateway_id, t2.id as strategy_id, t3.id as detail_id, " +
                "ts.eletric_company_id, ts.electric_company, ts.ele_company_full_name, " +
                "ts.id as template_id, ts.name as template_name, ts.electricity_type, " +
                "ts.der_schdule, ts.grid_type, ts.work_mode, " +
                "ts.country_id, ts.country_zh, ts.country_en, ts.province_id, ts.province_zh, ts.province_en, " +
                "t2.season_name, t2.day_name, t2.day_type, t2.month, t2.status as strategy_status, " +
                "t2.eletic_rate_peak, t2.eletic_rate_shoulder, t2.eletic_rate_valley, " +
                "t2.eletic_rate_sharp, t2.eletic_rate_super_off_peak, t2.eletic_rate_grid_fee, " +
                "t2.eletic_sell_peak, t2.eletic_sell_shoulder, t2.eletic_sell_valley, " +
                "t2.eletic_sell_sharp, t2.eletic_sell_super_off_peak, " +
                "t3.name as detail_name, t3.start_hour_time, t3.end_hour_time, t3.wave_type, t3.status as detail_status, " +
                "t3.charge_power, t3.discharge_power, t3.grid_charge_max, t3.grid_discharge_max, " +
                "t3.grid_feed_max, t3.grid_max, t3.min_discharge_soc, t3.max_charge_soc, " +
                "ts.create_time as template_create_time, ts.update_time as template_update_time, " +
                "t2.create_time as strategy_create_time, t2.update_time as strategy_update_time, " +
                "t3.create_time as detail_create_time, t3.update_time as detail_update_time " +
                "FROM ods_hes_rds_iot_tou_setting_si ts " +
                "LEFT JOIN ods_hes_rds_iot_tou_template_strategy_si t2 ON ts.id = t2.template_id " +
                "LEFT JOIN ods_hes_rds_iot_tou_template_strategy_detail_si t3 ON t2.id = t3.strategy_id " +
                "WHERE ts.id = " + templateId + " " +
                "AND ts.gateway_id IS NOT NULL " +
                "AND ts.energy_incentives_type = 0 " +
                "AND ts.template_from_type != 0 " +
                "AND ts.electricity_type != 2 " +
                "AND t2.id IS NOT NULL AND t3.id IS NOT NULL";
            
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                JSONObject output = buildTouStrategyOutput(row, "device", null);
                ctx.output(DwdEnergyDetailJob.TAG_TOU_STRATEGY, buildOutputMessage("u", output, null));
            }
        } catch (Exception e) {
            LOG.warn("[TouStrategy] Failed to query old template path for templateId={}: {}", templateId, e.getMessage());
        }
    }
    
    /**
     * 触发新模板路径输出（tou路径）
     * ETL条件: energy_incentives_type = 0 AND template_from_type = 0 AND electricity_type != 2 AND work_mode = 1
     */
    private void triggerNewTemplatePathOutput(Context ctx, Long templateId) throws Exception {
        try {
            String sql = "SELECT ts.gateway_id, t2.id as strategy_id, t3.id as detail_id, " +
                "t1.nbt_type, t1.eletric_company_id, t1.electric_company, t1.ele_company_full_name, " +
                "t1.id as template_id, t1.name as template_name, t1.electricity_type, " +
                "t1.status as template_status, t1.source_type, t1.der_schdule, t1.grid_type, " +
                "t1.work_mode, t1.post_code, " +
                "t1.country_id, t1.country_zh, t1.country_en, t1.province_id, t1.province_zh, t1.province_en, " +
                "t2.season_name, t2.day_name, t2.day_type, t2.month, t2.status as strategy_status, " +
                "t2.eletic_rate_peak, t2.eletic_rate_shoulder, t2.eletic_rate_valley, " +
                "t2.eletic_rate_sharp, t2.eletic_rate_super_off_peak, t2.eletic_rate_grid_fee, " +
                "t2.eletic_sell_peak, t2.eletic_sell_shoulder, t2.eletic_sell_valley, " +
                "t2.eletic_sell_sharp, t2.eletic_sell_super_off_peak, " +
                "t3.name as detail_name, t3.start_hour_time, t3.end_hour_time, t3.wave_type, t3.status as detail_status, " +
                "t3.charge_power, t3.discharge_power, t3.grid_charge_max, t3.grid_discharge_max, " +
                "t3.grid_feed_max, t3.grid_max, t3.min_discharge_soc, t3.max_charge_soc, " +
                "t1.create_time as template_create_time, t1.update_time as template_update_time, " +
                "t2.create_time as strategy_create_time, t2.update_time as strategy_update_time, " +
                "t3.create_time as detail_create_time, t3.update_time as detail_update_time " +
                "FROM ods_hes_rds_iot_tou_setting_si ts " +
                "LEFT JOIN ods_hes_rds_iot_tou_new_template_si t1 ON ts.template_id = t1.id " +
                "LEFT JOIN ods_hes_rds_iot_tou_new_template_strategy_si t2 ON t1.id = t2.template_id " +
                "LEFT JOIN ods_hes_rds_iot_tou_new_template_strategy_detail_si t3 ON t2.id = t3.strategy_id " +
                "WHERE t1.id = " + templateId + " " +
                "AND ts.gateway_id IS NOT NULL " +
                "AND ts.energy_incentives_type = 0 " +
                "AND ts.template_from_type = 0 " +
                "AND ts.electricity_type != 2 " +
                "AND ts.work_mode = 1 " +
                "AND t1.id IS NOT NULL AND t2.id IS NOT NULL AND t3.id IS NOT NULL";
            
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            for (JSONObject row : rows) {
                Integer nbtType = row.getInteger("nbt_type");
                JSONObject output = buildTouStrategyOutput(row, "tou", nbtType);
                ctx.output(DwdEnergyDetailJob.TAG_TOU_STRATEGY, buildOutputMessage("u", output, null));
            }
        } catch (Exception e) {
            LOG.warn("[TouStrategy] Failed to query new template path for templateId={}: {}", templateId, e.getMessage());
        }
    }
    
    /**
     * 构建TOU策略明细输出
     * ETL: 严格按照 dwd_energy_tou_strategy_detail_si 字段定义
     */
    private JSONObject buildTouStrategyOutput(JSONObject row, String fromType, Integer nbtType) {
        JSONObject output = new JSONObject();
        
        // 主键字段
        output.put("gateway_id", row.getString("gateway_id"));
        output.put("strategy_id", row.getLong("strategy_id"));
        output.put("detail_id", row.getLong("detail_id"));
        
        // 模板来源标识
        output.put("from_type", fromType);
        output.put("nbt_type", nbtType);
        
        // 电力公司维度
        output.put("eletric_company_id", row.getLong("eletric_company_id"));
        output.put("electric_company", row.getString("electric_company"));
        output.put("ele_company_full_name", row.getString("ele_company_full_name"));
        
        // 模板基础信息
        output.put("template_id", row.getLong("template_id"));
        output.put("template_name", row.getString("template_name"));
        Integer electricityType = row.getInteger("electricity_type");
        output.put("electricity_type", electricityType);
        output.put("electricity_type_desc", ChatbiEnumTranslator.translateElectricityType(electricityType));
        output.put("template_status", row.getInteger("template_status"));
        output.put("source_type", row.getInteger("source_type"));
        output.put("der_schdule", row.getString("der_schdule"));
        output.put("grid_type", row.getString("grid_type"));
        Integer workMode = row.getInteger("work_mode");
        output.put("work_mode", workMode);
        output.put("work_mode_desc", ChatbiEnumTranslator.translateTouWorkMode(workMode));
        output.put("post_code", row.getString("post_code"));
        
        // 地区维度
        output.put("country_id", row.getInteger("country_id"));
        output.put("country_zh", row.getString("country_zh"));
        output.put("country_en", row.getString("country_en"));
        output.put("province_id", row.getInteger("province_id"));
        output.put("province_zh", row.getString("province_zh"));
        output.put("province_en", row.getString("province_en"));
        
        // 策略层信息
        output.put("season_name", row.getString("season_name"));
        output.put("day_name", row.getString("day_name"));
        Integer dayType = row.getInteger("day_type");
        output.put("day_type", dayType);
        output.put("day_type_desc", ChatbiEnumTranslator.translateDateType(dayType));
        output.put("month", row.getString("month"));
        output.put("strategy_status", row.getInteger("strategy_status"));
        
        // 买电费率(5档)
        output.put("eletic_rate_peak", row.getBigDecimal("eletic_rate_peak"));
        output.put("eletic_rate_shoulder", row.getBigDecimal("eletic_rate_shoulder"));
        output.put("eletic_rate_valley", row.getBigDecimal("eletic_rate_valley"));
        output.put("eletic_rate_sharp", row.getBigDecimal("eletic_rate_sharp"));
        output.put("eletic_rate_super_off_peak", row.getBigDecimal("eletic_rate_super_off_peak"));
        output.put("eletic_rate_grid_fee", row.getBigDecimal("eletic_rate_grid_fee"));
        
        // 卖电费率(5档)
        output.put("eletic_sell_peak", row.getBigDecimal("eletic_sell_peak"));
        output.put("eletic_sell_shoulder", row.getBigDecimal("eletic_sell_shoulder"));
        output.put("eletic_sell_valley", row.getBigDecimal("eletic_sell_valley"));
        output.put("eletic_sell_sharp", row.getBigDecimal("eletic_sell_sharp"));
        output.put("eletic_sell_super_off_peak", row.getBigDecimal("eletic_sell_super_off_peak"));
        
        // 时段详情
        output.put("detail_name", row.getString("detail_name"));
        output.put("start_hour_time", row.getString("start_hour_time"));
        output.put("end_hour_time", row.getString("end_hour_time"));
        Integer waveType = row.getInteger("wave_type");
        output.put("wave_type", waveType);
        output.put("wave_type_desc", translateWaveType(waveType));
        output.put("detail_status", row.getInteger("detail_status"));
        
        // 功率控制参数
        output.put("charge_power", row.getInteger("charge_power"));
        output.put("discharge_power", row.getInteger("discharge_power"));
        output.put("grid_charge_max", row.getInteger("grid_charge_max"));
        output.put("grid_discharge_max", row.getInteger("grid_discharge_max"));
        output.put("grid_feed_max", row.getInteger("grid_feed_max"));
        output.put("grid_max", row.getInteger("grid_max"));
        
        // SOC控制参数
        output.put("min_discharge_soc", row.getInteger("min_discharge_soc"));
        output.put("max_charge_soc", row.getInteger("max_charge_soc"));
        
        // 时间戳
        output.put("template_create_time", row.getString("template_create_time"));
        output.put("template_update_time", row.getString("template_update_time"));
        output.put("strategy_create_time", row.getString("strategy_create_time"));
        output.put("strategy_update_time", row.getString("strategy_update_time"));
        output.put("detail_create_time", row.getString("detail_create_time"));
        output.put("detail_update_time", row.getString("detail_update_time"));
        
        return output;
    }
    
    /**
     * 翻译 wave_type（峰谷类型）
     * ETL: CASE wave_type WHEN 1 THEN '峰时' WHEN 2 THEN '平时' WHEN 3 THEN '谷时' WHEN 4 THEN '尖峰' WHEN 5 THEN '超级谷时' ...
     */
    private String translateWaveType(Integer waveType) {
        if (waveType == null) return "未知";
        switch (waveType) {
            case 1: return "峰时";
            case 2: return "平时";
            case 3: return "谷时";
            case 4: return "尖峰";
            case 5: return "超级谷时";
            default: return "未知";
        }
    }
}
