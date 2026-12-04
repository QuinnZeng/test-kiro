package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_data.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_master_data.DwdMasterDataDetailJob;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * 基础数据域 DWD 路由处理函数
 * <p>
 * 严格按照 ETL 设计文档 03_master_data_domain_etl.sql 实现 7 张 DWD 表的加工逻辑：
 * <p>
 * 1. dwd_master_data_geography_detail_si - 地理维度明细宽表
 *    ETL: world_provinces LEFT JOIN world_countries (国家维度退化)
 * <p>
 * 2. dwd_master_data_dict_detail_si - 系统字典明细表
 *    ETL: 枚举翻译(lang/status)
 * <p>
 * 3. dwd_master_data_menu_detail_si - 菜单权限明细宽表
 *    ETL: man_menu 自关联退化父菜单
 * <p>
 * 4. dwd_master_data_message_detail_si - 消息明细宽表
 *    ETL: message_user JOIN message (退化消息信息)
 * <p>
 * 5. dwd_master_data_syslog_detail_si - 系统日志明细事实表
 *    ETL: 枚举翻译(operation)，脱敏处理
 * <p>
 * 6. dwd_master_data_ter_push_detail_si - 终端推送消息明细宽表
 *    ETL: 枚举翻译(push_type/status)
 * <p>
 * 7. dwd_master_data_compliance_detail_si - 并网合规明细宽表
 *    ETL: 枚举翻译(compliance_type/grid_type)
 * <p>
 * 注意：使用 Flink KeyedState (MapState) 而非内存 Map 实现维表缓存
 */
public class MasterDataRouterFunction extends KeyedProcessFunction<String, Tuple2<String, String>, String> {

    private static final Logger LOG = LoggerFactory.getLogger(MasterDataRouterFunction.class);

    private static final DateTimeFormatter DATETIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // ODS 源表名常量
    private static final String TABLE_WORLD_CITIES = "home_energy_storage_server.world_cities";  // [新增] 城市表
    private static final String TABLE_WORLD_PROVINCES = "home_energy_storage_server.world_provinces";
    private static final String TABLE_WORLD_COUNTRIES = "home_energy_storage_server.world_countries";
    private static final String TABLE_SYS_DICT_DATA = "home_energy_storage_server.sys_dict_data";
    private static final String TABLE_MAN_MENU = "home_energy_storage_server.man_menu";
    private static final String TABLE_MESSAGE_USER = "home_energy_storage_server.message_user";
    private static final String TABLE_MESSAGE = "home_energy_storage_server.message";
    private static final String TABLE_SYS_LOG = "home_energy_storage_server.sys_log";
    private static final String TABLE_TER_PUSH_MESSAGE = "home_energy_storage_server.ter_push_message";
    // [修改] 删除 grid_compliance，数据源改为 grid_compliance_template
    private static final String TABLE_GRID_COMPLIANCE_TEMPLATE = "home_energy_storage_server.grid_compliance_template";
    // [新增] 合规模板参数相关表
    private static final String TABLE_GRID_COMPLIANCE_TEMPLATE_DETAIL = "home_energy_storage_server.grid_compliance_template_detail";
    private static final String TABLE_GRID_COMPLIANCE_TEMPLATE_PARA_UNIT = "home_energy_storage_server.grid_compliance_template_para_unit";
    // [新增] 设备合规配置（用于统计设备数）
    private static final String TABLE_IOT_GATEWAY_PROPERTY_COMPLIANCE = "home_energy_storage_server.iot_gateway_property_compliance";
    private static final String TABLE_TERMINAL_EVENT = "home_energy_storage_server.terminal_event_record";

    private final EnvConfig envConfig;
    private transient Connection connection;

    // ========== Flink KeyedState: 维表缓存 ==========
    /** 国家缓存: country_id -> country data */
    private transient MapState<Integer, JSONObject> countryState;
    /** 省份缓存: province_id -> province data [新增] */
    private transient MapState<Integer, JSONObject> provinceState;
    /** 菜单缓存: menu_id -> menu data (用于父菜单退化) */
    private transient MapState<Long, JSONObject> menuState;
    /** 消息缓存: message_id -> message data (用于消息退化) */
    private transient MapState<Long, JSONObject> messageState;
    /** 合规模板缓存: template_id -> template_name [保留但改用途] */
    private transient MapState<Long, String> templateState;
    /** [新增] 参数单位配置缓存: param_key -> unit_config */
    private transient MapState<String, JSONObject> paraUnitState;
    /** [新增] 设备合规统计缓存: template_id -> device_count */
    private transient MapState<Long, Integer> deviceCountCache;

    public MasterDataRouterFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        // 初始化数据库连接（用于预加载维表）
        String jdbcUrl = envConfig.getStarrocksJdbcUrl();
        connection = DriverManager.getConnection(jdbcUrl,
                envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());

        // 初始化 Flink KeyedState
        countryState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("country-state", Types.INT, Types.GENERIC(JSONObject.class)));
        provinceState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("province-state", Types.INT, Types.GENERIC(JSONObject.class)));
        menuState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("menu-state", Types.LONG, Types.GENERIC(JSONObject.class)));
        messageState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("message-state", Types.LONG, Types.GENERIC(JSONObject.class)));
        templateState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("template-state", Types.LONG, Types.STRING));
        paraUnitState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("para-unit-state", Types.STRING, Types.GENERIC(JSONObject.class)));
        deviceCountCache = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("device-count-cache", Types.LONG, Types.INT));

        // 预加载维表数据到 State
        preloadDimTables();

        LOG.info("[MasterDataRouterFunction] Initialized with Flink KeyedState");
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        super.close();
    }

    private void preloadDimTables() {
        try {
            // 加载国家
            String countrySql = "SELECT id, country_zh, country_en, country_code, alpha_code FROM ods_hes_rds_world_countries_si";
            PreparedStatement ps = connection.prepareStatement(countrySql);
            ResultSet rs = ps.executeQuery();
            int countryCount = 0;
            while (rs.next()) {
                JSONObject country = new JSONObject();
                country.put("country_zh", rs.getString("country_zh"));
                country.put("country_en", rs.getString("country_en"));
                country.put("country_code", rs.getString("country_code"));
                country.put("alpha_code", rs.getString("alpha_code"));
                countryState.put(rs.getInt("id"), country);
                countryCount++;
            }
            rs.close();
            ps.close();

            // [新增] 加载省份
            String provinceSql = "SELECT id, province_zh, province_en, province_code, region, latitude, longitude, country_id FROM ods_hes_rds_world_provinces_si";
            ps = connection.prepareStatement(provinceSql);
            rs = ps.executeQuery();
            int provinceCount = 0;
            while (rs.next()) {
                JSONObject province = new JSONObject();
                province.put("province_zh", rs.getString("province_zh"));
                province.put("province_en", rs.getString("province_en"));
                province.put("province_code", rs.getString("province_code"));
                province.put("region", rs.getString("region"));
                province.put("latitude", rs.getBigDecimal("latitude"));
                province.put("longitude", rs.getBigDecimal("longitude"));
                province.put("country_id", rs.getInt("country_id"));
                provinceState.put(rs.getInt("id"), province);
                provinceCount++;
            }
            rs.close();
            ps.close();

            // 加载合规模板
            String templateSql = "SELECT id, name FROM ods_hes_rds_grid_compliance_template_si";
            ps = connection.prepareStatement(templateSql);
            rs = ps.executeQuery();
            int templateCount = 0;
            while (rs.next()) {
                templateState.put(rs.getLong("id"), rs.getString("name"));
                templateCount++;
            }
            rs.close();
            ps.close();

            // [新增] 加载参数单位配置
            String paraUnitSql = "SELECT param_key, unit, download_rule, param_item, common_param_item FROM ods_hes_rds_grid_compliance_template_para_unit_si";
            ps = connection.prepareStatement(paraUnitSql);
            rs = ps.executeQuery();
            int paraUnitCount = 0;
            while (rs.next()) {
                String paramKey = rs.getString("param_key");
                if (paramKey != null) {
                    JSONObject unit = new JSONObject();
                    unit.put("unit", rs.getString("unit"));
                    unit.put("download_rule", rs.getString("download_rule"));
                    unit.put("param_item", rs.getString("param_item"));
                    unit.put("common_param_item", rs.getString("common_param_item"));
                    paraUnitState.put(paramKey, unit);
                    paraUnitCount++;
                }
            }
            rs.close();
            ps.close();

            // [新增] 加载设备合规统计 (按template_id分组计数)
            String deviceCountSql = "SELECT from_template_id, COUNT(*) as cnt FROM ods_hes_rds_iot_gateway_property_compliance_si WHERE from_template_id IS NOT NULL GROUP BY from_template_id";
            ps = connection.prepareStatement(deviceCountSql);
            rs = ps.executeQuery();
            int deviceCountNum = 0;
            while (rs.next()) {
                Long templateId = rs.getLong("from_template_id");
                deviceCountCache.put(templateId, rs.getInt("cnt"));
                deviceCountNum++;
            }
            rs.close();
            ps.close();

            LOG.info("Preloaded {} countries, {} provinces, {} templates, {} paraUnits, {} deviceCounts to Flink State", 
                countryCount, provinceCount, templateCount, paraUnitCount, deviceCountNum);
        } catch (Exception e) {
            LOG.warn("Failed to preload dim tables", e);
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

            if (data == null) {
                LOG.warn("CDC message has no data, sourceName={}, op={}", sourceName, op);
                return;
            }

            // 根据源表路由
            switch (sourceName) {
                // [修改] 地理维度 - 以城市为粒度
                case TABLE_WORLD_CITIES:
                    routeCities(ctx, op, data, before);
                    break;
                case TABLE_WORLD_PROVINCES:
                    updateProvinceState(data, op);
                    break;
                case TABLE_WORLD_COUNTRIES:
                    updateCountryState(data, op);
                    break;

                // 系统字典
                case TABLE_SYS_DICT_DATA:
                    routeDictData(ctx, op, data, before);
                    break;

                // 菜单权限
                case TABLE_MAN_MENU:
                    routeMenu(ctx, op, data, before);
                    updateMenuState(data, op);
                    break;

                // 消息
                case TABLE_MESSAGE_USER:
                    routeMessageUser(ctx, op, data, before);
                    break;
                case TABLE_MESSAGE:
                    updateMessageState(data, op);
                    break;

                // 系统日志
                case TABLE_SYS_LOG:
                    routeSysLog(ctx, op, data, before);
                    break;

                // 终端推送
                case TABLE_TER_PUSH_MESSAGE:
                    routeTerPushMessage(ctx, op, data, before);
                    break;

                // [修改] 并网合规 - 数据源改为grid_compliance_template
                case TABLE_GRID_COMPLIANCE_TEMPLATE:
                    routeComplianceTemplate(ctx, op, data, before);
                    updateTemplateState(data, op);
                    break;
                    
                // [新增] 合规模板参数明细
                case TABLE_GRID_COMPLIANCE_TEMPLATE_DETAIL:
                    routeComplianceTemplateDetail(ctx, op, data, before);
                    break;
                case TABLE_GRID_COMPLIANCE_TEMPLATE_PARA_UNIT:
                    updateParaUnitState(data, op);
                    break;
                    
                // [新增] 设备合规配置 - 更新设备数统计
                case TABLE_IOT_GATEWAY_PROPERTY_COMPLIANCE:
                    updateDeviceCountCache(data, op);
                    break;

                // 终端事件记录（用于DWS event_agg）
                case TABLE_TERMINAL_EVENT:
                    routeTerminalEvent(ctx, op, data, before);
                    break;

                default:
                    LOG.debug("Unhandled source table: {}", sourceName);
            }
        } catch (Exception e) {
            LOG.error("Failed to route message, sourceName={}", sourceName, e);
        }
    }

    // ==================== 路由方法 ====================

    /**
     * [新增] 路由 world_cities -> dwd_master_data_geography_detail_si
     * ETL DWD-1: 以城市为粒度，LEFT JOIN world_provinces LEFT JOIN world_countries
     */
    private void routeCities(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Integer cityId = data.getInteger("id");
        if (cityId == null) {
            LOG.warn("Skipping world_cities with null id");
            return;
        }

        JSONObject output = new JSONObject();
        
        // ========== 主键：城市ID ==========
        output.put("city_id", cityId);
        
        // ========== 城市维度 ==========
        output.put("city_zh", data.getString("city_zh"));
        output.put("city_en", data.getString("city_en"));
        output.put("city_latitude", data.getBigDecimal("latitude"));
        output.put("city_longitude", data.getBigDecimal("longitude"));
        
        // ========== 省份维度（退化） ==========
        Integer provinceId = data.getInteger("province_id");
        output.put("province_id", provinceId);
        
        JSONObject province = provinceState.get(provinceId);
        Integer countryId = null;
        if (province != null) {
            output.put("province_zh", province.getString("province_zh"));
            output.put("province_en", province.getString("province_en"));
            output.put("province_code", province.getString("province_code"));
            output.put("region", province.getString("region"));
            output.put("province_latitude", province.getBigDecimal("latitude"));
            output.put("province_longitude", province.getBigDecimal("longitude"));
            countryId = province.getInteger("country_id");
        }
        
        // ========== 国家维度（退化） ==========
        output.put("country_id", countryId);
        JSONObject country = countryState.get(countryId);
        if (country != null) {
            output.put("country_zh", country.getString("country_zh"));
            output.put("country_en", country.getString("country_en"));
            output.put("country_code", country.getString("country_code"));
            output.put("alpha_code", country.getString("alpha_code"));
        }

        ctx.output(DwdMasterDataDetailJob.TAG_GEOGRAPHY, buildOutputMessage(op, output, before));
    }

    /**
     * [保留但不再作为主路由] 路由 world_provinces -> 仅用于更新省份State
     * ETL已改为以城市为粒度
     */
    private void routeProvinces(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        // 改为仅更新State，不再输出到geography
        updateProvinceState(data, op);
    }

    /**
     * 路由 sys_dict_data -> dwd_master_data_dict_detail_si
     * ETL: 枚举翻译(lang/status)
     */
    private void routeDictData(Context ctx, String op, JSONObject data, JSONObject before) {
        Long dictId = data.getLong("id");
        if (dictId == null) {
            LOG.warn("Skipping dict_data with null id");
            return;
        }

        JSONObject output = new JSONObject();
        output.put("dict_id", dictId);
        output.put("dict_type", data.getString("dict_type"));
        output.put("dict_label", data.getString("dict_label"));
        output.put("dict_value", data.getString("dict_value"));
        output.put("dict_sort", data.getInteger("dict_sort"));

        // 语言枚举翻译 (ETL: CASE lang WHEN 0 THEN '中文' WHEN 1 THEN '英文' WHEN 2 THEN '日文' ELSE '未知' END)
        Integer lang = data.getInteger("lang");
        output.put("lang", lang);
        output.put("lang_desc", translateLang(lang));

        output.put("is_default", data.getInteger("is_default"));

        // 状态枚举翻译 (ETL: CASE status WHEN '0' THEN '正常' WHEN '1' THEN '停用' ELSE '未知' END)
        String status = data.getString("status");
        output.put("status", status);
        output.put("status_desc", translateDictStatus(status));

        output.put("update_time", data.getString("update_time"));

        ctx.output(DwdMasterDataDetailJob.TAG_DICT, buildOutputMessage(op, output, before));
    }

    /**
     * 路由 man_menu -> dwd_master_data_menu_detail_si
     * ETL: 自关联退化父菜单
     */
    private void routeMenu(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long menuId = data.getLong("id");
        if (menuId == null) {
            LOG.warn("Skipping man_menu with null id");
            return;
        }

        JSONObject output = new JSONObject();
        output.put("menu_id", menuId);
        output.put("title", data.getString("title"));

        // 父菜单自关联退化 (从 Flink State 获取)
        Long parentId = data.getLong("parent");
        output.put("parent", parentId);
        JSONObject parentMenu = menuState.get(parentId);
        output.put("parent_title", parentMenu != null ? parentMenu.getString("title") : null);

        // 类型枚举翻译 (ETL: CASE type WHEN 0 THEN '页面' WHEN 1 THEN '按钮' ELSE '未知' END)
        Integer type = data.getInteger("type");
        output.put("type", type);
        output.put("type_desc", translateMenuType(type));

        // 状态枚举翻译 (ETL: CASE status WHEN 0 THEN '关闭' WHEN 1 THEN '开启' ELSE '未知' END)
        Integer status = data.getInteger("status");
        output.put("status", status);
        output.put("status_desc", translateMenuStatus(status));

        output.put("spread", data.getInteger("spread"));
        output.put("rank", data.getInteger("rank"));
        output.put("path", data.getString("path"));
        output.put("component", data.getString("component"));
        output.put("turnover_time", data.getString("turnover_time"));

        ctx.output(DwdMasterDataDetailJob.TAG_MENU, buildOutputMessage(op, output, before));
    }

    /**
     * 路由 message_user -> dwd_master_data_message_detail_si
     * ETL: JOIN message (退化消息信息)
     */
    private void routeMessageUser(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long muId = data.getLong("id");
        if (muId == null) {
            LOG.warn("Skipping message_user with null id");
            return;
        }

        JSONObject output = new JSONObject();
        output.put("mu_id", muId);

        // 消息维度退化 (从 Flink State 获取)
        Long messageId = data.getLong("message_id");
        output.put("message_id", messageId);
        JSONObject msg = messageState.get(messageId);
        if (msg != null) {
            output.put("msg_title", msg.getString("msg_title"));
            output.put("msg_name", msg.getString("msg_name"));
            output.put("priority", msg.getInteger("priority") != null ? msg.getInteger("priority") : data.getInteger("priority"));
            output.put("gateway_id", msg.getString("gateway_id") != null ? msg.getString("gateway_id") : data.getString("gateway_id"));
        } else {
            output.put("priority", data.getInteger("priority"));
            output.put("gateway_id", data.getString("gateway_id"));
        }

        output.put("user_id", data.getLong("user_id"));

        // 用户类型枚举翻译 (ETL: CASE user_type WHEN 1 THEN '终端用户' WHEN 2 THEN '安装商' WHEN 3 THEN '管理员' ELSE '未知' END)
        Integer userType = data.getInteger("user_type");
        output.put("user_type", userType);
        output.put("user_type_desc", translateUserType(userType));

        // 已读状态枚举翻译 (ETL: CASE read WHEN 0 THEN '未读' WHEN 1 THEN '已读' ELSE '未知' END)
        Integer read = data.getInteger("read");
        output.put("read", read);
        output.put("read_desc", translateReadStatus(read));

        // 关闭状态枚举翻译 (ETL: CASE closed WHEN 0 THEN '未关闭' WHEN 1 THEN '已关闭' ELSE '未知' END)
        Integer closed = data.getInteger("closed");
        output.put("closed", closed);
        output.put("closed_desc", translateClosedStatus(closed));

        output.put("expire_time", data.getString("expire_time"));
        output.put("created_time", data.getString("created_time"));

        ctx.output(DwdMasterDataDetailJob.TAG_MESSAGE, buildOutputMessage(op, output, before));
    }

    /**
     * 路由 sys_log -> dwd_master_data_syslog_detail_si
     * ETL: 枚举翻译(operation)，脱敏处理(不写入 parameter/result_json)
     */
    private void routeSysLog(Context ctx, String op, JSONObject data, JSONObject before) {
        Long logId = data.getLong("id");
        if (logId == null) {
            LOG.warn("Skipping sys_log with null id");
            return;
        }

        JSONObject output = new JSONObject();
        output.put("log_id", logId);
        output.put("title", data.getString("title"));
        output.put("action", data.getString("action"));

        // 操作类型枚举翻译
        String operation = data.getString("operation");
        output.put("operation", operation);
        output.put("operation_desc", translateOperation(operation));

        output.put("company_id", data.getLong("company_id"));
        output.put("operator", data.getString("operator"));
        output.put("result", data.getInteger("result"));
        output.put("response_time", data.getLong("time"));
        output.put("creation_time", data.getString("creation_time"));

        ctx.output(DwdMasterDataDetailJob.TAG_SYSLOG, buildOutputMessage(op, output, before));
    }

    /**
     * 路由 ter_push_message -> dwd_master_data_ter_push_detail_si
     * ETL: 枚举翻译(push_type/status)
     */
    private void routeTerPushMessage(Context ctx, String op, JSONObject data, JSONObject before) {
        Long pushId = data.getLong("id");
        if (pushId == null) {
            LOG.warn("Skipping ter_push_message with null id");
            return;
        }

        JSONObject output = new JSONObject();
        output.put("push_id", pushId);
        output.put("title", data.getString("title"));

        // 推送类型枚举翻译 (ETL: CASE push_type WHEN 1 THEN '终端用户' WHEN 2 THEN '安装商账号' ELSE '未知' END)
        Integer pushType = data.getInteger("push_type");
        output.put("push_type", pushType);
        output.put("push_type_desc", translatePushType(pushType));

        output.put("target_type", data.getInteger("type"));
        output.put("target_id", null);
        output.put("user_id", null);
        output.put("gateway_id", data.getString("gateway_id"));

        // 推送状态枚举翻译 (ETL: CASE status WHEN 0 THEN '待发送' WHEN 1 THEN '已发送' WHEN 2 THEN '已阅读' WHEN 3 THEN '发送失败' ELSE '未知' END)
        Integer status = data.getInteger("status");
        output.put("status", status);
        output.put("status_desc", translatePushStatus(status));

        output.put("send_time", data.getString("start_time"));
        output.put("read_time", null);
        output.put("create_time", data.getString("creation_time"));

        ctx.output(DwdMasterDataDetailJob.TAG_TER_PUSH, buildOutputMessage(op, output, before));
    }

    /**
     * [重构] 路由 grid_compliance_template -> dwd_master_data_compliance_detail_si
     * ETL DWD-7: 数据源从grid_compliance改为grid_compliance_template，status=3条件
     * 字段：22个（compliance_id, parent_id, rule_name_en/zh, rule_type/desc, low_version, 
     *       status/desc, local/global_default_flag, country_id/zh, province_id/zh, 
     *       param_count, device_count, create_time, update_time, create_by, update_by）
     */
    private void routeComplianceTemplate(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long complianceId = data.getLong("id");
        if (complianceId == null) {
            LOG.warn("Skipping grid_compliance_template with null id");
            return;
        }
        
        // ETL条件：只取已审核的模板(status=3)
        Integer status = data.getInteger("status");
        if (status == null || status != 3) {
            LOG.debug("Skipping grid_compliance_template with status != 3, id={}, status={}", complianceId, status);
            return;
        }

        JSONObject output = new JSONObject();
        output.put("compliance_id", complianceId);
        output.put("parent_id", data.getLong("parent_id"));
        output.put("rule_name_en", data.getString("name_en"));
        output.put("rule_name_zh", data.getString("name_zh"));
        
        // 规则类型及描述
        Integer ruleType = data.getInteger("rule_type");
        output.put("rule_type", ruleType);
        output.put("rule_type_desc", translateRuleType(ruleType));
        
        output.put("low_version", data.getString("low_version"));
        output.put("status", status);
        output.put("status_desc", translateTemplateStatus(status));
        output.put("local_default_flag", data.getInteger("local_default_flag"));
        output.put("global_default_flag", data.getInteger("global_default_flag"));
        
        // 国家维度退化
        Integer countryId = data.getInteger("country_id");
        output.put("country_id", countryId);
        JSONObject country = countryState.get(countryId);
        output.put("country_zh", country != null ? country.getString("country_zh") : null);
        
        // 省份维度退化
        Integer provinceId = data.getInteger("province_id");
        output.put("province_id", provinceId);
        JSONObject province = provinceState.get(provinceId);
        output.put("province_zh", province != null ? province.getString("province_zh") : null);
        
        // 统计：参数数量（通过查询StarRocks获取）
        output.put("param_count", getParamCount(complianceId));
        
        // 统计：使用设备数（从缓存获取）
        Integer deviceCount = deviceCountCache.get(complianceId);
        output.put("device_count", deviceCount != null ? deviceCount : 0);
        
        output.put("create_time", data.getString("create_time"));
        output.put("update_time", data.getString("update_time"));
        output.put("create_by", data.getString("apply_account"));
        output.put("update_by", data.getString("verify_account"));

        ctx.output(DwdMasterDataDetailJob.TAG_COMPLIANCE, buildOutputMessage(op, output, before));
    }
    
    /**
     * [新增] 路由 grid_compliance_template_detail -> dwd_master_data_compliance_param_detail_si
     * ETL DWD-8: LEFT JOIN grid_compliance_template_para_unit
     * 字段：20个
     */
    private void routeComplianceTemplateDetail(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        Long detailId = data.getLong("id");
        if (detailId == null) {
            LOG.warn("Skipping grid_compliance_template_detail with null id");
            return;
        }

        JSONObject output = new JSONObject();
        output.put("detail_id", detailId);
        output.put("template_id", data.getLong("system_id"));
        output.put("head_line_dic", data.getString("head_line_dic"));
        output.put("sub_title_dic", data.getString("sub_title_dic"));
        
        String paramKey = data.getString("param_key");
        output.put("param_key", paramKey);
        output.put("param_name", data.getString("param_name"));
        output.put("param_type", data.getInteger("type"));
        output.put("default_value", data.getString("default_value"));
        output.put("min_value", data.getString("min_value"));
        output.put("max_value", data.getString("max_value"));
        output.put("detail_unit", data.getString("unit"));
        output.put("accuracy", data.getInteger("accuracy"));
        output.put("rate", data.getBigDecimal("rate"));
        output.put("need_send", data.getInteger("need_send"));
        output.put("app_hide", data.getInteger("hide_flag"));
        output.put("web_hide", data.getInteger("web_hide_flag"));
        output.put("sort_order", data.getInteger("rank"));
        
        // 关联参数单位配置表（从State获取）
        JSONObject paraUnit = paraUnitState.get(paramKey);
        if (paraUnit != null) {
            output.put("unit_config", paraUnit.getString("unit"));
            output.put("download_rule", paraUnit.getString("download_rule"));
            output.put("hawaii_param_item", paraUnit.getString("param_item"));
            output.put("common_param_item", paraUnit.getString("common_param_item"));
        } else {
            output.put("unit_config", null);
            output.put("download_rule", null);
            output.put("hawaii_param_item", null);
            output.put("common_param_item", null);
        }

        ctx.output(DwdMasterDataDetailJob.TAG_COMPLIANCE_PARAM, buildOutputMessage(op, output, before));
    }
    
    /**
     * [删除原方法] routeGridCompliance - 数据源已改为grid_compliance_template
     */

    /**
     * 路由 terminal_event_record -> dwd_master_data_event_detail_si
     * ETL: 直接透传到DWD，添加 account_type 枚举翻译
     */
    private void routeTerminalEvent(Context ctx, String op, JSONObject data, JSONObject before) {
        Long eventId = data.getLong("id");
        if (eventId == null) {
            LOG.warn("Skipping terminal_event_record with null id");
            return;
        }

        JSONObject output = new JSONObject();
        output.put("event_id", eventId);
        output.put("event_type", data.getString("event_type"));
        output.put("user_id", data.getLong("user_id"));

        // 账户类型枚举翻译 (ETL: CASE account_type WHEN 1 THEN '安装商端' WHEN 2 THEN '终端用户端' ELSE '未知' END)
        Integer accountType = data.getInteger("account_type");
        output.put("account_type", accountType);
        output.put("account_type_desc", translateAccountType(accountType));

        output.put("create_time", data.getString("create_time"));

        ctx.output(DwdMasterDataDetailJob.TAG_EVENT, buildOutputMessage(op, output, before));
    }

    // ==================== State 更新方法 ====================

    private void updateCountryState(JSONObject data, String op) throws Exception {
        Integer id = data.getInteger("id");
        if (id == null) return;
        if ("d".equals(op)) {
            countryState.remove(id);
        } else {
            JSONObject country = new JSONObject();
            country.put("country_zh", data.getString("country_zh"));
            country.put("country_en", data.getString("country_en"));
            country.put("country_code", data.getString("country_code"));
            country.put("alpha_code", data.getString("alpha_code"));
            countryState.put(id, country);
        }
    }
    
    /** [新增] 更新省份State */
    private void updateProvinceState(JSONObject data, String op) throws Exception {
        Integer id = data.getInteger("id");
        if (id == null) return;
        if ("d".equals(op)) {
            provinceState.remove(id);
        } else {
            JSONObject province = new JSONObject();
            province.put("province_zh", data.getString("province_zh"));
            province.put("province_en", data.getString("province_en"));
            province.put("province_code", data.getString("province_code"));
            province.put("region", data.getString("region"));
            province.put("latitude", data.getBigDecimal("latitude"));
            province.put("longitude", data.getBigDecimal("longitude"));
            province.put("country_id", data.getInteger("country_id"));
            provinceState.put(id, province);
        }
    }

    private void updateMenuState(JSONObject data, String op) throws Exception {
        Long id = data.getLong("id");
        if (id == null) return;
        if ("d".equals(op)) {
            menuState.remove(id);
        } else {
            JSONObject menu = new JSONObject();
            menu.put("title", data.getString("title"));
            menuState.put(id, menu);
        }
    }

    private void updateMessageState(JSONObject data, String op) throws Exception {
        Long id = data.getLong("id");
        if (id == null) return;
        if ("d".equals(op)) {
            messageState.remove(id);
        } else {
            JSONObject msg = new JSONObject();
            msg.put("msg_title", data.getString("msg_title"));
            msg.put("msg_name", data.getString("msg_name"));
            msg.put("priority", data.getInteger("priority"));
            msg.put("gateway_id", data.getString("gateway_id"));
            messageState.put(id, msg);
        }
    }

    private void updateTemplateState(JSONObject data, String op) throws Exception {
        Long id = data.getLong("id");
        if (id == null) return;
        if ("d".equals(op)) {
            templateState.remove(id);
        } else {
            templateState.put(id, data.getString("name"));
        }
    }
    
    /** [新增] 更新参数单位State */
    private void updateParaUnitState(JSONObject data, String op) throws Exception {
        String paramKey = data.getString("param_key");
        if (paramKey == null) return;
        if ("d".equals(op)) {
            paraUnitState.remove(paramKey);
        } else {
            JSONObject unit = new JSONObject();
            unit.put("unit", data.getString("unit"));
            unit.put("download_rule", data.getString("download_rule"));
            unit.put("param_item", data.getString("param_item"));
            unit.put("common_param_item", data.getString("common_param_item"));
            paraUnitState.put(paramKey, unit);
        }
    }
    
    /** [新增] 更新设备数量缓存 */
    private void updateDeviceCountCache(JSONObject data, String op) throws Exception {
        Long templateId = data.getLong("from_template_id");
        if (templateId == null) return;
        
        Integer current = deviceCountCache.get(templateId);
        if (current == null) current = 0;
        
        if ("d".equals(op)) {
            deviceCountCache.put(templateId, Math.max(0, current - 1));
        } else if ("c".equals(op)) {
            deviceCountCache.put(templateId, current + 1);
        }
        // update操作不改变计数
    }
    
    /** [新增] 获取模板参数数量（查询StarRocks） */
    private int getParamCount(Long templateId) {
        try {
            String sql = "SELECT COUNT(*) FROM ods_hes_rds_grid_compliance_template_detail_si WHERE system_id = ?";
            PreparedStatement ps = connection.prepareStatement(sql);
            ps.setLong(1, templateId);
            ResultSet rs = ps.executeQuery();
            int count = 0;
            if (rs.next()) {
                count = rs.getInt(1);
            }
            rs.close();
            ps.close();
            return count;
        } catch (Exception e) {
            LOG.warn("Failed to get param count for templateId={}", templateId, e);
            return 0;
        }
    }

    // ==================== 工具方法 ====================

    private JSONObject getDataFromCdc(JSONObject cdcJson, String op) {
        if ("d".equals(op)) {
            return cdcJson.getJSONObject("before");
        } else {
            JSONObject data = cdcJson.getJSONObject("after");
            if (data == null) {
                data = cdcJson.getJSONObject("data");
            }
            return data;
        }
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

    // ==================== 枚举翻译方法 ====================

    private String translateLang(Integer lang) {
        if (lang == null) return "未知";
        switch (lang) {
            case 0: return "中文";
            case 1: return "英文";
            case 2: return "日文";
            default: return "未知";
        }
    }

    private String translateDictStatus(String status) {
        if (status == null) return "未知";
        switch (status) {
            case "0": return "正常";
            case "1": return "停用";
            default: return "未知";
        }
    }

    private String translateMenuType(Integer type) {
        if (type == null) return "未知";
        switch (type) {
            case 0: return "页面";
            case 1: return "按钮";
            default: return "未知";
        }
    }

    private String translateMenuStatus(Integer status) {
        if (status == null) return "未知";
        switch (status) {
            case 0: return "关闭";
            case 1: return "开启";
            default: return "未知";
        }
    }

    private String translateUserType(Integer type) {
        if (type == null) return "未知";
        switch (type) {
            case 1: return "终端用户";
            case 2: return "安装商";
            case 3: return "管理员";
            default: return "未知";
        }
    }

    private String translateReadStatus(Integer status) {
        if (status == null) return "未知";
        switch (status) {
            case 0: return "未读";
            case 1: return "已读";
            default: return "未知";
        }
    }

    private String translateClosedStatus(Integer status) {
        if (status == null) return "未知";
        switch (status) {
            case 0: return "未关闭";
            case 1: return "已关闭";
            default: return "未知";
        }
    }

    private String translateOperation(String operation) {
        if (operation == null) return "未知";
        switch (operation) {
            case "登录":
            case "LOGIN":
                return "登录";
            case "新增":
            case "INSERT":
                return "新增";
            case "修改":
            case "UPDATE":
                return "修改";
            case "删除":
            case "DELETE":
                return "删除";
            case "查询":
            case "SELECT":
                return "查询";
            default:
                return operation;
        }
    }

    private String translatePushType(Integer type) {
        if (type == null) return "未知";
        switch (type) {
            case 1: return "终端用户";
            case 2: return "安装商账号";
            default: return "未知";
        }
    }

    private String translatePushStatus(Integer status) {
        if (status == null) return "未知";
        switch (status) {
            case 0: return "待发送";
            case 1: return "已发送";
            case 2: return "已阅读";
            case 3: return "发送失败";
            default: return "未知";
        }
    }

    private String translateComplianceType(Integer type) {
        if (type == null) return "未知";
        switch (type) {
            case 1: return "IEEE1547";
            case 2: return "Rule21";
            case 3: return "AS-NZS4777.2";
            default: return "未知";
        }
    }
    
    /** [新增] 翻译规则类型（ETL DWD-7） */
    private String translateRuleType(Integer ruleType) {
        if (ruleType == null) return "未知";
        switch (ruleType) {
            case 1: return "IEEE1547";
            case 2: return "HECO";
            case 3: return "Rule21";
            case 4: return "AS4777.2-A";
            case 5: return "AS4777.3-B";
            case 6: return "AS4777.4-C";
            case 7: return "AS4777.4-NZ";
            default: return "规则类型" + ruleType;
        }
    }
    
    /** [新增] 翻译模板状态（ETL DWD-7） */
    private String translateTemplateStatus(Integer status) {
        if (status == null) return "未知";
        switch (status) {
            case 0: return "草稿";
            case 1: return "待审核";
            case 2: return "已退回";
            case 3: return "已审核";
            default: return "未知";
        }
    }

    private String translateAccountType(Integer type) {
        if (type == null) return "未知";
        switch (type) {
            case 1: return "安装商端";
            case 2: return "终端用户端";
            default: return "未知";
        }
    }
}
