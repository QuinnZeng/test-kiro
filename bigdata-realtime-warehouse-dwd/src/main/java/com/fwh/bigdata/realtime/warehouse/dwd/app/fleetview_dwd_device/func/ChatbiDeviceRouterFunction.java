package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.ChatbiDataCleaner;
import com.fwh.bigdata.realtime.warehouse.common.utils.ChatbiEnumTranslator;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_device.DwdDeviceDetailJob;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * ChatBI 设备域 DWD 路由处理函数
 * <p>
 * 严格按照 ETL 设计文档 01_device_domain_etl.sql 实现 7 张 DWD 表的处理逻辑：
 * <p>
 * 1. dwd_device_info_detail_si - 设备信息明细宽表
 *    ETL逻辑: iot_gateway LEFT JOIN 7张属性扩展表
 *    实现: 使用 KeyedState 缓存主表和各属性表数据，任一表变化触发 JOIN 输出
 * <p>
 * 2. dwd_device_infi_detail_si - aPower子设备明细表
 *    ETL逻辑: 直接从 iot_infi 读取，枚举翻译
 * <p>
 * 3. dwd_device_accessory_detail_si - 设备配件明细表
 *    ETL逻辑: ter_fhp_accessory UNION ALL iot_gateway_third_accessory
 * <p>
 * 4. dwd_device_accessory_install_record_si - 配件安装记录明细
 *    ETL逻辑: 直接从 iot_gateway_accessory_record 读取
 * <p>
 * 5. dwd_device_spare_parts_track_detail_si - 配件物流跟踪明细
 *    ETL逻辑: 直接从 iot_gateway_spare_parts_order_track 读取
 * <p>
 * 6. dwd_device_data_card_detail_si - 流量卡明细宽表
 *    ETL逻辑: 直接从 iot_gateway_data_card 读取，计算 usage_rate
 * <p>
 * 7. dwd_device_dpt_protocol_detail_si - 点表协议明细宽表
 *    ETL逻辑: dpt_info LEFT JOIN modbus/aws 子查询获取 field_count
 * <p>
 * 注意：本函数需要使用 keyBy(gateway_id) 后调用，以支持 KeyedState
 */
public class ChatbiDeviceRouterFunction extends KeyedProcessFunction<String, Tuple2<String, String>, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ChatbiDeviceRouterFunction.class);

    // ODS 源表名常量
    private static final String TABLE_IOT_GATEWAY = "home_energy_storage_server.iot_gateway";
    private static final String TABLE_PROPERTY_VERSION = "home_energy_storage_server.iot_gateway_property_version";
    private static final String TABLE_SETTING = "home_energy_storage_server.iot_gateway_setting";
    private static final String TABLE_PROPERTY_SYSTEM = "home_energy_storage_server.iot_gateway_property_system";
    private static final String TABLE_PROPERTY_SOLAR = "home_energy_storage_server.iot_gateway_property_solar";
    private static final String TABLE_PROPERTY_GENERATOR = "home_energy_storage_server.iot_gateway_property_generator";
    private static final String TABLE_PROPERTY_SLOAD = "home_energy_storage_server.iot_gateway_property_sload";
    private static final String TABLE_PROPERTY_APBOX = "home_energy_storage_server.iot_gateway_property_apbox";
    // [新增] 合规配置相关表
    private static final String TABLE_PROPERTY_COMPLIANCE = "home_energy_storage_server.iot_gateway_property_compliance";
    private static final String TABLE_COMPLIANCE_TEMPLATE = "home_energy_storage_server.grid_compliance_template";
    // [新增] VPP容量配置表
    private static final String TABLE_PROGRAM_DEVICE_CAP = "home_energy_storage_server.program_device_cap";
    // [新增] 安装商公司及地区表
    private static final String TABLE_T_COMPANY = "home_energy_storage_server.t_company";
    private static final String TABLE_T_WORLD_COUNTRIES = "home_energy_storage_server.t_world_countries";
    private static final String TABLE_T_WORLD_PROVINCES = "home_energy_storage_server.t_world_provinces";
    // [新增] 型号配置表
    private static final String TABLE_DEVICE_CAP_CONFIG = "home_energy_storage_server.device_cap_config";
    // 原有表
    private static final String TABLE_IOT_INFI = "home_energy_storage_server.iot_infi";
    private static final String TABLE_FHP_ACCESSORY = "home_energy_storage_server.ter_fhp_accessory";
    private static final String TABLE_THIRD_ACCESSORY = "home_energy_storage_server.iot_gateway_third_accessory";
    private static final String TABLE_ACCESSORY_RECORD = "home_energy_storage_server.iot_gateway_accessory_record";
    private static final String TABLE_SPARE_PARTS = "home_energy_storage_server.iot_gateway_spare_parts_order_track";
    private static final String TABLE_DATA_CARD = "home_energy_storage_server.iot_gateway_data_card";
    private static final String TABLE_DPT_INFO = "home_energy_storage_server.dpt_info";
    private static final String TABLE_DPT_MODBUS = "home_energy_storage_server.dpt_info_modbus";
    private static final String TABLE_DPT_AWS = "home_energy_storage_server.dpt_info_aws";

    private final EnvConfig envConfig;

    // ========== KeyedState: 按 gateway_id 分区的状态 ==========
    
    /** 主表状态: gateway_id -> iot_gateway 数据 */
    private transient MapState<String, JSONObject> mainTableState;
    
    /** 属性扩展表状态 (7张表) */
    private transient MapState<String, JSONObject> versionState;
    private transient MapState<String, JSONObject> settingState;
    private transient MapState<String, JSONObject> systemState;
    private transient MapState<String, JSONObject> solarState;
    private transient MapState<String, JSONObject> generatorState;
    private transient MapState<String, JSONObject> sloadState;
    private transient MapState<String, JSONObject> apboxState;
    
    /** [新增] 合规配置状态 */
    private transient MapState<String, JSONObject> complianceState;
    /** [新增] VPP容量配置状态 */
    private transient MapState<String, JSONObject> deviceCapState;
    
    /** [新增] TOU/PCS/BB 相关状态 - 用于设备宽表新增25字段 */
    private transient MapState<String, JSONObject> touSettingState;      // tou_setting主表
    private transient MapState<String, JSONObject> touAdvanceState;      // tou_setting_advance子表
    private transient MapState<String, JSONObject> touExtraState;        // tou_setting_extra子表(BB设置)
    private transient MapState<String, JSONObject> propertyModeState;    // property_mode(SOC配置)

    /** JDBC 连接 (用于 dpt_info 的 field_count 子查询) */
    private transient Connection connection;

    /** 冷启动预加载数据 */
    private transient Map<String, Map<String, JSONObject>> preloadedData;
    
    /** [新增] 维表缓存 */
    private transient Map<Long, JSONObject> companyCache;      // 公司缓存: company_id -> company_data
    private transient Map<Long, JSONObject> countryCache;      // 国家缓存: country_id -> country_data
    private transient Map<Long, JSONObject> provinceCache;     // 省份缓存: province_id -> province_data (含坐标)
    private transient Map<Long, JSONObject> cityCache;         // 城市缓存: city_id -> city_data (含坐标)
    private transient Map<Long, JSONObject> templateCache;     // 合规模板缓存: template_id -> template_data
    private transient Map<String, JSONObject> capConfigCache;  // 型号配置缓存: pe_hw_version -> config_data
    
    /** [新增] 聚合数据缓存（infi和配件） */
    private transient Map<String, JSONObject> infiAggCache;    // aPower聚合: gateway_id -> agg_data
    private transient Map<String, JSONObject> accessoryAggCache; // 配件聚合: gateway_id -> agg_data
    
    /** [新增] TOU/PCS/BB 聚合缓存 - 用于设备宽表新增25字段 */
    private transient Map<String, JSONObject> touAggCache;       // TOU套餐聚合: gateway_id -> tou_agg_data
    private transient Map<Long, String> electricCompanyCache;    // 电力公司缓存: company_id -> lse_name

    public ChatbiDeviceRouterFunction(EnvConfig envConfig) {
        this.envConfig = envConfig;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);

        // 初始化 KeyedState
        mainTableState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("main-iot-gateway", Types.STRING, Types.GENERIC(JSONObject.class)));
        versionState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-version", Types.STRING, Types.GENERIC(JSONObject.class)));
        settingState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-setting", Types.STRING, Types.GENERIC(JSONObject.class)));
        systemState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-system", Types.STRING, Types.GENERIC(JSONObject.class)));
        solarState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-solar", Types.STRING, Types.GENERIC(JSONObject.class)));
        generatorState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-generator", Types.STRING, Types.GENERIC(JSONObject.class)));
        sloadState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-sload", Types.STRING, Types.GENERIC(JSONObject.class)));
        apboxState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-apbox", Types.STRING, Types.GENERIC(JSONObject.class)));
        // [新增] 合规配置状态
        complianceState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-compliance", Types.STRING, Types.GENERIC(JSONObject.class)));
        // [新增] VPP容量配置状态
        deviceCapState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-device-cap", Types.STRING, Types.GENERIC(JSONObject.class)));
        
        // [新增] TOU/PCS/BB 相关状态初始化
        touSettingState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-tou-setting", Types.STRING, Types.GENERIC(JSONObject.class)));
        touAdvanceState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-tou-advance", Types.STRING, Types.GENERIC(JSONObject.class)));
        touExtraState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-tou-extra-bb", Types.STRING, Types.GENERIC(JSONObject.class)));
        propertyModeState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("dim-property-mode", Types.STRING, Types.GENERIC(JSONObject.class)));

        // JDBC 连接
        String jdbcUrl = envConfig.getStarrocksJdbcUrl();
        connection = DriverManager.getConnection(jdbcUrl,
                envConfig.getStarrocksUsername(), envConfig.getStarrocksPassword());

        // 冷启动预加载属性表数据
        preloadedData = new HashMap<>();
        companyCache = new HashMap<>();
        countryCache = new HashMap<>();
        provinceCache = new HashMap<>();
        cityCache = new HashMap<>();
        templateCache = new HashMap<>();
        capConfigCache = new HashMap<>();
        infiAggCache = new HashMap<>();
        accessoryAggCache = new HashMap<>();
        touAggCache = new HashMap<>();
        electricCompanyCache = new HashMap<>();
        preloadDimTables();

        LOG.info("[ChatbiDeviceRouterFunction] Initialized with KeyedState for multi-table JOIN (ETL compliant)");
    }

    /**
     * 冷启动预加载所有属性扩展表和维表
     * 解决冷启动时主表先到、属性表后到导致的数据不完整问题
     * 严格按照ETL文档中的表和字段进行预加载
     */
    private void preloadDimTables() {
        try {
            // 预加载 property_version
            preloadTable("version", 
                "SELECT gateway_id, aws_version, app_version, ibg_main_version, ems_device_ver, firm_upgrade_time " +
                "FROM ods_hes_rds_iot_gateway_property_version_si", "gateway_id");
            
            // 预加载 setting - 修正：添加 is_use=1 条件，只取当前使用的模式
            preloadTable("setting",
                "SELECT gateway_id, pattern, enable FROM ods_hes_rds_iot_gateway_setting_si WHERE is_use = 1", "gateway_id");
            
            // 预加载 property_system - 扩展字段
            preloadTable("system",
                "SELECT gateway_id, off_grid_flag, grid_export_enable, is_three_phase_install, rated_grid_hz, rated_pwr, " +
                "backup_solution, mpan_grid_cur_lim, main_panel_rate, grid_phase_con_set, rated_grid_volt, " +
                "electric_supply, bs_rely_en, grid_soft_limit, is_pcs_dischg_en, grid_import_limit " +
                "FROM ods_hes_rds_iot_gateway_property_system_si", "gateway_id");
            
            // 预加载 property_solar - 扩展全部字段
            preloadTable("solar",
                "SELECT gateway_id, install_proximal_solar, solar_rated_power, remote_solar_en, remote_solar_mode, " +
                "nem_pv_rated_power, load_solar_amount, load_solar1_rated_power, load_solar2_rated_power, " +
                "mains_solar_rated_power, before_pv_meter_rated_power, dsp_nem_pv_en, dsp_nem_pv_rate_power, " +
                "agate_pv_export_en, three_ph_pv_enb, install_pv1_port, install_pv2_port, pv1_rated_power, " +
                "pv2_rated_power, pv_split_ct_en, pv_split_ct_rate_pwr, grid_split_ct_en, split_ct_grid_pv, " +
                "mpan_pv1_en, mpan_pv2_en, mpan_pv1_rated_power, mpan_pv2_rated_power, apbox20_pv " +
                "FROM ods_hes_rds_iot_gateway_property_solar_si", "gateway_id");
            
            // 预加载 property_generator
            preloadTable("generator",
                "SELECT gateway_id, generator_start_result FROM ods_hes_rds_iot_gateway_property_generator_si", "gateway_id");
            
            // 预加载 property_sload - 需要id字段用于判断是否有记录
            preloadTable("sload",
                "SELECT gateway_id, id FROM ods_hes_rds_iot_gateway_property_sload_si", "gateway_id");
            
            // 预加载 property_apbox
            preloadTable("apbox",
                "SELECT gateway_id, apbox20_para FROM ods_hes_rds_iot_gateway_property_apbox_si", "gateway_id");
            
            // [新增] 预加载 property_compliance - 合规配置
            preloadTable("compliance",
                "SELECT gateway_id, id, from_template_id, template_from_type, send_status, create_time, update_time, " +
                "compliance_para, comp_type_para, permit_service_para, soft_start_ramp_para, ui_mode_para, " +
                "ride_through_para, cons_power_fact_para, cons_react_power_para, vol_act_power_para, " +
                "ac_reac_power_para, vol_react_power_para, freq_droop_para, normal_ramp_para, " +
                "quick_check_para, new_compliance_para " +
                "FROM ods_hes_rds_iot_gateway_property_compliance_si", "gateway_id");
            
            // [新增] 预加载 program_device_cap - VPP容量配置
            preloadTable("deviceCap",
                "SELECT gateway_id, rtg_max_discharge_rate_w, rtg_max_charge_rate_w, rtg_max_wh " +
                "FROM ods_hes_rds_program_device_cap_si", "gateway_id");
            
            // [新增] 预加载 t_company - 安装商公司
            preloadCompanyTable();
            
            // [新增] 预加载 t_world_countries - 国家
            preloadCountryTable();
            
            // [新增] 预加载 t_world_provinces - 省份（含坐标用于回退）
            preloadProvinceTable();
            
            // [新增] 预加载 world_cities - 城市（含坐标用于回退）
            preloadCityTable();
            
            // [新增] 预加载 grid_compliance_template - 合规模板
            preloadTemplateTable();
            
            // [新增] 预加载 device_cap_config - 型号配置（用于infi）
            preloadCapConfigTable();
            
            // [新增] 预加载 infi聚合数据
            preloadInfiAggData();
            
            // [新增] 预加载 配件聚合数据
            preloadAccessoryAggData();
            
            // [新增] 预加载 TOU/PCS/BB 相关表（用于设备宽表的25个新增字段）
            preloadTouAggData();
            preloadElectricCompanyTable();

            LOG.info("[ChatbiDeviceRouterFunction] Preloaded {} dim tables, {} companies, {} countries, {} provinces, {} templates, {} capConfigs", 
                    preloadedData.size(), companyCache.size(), countryCache.size(), provinceCache.size(), 
                    templateCache.size(), capConfigCache.size());
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload dim tables: {}", e.getMessage());
        }
    }
    
    private void preloadCompanyTable() {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT id, city, country_id, province_id FROM ods_hes_rds_t_company_si", 3);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    companyCache.put(id, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload company table: {}", e.getMessage());
        }
    }
    
    private void preloadCountryTable() {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT id, country_en FROM ods_hes_rds_t_world_countries_si", 3);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    countryCache.put(id, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload country table: {}", e.getMessage());
        }
    }
    
    private void preloadProvinceTable() {
        try {
            // [修正] 添加坐标字段用于坐标回退
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT id, province_en, latitude, longitude FROM ods_hes_rds_t_world_provinces_si", 3);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    provinceCache.put(id, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload province table: {}", e.getMessage());
        }
    }
    
    /**
     * [新增] 预加载城市坐标表 - 用于坐标回退逻辑
     * ETL 1.10: COALESCE(g.latitude, city.latitude, pro.latitude)
     */
    private void preloadCityTable() {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT id, latitude, longitude FROM ods_hes_rds_world_cities_si", 3);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    cityCache.put(id, row);
                }
            }
            LOG.info("[ChatbiDeviceRouterFunction] Preloaded {} city records for coordinate fallback", cityCache.size());
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload city table: {}", e.getMessage());
        }
    }
    
    private void preloadTemplateTable() {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT id, name_en, name_zh, rule_type, low_version, local_default_flag, global_default_flag, " +
                "country_id, province_id FROM ods_hes_rds_grid_compliance_template_si", 3);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    templateCache.put(id, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload template table: {}", e.getMessage());
        }
    }
    
    private void preloadCapConfigTable() {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT pe_hw_version, model_name, rated_cap, charge_power, discharge_power, derate_flag " +
                "FROM ods_hes_rds_device_cap_config_si", 3);
            for (JSONObject row : rows) {
                String peHwVersion = row.getString("pe_hw_version");
                if (peHwVersion != null) {
                    capConfigCache.put(peHwVersion, row);
                }
            }
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload cap config table: {}", e.getMessage());
        }
    }
    
    private void preloadInfiAggData() {
        try {
            // ETL: 聚合 iot_infi + device_cap_config 获取 aPower 相关信息
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT t1.gateway_id, " +
                "GROUP_CONCAT(DISTINCT CAST(t1.id AS VARCHAR) ORDER BY t1.id) AS apower_ids, " +
                "COUNT(DISTINCT t1.id) AS apower_num, " +
                "GROUP_CONCAT(DISTINCT t2.model_name ORDER BY t2.model_name) AS power_versions, " +
                "GROUP_CONCAT(DISTINCT t2.pe_hw_version ORDER BY t2.pe_hw_version) AS pe_hw_version " +
                "FROM ods_hes_rds_iot_infi_si t1 " +
                "LEFT JOIN ods_hes_rds_device_cap_config_si t2 ON t1.pe_hardware_version = t2.pe_hw_version " +
                "WHERE t1.gateway_id IS NOT NULL " +
                "GROUP BY t1.gateway_id", 3);
            for (JSONObject row : rows) {
                String gatewayId = row.getString("gateway_id");
                if (gatewayId != null) {
                    infiAggCache.put(gatewayId, row);
                }
            }
            LOG.info("[ChatbiDeviceRouterFunction] Preloaded {} infi agg records", infiAggCache.size());
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload infi agg data: {}", e.getMessage());
        }
    }
    
    private void preloadAccessoryAggData() {
        try {
            // ETL: 聚合 ter_fhp_accessory 获取配件信息
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT gateway_id, " +
                "GROUP_CONCAT(DISTINCT CAST(accessory_type AS VARCHAR)) AS accessory_types, " +
                "GROUP_CONCAT(sn_serial_number) AS sn_serial_numbers " +
                "FROM ods_hes_rds_ter_fhp_accessory_si " +
                "WHERE gateway_id IS NOT NULL " +
                "GROUP BY gateway_id", 3);
            for (JSONObject row : rows) {
                String gatewayId = row.getString("gateway_id");
                if (gatewayId != null) {
                    accessoryAggCache.put(gatewayId, row);
                }
            }
            LOG.info("[ChatbiDeviceRouterFunction] Preloaded {} accessory agg records", accessoryAggCache.size());
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload accessory agg data: {}", e.getMessage());
        }
    }
    
    /**
     * [新增] 预加载TOU套餐聚合数据 - 用于设备宽表的25个新增字段
     * ETL: tou_agg子查询（三条件关联）
     * 重要：这个SQL必须与ETL文档中的tou_agg子查询完全一致
     */
    private void preloadTouAggData() {
        try {
            // 使用与ETL完全一致的tou_agg聚合查询
            String touAggSql = 
                "SELECT " +
                "    tb3.gateway_id, " +
                "    CASE " +
                "        WHEN tb3.work_mode = 1 AND COALESCE(tb3.energy_incentives_type, 0) != 1 THEN 'TOU' " +
                "        WHEN tb3.work_mode = 2 THEN 'Self-Consumption' " +
                "        WHEN tb3.work_mode = 3 THEN 'Emergency Backup' " +
                "        WHEN tb3.work_mode = 1 AND tb3.energy_incentives_type = 1 THEN 'BB' " +
                "        ELSE NULL " +
                "    END AS work_mode_desc, " +
                "    CASE " +
                "        WHEN tb3.work_mode = 1 AND COALESCE(tb3.energy_incentives_type, 0) != 1 THEN 1 " +
                "        WHEN tb3.work_mode = 2 THEN 2 " +
                "        WHEN tb3.work_mode = 3 THEN 3 " +
                "        WHEN tb3.work_mode = 1 AND tb3.energy_incentives_type = 1 THEN 4 " +
                "        ELSE NULL " +
                "    END AS work_mode_code, " +
                "    CASE " +
                "        WHEN tb3.work_mode = 1 AND COALESCE(tb3.energy_incentives_type, 0) != 1 THEN tb3.tou_min_soc " +
                "        WHEN tb3.work_mode = 2 THEN tb3.self_min_soc " +
                "        WHEN tb3.work_mode = 3 THEN tb3.backup_max_soc " +
                "        WHEN tb3.work_mode = 1 AND tb3.energy_incentives_type = 1 THEN tb3.bb_backup_soc " +
                "        ELSE NULL " +
                "    END AS backup_reserve_soc, " +
                "    tb3.name, " +
                "    tb3.eletric_company_id, " +
                "    tb3.electric_company, " +
                "    tb3.ele_company_full_name, " +
                "    tb5.sgip_flag, " +
                "    tb5.itc_flag " +
                "FROM ( " +
                "    SELECT " +
                "        tb2.*, " +
                "        tb1.self_min_soc, " +
                "        tb1.tou_min_soc, " +
                "        tb1.backup_max_soc, " +
                "        tb1.bb_backup_soc " +
                "    FROM ( " +
                "        SELECT " +
                "            gateway_id, " +
                "            self_min_soc, " +
                "            tou_min_soc, " +
                "            backup_max_soc, " +
                "            bb_backup_soc, " +
                "            CASE WHEN runing_mode > 1024 THEN runing_mode END AS iot_id, " +
                "            CASE " +
                "                WHEN runing_mode <= 1024 THEN " +
                "                    CASE " +
                "                        WHEN runing_mode = 1 THEN 3 " +
                "                        WHEN runing_mode = 2 THEN 2 " +
                "                        WHEN runing_mode = 3 THEN 1 " +
                "                        ELSE 4 " +
                "                    END " +
                "            END AS workmode, " +
                "            runing_mode " +
                "        FROM ods_hes_rds_iot_gateway_property_mode_si " +
                "    ) tb1 " +
                "    LEFT JOIN ods_hes_rds_iot_tou_setting_si tb2 " +
                "        ON tb1.gateway_id = tb2.gateway_id " +
                "        AND ( " +
                "            tb1.iot_id = tb2.id " +
                "            OR (tb1.workmode = tb2.work_mode AND tb2.energy_incentives_type = 0) " +
                "            OR (tb1.workmode = 4 AND tb2.energy_incentives_type = 1) " +
                "        ) " +
                "    WHERE tb2.gateway_id IS NOT NULL " +
                ") tb3 " +
                "LEFT JOIN ods_hes_rds_iot_tou_setting_advance_si tb5 " +
                "    ON tb3.gateway_id = tb5.gateway_id";
            
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, touAggSql, 3);
            for (JSONObject row : rows) {
                String gatewayId = row.getString("gateway_id");
                if (gatewayId != null) {
                    touAggCache.put(gatewayId, row);
                }
            }
            LOG.info("[ChatbiDeviceRouterFunction] Preloaded {} TOU agg records", touAggCache.size());
            
            // 预加载 tou_setting_advance 用于PCS设置(单独的LEFT JOIN，不需要三条件关联)
            preloadTable("touAdvance",
                "SELECT gateway_id, global_grid_discharge_max, grid_feed_max, " +
                "global_grid_charge_max, grid_max " +
                "FROM ods_hes_rds_iot_tou_setting_advance_si " +
                "WHERE gateway_id IS NOT NULL", "gateway_id");
            
            // 预加载 tou_setting_extra 子表（current_type=0，BB设置）
            preloadTable("touExtraBB",
                "SELECT gateway_id, bb_template_id, discharge_start_hour_time, discharge_end_hour_time, " +
                "discharge_power, ramp_time, bb_type, bb_company_full_name " +
                "FROM ods_hes_rds_iot_tou_setting_extra_si " +
                "WHERE current_type = 0 AND gateway_id IS NOT NULL", "gateway_id");
            
            LOG.info("[ChatbiDeviceRouterFunction] Preloaded TOU tables: touAgg, touAdvance, touExtraBB");
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload TOU agg data: {}", e.getMessage());
        }
    }
    
    /**
     * [新增] 预加载电力公司表 - 用于电力公司名称查询
     */
    private void preloadElectricCompanyTable() {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
                "SELECT id, lse_name FROM ods_hes_rds_iot_electric_company_si", 3);
            for (JSONObject row : rows) {
                Long id = row.getLong("id");
                if (id != null) {
                    electricCompanyCache.put(id, row.getString("lse_name"));
                }
            }
            LOG.info("[ChatbiDeviceRouterFunction] Preloaded {} electric companies", electricCompanyCache.size());
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload electric company table: {}", e.getMessage());
        }
    }

    private void preloadTable(String tableName, String sql, String keyField) {
        try {
            List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
            Map<String, JSONObject> tableData = new HashMap<>(rows.size() * 2);
            for (JSONObject row : rows) {
                String key = row.getString(keyField);
                if (key != null) {
                    tableData.put(key, row);
                }
            }
            preloadedData.put(tableName, tableData);
            LOG.info("[ChatbiDeviceRouterFunction] Preloaded {} rows for {}", tableData.size(), tableName);
        } catch (Exception e) {
            LOG.warn("[ChatbiDeviceRouterFunction] Failed to preload {}: {}", tableName, e.getMessage());
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        super.close();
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
                LOG.debug("CDC message has no data, sourceName={}, op={}", sourceName, op);
                return;
            }

            // 根据源表路由处理
            switch (sourceName) {
                // ========== 设备信息宽表 (多表JOIN) ==========
                case TABLE_IOT_GATEWAY:
                    processIotGateway(ctx, op, data, before);
                    break;
                case TABLE_PROPERTY_VERSION:
                    processPropertyTable(ctx, op, data, versionState, "version");
                    break;
                case TABLE_SETTING:
                    // 修正：只处理 is_use=1 的记录
                    Integer isUse = data.getInteger("is_use");
                    if (isUse != null && isUse == 1) {
                        processPropertyTable(ctx, op, data, settingState, "setting");
                    }
                    break;
                case TABLE_PROPERTY_SYSTEM:
                    processPropertyTable(ctx, op, data, systemState, "system");
                    break;
                case TABLE_PROPERTY_SOLAR:
                    processPropertyTable(ctx, op, data, solarState, "solar");
                    break;
                case TABLE_PROPERTY_GENERATOR:
                    processPropertyTable(ctx, op, data, generatorState, "generator");
                    break;
                case TABLE_PROPERTY_SLOAD:
                    processPropertyTable(ctx, op, data, sloadState, "sload");
                    break;
                case TABLE_PROPERTY_APBOX:
                    processPropertyTable(ctx, op, data, apboxState, "apbox");
                    break;
                // [新增] 合规配置表
                case TABLE_PROPERTY_COMPLIANCE:
                    processPropertyTable(ctx, op, data, complianceState, "compliance");
                    break;
                // [新增] VPP容量配置表
                case TABLE_PROGRAM_DEVICE_CAP:
                    processPropertyTable(ctx, op, data, deviceCapState, "deviceCap");
                    break;
                // [新增] 维表更新（不触发JOIN，只更新缓存）
                case TABLE_COMPLIANCE_TEMPLATE:
                    updateTemplateCache(data, op);
                    break;
                case TABLE_T_COMPANY:
                    updateCompanyCache(data, op);
                    break;
                case TABLE_T_WORLD_COUNTRIES:
                    updateCountryCache(data, op);
                    break;
                case TABLE_T_WORLD_PROVINCES:
                    updateProvinceCache(data, op);
                    break;
                case TABLE_DEVICE_CAP_CONFIG:
                    updateCapConfigCache(data, op);
                    break;

                // ========== 其他独立表 ==========
                case TABLE_IOT_INFI:
                    processInfi(ctx, op, data, before);
                    // 同时更新 infi 聚合缓存（简化处理，实际生产可能需要更复杂的增量聚合）
                    break;
                case TABLE_FHP_ACCESSORY:
                    processFhpAccessory(ctx, op, data, before);
                    break;
                case TABLE_THIRD_ACCESSORY:
                    processThirdAccessory(ctx, op, data, before);
                    break;
                case TABLE_ACCESSORY_RECORD:
                    processAccessoryRecord(ctx, op, data, before);
                    break;
                case TABLE_SPARE_PARTS:
                    processSpareParts(ctx, op, data, before);
                    break;
                case TABLE_DATA_CARD:
                    processDataCard(ctx, op, data, before);
                    break;
                case TABLE_DPT_INFO:
                    processDptInfo(ctx, op, data, before);
                    break;

                default:
                    LOG.debug("Unhandled source table: {}", sourceName);
            }
        } catch (Exception e) {
            LOG.error("Failed to process message, sourceName={}", sourceName, e);
        }
    }

    // ==================== 设备信息宽表 7 表 JOIN 实现 ====================

    /**
     * 处理 iot_gateway 主表
     * ETL逻辑: 主表数据到达时，关联7张属性表输出宽表
     */
    private void processIotGateway(Context ctx, String op, JSONObject data, JSONObject before) throws Exception {
        String gatewayId = data.getString("id");
        if (gatewayId == null || gatewayId.isEmpty()) {
            LOG.warn("Skipping iot_gateway with null id");
            return;
        }

        if ("d".equals(op)) {
            // 删除操作：从状态中移除，输出删除消息
            mainTableState.remove(gatewayId);
            JSONObject deleteData = new JSONObject();
            deleteData.put("gateway_id", gatewayId);
            ctx.output(DwdDeviceDetailJob.TAG_DEVICE_INFO, buildOutputMessage("d", deleteData, before));
            return;
        }

        // 更新主表状态
        mainTableState.put(gatewayId, data);

        // 执行 JOIN 并输出
        JSONObject joinedResult = doDeviceInfoJoin(gatewayId, data);
        ctx.output(DwdDeviceDetailJob.TAG_DEVICE_INFO, buildOutputMessage(op, joinedResult, before));
    }

    /**
     * 处理属性扩展表
     * ETL逻辑: 属性表数据变化时，更新状态并触发主表重新JOIN输出
     */
    private void processPropertyTable(Context ctx, String op, JSONObject data, 
                                       MapState<String, JSONObject> state, String tableName) throws Exception {
        String gatewayId = data.getString("gateway_id");
        if (gatewayId == null || gatewayId.isEmpty()) {
            return;
        }

        if ("d".equals(op)) {
            state.remove(gatewayId);
        } else {
            state.put(gatewayId, data);
        }

        // 查找主表数据，如果存在则重新 JOIN 输出
        JSONObject mainData = mainTableState.get(gatewayId);
        if (mainData == null) {
            // 尝试从预加载数据获取
            mainData = getPreloadedData("main", gatewayId);
        }
        
        if (mainData != null) {
            JSONObject joinedResult = doDeviceInfoJoin(gatewayId, mainData);
            ctx.output(DwdDeviceDetailJob.TAG_DEVICE_INFO, buildOutputMessage("u", joinedResult, null));
            LOG.debug("Property table {} changed, triggered JOIN for gateway_id={}", tableName, gatewayId);
        }
    }

    /**
     * 执行设备信息宽表的多表 LEFT JOIN
     * 严格按照 ETL 设计文档 01_device_domain_etl.sql 中 dwd_device_info_detail_si 的字段映射
     * 包含75+字段：基础信息、属性扩展、合规配置、VPP容量、聚合字段等
     */
    private JSONObject doDeviceInfoJoin(String gatewayId, JSONObject mainData) throws Exception {
        JSONObject result = new JSONObject();

        // ========== 来源: iot_gateway 基础字段 ==========
        result.put("gateway_id", gatewayId);
        result.put("device_name", mainData.getString("name"));
        result.put("model", mainData.getString("model"));
        result.put("account", mainData.getString("account"));
        result.put("distributor_id", mainData.getInteger("distributor_id"));
        result.put("distributor_name", mainData.getString("distributor_name"));
        Integer installerId = mainData.getInteger("installer_id");
        result.put("installer_id", installerId);
        result.put("installer_name", mainData.getString("installer_name"));

        // 状态字段 + 枚举翻译
        Integer activeStatus = mainData.getInteger("active_status");
        result.put("active_status", activeStatus);
        result.put("active_time", mainData.getString("active_time"));

        Integer status = mainData.getInteger("status");
        result.put("status", status);
        result.put("online_time", mainData.getString("on_line_time"));

        // 数据清洗: off_line_time (VARCHAR -> DATETIME)
        result.put("offline_time", ChatbiDataCleaner.cleanDateTime(mainData.getString("off_line_time")));

        Integer runStatus = mainData.getInteger("run_status");
        result.put("run_status", runStatus);

        Integer emsModel = mainData.getInteger("ems_model");
        result.put("ems_model", emsModel);

        Integer onOffStatus = mainData.getInteger("on_off_status");
        result.put("on_off_status", onOffStatus);

        Integer connType = mainData.getInteger("conn_type");
        result.put("conn_type", connType);

        // 地理位置
        result.put("country", mainData.getString("country"));
        Integer countryId = mainData.getInteger("country_id");
        Integer provinceId = mainData.getInteger("province_id");
        Integer cityId = mainData.getInteger("city_id");
        result.put("country_id", countryId);
        result.put("province_id", provinceId);
        result.put("city", mainData.getString("city"));

        // [修正] ETL 1.10: 坐标回退逻辑
        // COALESCE(g.latitude, city.latitude, pro.latitude) AS latitude
        // COALESCE(g.longitude, city.longitude, pro.longitude) AS longitude
        BigDecimal deviceLat = ChatbiDataCleaner.cleanLatitude(mainData.getBigDecimal("latitude"));
        BigDecimal deviceLng = ChatbiDataCleaner.cleanLongitude(mainData.getBigDecimal("longitude"));
        
        BigDecimal finalLat = deviceLat;
        BigDecimal finalLng = deviceLng;
        
        // 如果设备坐标为空，尝试从城市获取
        if (finalLat == null || finalLng == null) {
            JSONObject city = cityId != null ? cityCache.get(cityId.longValue()) : null;
            if (city != null) {
                if (finalLat == null) {
                    finalLat = city.getBigDecimal("latitude");
                }
                if (finalLng == null) {
                    finalLng = city.getBigDecimal("longitude");
                }
            }
        }
        
        // 如果城市坐标也为空，尝试从省份获取
        if (finalLat == null || finalLng == null) {
            JSONObject province = provinceId != null ? provinceCache.get(provinceId.longValue()) : null;
            if (province != null) {
                if (finalLat == null) {
                    finalLat = province.getBigDecimal("latitude");
                }
                if (finalLng == null) {
                    finalLng = province.getBigDecimal("longitude");
                }
            }
        }
        
        result.put("longitude", finalLng);
        result.put("latitude", finalLat);

        result.put("equip_type", mainData.getInteger("equip_type"));
        result.put("create_time", mainData.getString("create_time"));
        result.put("update_time", mainData.getString("turnover_time"));

        // ========== 来源: property_version (LEFT JOIN) ==========
        JSONObject version = lookupDim(versionState, "version", gatewayId);
        if (version != null) {
            result.put("aws_version", version.getString("aws_version"));
            result.put("app_version", version.getString("app_version"));
            result.put("ibg_main_version", version.getString("ibg_main_version"));
            result.put("ems_device_ver", version.getInteger("ems_device_ver"));
            result.put("firm_upgrade_time", version.getString("firm_upgrade_time"));
        }

        // ========== 来源: setting (LEFT JOIN, is_use=1) ==========
        JSONObject setting = lookupDim(settingState, "setting", gatewayId);
        Integer workPattern = null;
        Integer stormEnable = null;
        if (setting != null) {
            workPattern = setting.getInteger("pattern");
            stormEnable = setting.getInteger("enable");
        }
        result.put("work_pattern", workPattern);
        result.put("storm_enable", stormEnable);

        // ========== 来源: property_system (LEFT JOIN) ==========
        JSONObject system = lookupDim(systemState, "system", gatewayId);
        if (system != null) {
            result.put("off_grid_flag", system.getInteger("off_grid_flag"));
            result.put("grid_export_enable", system.getInteger("grid_export_enable"));
            result.put("is_three_phase_install", system.getInteger("is_three_phase_install"));
            result.put("rated_grid_hz", system.getInteger("rated_grid_hz"));
            result.put("rated_pwr", system.getInteger("rated_pwr"));
            // [新增] 系统参数扩展字段
            result.put("backup_solution", system.getInteger("backup_solution"));
            result.put("mpan_grid_cur_lim", system.getInteger("mpan_grid_cur_lim"));
            result.put("main_panel_rate", system.getInteger("main_panel_rate"));
            result.put("grid_phase_con_set", system.getInteger("grid_phase_con_set"));
            result.put("rated_grid_volt", system.getInteger("rated_grid_volt"));
            result.put("electric_supply", system.getInteger("electric_supply"));
            result.put("bs_rely_en", system.getInteger("bs_rely_en"));
            result.put("grid_soft_limit", system.getInteger("grid_soft_limit"));
            result.put("is_pcs_dischg_en", system.getInteger("is_pcs_dischg_en"));
            result.put("grid_import_limit", system.getInteger("grid_import_limit"));
        }

        // ========== 来源: property_solar (LEFT JOIN) ==========
        // ETL: CASE WHEN solar.install_proximal_solar = 1 THEN 1 ELSE 0 END AS solar_enable
        JSONObject solar = lookupDim(solarState, "solar", gatewayId);
        int solarEnable = 0;
        Integer solarPowerRated = null;
        if (solar != null) {
            Integer installSolar = solar.getInteger("install_proximal_solar");
            Integer remoteSolarEn = solar.getInteger("remote_solar_en");
            Integer threePhPvEnb = solar.getInteger("three_ph_pv_enb");
            Integer mpanPv1En = solar.getInteger("mpan_pv1_en");
            Integer mpanPv2En = solar.getInteger("mpan_pv2_en");
            Integer dspNemPvEn = solar.getInteger("dsp_nem_pv_en");
            Integer installPv1Port = solar.getInteger("install_pv1_port");
            Integer installPv2Port = solar.getInteger("install_pv2_port");
            
            // [修正] ETL文档: solar_enable 需要综合判断8种光伏启用情况
            // CASE 
            //   WHEN solar.install_proximal_solar = 1 THEN 1  -- 近端光伏
            //   WHEN solar.remote_solar_en = 1 THEN 1         -- 远端光伏
            //   WHEN solar.dsp_nem_pv_en = 1 THEN 1           -- DSP NEM光伏
            //   WHEN solar.install_pv1_port = 1 THEN 1        -- PV1端口安装
            //   WHEN solar.install_pv2_port = 1 THEN 1        -- PV2端口安装
            //   WHEN solar.three_ph_pv_enb = 1 THEN 1         -- 三相光伏
            //   WHEN solar.mpan_pv1_en = 1 THEN 1             -- MPAN光伏1
            //   WHEN solar.mpan_pv2_en = 1 THEN 1             -- MPAN光伏2
            //   ELSE 0 
            // END
            if ((installSolar != null && installSolar == 1) ||
                (remoteSolarEn != null && remoteSolarEn == 1) ||
                (dspNemPvEn != null && dspNemPvEn == 1) ||
                (installPv1Port != null && installPv1Port == 1) ||
                (installPv2Port != null && installPv2Port == 1) ||
                (threePhPvEnb != null && threePhPvEnb == 1) ||
                (mpanPv1En != null && mpanPv1En == 1) ||
                (mpanPv2En != null && mpanPv2En == 1)) {
                solarEnable = 1;
            }
            
            solarPowerRated = solar.getInteger("solar_rated_power");
            // [新增] 光伏设置全部字段
            result.put("install_proximal_solar", installSolar);
            result.put("remote_solar_en", solar.getInteger("remote_solar_en"));
            result.put("solar_rated_power", solarPowerRated);
            result.put("remote_solar_mode", solar.getInteger("remote_solar_mode"));
            result.put("nem_pv_rated_power", solar.getInteger("nem_pv_rated_power"));
            result.put("load_solar_amount", solar.getInteger("load_solar_amount"));
            result.put("load_solar1_rated_power", solar.getInteger("load_solar1_rated_power"));
            result.put("load_solar2_rated_power", solar.getInteger("load_solar2_rated_power"));
            result.put("mains_solar_rated_power", solar.getInteger("mains_solar_rated_power"));
            result.put("before_pv_meter_rated_power", solar.getInteger("before_pv_meter_rated_power"));
            result.put("dsp_nem_pv_en", solar.getInteger("dsp_nem_pv_en"));
            result.put("dsp_nem_pv_rate_power", solar.getInteger("dsp_nem_pv_rate_power"));
            result.put("agate_pv_export_en", solar.getInteger("agate_pv_export_en"));
            result.put("three_ph_pv_enb", solar.getInteger("three_ph_pv_enb"));
            result.put("install_pv1_port", solar.getInteger("install_pv1_port"));
            result.put("install_pv2_port", solar.getInteger("install_pv2_port"));
            result.put("pv1_rated_power", solar.getInteger("pv1_rated_power"));
            result.put("pv2_rated_power", solar.getInteger("pv2_rated_power"));
            result.put("pv_split_ct_en", solar.getInteger("pv_split_ct_en"));
            result.put("pv_split_ct_rate_pwr", solar.getInteger("pv_split_ct_rate_pwr"));
            result.put("grid_split_ct_en", solar.getInteger("grid_split_ct_en"));
            result.put("split_ct_grid_pv", solar.getInteger("split_ct_grid_pv"));
            result.put("mpan_pv1_en", solar.getInteger("mpan_pv1_en"));
            result.put("mpan_pv2_en", solar.getInteger("mpan_pv2_en"));
            result.put("mpan_pv1_rated_power", solar.getInteger("mpan_pv1_rated_power"));
            result.put("mpan_pv2_rated_power", solar.getInteger("mpan_pv2_rated_power"));
            result.put("apbox20_pv", solar.getInteger("apbox20_pv"));
        }
        result.put("solar_enable", solarEnable);
        result.put("solar_power_rated", solarPowerRated);

        // ========== 来源: property_generator (LEFT JOIN) ==========
        JSONObject generator = lookupDim(generatorState, "generator", gatewayId);
        int genEnable = (generator != null && generator.getString("generator_start_result") != null) ? 1 : 0;
        result.put("gen_enable", genEnable);

        // ========== 来源: property_sload (LEFT JOIN) ==========
        // [修正] ETL报告8.1：根据property_sload表是否有记录判断智能负载启用
        JSONObject sload = lookupDim(sloadState, "sload", gatewayId);
        int sloadEnable = (sload != null && sload.getLong("id") != null) ? 1 : 0;
        result.put("sload_enable", sloadEnable);

        // ========== 来源: property_apbox (LEFT JOIN) ==========
        JSONObject apbox = lookupDim(apboxState, "apbox", gatewayId);
        int apboxEnable = (apbox != null && apbox.getString("apbox20_para") != null) ? 1 : 0;
        result.put("apbox_enable", apboxEnable);

        // ========== 枚举翻译 ==========
        result.put("active_status_desc", ChatbiEnumTranslator.translateActiveStatus(activeStatus));
        result.put("status_desc", ChatbiEnumTranslator.translateNetStatus(status));
        result.put("run_status_desc", ChatbiEnumTranslator.translateRunStatus(runStatus));
        result.put("ems_model_desc", ChatbiEnumTranslator.translateEmsModel(emsModel));
        result.put("on_off_status_desc", ChatbiEnumTranslator.translateOnOffStatus(onOffStatus));
        result.put("conn_type_desc", ChatbiEnumTranslator.translateConnType(connType));
        result.put("work_pattern_desc", ChatbiEnumTranslator.translateWorkPattern(workPattern));

        // ========== [新增] 硬件版本与网关信息 ==========
        Integer sysHdVersion = mainData.getInteger("sys_hd_version");
        result.put("sys_hd_version", sysHdVersion);
        result.put("gate_version", translateGateVersion(sysHdVersion));
        result.put("protocol_ver", mainData.getString("protocol_ver"));
        result.put("site", mainData.getString("site"));
        result.put("version", mainData.getString("version"));

        // ========== [新增] 地区详细字段 ==========
        result.put("gate_country", mainData.getString("country"));
        result.put("gate_province", mainData.getString("province"));
        result.put("gate_city", mainData.getString("city"));
        result.put("gate_country_id", countryId);
        result.put("gate_province_id", provinceId);
        result.put("gate_city_id", mainData.getInteger("city_id"));
        result.put("address", mainData.getString("address"));
        result.put("post_code", mainData.getString("post_code"));
        result.put("address_second_last", mainData.getString("address_second_last"));
        result.put("time_zone", mainData.getString("time_zone"));

        // 安装商公司关联获取 install_country/install_province/install_city
        if (installerId != null) {
            JSONObject company = companyCache.get(installerId.longValue());
            if (company != null) {
                result.put("install_city", company.getString("city"));
                Long compCountryId = company.getLong("country_id");
                Long compProvinceId = company.getLong("province_id");
                if (compCountryId != null) {
                    JSONObject ctry = countryCache.get(compCountryId);
                    result.put("install_country", ctry != null ? ctry.getString("country_en") : null);
                }
                if (compProvinceId != null) {
                    JSONObject prov = provinceCache.get(compProvinceId);
                    result.put("install_province", prov != null ? prov.getString("province_en") : null);
                }
            }
        }

        // ========== [新增] aPower聚合字段 ==========
        JSONObject infiAgg = infiAggCache.get(gatewayId);
        if (infiAgg != null) {
            result.put("apower_ids", infiAgg.getString("apower_ids"));
            result.put("apower_num", infiAgg.getInteger("apower_num"));
            result.put("power_versions", infiAgg.getString("power_versions"));
            result.put("pe_hw_version", infiAgg.getString("pe_hw_version"));
        }

        // ========== [新增] 配件聚合字段 ==========
        JSONObject accAgg = accessoryAggCache.get(gatewayId);
        if (accAgg != null) {
            result.put("accessory_types", accAgg.getString("accessory_types"));
            result.put("sn_serial_numbers", accAgg.getString("sn_serial_numbers"));
        }

        // ========== [新增] VPP容量配置 ==========
        JSONObject deviceCap = lookupDim(deviceCapState, "deviceCap", gatewayId);
        if (deviceCap != null) {
            result.put("rated_discharge_power", deviceCap.getInteger("rtg_max_discharge_rate_w"));
            result.put("rated_charge_power", deviceCap.getInteger("rtg_max_charge_rate_w"));
            result.put("capacity", deviceCap.getInteger("rtg_max_wh"));
        }

        // ========== [新增] 安装商账户字段 ==========
        result.put("installer_account", mainData.getString("installer_account"));
        result.put("installer_account_id", mainData.getLong("installer_account_id"));

        // ========== [新增] 合规配置字段 ==========
        JSONObject compliance = lookupDim(complianceState, "compliance", gatewayId);
        if (compliance != null) {
            result.put("compliance_config_id", compliance.getLong("id"));
            Long fromTemplateId = compliance.getLong("from_template_id");
            result.put("from_template_id", fromTemplateId);
            Integer templateFromType = compliance.getInteger("template_from_type");
            result.put("template_from_type", templateFromType);
            result.put("template_from_type_desc", translateTemplateFromType(templateFromType));
            result.put("compliance_send_status", compliance.getInteger("send_status"));
            result.put("compliance_create_time", compliance.getString("create_time"));
            result.put("compliance_update_time", compliance.getString("update_time"));

            // 合规模板字段（from_template_id > 0 且 rule_type 匹配时才关联）
            // ETL: LEFT JOIN grid_compliance_template t ON gpc.from_template_id = t.id 
            //      AND gpc.from_template_id > 0 
            //      AND CAST(GET_JSON_STRING(gpc.compliance_para, '$.ComplianceRuleType') AS INT) = t.rule_type
            if (fromTemplateId != null && fromTemplateId > 0) {
                JSONObject template = templateCache.get(fromTemplateId);
                if (template != null) {
                    // 解析 compliance_para 中的 ComplianceRuleType
                    String compliancePara = compliance.getString("compliance_para");
                    Integer complianceRuleType = null;
                    if (compliancePara != null) {
                        try {
                            JSONObject paraJson = JSON.parseObject(compliancePara);
                            complianceRuleType = paraJson.getInteger("ComplianceRuleType");
                        } catch (Exception e) {
                            // ignore parse error
                        }
                    }
                    Integer templateRuleType = template.getInteger("rule_type");
                    
                    // 只有 rule_type 匹配时才映射合规模板字段
                    if (complianceRuleType != null && complianceRuleType.equals(templateRuleType)) {
                        result.put("rule_name_en", template.getString("name_en"));
                        result.put("rule_name_zh", template.getString("name_zh"));
                        result.put("rule_type", templateRuleType);
                        result.put("template_min_version", template.getString("low_version"));
                        result.put("is_local_default", template.getInteger("local_default_flag"));
                        result.put("is_global_default", template.getInteger("global_default_flag"));
                        result.put("template_country_id", template.getInteger("country_id"));
                        result.put("template_province_id", template.getInteger("province_id"));
                    }
                }
            }

            // 317协议参数JSON
            result.put("compliance_para", compliance.getString("compliance_para"));
            result.put("comp_type_para", compliance.getString("comp_type_para"));
            result.put("permit_service_para", compliance.getString("permit_service_para"));
            result.put("soft_start_ramp_para", compliance.getString("soft_start_ramp_para"));
            result.put("ui_mode_para", compliance.getString("ui_mode_para"));
            result.put("ride_through_para", compliance.getString("ride_through_para"));
            result.put("cons_power_fact_para", compliance.getString("cons_power_fact_para"));
            result.put("cons_react_power_para", compliance.getString("cons_react_power_para"));
            result.put("vol_act_power_para", compliance.getString("vol_act_power_para"));
            result.put("ac_reac_power_para", compliance.getString("ac_reac_power_para"));
            result.put("vol_react_power_para", compliance.getString("vol_react_power_para"));
            result.put("freq_droop_para", compliance.getString("freq_droop_para"));
            result.put("normal_ramp_para", compliance.getString("normal_ramp_para"));
            result.put("quick_check_para", compliance.getString("quick_check_para"));
            result.put("new_compliance_para", compliance.getString("new_compliance_para"));
        }

        // ######################################################################
        // #          [2026-10-16新增] TOU/PCS/BB设置字段 (25个)                 #
        // ######################################################################
        
        // ========== 18. 套餐设置 (9个, 来源: tou_agg聚合缓存) ==========
        // 使用预加载的tou_agg聚合数据（与ETL完全一致的三条件关联）
        JSONObject touAgg = touAggCache.get(gatewayId);
        JSONObject touAdvance = preloadedData.containsKey("touAdvance") ? preloadedData.get("touAdvance").get(gatewayId) : null;
        JSONObject touExtraBB = preloadedData.containsKey("touExtraBB") ? preloadedData.get("touExtraBB").get(gatewayId) : null;
        
        if (touAgg != null) {
            // 直接使用聚合查询结果中已计算好的字段
            result.put("tariff_setting_work_mode", touAgg.getString("work_mode_desc"));
            result.put("tariff_setting_work_mode_code", touAgg.getInteger("work_mode_code"));
            result.put("tariff_setting_backup_reserve_soc", touAgg.getInteger("backup_reserve_soc"));
            result.put("tariff_setting_name", touAgg.getString("name"));
            
            Long companyId = touAgg.getLong("eletric_company_id");
            result.put("tariff_setting_eletric_company_id", companyId != null ? companyId.intValue() : null);
            // 优先使用缓存中的电力公司名称
            String companyName = companyId != null ? electricCompanyCache.get(companyId) : null;
            result.put("tariff_setting_electric_company", companyName != null ? companyName : touAgg.getString("electric_company"));
            result.put("tariff_setting_ele_company_full_name", touAgg.getString("ele_company_full_name"));
            
            // SGIP/ITC 标志（已在聚合查询中关联）
            result.put("tariff_setting_sgip_flag", touAgg.getInteger("sgip_flag"));
            result.put("tariff_setting_itc_flag", touAgg.getInteger("itc_flag"));
        }
        
        // ========== 19. PCS设置-电网充电&能量输出 (6个, 来源: tou_setting_advance单独LEFT JOIN) ==========
        if (touAdvance != null) {
            Integer globalGridDischargeMax = touAdvance.getInteger("global_grid_discharge_max");
            Integer gridFeedMax = touAdvance.getInteger("grid_feed_max");
            Integer globalGridChargeMax = touAdvance.getInteger("global_grid_charge_max");
            Integer gridMax = touAdvance.getInteger("grid_max");
            
            result.put("sys_pcs_setting_global_grid_discharge_max", globalGridDischargeMax);
            result.put("sys_pcs_setting_grid_feed_max", gridFeedMax);
            result.put("sys_pcs_setting_global_grid_charge_max", globalGridChargeMax);
            result.put("sys_pcs_setting_grid_max", gridMax);
            
            // grid_feed_max_flag 推导逻辑（ETL文档）
            // 1=限制(global_grid_discharge_max=0 且 grid_feed_max>0)
            // 2=无限制(global_grid_discharge_max=-1 且 grid_feed_max>0)
            // 3=零馈网(global_grid_discharge_max=0 且 grid_feed_max=0)
            Integer gridFeedMaxFlag = null;
            if (globalGridDischargeMax != null && gridFeedMax != null) {
                if (globalGridDischargeMax == 0 && gridFeedMax > 0) {
                    gridFeedMaxFlag = 1;
                } else if (globalGridDischargeMax == -1 && gridFeedMax > 0) {
                    gridFeedMaxFlag = 2;
                } else if (globalGridDischargeMax == 0 && gridFeedMax == 0) {
                    gridFeedMaxFlag = 3;
                }
            }
            result.put("sys_pcs_setting_grid_feed_max_flag", gridFeedMaxFlag);
            
            // grid_max_flag 推导逻辑（ETL文档）
            // 1=限制(global_grid_charge_max=0 且 grid_max>0)
            // 2=无限制(global_grid_charge_max=-1 且 grid_feed_max>0) -- 注意这里用的是grid_feed_max
            Integer gridMaxFlag = null;
            if (globalGridChargeMax != null && gridMax != null) {
                if (globalGridChargeMax == 0 && gridMax > 0) {
                    gridMaxFlag = 1;
                } else if (globalGridChargeMax == -1 && gridFeedMax != null && gridFeedMax > 0) {
                    gridMaxFlag = 2;
                }
            }
            result.put("sys_pcs_setting_grid_max_flag", gridMaxFlag);
        }
        
        // ========== 20. Grid Profile设置 (1个, 来源: grid_compliance_template) ==========
        // ETL中 grid_setting_profile_name = t.name_en，与 rule_name_en 是同一个来源
        // 由于上面合规模板部分已经做了 rule_type 匹配检查，直接复用 rule_name_en 的值
        String ruleNameEn = (String) result.get("rule_name_en");
        if (ruleNameEn != null) {
            result.put("grid_setting_profile_name", ruleNameEn);
        }
        
        // ========== 21. BB设置 (9个, 来源: tou_setting_extra where current_type=0) ==========
        // 获取当前 work_mode_code（前面已计算）
        Integer currentWorkModeCode = (Integer) result.get("tariff_setting_work_mode_code");
        
        // BB奖励启用条件：work_mode_code=4(BB模式) 且 省份ID=45(加州)
        int bbBonusEnable = 0;
        int bbSwitchBonusFlag = 0;
        if (currentWorkModeCode != null && currentWorkModeCode == 4 && provinceId != null && provinceId == 45) {
            bbBonusEnable = 1;
            bbSwitchBonusFlag = 1;
        }
        result.put("bb_setting_bonus_enable", bbBonusEnable);
        result.put("bb_setting_switch_bonus_flag", bbSwitchBonusFlag);
        
        if (touExtraBB != null) {
            result.put("bb_setting_bb_template_id", touExtraBB.getInteger("bb_template_id"));
            result.put("bb_setting_discharge_start_hour_time", touExtraBB.getString("discharge_start_hour_time"));
            result.put("bb_setting_discharge_end_hour_time", touExtraBB.getString("discharge_end_hour_time"));
            result.put("bb_setting_discharge_power", touExtraBB.getInteger("discharge_power"));
            result.put("bb_setting_ramp_time", touExtraBB.getInteger("ramp_time"));
            result.put("bb_setting_bb_type", touExtraBB.getInteger("bb_type"));
            result.put("bb_setting_bb_company_full_name", touExtraBB.getString("bb_company_full_name"));
        }

        return result;
    }
    
    /**
     * 翻译 sys_hd_version 为 gate_version
     * ETL: CASE WHEN sys_hd_version IN (0, 100) OR sys_hd_version IS NULL THEN 'aGate 1.0' ...
     */
    private String translateGateVersion(Integer sysHdVersion) {
        if (sysHdVersion == null || sysHdVersion == 0 || sysHdVersion == 100) {
            return "aGate 1.0";
        }
        switch (sysHdVersion) {
            case 101: return "aGate 1.1";
            case 102: return "aGate 1.2";
            case 103: return "aGate 1.3";
            case 104: return "MAC 1.0";
            case 105: return "aGate 1.3.1";
            case 106: return "MAC 2.0";
            case 107: return "MAC 3.0";
            case 108: return "MAC 3.1";
            default: return "Unknown";
        }
    }
    
    /**
     * 翻译 template_from_type
     * ETL: CASE WHEN 0 THEN '初始化' WHEN 1 THEN '直接应用模板' WHEN 2 THEN '基于模板修改' ...
     */
    private String translateTemplateFromType(Integer type) {
        if (type == null) return "未知";
        switch (type) {
            case 0: return "初始化";
            case 1: return "直接应用模板";
            case 2: return "基于模板修改";
            default: return "未知";
        }
    }
    
    // ========== 维表缓存更新方法 ==========
    
    private void updateTemplateCache(JSONObject data, String op) {
        Long id = data.getLong("id");
        if (id == null) return;
        if ("d".equals(op)) {
            templateCache.remove(id);
        } else {
            templateCache.put(id, data);
        }
    }
    
    private void updateCompanyCache(JSONObject data, String op) {
        Long id = data.getLong("id");
        if (id == null) return;
        if ("d".equals(op)) {
            companyCache.remove(id);
        } else {
            companyCache.put(id, data);
        }
    }
    
    private void updateCountryCache(JSONObject data, String op) {
        Long id = data.getLong("id");
        if (id == null) return;
        if ("d".equals(op)) {
            countryCache.remove(id);
        } else {
            countryCache.put(id, data);
        }
    }
    
    private void updateProvinceCache(JSONObject data, String op) {
        Long id = data.getLong("id");
        if (id == null) return;
        if ("d".equals(op)) {
            provinceCache.remove(id);
        } else {
            provinceCache.put(id, data);
        }
    }
    
    private void updateCapConfigCache(JSONObject data, String op) {
        String peHwVersion = data.getString("pe_hw_version");
        if (peHwVersion == null) return;
        if ("d".equals(op)) {
            capConfigCache.remove(peHwVersion);
        } else {
            capConfigCache.put(peHwVersion, data);
        }
    }

    /**
     * 查找维表数据
     * 优先从 State 查找，其次从预加载数据查找
     */
    private JSONObject lookupDim(MapState<String, JSONObject> state, String tableName, String key) throws Exception {
        // 从 State 查找
        JSONObject data = state.get(key);
        if (data != null) {
            return data;
        }
        // 从预加载数据查找
        return getPreloadedData(tableName, key);
    }

    private JSONObject getPreloadedData(String tableName, String key) {
        Map<String, JSONObject> tableData = preloadedData.get(tableName);
        return tableData != null ? tableData.get(key) : null;
    }

    // ==================== 其他 DWD 表处理 ====================

    /**
     * 处理 iot_infi -> dwd_device_infi_detail_si
     * ETL逻辑: LEFT JOIN device_cap_config 获取型号配置字段
     * 修正：通过 pe_hardware_version 关联 device_cap_config 获取5个新增字段
     */
    private void processInfi(Context ctx, String op, JSONObject data, JSONObject before) {
        String infiId = data.getString("id");
        if (infiId == null || infiId.isEmpty()) {
            return;
        }

        JSONObject output = new JSONObject();
        output.put("infi_id", infiId);
        output.put("gateway_id", data.getString("gateway_id"));
        output.put("name", data.getString("name"));
        output.put("type", data.getInteger("type"));
        output.put("distributor_id", data.getInteger("distributor_id"));

        Integer activeStatus = data.getInteger("active_status");
        output.put("active_status", activeStatus);
        output.put("active_status_desc", ChatbiEnumTranslator.translateActiveStatus(activeStatus));
        output.put("active_time", data.getString("active_time"));

        // ETL: iot_infi.status 枚举翻译 (0离线1正常2告警3故障4关机)
        Integer status = data.getInteger("status");
        output.put("status", status);
        output.put("status_desc", ChatbiEnumTranslator.translateInfiStatus(status));

        output.put("fhp_soc", data.getBigDecimal("fhp_soc"));
        output.put("fhp_power", data.getBigDecimal("fhp_power"));
        output.put("rated_power", data.getInteger("rated_power"));
        output.put("rated_cap", data.getInteger("rated_cap"));
        String peHardwareVersion = data.getString("pe_hardware_version");
        output.put("pe_hardware_version", peHardwareVersion);
        output.put("recharge_time", data.getString("recharge_time"));
        output.put("create_time", data.getString("create_time"));
        output.put("update_time", data.getString("turnover_time"));

        // ========== [新增] 型号配置字段(来源: device_cap_config) ==========
        // ETL: LEFT JOIN device_cap_config ON pe_hardware_version = pe_hw_version
        if (peHardwareVersion != null) {
            JSONObject capConfig = capConfigCache.get(peHardwareVersion);
            if (capConfig != null) {
                output.put("model_name", capConfig.getString("model_name"));
                output.put("cap_rated_cap", capConfig.getInteger("rated_cap"));
                output.put("charge_power", capConfig.getInteger("charge_power"));
                output.put("discharge_power", capConfig.getInteger("discharge_power"));
                output.put("derate_flag", capConfig.getInteger("derate_flag"));
            }
        }

        ctx.output(DwdDeviceDetailJob.TAG_INFI, buildOutputMessage(op, output, before));
    }

    /**
     * 处理 ter_fhp_accessory -> dwd_device_accessory_detail_si
     * ETL逻辑: FHP配件，accessory_pk = 'fhp_' + id
     */
    private void processFhpAccessory(Context ctx, String op, JSONObject data, JSONObject before) {
        Long id = data.getLong("id");
        if (id == null) {
            return;
        }

        JSONObject output = new JSONObject();
        output.put("accessory_pk", "fhp_" + id);
        output.put("accessory_source", "fhp");
        output.put("gateway_id", data.getString("gateway_id"));
        output.put("accessory_sn", data.getString("sn_serial_number"));

        // ETL: FHP配件类型枚举翻译 (3油机/4智能负载/6apBox/7黑启动继电器/8aHub/9CSIP-AUS)
        Integer accessoryType = data.getInteger("accessory_type");
        output.put("accessory_type", accessoryType);
        output.put("accessory_type_desc", ChatbiEnumTranslator.translateFhpAccessoryType(accessoryType));
        
        output.put("accessory_name", null);
        output.put("manufacturer", null);
        output.put("status", null);
        output.put("status_desc", null);
        output.put("bind_time", null);
        output.put("create_time", data.getString("create_time"));

        ctx.output(DwdDeviceDetailJob.TAG_ACCESSORY, buildOutputMessage(op, output, before));
    }

    /**
     * 处理 iot_gateway_third_accessory -> dwd_device_accessory_detail_si
     * ETL逻辑: 第三方配件，WHERE delete_status = 0
     */
    private void processThirdAccessory(Context ctx, String op, JSONObject data, JSONObject before) {
        Long id = data.getLong("id");
        if (id == null) {
            return;
        }

        // ETL: WHERE t.delete_status = 0
        Integer deleteStatus = data.getInteger("delete_status");
        if (deleteStatus != null && deleteStatus == 1 && !"d".equals(op)) {
            return;
        }

        JSONObject output = new JSONObject();
        output.put("accessory_pk", "third_" + id);
        output.put("accessory_source", "third");
        output.put("gateway_id", data.getString("gateway_id"));
        output.put("accessory_sn", data.getString("device_id"));

        // ETL: 第三方配件类型枚举翻译 (1电表/2空调/3EV充电桩/4热泵/5其他)
        Integer thirdType = data.getInteger("third_type");
        output.put("accessory_type", thirdType);
        output.put("accessory_type_desc", ChatbiEnumTranslator.translateThirdAccessoryType(thirdType));
        
        output.put("accessory_name", data.getString("remark"));
        output.put("manufacturer", null);
        output.put("status", deleteStatus);
        output.put("status_desc", ChatbiEnumTranslator.translateDeleteStatus(deleteStatus));
        output.put("bind_time", data.getString("enroll_time"));
        output.put("create_time", data.getString("create_time"));

        ctx.output(DwdDeviceDetailJob.TAG_ACCESSORY, buildOutputMessage(op, output, before));
    }

    /**
     * 处理 iot_gateway_accessory_record -> dwd_device_accessory_install_record_si
     */
    private void processAccessoryRecord(Context ctx, String op, JSONObject data, JSONObject before) {
        Long id = data.getLong("id");
        if (id == null) {
            return;
        }

        JSONObject output = new JSONObject();
        output.put("id", id);
        output.put("gateway_id", data.getString("gateway_id"));
        output.put("power_grid_status", data.getInteger("power_grid_status"));
        output.put("solar_status", data.getInteger("solar_status"));
        output.put("generator_status", data.getInteger("generator_status"));
        output.put("load_status", data.getInteger("load_status"));
        output.put("apbox_status", data.getInteger("apbox_status"));
        output.put("maxp_sun", data.getInteger("maxp_sun"));
        output.put("ahub_status", data.getInteger("ahub_status"));
        output.put("ahub_num", data.getInteger("ahub_num"));
        // ETL文档中这些字段为NULL
        output.put("accessory_sn", null);
        output.put("accessory_type", null);
        output.put("accessory_type_desc", null);
        output.put("accessory_name", null);
        output.put("install_time", null);
        output.put("installer_id", null);
        output.put("installer_name", null);
        output.put("install_status", null);
        output.put("install_status_desc", null);
        output.put("create_time", null);

        ctx.output(DwdDeviceDetailJob.TAG_ACCESSORY_INSTALL, buildOutputMessage(op, output, before));
    }

    /**
     * 处理 iot_gateway_spare_parts_order_track -> dwd_device_spare_parts_track_detail_si
     */
    private void processSpareParts(Context ctx, String op, JSONObject data, JSONObject before) {
        Long id = data.getLong("id");
        if (id == null) {
            return;
        }

        JSONObject output = new JSONObject();
        output.put("id", id);
        output.put("order_id", data.getLong("main_id"));
        output.put("gateway_id", data.getString("gateway_id"));
        output.put("s_id", data.getString("s_id"));
        output.put("type", data.getInteger("type"));
        output.put("notes_no", data.getString("notes_no"));
        output.put("logistics_no", data.getString("logistics_no"));
        output.put("freshdesk_no", data.getString("freshdesk_no"));
        output.put("erp_no", data.getString("erp_no"));
        output.put("update_time", data.getString("update_time"));
        output.put("track_no", data.getString("erp_no"));
        output.put("logistics_company", null);
        output.put("ship_time", null);
        output.put("receive_time", null);
        output.put("track_status", null);
        output.put("track_status_desc", null);
        output.put("create_time", data.getString("create_time"));

        ctx.output(DwdDeviceDetailJob.TAG_SPARE_PARTS, buildOutputMessage(op, output, before));
    }

    /**
     * 处理 iot_gateway_data_card -> dwd_device_data_card_detail_si
     * ETL逻辑: 计算 usage_rate = used_data / total_data
     */
    private void processDataCard(Context ctx, String op, JSONObject data, JSONObject before) {
        String iccId = data.getString("icc_id");
        if (iccId == null || iccId.isEmpty()) {
            return;
        }

        JSONObject output = new JSONObject();
        output.put("icc_id", iccId);
        output.put("gateway_id", data.getString("gateway_id"));
        output.put("pool_id", data.getLong("gateway_data_pool_id"));

        Integer supplierType = data.getInteger("supplier_type");
        output.put("supplier_type", supplierType);
        output.put("supplier_type_desc", ChatbiEnumTranslator.translateSupplierType(supplierType));
        output.put("operator", null);

        Integer status = data.getInteger("status");
        output.put("status", status);
        output.put("status_desc", ChatbiEnumTranslator.translateCardStatus(status));
        output.put("alarm_status", data.getInteger("alarm_status"));

        BigDecimal totalData = data.getBigDecimal("total_data");
        BigDecimal usedData = data.getBigDecimal("used_data");
        output.put("total_data", totalData);
        output.put("used_data", usedData);

        // ETL: usage_rate = used_data / total_data, 分母为0或NULL时返回NULL
        output.put("usage_rate", ChatbiDataCleaner.calculateRate(usedData, totalData, 4));

        output.put("active_time", data.getString("active_time"));
        output.put("expiration_time", data.getString("expiration_time"));
        output.put("update_time", data.getString("storage_time"));

        ctx.output(DwdDeviceDetailJob.TAG_DATA_CARD, buildOutputMessage(op, output, before));
    }

    /**
     * 处理 dpt_info -> dwd_device_dpt_protocol_detail_si
     * ETL逻辑: LEFT JOIN modbus/aws 子查询获取 field_count
     */
    private void processDptInfo(Context ctx, String op, JSONObject data, JSONObject before) {
        Long dptId = data.getLong("id");
        if (dptId == null) {
            return;
        }

        JSONObject output = new JSONObject();
        output.put("dpt_id", dptId);
        output.put("sys_version", data.getString("sys_version"));
        output.put("per_version", data.getString("per_version"));

        Integer dptType = data.getInteger("dpt_type");
        output.put("dpt_type", dptType);
        output.put("dpt_type_desc", ChatbiEnumTranslator.translateDptType(dptType));

        Integer reviewStatus = data.getInteger("review_status");
        output.put("review_status", reviewStatus);
        output.put("review_status_desc", ChatbiEnumTranslator.translateReviewStatus(reviewStatus));

        // ETL: COALESCE(m.modbus_count, 0) + COALESCE(a.aws_count, 0) AS field_count
        int fieldCount = getFieldCount(dptId);
        output.put("field_count", fieldCount);

        output.put("create_time", data.getString("create_time"));
        output.put("update_time", data.getString("update_time"));

        ctx.output(DwdDeviceDetailJob.TAG_DPT_PROTOCOL, buildOutputMessage(op, output, before));
    }

    /**
     * 查询 dpt_info 的 field_count
     * ETL: (SELECT COUNT(*) FROM modbus WHERE dpt_info_id=?) + (SELECT COUNT(*) FROM aws WHERE dpt_info_id=?)
     */
    private int getFieldCount(Long dptId) {
        try {
            String sql = "SELECT " +
                    "(SELECT COUNT(*) FROM ods_hes_rds_dpt_info_modbus_si WHERE dpt_info_id = ?) + " +
                    "(SELECT COUNT(*) FROM ods_hes_rds_dpt_info_aws_si WHERE dpt_info_id = ?) AS cnt";
            PreparedStatement ps = connection.prepareStatement(sql);
            ps.setLong(1, dptId);
            ps.setLong(2, dptId);
            ResultSet rs = ps.executeQuery();
            if (rs.next()) {
                return rs.getInt("cnt");
            }
            rs.close();
            ps.close();
        } catch (Exception e) {
            LOG.warn("Failed to get field count for dpt_id={}: {}", dptId, e.getMessage());
        }
        return 0;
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
}
