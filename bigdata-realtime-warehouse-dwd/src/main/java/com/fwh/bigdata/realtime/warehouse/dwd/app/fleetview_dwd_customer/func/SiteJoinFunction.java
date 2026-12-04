package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.alibaba.fastjson.TypeReference;
import com.fwh.bigdata.realtime.warehouse.common.config.EnvConfig;
import com.fwh.bigdata.realtime.warehouse.common.utils.StarRocksQueryUtils;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean.DwdCustomerSiteDetailBean;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * DWD 客户站点明细关联处理函数
 * <p>
 * 处理两类站点数据的 JOIN 逻辑:
 * 1. 正式站点 (ods_hes_rds_iot_site_si): JOIN条件 user_account = user_account
 * 2. 预创建站点 (ods_hes_rds_iot_pre_created_site_si): JOIN条件 email = user_account
 * <p>
 * 维度表 ods_hes_rds_site_address_info_si 使用 本地缓存 + 广播流触发 策略
 * <p>
 * 处理逻辑：
 * 1. open(): 冷启动从数据库加载数据到本地缓存
 * 2. processElement(): 从本地缓存查找维度数据进行关联
 * 3. processBroadcastElement(): 接收广播数据，替换本地缓存
 */
public class SiteJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(SiteJoinFunction.class);

    private final EnvConfig envConfig;
    private final String siteSource;  // "formal" 或 "pre_created"

    /** 维表本地缓存广播状态描述符（用于接收 SiteDetailDimBroadcastSource 的数据） */
    public static final MapStateDescriptor<Void, String> DIM_LOCAL_CACHE_STATE_DESC =
            new MapStateDescriptor<>("site-dim-local-cache-state", Types.VOID, Types.STRING);

    /** 本地缓存: address_info (key=user_account) */
    private transient Map<String, JSONObject> addressInfoLocalCache;

    /** 冷启动加载最大重试次数 */
    private static final int COLD_START_MAX_RETRIES = 5;
    /** 冷启动重试间隔 (ms) */
    private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

    /**
     * 构造函数
     * @param envConfig 环境配置
     * @param siteSource 站点来源: "formal" 或 "pre_created"
     */
    public SiteJoinFunction(EnvConfig envConfig, String siteSource) {
        this.envConfig = envConfig;
        this.siteSource = siteSource;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        // 冷启动：从 StarRocks 加载维表数据到本地缓存
        addressInfoLocalCache = loadAddressInfoDataWithRetry();
        LOG.info("冷启动维表加载完成: address_info={} 行, siteSource={}",
                addressInfoLocalCache.size(), siteSource);
    }

    /**
     * 冷启动加载 address_info 数据（带重试）
     */
    private Map<String, JSONObject> loadAddressInfoDataWithRetry() throws Exception {
        String sql = "SELECT " +
                "user_account, " +
                "country, " +
                "province, " +
                "city, " +
                "complete_address, " +
                "post_code " +
                "FROM ods_hes_rds_site_address_info_si " +
                "WHERE user_account IS NOT NULL AND user_account != ''";

        for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
            try {
                List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, 3);
                if (!rows.isEmpty()) {
                    Map<String, JSONObject> result = new HashMap<>(rows.size() * 2);
                    for (JSONObject row : rows) {
                        String userAccount = row.getString("user_account");
                        if (userAccount != null && !userAccount.isEmpty()) {
                            // 只保留需要的字段
                            JSONObject dim = new JSONObject();
                            dim.put("country", row.getString("country"));
                            dim.put("province", row.getString("province"));
                            dim.put("city", row.getString("city"));
                            dim.put("complete_address", row.getString("complete_address"));
                            dim.put("post_code", row.getString("post_code"));
                            result.put(userAccount, dim);
                        }
                    }
                    return result;
                }
            } catch (Exception e) {
                LOG.warn("冷启动加载 address_info 数据失败 (attempt {}/{}): {}",
                        attempt, COLD_START_MAX_RETRIES, e.getMessage());
            }
            if (attempt < COLD_START_MAX_RETRIES) {
                Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
            }
        }
        LOG.warn("冷启动加载 address_info 数据重试耗尽，使用空缓存启动");
        return new HashMap<>();
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) {
            return;
        }

        JSONObject message = JSON.parseObject(value);
        if (message == null) {
            return;
        }

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) {
            return;
        }

        // 删除操作: 构建最小化数据直接透传
        if ("d".equals(op)) {
            out.collect(buildDeleteResult(data, op));
            return;
        }

        LOG.debug("Processing {} site: id={}, op={}", siteSource, data.getLong("id"), op);

        // 构建宽表数据
        DwdCustomerSiteDetailBean bean;
        if ("formal".equals(siteSource)) {
            bean = buildFormalSiteBean(data);
        } else {
            bean = buildPreCreatedSiteBean(data);
        }

        // 从本地缓存查询地址维表并填充地理位置信息
        enrichWithAddressInfo(bean, data);

        // 计算派生字段
        String jobStatus = "pre_created".equals(siteSource) ? data.getString("job_status") : null;
        bean.computeDerivedFields(jobStatus);

        // 构建输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());

        LOG.debug("Joined site detail: sitePk={}, siteSource={}", bean.getSitePk(), bean.getSiteSource());
        out.collect(result.toJSONString());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        // 处理来自 SiteDetailDimBroadcastSource 的广播数据，更新本地缓存
        if (value == null || value.isEmpty()) return;

        try {
            Map<String, Map<String, JSONObject>> newData = JSON.parseObject(value,
                    new TypeReference<Map<String, Map<String, JSONObject>>>() {});
            
            if (newData == null) return;

            // 更新 address_info 本地缓存
            Map<String, JSONObject> newAddressInfoData = newData.get(SiteDetailDimBroadcastSource.TABLE_ADDRESS_INFO);
            if (newAddressInfoData != null && !newAddressInfoData.isEmpty()) {
                addressInfoLocalCache = newAddressInfoData;  // 直接替换整个缓存
                LOG.info("广播刷新 address_info 本地缓存: {} 行, siteSource={}",
                        newAddressInfoData.size(), siteSource);
            }
        } catch (Exception e) {
            LOG.error("解析广播缓存数据失败: {}", e.getMessage());
        }
    }

    /**
     * 构建正式站点 Bean
     */
    private DwdCustomerSiteDetailBean buildFormalSiteBean(JSONObject data) {
        DwdCustomerSiteDetailBean bean = new DwdCustomerSiteDetailBean();

        // 主键与来源
        Long id = data.getLong("id");
        bean.setSitePk("formal_" + id);
        bean.setSiteSource("formal");

        // 站点基础信息
        bean.setSiteId(data.getString("site_id"));
        bean.setSiteName(data.getString("site_name"));
        bean.setGatewayId(data.getString("gateway_id"));
        bean.setUserAccount(data.getString("user_account"));

        // 安装商信息 (仅正式站点)
        bean.setInstallerId(data.getLong("installer_id"));
        bean.setInstallerName(data.getString("installer_name"));

        // 地理位置 (主表)
        bean.setLongitude(data.getString("longitude"));
        bean.setLatitude(data.getString("latitude"));

        // 站点属性 (仅正式站点)
        bean.setTimeZone(data.getString("time_zone"));
        bean.setSiteType(data.getInteger("site_type"));

        // 时间信息
        bean.setCreateTime(data.getString("create_time"));
        bean.setUpdateTime(data.getString("update_time"));

        return bean;
    }

    /**
     * 构建预创建站点 Bean
     */
    private DwdCustomerSiteDetailBean buildPreCreatedSiteBean(JSONObject data) {
        DwdCustomerSiteDetailBean bean = new DwdCustomerSiteDetailBean();

        // 主键与来源
        Long id = data.getLong("id");
        bean.setSitePk("pre_created_" + id);
        bean.setSiteSource("pre_created");

        // 站点基础信息
        bean.setSiteId(data.getString("site_code"));  // 预创建站点使用 site_code
        bean.setSiteName(data.getString("name"));     // 预创建站点字段名为 name
        bean.setGatewayId(data.getString("gateway_id"));
        bean.setUserAccount(data.getString("email")); // 预创建站点使用 email

        // 地理位置 (主表)
        bean.setLongitude(data.getString("longitude"));
        bean.setLatitude(data.getString("latitude"));

        // 预创建站点属性
        bean.setSourceFrom(data.getInteger("source_from"));
        bean.setJobStatusCode(data.getInteger("job_status_code"));

        // 时间信息
        bean.setCreateTime(data.getString("create_time"));
        bean.setUpdateTime(data.getString("update_time"));

        return bean;
    }

    /**
     * 使用本地缓存中的地址维表信息填充 Bean
     * JOIN 条件: user_account = user_account (正式站点) 或 email = user_account (预创建站点)
     */
    private void enrichWithAddressInfo(DwdCustomerSiteDetailBean bean, JSONObject sourceData) {
        String lookupKey = bean.getUserAccount();
        if (lookupKey == null || lookupKey.isEmpty()) {
            LOG.debug("Skip address lookup: userAccount is null or empty, sitePk={}", bean.getSitePk());
            // 使用主表数据
            String completeAddress = sourceData.getString("complete_address");
            String address = sourceData.getString("address");
            bean.setAddress(coalesce(completeAddress, address));
            bean.setPostCode(sourceData.getString("post_code"));
            return;
        }

        // 从本地缓存查找地址维表
        JSONObject addressInfo = addressInfoLocalCache.get(lookupKey);

        if (addressInfo != null) {
            // 填充地理位置信息 (来自维表)
            bean.setCountry(addressInfo.getString("country"));
            bean.setProvince(addressInfo.getString("province"));
            bean.setCity(addressInfo.getString("city"));

            // COALESCE 逻辑: address
            String completeAddress = sourceData.getString("complete_address");
            String address = sourceData.getString("address");
            String dimCompleteAddress = addressInfo.getString("complete_address");
            bean.setAddress(coalesce(completeAddress, address, dimCompleteAddress));

            // COALESCE 逻辑: post_code
            String postCode = sourceData.getString("post_code");
            String dimPostCode = addressInfo.getString("post_code");
            bean.setPostCode(coalesce(postCode, dimPostCode));
        } else {
            // 维表未找到，使用主表数据
            LOG.debug("Address info not found in local cache for userAccount={}, using source data only", lookupKey);
            String completeAddress = sourceData.getString("complete_address");
            String address = sourceData.getString("address");
            bean.setAddress(coalesce(completeAddress, address));
            bean.setPostCode(sourceData.getString("post_code"));
        }
    }

    /**
     * 构建删除操作的结果
     */
    private String buildDeleteResult(JSONObject data, String op) {
        DwdCustomerSiteDetailBean bean = new DwdCustomerSiteDetailBean();

        // 只需要主键字段
        Long id = data.getLong("id");
        if ("formal".equals(siteSource)) {
            bean.setSitePk("formal_" + id);
        } else {
            bean.setSitePk("pre_created_" + id);
        }
        bean.setSiteSource(siteSource);

        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());
        return result.toJSONString();
    }

    /**
     * COALESCE 实现: 返回第一个非空非空字符串值
     */
    private String coalesce(String... values) {
        for (String v : values) {
            if (v != null && !v.isEmpty()) {
                return v;
            }
        }
        return null;
    }

    @Override
    public void close() throws Exception {
        // 清理本地缓存
        if (addressInfoLocalCache != null) {
            addressInfoLocalCache.clear();
        }
    }
}
