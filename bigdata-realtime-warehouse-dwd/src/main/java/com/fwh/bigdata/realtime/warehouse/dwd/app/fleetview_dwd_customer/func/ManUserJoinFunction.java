package com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.func;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.JSONObject;
import com.fwh.bigdata.realtime.warehouse.dwd.app.fleetview_dwd_customer.bean.DwdCustomerManUserDetailBean;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.BroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * DWD 管理后台用户明细宽表关联处理函数
 * <p>
 * 消费 ods_hes_rds_man_user_si 主流，关联多个维度表：
 * <ul>
 *   <li>广播流: ods_hes_rds_man_user_si (自关联获取父级账号, < 10K)</li>
 *   <li>广播流: ods_hes_rds_man_company_si (公司信息, < 10K)</li>
 *   <li>广播流: ods_hes_rds_man_user_role_si (用户角色关系, < 10K)</li>
 *   <li>广播流: ods_hes_rds_man_role_si (角色信息, < 10K)</li>
 * </ul>
 * <p>
 * 处理逻辑：
 * <ol>
 *   <li>processElement(): 从 Broadcast State 查找维度数据进行关联</li>
 *   <li>processBroadcastElement(): 接收广播数据，更新对应的 Broadcast State</li>
 * </ol>
 * <p>
 * 输出关联后的宽表数据写入 dwd_customer_man_user_detail_si
 */
public class ManUserJoinFunction extends BroadcastProcessFunction<String, String, String> {

    private static final Logger LOG = LoggerFactory.getLogger(ManUserJoinFunction.class);

    /** 广播状态描述符 */
    private final MapStateDescriptor<String, JSONObject> manUserStateDesc;
    private final MapStateDescriptor<String, JSONObject> companyStateDesc;
    private final MapStateDescriptor<String, JSONObject> userRoleStateDesc;
    private final MapStateDescriptor<String, JSONObject> roleStateDesc;

    /** ODS 层数据源名称 (用于区分广播数据类型) */
    public static final String ODS_SOURCE_MAN_USER = "home_energy_storage_server.man_user";
    public static final String ODS_SOURCE_MAN_COMPANY = "home_energy_storage_server.man_company";
    public static final String ODS_SOURCE_MAN_USER_ROLE = "home_energy_storage_server.man_user_role";
    public static final String ODS_SOURCE_MAN_ROLE = "home_energy_storage_server.man_role";

    public ManUserJoinFunction(
            MapStateDescriptor<String, JSONObject> manUserStateDesc,
            MapStateDescriptor<String, JSONObject> companyStateDesc,
            MapStateDescriptor<String, JSONObject> userRoleStateDesc,
            MapStateDescriptor<String, JSONObject> roleStateDesc) {
        this.manUserStateDesc = manUserStateDesc;
        this.companyStateDesc = companyStateDesc;
        this.userRoleStateDesc = userRoleStateDesc;
        this.roleStateDesc = roleStateDesc;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        LOG.info("ManUserJoinFunction 初始化完成");
    }

    @Override
    public void processElement(String value, ReadOnlyContext ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        if (data == null || data.isEmpty()) return;

        // 删除操作直接透传
        if ("d".equals(op)) {
            JSONObject result = new JSONObject();
            result.put("op", op);
            JSONObject deleteData = new JSONObject();
            deleteData.put("id", data.getLong("id"));
            result.put("data", deleteData);
            out.collect(result.toJSONString());
            LOG.debug("Delete man_user record: id={}", data.getLong("id"));
            return;
        }

        Long userId = data.getLong("id");
        LOG.debug("Processing man_user: id={}, account={}, op={}", 
                userId, data.getString("account"), op);

        // ========== 构建宽表 Bean ==========
        DwdCustomerManUserDetailBean bean = new DwdCustomerManUserDetailBean();

        // 用户基础信息
        bean.setId(userId);
        bean.setAccount(data.getString("account"));

        // 父级账号信息
        Long parentAdminId = data.getLong("parent_admin_id");
        bean.setParentAdminId(parentAdminId);

        // 从广播状态获取父级账号
        if (parentAdminId != null) {
            ReadOnlyBroadcastState<String, JSONObject> manUserState = ctx.getBroadcastState(manUserStateDesc);
            JSONObject dimParent = manUserState.get(String.valueOf(parentAdminId));
            if (dimParent != null) {
                bean.setParentAccount(dimParent.getString("account"));
            } else {
                LOG.debug("父级账号未找到: parentAdminId={}", parentAdminId);
            }
        }

        // 账号状态
        bean.setStatus(data.getInteger("status"));

        // 账号类型
        bean.setAccountType(data.getInteger("account_type"));

        // 账号级别
        bean.setLevel(data.getInteger("level"));

        // 公司信息
        Long companyId = data.getLong("company_id");
        bean.setCompanyId(companyId);
        if (companyId != null) {
            ReadOnlyBroadcastState<String, JSONObject> companyState = ctx.getBroadcastState(companyStateDesc);
            JSONObject dimCompany = companyState.get(String.valueOf(companyId));
            if (dimCompany != null) {
                bean.setCompanyName(dimCompany.getString("name"));
            } else {
                LOG.debug("公司信息未找到: companyId={}", companyId);
            }
        }

        // 认证状态
        bean.setInstallerStatus(data.getInteger("installer_status"));

        // 角色信息 (通过 user_role 关联 role)
        if (userId != null) {
            ReadOnlyBroadcastState<String, JSONObject> userRoleState = ctx.getBroadcastState(userRoleStateDesc);
            JSONObject dimUserRole = userRoleState.get(String.valueOf(userId));
            if (dimUserRole != null) {
                Long roleId = dimUserRole.getLong("role_id");
                bean.setRoleId(roleId);
                
                // 获取角色详细信息
                if (roleId != null) {
                    ReadOnlyBroadcastState<String, JSONObject> roleState = ctx.getBroadcastState(roleStateDesc);
                    JSONObject dimRole = roleState.get(String.valueOf(roleId));
                    if (dimRole != null) {
                        bean.setRoleName(dimRole.getString("name"));
                        bean.setRoleLevel(dimRole.getInteger("level"));
                        bean.setRoleAdminId(dimRole.getLong("admin_id"));
                        bean.setRoleRemark(dimRole.getString("remark"));
                        bean.setRoleCreationTime(dimRole.getString("creation_time"));
                        bean.setRoleTurnoverTime(dimRole.getString("turnover_time"));
                    } else {
                        LOG.debug("角色信息未找到: roleId={}", roleId);
                    }
                }
            } else {
                LOG.debug("用户角色关系未找到: userId={}", userId);
            }
        }

        // 管理员标识
        bean.setIsAdmin(data.getInteger("is_admin"));

        // 用户详细信息
        bean.setNickname(data.getString("nickname"));
        bean.setLinkmanName(data.getString("linkman_name"));
        bean.setEmail(data.getString("email"));
        bean.setContactWay(data.getString("contact_way"));
        bean.setAddress(data.getString("address"));
        bean.setPosition(data.getString("position"));
        bean.setRemark(data.getString("remark"));

        // 登录信息
        bean.setLoginCount(data.getInteger("login_count"));
        bean.setLoginFinallyTime(data.getString("login_finally_time"));

        // 时间信息
        bean.setCreationTime(data.getString("creation_time"));
        bean.setTurnoverTime(data.getString("turnover_time"));

        // 计算所有派生字段
        bean.computeDerivedFields();

        // 输出结果
        JSONObject result = new JSONObject();
        result.put("op", op);
        result.put("data", bean.toJsonObject());
        out.collect(result.toJSONString());

        LOG.debug("Joined man_user detail: id={}, account={}, parentAccount={}, companyName={}, roleName={}",
                bean.getId(), bean.getAccount(), bean.getParentAccount(), 
                bean.getCompanyName(), bean.getRoleName());
    }

    @Override
    public void processBroadcastElement(String value, Context ctx, Collector<String> out) throws Exception {
        if (value == null || value.isEmpty()) return;

        JSONObject message = JSON.parseObject(value);
        if (message == null) return;

        String op = message.getString("op");
        JSONObject data = message.getJSONObject("data");
        String sourceName = message.getString("source_name");

        if (data == null) return;

        // 根据 source_name 更新对应的广播状态
        if (ODS_SOURCE_MAN_USER.equals(sourceName)) {
            updateManUserState(ctx, op, data);
        } else if (ODS_SOURCE_MAN_COMPANY.equals(sourceName)) {
            updateCompanyState(ctx, op, data);
        } else if (ODS_SOURCE_MAN_USER_ROLE.equals(sourceName)) {
            updateUserRoleState(ctx, op, data);
        } else if (ODS_SOURCE_MAN_ROLE.equals(sourceName)) {
            updateRoleState(ctx, op, data);
        } else {
            LOG.warn("未知的广播数据源: {}", sourceName);
        }
    }

    /**
     * 更新 man_user 广播状态 (用于父级账号关联)
     */
    private void updateManUserState(Context ctx, String op, JSONObject data) throws Exception {
        String key = data.getString("id");
        if (key == null) return;

        BroadcastState<String, JSONObject> state = ctx.getBroadcastState(manUserStateDesc);

        if ("d".equals(op)) {
            state.remove(key);
            LOG.debug("Broadcast state removed: man_user id={}", key);
        } else {
            JSONObject dimData = new JSONObject();
            dimData.put("account", data.getString("account"));
            state.put(key, dimData);
            LOG.debug("Broadcast state updated: man_user id={}, account={}", key, data.getString("account"));
        }
    }

    /**
     * 更新 man_company 广播状态
     */
    private void updateCompanyState(Context ctx, String op, JSONObject data) throws Exception {
        String key = data.getString("id");
        if (key == null) return;

        BroadcastState<String, JSONObject> state = ctx.getBroadcastState(companyStateDesc);

        if ("d".equals(op)) {
            state.remove(key);
            LOG.debug("Broadcast state removed: man_company id={}", key);
        } else {
            JSONObject dimData = new JSONObject();
            dimData.put("name", data.getString("name"));
            state.put(key, dimData);
            LOG.debug("Broadcast state updated: man_company id={}, name={}", key, data.getString("name"));
        }
    }

    /**
     * 更新 man_user_role 广播状态 (key=user_id)
     */
    private void updateUserRoleState(Context ctx, String op, JSONObject data) throws Exception {
        String key = data.getString("user_id");
        if (key == null) return;

        BroadcastState<String, JSONObject> state = ctx.getBroadcastState(userRoleStateDesc);

        if ("d".equals(op)) {
            state.remove(key);
            LOG.debug("Broadcast state removed: man_user_role user_id={}", key);
        } else {
            JSONObject dimData = new JSONObject();
            dimData.put("role_id", data.getLong("role_id"));
            state.put(key, dimData);
            LOG.debug("Broadcast state updated: man_user_role user_id={}, role_id={}", 
                    key, data.getLong("role_id"));
        }
    }

    /**
     * 更新 man_role 广播状态
     */
    private void updateRoleState(Context ctx, String op, JSONObject data) throws Exception {
        String key = data.getString("id");
        if (key == null) return;

        BroadcastState<String, JSONObject> state = ctx.getBroadcastState(roleStateDesc);

        if ("d".equals(op)) {
            state.remove(key);
            LOG.debug("Broadcast state removed: man_role id={}", key);
        } else {
            JSONObject dimData = new JSONObject();
            dimData.put("name", data.getString("name"));
            dimData.put("level", data.getInteger("level"));
            dimData.put("admin_id", data.getLong("admin_id"));
            dimData.put("remark", data.getString("remark"));
            dimData.put("creation_time", data.getString("creation_time"));
            dimData.put("turnover_time", data.getString("turnover_time"));
            state.put(key, dimData);
            LOG.debug("Broadcast state updated: man_role id={}, name={}, level={}", 
                    key, data.getString("name"), data.getInteger("level"));
        }
    }
}
