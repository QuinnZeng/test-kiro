import pymysql
import sys
import time
from datetime import datetime, timezone
from threading import Thread, Event

STARROCKS_HOST = 'alb.franklinwh.click'
STARROCKS_PORT = 9030
STARROCKS_USER = 'root'
STARROCKS_PASSWORD = 'AE9A7FF43117D303E0EAC613EBD7956F'
STARROCKS_DATABASE = 'fwh_bigdata'

table_name = 'dwd_vpp_program_device_history_detail_si'

query_sql = """
-- 口径与 DwdVppProgramDeviceJob 的 history 链路一致（DwdProgramDeviceJoinFunction + DwdHistorySnapshotSplitFunction）：
--   不做 Top1，ods 每一行（每个 id）都参与；按 5 个状态时间字段拆分，每个非空时间字段拆出一条记录，
--   program_attending_status 置为对应状态（1/2/3/4/5），update_time 置为该时间字段值；
--   status=-1/-2 的行不拆分；主键 (id, program_attending_status, update_time)
insert into dwd_vpp_program_device_history_detail_si
WITH aa AS (
    SELECT
        a.id, a.program_unify_id, a.source_account_number, a.device_id,
        a.address_street, a.address_detail, a.user_mobile, a.state, a.state_code,
        a.gateway_id, a.install_id, a.install_name, a.apply_address,
        a.utility_user_account, a.gift_apply_id, a.program_attending_status,
        a.reject_reason, a.last_attending_status_time, a.program_register_code,
        a.device_program_switch, a.last_switch_opt_time, a.user_id, a.user_email,
        a.agreement_url, a.program_url, a.battery_model, a.battery_model_name,
        a.battery_sn, a.number_of_battery, a.enroll_commit_time, a.enroll_approved_time,
        a.un_enroll_commit_time, a.un_enroll_completed_time, a.current_mode_soc,
        a.current_mode_name, a.to_c_program_id, a.to_c_program_name,
        a.create_time, a.update_time, a.rejected_time, a.re_submit_time,
        -- 与 job 一致：zone_info 为 NULL 或空串时默认 America/New_York
        CONVERT_TZ(a.enroll_commit_time, 'UTC', COALESCE(NULLIF(t.zone_info, ''), 'America/New_York')) AS enroll_commit_local_time,
        -- 与 job 一致：apply_postcode 取 device 表自身字段（zip_code 才取 gateway.post_code）
        a.apply_postcode,
        b.partner_id, b.partner_name, b.program_id, b.program_name,
        b.partner_program_id, b.program_type, b.utility,
        t.zone_info AS zone, t.site, t.sys_hd_version, t.post_code AS zip_code,
        t.country, t.country_id, t.province, t.province_id,
        -- 与 job 一致：经纬度取 gateway 表
        t.longitude, t.latitude,
        cap.rtg_max_charge_rate_w, cap.rtg_max_discharge_rate_w, cap.rtg_max_wh,
        cap.battery_sn_list, cap.battery_setting_discharge_list, cap.battery_rated_cap_list,
        -- job 中 status=-1/-2 不按时间字段拆分
        CASE WHEN a.program_attending_status IN (-1, -2) THEN 1 ELSE 0 END AS is_negative_status
    FROM ods_hes_rds_program_device_unify_si a
    LEFT JOIN ods_hes_rds_program_unify_si b ON a.program_unify_id = b.id
    LEFT JOIN ods_hes_rds_iot_gateway_si t ON a.gateway_id = t.id
    LEFT JOIN ods_hes_rds_program_device_cap_si cap ON a.gateway_id = cap.gateway_id
)
SELECT
    id, '1' AS program_attending_status, enroll_commit_time AS update_time,
    create_time, program_unify_id, partner_id, partner_name,
    program_id, program_name, partner_program_id, program_type,
    utility, source_account_number, device_id, address_street,
    address_detail, user_mobile, state, state_code, gateway_id,
    install_id, install_name, apply_address, apply_postcode,
    utility_user_account, gift_apply_id, reject_reason,
    last_attending_status_time, program_register_code,
    device_program_switch, last_switch_opt_time, user_id, user_email,
    agreement_url, program_url, zone, site, battery_model,
    battery_model_name, battery_sn, number_of_battery,
    enroll_commit_time, enroll_commit_local_time, enroll_approved_time,
    un_enroll_commit_time, un_enroll_completed_time,
    current_mode_soc, current_mode_name, to_c_program_id, to_c_program_name,
    rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list,
    battery_setting_discharge_list, battery_rated_cap_list,
    rtg_max_charge_rate_w, zip_code, sys_hd_version,
    country, country_id, province, province_id,
    rejected_time, re_submit_time, longitude, latitude
FROM aa
WHERE enroll_commit_time IS NOT NULL AND is_negative_status = 0

UNION ALL

SELECT
    id, '2' AS program_attending_status, enroll_approved_time AS update_time,
    create_time, program_unify_id, partner_id, partner_name,
    program_id, program_name, partner_program_id, program_type,
    utility, source_account_number, device_id, address_street,
    address_detail, user_mobile, state, state_code, gateway_id,
    install_id, install_name, apply_address, apply_postcode,
    utility_user_account, gift_apply_id, reject_reason,
    last_attending_status_time, program_register_code,
    device_program_switch, last_switch_opt_time, user_id, user_email,
    agreement_url, program_url, zone, site, battery_model,
    battery_model_name, battery_sn, number_of_battery,
    enroll_commit_time, enroll_commit_local_time, enroll_approved_time,
    un_enroll_commit_time, un_enroll_completed_time,
    current_mode_soc, current_mode_name, to_c_program_id, to_c_program_name,
    rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list,
    battery_setting_discharge_list, battery_rated_cap_list,
    rtg_max_charge_rate_w, zip_code, sys_hd_version,
    country, country_id, province, province_id,
    rejected_time, re_submit_time, longitude, latitude
FROM aa
WHERE enroll_approved_time IS NOT NULL AND is_negative_status = 0

UNION ALL

SELECT
    id, '3' AS program_attending_status, rejected_time AS update_time,
    create_time, program_unify_id, partner_id, partner_name,
    program_id, program_name, partner_program_id, program_type,
    utility, source_account_number, device_id, address_street,
    address_detail, user_mobile, state, state_code, gateway_id,
    install_id, install_name, apply_address, apply_postcode,
    utility_user_account, gift_apply_id, reject_reason,
    last_attending_status_time, program_register_code,
    device_program_switch, last_switch_opt_time, user_id, user_email,
    agreement_url, program_url, zone, site, battery_model,
    battery_model_name, battery_sn, number_of_battery,
    enroll_commit_time, enroll_commit_local_time, enroll_approved_time,
    un_enroll_commit_time, un_enroll_completed_time,
    current_mode_soc, current_mode_name, to_c_program_id, to_c_program_name,
    rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list,
    battery_setting_discharge_list, battery_rated_cap_list,
    rtg_max_charge_rate_w, zip_code, sys_hd_version,
    country, country_id, province, province_id,
    rejected_time, re_submit_time, longitude, latitude
FROM aa
WHERE rejected_time IS NOT NULL AND is_negative_status = 0

UNION ALL

SELECT
    id, '4' AS program_attending_status, re_submit_time AS update_time,
    create_time, program_unify_id, partner_id, partner_name,
    program_id, program_name, partner_program_id, program_type,
    utility, source_account_number, device_id, address_street,
    address_detail, user_mobile, state, state_code, gateway_id,
    install_id, install_name, apply_address, apply_postcode,
    utility_user_account, gift_apply_id, reject_reason,
    last_attending_status_time, program_register_code,
    device_program_switch, last_switch_opt_time, user_id, user_email,
    agreement_url, program_url, zone, site, battery_model,
    battery_model_name, battery_sn, number_of_battery,
    enroll_commit_time, enroll_commit_local_time, enroll_approved_time,
    un_enroll_commit_time, un_enroll_completed_time,
    current_mode_soc, current_mode_name, to_c_program_id, to_c_program_name,
    rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list,
    battery_setting_discharge_list, battery_rated_cap_list,
    rtg_max_charge_rate_w, zip_code, sys_hd_version,
    country, country_id, province, province_id,
    rejected_time, re_submit_time, longitude, latitude
FROM aa
WHERE re_submit_time IS NOT NULL AND is_negative_status = 0

UNION ALL

SELECT
    id, '5' AS program_attending_status, un_enroll_completed_time AS update_time,
    create_time, program_unify_id, partner_id, partner_name,
    program_id, program_name, partner_program_id, program_type,
    utility, source_account_number, device_id, address_street,
    address_detail, user_mobile, state, state_code, gateway_id,
    install_id, install_name, apply_address, apply_postcode,
    utility_user_account, gift_apply_id, reject_reason,
    last_attending_status_time, program_register_code,
    device_program_switch, last_switch_opt_time, user_id, user_email,
    agreement_url, program_url, zone, site, battery_model,
    battery_model_name, battery_sn, number_of_battery,
    enroll_commit_time, enroll_commit_local_time, enroll_approved_time,
    un_enroll_commit_time, un_enroll_completed_time,
    current_mode_soc, current_mode_name, to_c_program_id, to_c_program_name,
    rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list,
    battery_setting_discharge_list, battery_rated_cap_list,
    rtg_max_charge_rate_w, zip_code, sys_hd_version,
    country, country_id, province, province_id,
    rejected_time, re_submit_time, longitude, latitude
FROM aa
WHERE un_enroll_completed_time IS NOT NULL AND is_negative_status = 0

UNION ALL

-- 不拆分透传（对应 job DwdHistorySnapshotSplitFunction.handleNegativeStatus / 无任何状态时间字段的兜底）：
--   status=-1/-2：保留原状态，update_time 取 enroll_commit_time（为空时保留原 update_time）
--   其余状态但 5 个状态时间字段全为空：保留原状态和原 update_time
-- 主键列 program_attending_status / update_time 为 NULL 的行 job 也写不进去，这里过滤
SELECT
    id, CAST(program_attending_status AS VARCHAR) AS program_attending_status,
    CASE WHEN is_negative_status = 1 THEN COALESCE(enroll_commit_time, update_time) ELSE update_time END AS update_time,
    create_time, program_unify_id, partner_id, partner_name,
    program_id, program_name, partner_program_id, program_type,
    utility, source_account_number, device_id, address_street,
    address_detail, user_mobile, state, state_code, gateway_id,
    install_id, install_name, apply_address, apply_postcode,
    utility_user_account, gift_apply_id, reject_reason,
    last_attending_status_time, program_register_code,
    device_program_switch, last_switch_opt_time, user_id, user_email,
    agreement_url, program_url, zone, site, battery_model,
    battery_model_name, battery_sn, number_of_battery,
    enroll_commit_time, enroll_commit_local_time, enroll_approved_time,
    un_enroll_commit_time, un_enroll_completed_time,
    current_mode_soc, current_mode_name, to_c_program_id, to_c_program_name,
    rtg_max_discharge_rate_w, rtg_max_wh, battery_sn_list,
    battery_setting_discharge_list, battery_rated_cap_list,
    rtg_max_charge_rate_w, zip_code, sys_hd_version,
    country, country_id, province, province_id,
    rejected_time, re_submit_time, longitude, latitude
FROM aa
WHERE (is_negative_status = 1
       OR (enroll_commit_time IS NULL AND enroll_approved_time IS NULL AND rejected_time IS NULL
           AND re_submit_time IS NULL AND un_enroll_completed_time IS NULL))
  AND program_attending_status IS NOT NULL
  AND (CASE WHEN is_negative_status = 1 THEN COALESCE(enroll_commit_time, update_time) ELSE update_time END) IS NOT NULL
"""

def execute_starrocks_query(sql, fetch_result=False):
    connection = None
    connection_success = Event()
    connection_error = [None]

    def connect_with_timeout():
        try:
            print(f"\n正在尝试连接到StarRocks数据库...")
            conn = pymysql.connect(
                host=STARROCKS_HOST,
                port=STARROCKS_PORT,
                user=STARROCKS_USER,
                password=STARROCKS_PASSWORD,
                database=STARROCKS_DATABASE,
                connect_timeout=10,
                charset='utf8mb4',
                autocommit=True
            )
            connection_error[0] = conn
            connection_success.set()
        except Exception as e:
            connection_error[0] = e
            connection_success.set()
    
    connect_thread = Thread(target=connect_with_timeout, daemon=True)
    connect_thread.start()
    
    print("等待数据库连接建立... (最多30秒)")
    if not connection_success.wait(timeout=30):
        print("\n错误: 数据库连接超时 (30秒)")
        sys.exit(1)
    
    result = connection_error[0]
    if isinstance(result, Exception):
        raise result
    
    connection = result
    print(f"成功连接到StarRocks: {STARROCKS_HOST}:{STARROCKS_PORT}")
    
    try:
        cursor = connection.cursor()
        print("开始执行SQL...")
        start_time = time.time()
        cursor.execute(sql)
        elapsed_time = time.time() - start_time
        
        if fetch_result:
            result = cursor.fetchone()
            print(f"SQL执行完成 (耗时: {elapsed_time:.2f}秒)")
            cursor.close()
            return result[0] if result else None
        else:
            affected_rows = cursor.rowcount
            print(f"SQL执行完成，影响 {affected_rows} 行 (耗时: {elapsed_time:.2f}秒)")
            cursor.close()
            return affected_rows
    except Exception as e:
        print(f"\n执行查询时出错: {type(e).__name__}: {str(e)}")
        sys.exit(1)
    finally:
        if connection:
            connection.close()
            print("已关闭StarRocks连接")

def get_last_sync_time(business_name, default_time='1975-01-01 00:00:00'):
    """获取上次同步时间"""
    get_last_time_sql = f"""
    SELECT last_success_ts FROM dw_sync_business_timestamp WHERE 
        business_name = '{business_name}';
    """
    last_time = execute_starrocks_query(get_last_time_sql, fetch_result=True)
    
    if last_time is None:
        print(f"上次执行时间: 无记录，使用默认时间 {default_time}")
        return default_time, True
    else:
        print(f"上次执行时间: {last_time}")
        return last_time, False

def update_sync_time(business_name, current_time, is_first_run):
    """更新同步时间戳"""
    if is_first_run:
        insert_time_sql = f"""
        INSERT INTO dw_sync_business_timestamp (business_name, last_success_ts) 
        VALUES ('{business_name}', '{current_time}');
        """
        execute_starrocks_query(insert_time_sql)
        print(f"✓ 时间戳记录创建成功")
    else:
        update_time_sql = f"""
        UPDATE dw_sync_business_timestamp SET last_success_ts = '{current_time}' WHERE
            business_name = '{business_name}';
        """
        execute_starrocks_query(update_time_sql)
        print(f"✓ 时间戳更新成功")

def sync_data(business_name, query_sql_template):
    """通用数据同步方法
    
    Args:
        business_name: 业务名称
        query_sql_template: SQL模板，支持{last_time}和{current_time}占位符
    """
    # 获取当前时间
    current_utc_time = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')
    
    # 获取上次同步时间
    last_time, is_first_run = get_last_sync_time(business_name)
    
    # 构建同步SQL
    query_sql = query_sql_template.format(last_time=last_time, current_time=current_utc_time)
    
    # 执行同步
    affected_rows = execute_starrocks_query(query_sql)
    
    if affected_rows is not None:
        print(f"\n✓ 数据写入成功，影响 {affected_rows} 行")
        update_sync_time(business_name, current_utc_time, is_first_run)
    
    return affected_rows

def main():
    print("=" * 60)
    print("VPP项目设备详情视图创建脚本启动")
    print("=" * 60)

    sync_data(
        business_name=table_name,
        query_sql_template=query_sql
    )
    
    print("\n" + "=" * 60)
    print("脚本执行完成")
    print("=" * 60)

if __name__ == "__main__":
    main()