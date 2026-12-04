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

table_name = 'dwd_vpp_program_apower_detail_si'

query_sql = """
INSERT INTO dwd_vpp_program_apower_detail_si
SELECT
  a.id,
  trim(replace(u.arr_sn, '"', '')) AS battery_sn,
  a.program_unify_id,
  b.partner_id,
  b.partner_name,
  b.program_id,
  b.program_name,
  b.partner_program_id,
  b.program_type,
  b.utility,
  a.source_account_number,
  a.device_id,
  a.state,
  a.state_code,
  a.address_street,
  a.address_detail,
  a.user_mobile,
  a.gateway_id,
  a.install_id,
  a.install_name,
  a.apply_address,
  a.apply_postcode,
  a.utility_user_account,
  a.gift_apply_id,
  a.program_attending_status,
  a.reject_reason,
  a.last_attending_status_time,
  a.program_register_code,
  a.device_program_switch,
  a.last_switch_opt_time,
  a.user_id,
  a.user_email,
  a.agreement_url,
  a.program_url,
  t.zone_info AS zone,
  t.site,
  trim(replace(u.arr_model, '"', '')) AS battery_model,
  trim(replace(u.arr_model_name, '"', '')) AS battery_model_name,
  a.enroll_commit_time,
  CONVERT_TZ(a.enroll_commit_time, 'UTC', IFNULL(t.zone_info, 'America/New_York')) AS enroll_commit_local_time,
  a.enroll_approved_time,
  a.un_enroll_commit_time,
  a.un_enroll_completed_time,
  a.current_mode_soc,
  a.current_mode_name,
  a.to_c_program_id,
  a.to_c_program_name,
  a.create_time,
  a.update_time,
  cap.rtg_max_discharge_rate_w,
  cap.rtg_max_wh,
  cap.battery_sn_list,
  cap.battery_setting_discharge_list,
  cap.battery_rated_cap_list,
  trim(replace(u.battery_sn, '"', '')) AS battery_sn_power,
  trim(replace(u.battery_discharge, '"', '')) AS battery_discharge,
  trim(replace(u.battery_cap, '"', '')) AS battery_cap,
  cap.rtg_max_charge_rate_w,
  t.post_code AS zip_code,
  t.sys_hd_version,
  t.country,
  t.country_id,
  t.province,
  t.province_id,
  a.rejected_time,
  a.re_submit_time,
  t.longitude,
  t.latitude
FROM ods_hes_rds_program_device_unify_si a
LEFT JOIN ods_hes_rds_iot_gateway_si t ON a.gateway_id = t.id
LEFT JOIN ods_hes_rds_program_unify_si b ON a.program_unify_id = b.id
LEFT JOIN ods_hes_rds_program_device_cap_si cap ON a.gateway_id = cap.gateway_id
, UNNEST(
  split(replace(replace(a.battery_model, '[', ''), ']', ''), ','),
  split(replace(replace(a.battery_model_name, '[', ''), ']', ''), ','),
  split(replace(replace(a.battery_sn, '[', ''), ']', ''), ','),
  split(replace(replace(cap.battery_sn_list, '[', ''), ']', ''), ','),
  split(replace(replace(cap.battery_setting_discharge_list, '[', ''), ']', ''), ','),
  split(replace(replace(cap.battery_rated_cap_list, '[', ''), ']', ''), ',')
) AS u (arr_model, arr_model_name, arr_sn, battery_sn, battery_discharge, battery_cap)
WHERE trim(replace(u.arr_sn, '"', '')) IS NOT NULL;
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