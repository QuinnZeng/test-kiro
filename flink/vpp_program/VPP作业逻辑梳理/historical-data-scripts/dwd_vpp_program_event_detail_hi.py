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

table_name = 'dwd_vpp_program_event_detail_si'

query_sql = """
INSERT INTO dwd_vpp_program_event_detail_si
SELECT
  a.id,
  a.program_unify_id,
  a.partner_event_id,
  pu.partner_id,
  pu.partner_name,
  pu.program_id,
  pu.partner_program_id,
  pu.program_name,
  pu.program_type,
  pu.utility,
  pdu.state,
  pdu.state_code,
  a.gateway_discharge_event_id,
  a.gateway_charge_event_id,
  a.gateway_standby_event_id,
  a.gateway_discharge_his_event_ids,
  a.gateway_id,
  a.demand_power,
  a.ideal_power,
  a.ideal_energy,
  a.start_time,
  -- 网关 zone_info 为空(NULL/空串)时默认 America/New_York
  DATE_FORMAT(CONVERT_TZ(a.start_time, '+00:00', COALESCE(NULLIF(g.zone_info, ''), 'America/New_York')), '%Y-%m-%d %H:%i:%s') AS start_local_time,
  a.end_time,
  DATE_FORMAT(CONVERT_TZ(a.end_time, '+00:00', COALESCE(NULLIF(g.zone_info, ''), 'America/New_York')), '%Y-%m-%d %H:%i:%s') AS end_local_time,
  a.duration,
  a.event_status,
  a.event_start_by,
  a.event_switch,
  a.event_type,
  a.cancel_time,
  a.backup_power,
  a.backup_time,
  a.backup_state,
  a.program_tive_type,
  pu.default_vpp_soc,
  a.vpp_soc,
  a.targeting,
  a.kind,
  a.pre_mode,
  a.pre_self_min_soc,
  a.user_id,
  a.notification_time,
  CASE WHEN a.event_status = 2 THEN 0 ELSE 1 END AS isquit,
  g.zone_info AS zone,
  g.site,
  CASE WHEN a.gateway_charge_event_id IS NOT NULL THEN a.backup_time ELSE NULL END AS start_charge_time,
  CASE WHEN a.gateway_charge_event_id IS NOT NULL THEN a.demand_power ELSE NULL END AS start_charge_power,
  CASE WHEN a.gateway_charge_event_id IS NOT NULL THEN a.start_time ELSE NULL END AS end_charge_time,
  CASE WHEN a.gateway_standby_event_id IS NOT NULL THEN a.backup_time ELSE NULL END AS start_standby_time,
  a.table_create_time,
  a.table_update_time,
  -- 与 job 一致：关联到 program_device_unify 时以其值覆盖(即使为 NULL)，否则取事件表自身值
  CASE WHEN pdu.id IS NOT NULL THEN pdu.to_c_program_id ELSE a.to_c_program_id END AS to_c_program_id,
  CASE WHEN pdu.id IS NOT NULL THEN pdu.to_c_program_name ELSE a.to_c_program_name END AS to_c_program_name,
  a.create_time,
  a.update_time,
  cap.rtg_max_discharge_rate_w,
  cap.rtg_max_wh,
  cap.battery_sn_list,
  cap.battery_setting_discharge_list,
  cap.battery_rated_cap_list,
  a.ideal_charge_power,
  a.ideal_discharge_power,
  a.event_end_by,
  cap.rtg_max_charge_rate_w,
  g.post_code AS zip_code,
  g.sys_hd_version,
  g.country,
  g.country_id,
  g.province,
  g.province_id,
  g.city_id,
  pdu.enroll_commit_time,
  DATE_FORMAT(CONVERT_TZ(pdu.enroll_commit_time, '+00:00', COALESCE(NULLIF(g.zone_info, ''), 'America/New_York')), '%Y-%m-%d %H:%i:%s') AS enroll_commit_local_time,
  pdu.enroll_approved_time,
  pdu.un_enroll_commit_time,
  pdu.un_enroll_completed_time,
  pdu.rejected_time,
  pdu.re_submit_time,
  g.longitude,
  g.latitude,
  pro.latitude AS pro_latitude,
  pro.longitude AS pro_longitude,
  city.latitude AS city_latitude,
  city.longitude AS city_longitude,
  pdu.program_attending_status,
  a.opt_out_time
FROM ods_hes_rds_program_event_unify_si a
LEFT JOIN ods_hes_rds_program_unify_si pu ON a.program_unify_id = pu.id
LEFT JOIN ods_hes_rds_iot_gateway_si g ON a.gateway_id = g.id
LEFT JOIN ods_hes_rds_program_device_cap_si cap ON a.gateway_id = cap.gateway_id
LEFT JOIN ods_hes_rds_world_provinces_si pro ON g.province_id = pro.id
LEFT JOIN ods_hes_rds_world_cities_si city ON g.city_id = city.id
LEFT JOIN ods_hes_rds_program_device_unify_si pdu
  ON a.program_unify_id = pdu.program_unify_id AND a.gateway_id = pdu.gateway_id;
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