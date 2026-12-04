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

table_name = 'dws_vpp_event_analysis_si'

query_sql = """
INSERT INTO dws_vpp_event_analysis_si
SELECT
  MD5(CONCAT_WS('|',
    COALESCE(to_c_program_name, ''),
    COALESCE(program_name, ''),
    COALESCE(partner_name, ''),
    COALESCE(country, ''),
    COALESCE(CAST(country_id AS STRING), ''),
    COALESCE(province, ''),
    COALESCE(CAST(province_id AS STRING), ''),
    COALESCE(`state`, ''),
    COALESCE(state_code, ''),
    COALESCE(zip_code, ''),
    COALESCE(CAST(sys_hd_version AS STRING), ''),
    COALESCE(event_end_by, ''),
    COALESCE(utility, ''),
    COALESCE(CAST(event_status AS STRING), ''),
    COALESCE(SUBSTRING(start_time, 1, 10), '')
  )) AS id,
  to_c_program_name,
  program_name,
  partner_name AS partner,
  country,
  country_id,
  province,
  province_id,
  `state`,
  state_code,
  zip_code,
  sys_hd_version,
  event_end_by,
  utility,
  event_status,
  SUBSTRING(start_time, 1, 10) AS `date`,
  COUNT(*) AS event_num,
  COUNT(DISTINCT partner_event_id) AS event_id_num,
  SUM(COALESCE(duration, CAST(0 AS BIGINT))) AS duration_sum,
  COALESCE(SUM(CASE WHEN event_type = '2' THEN total_kwh_fhp_di ELSE 0 END), 0) AS total_kwh_fhp_di_sum,
  COALESCE(SUM(CASE WHEN event_type = '1' THEN total_kwh_fhp_chg ELSE 0 END), 0) AS total_kwh_fhp_chg_sum,
  SUM(COALESCE(ideal_power, CAST(0 AS DECIMAL(10,2)))) AS total_power_sum,
  AVG(COALESCE(avg_power_discharge, CAST(0 AS DECIMAL(10,2)))) AS avg_power_discharge,
  AVG(COALESCE(avg_power_charge, CAST(0 AS DECIMAL(10,2)))) AS avg_power_charge,
  SUM(CAST(COALESCE(is_storm_event, 0) AS BIGINT)) AS is_storm_event_num,
  SUM(COALESCE(rtg_max_discharge_rate_w, CAST(0 AS DECIMAL(10,2)))) AS rtg_max_discharge_rate_w_sum,
  SUM(COALESCE(rtg_max_wh, CAST(0 AS DECIMAL(10,2)))) AS rtg_max_wh_sum,
  CAST(COUNT(*) AS DECIMAL(10,2)) AS zip_code_num,
  CAST(COUNT(*) AS DECIMAL(10,2)) AS sys_hd_version_num,
  CAST(COUNT(*) AS DECIMAL(10,2)) AS event_end_by_num,
  COALESCE(SUM(CASE WHEN event_type = '1' THEN ideal_charge_kwh ELSE 0 END), 0) AS ideal_charge_kwh_num,
  COALESCE(SUM(CASE WHEN event_type = '2' THEN ideal_discharge_kwh ELSE 0 END), 0) AS ideal_discharge_kwh_num
FROM dwm_vpp_event_every_analysis_si
GROUP BY
  to_c_program_name, program_name, partner_name, country, country_id,
  province, province_id, `state`, state_code, zip_code, sys_hd_version,
  event_end_by, utility, event_status, SUBSTRING(start_time, 1, 10);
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
    #query_sql = query_sql_template.format(last_time=last_time, current_time=current_utc_time)
    query_sql = query_sql_template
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