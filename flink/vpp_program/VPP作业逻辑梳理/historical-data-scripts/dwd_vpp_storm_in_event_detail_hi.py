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

table_name = 'dwd_vpp_storm_in_event_detail_si'

query_sql = """
INSERT INTO dwd_vpp_storm_in_event_detail_si
SELECT
  in_storm.source_id,
  in_storm.source_table,
  -- 与 job 一致：id = Math.abs((source_id + "_" + event_id).hashCode())，id_hash 为 Java hashCode 的无符号值
  CASE WHEN in_storm.id_hash < 2147483648 THEN in_storm.id_hash
       WHEN in_storm.id_hash = 2147483648 THEN -2147483648
       ELSE 4294967296 - in_storm.id_hash END AS id,
  in_storm.program_unify_id,
  t3.partner_id,
  in_storm.partner_event_id,
  t3.program_name,
  t3.partner_name,
  in_storm.gateway_id,
  t2.device_id,
  t2.apply_address,
  t2.install_name,
  1 AS strom_en,
  in_storm.event_type,
  in_storm.creation_time AS notification_time,
  -- 网关 zone_info 为空(NULL/空串)时默认 America/New_York
  CONVERT_TZ(in_storm.creation_time, 'UTC', IFNULL(NULLIF(t4.zone_info, ''), 'America/New_York')) AS notification_local_time,
  in_storm.start_time,
  in_storm.end_time,
  CONVERT_TZ(in_storm.start_time, 'UTC', IFNULL(NULLIF(t4.zone_info, ''), 'America/New_York')) AS start_local_time,
  CONVERT_TZ(in_storm.end_time, 'UTC', IFNULL(NULLIF(t4.zone_info, ''), 'America/New_York')) AS end_local_time,
  t3.program_id,
  t3.partner_program_id,
  t3.program_type,
  t3.utility,
  t2.state,
  t2.state_code,
  t2.install_id,
  t2.to_c_program_id,
  t2.to_c_program_name,
  in_storm.event_id,
  in_storm.strom_status AS status,
  in_storm.county,
  in_storm.start_fail_count,
  in_storm.end_fail_count,
  in_storm.retry_type,
  in_storm.update_time,
  in_storm.creation_time,
  cap.rtg_max_discharge_rate_w,
  cap.rtg_max_wh,
  cap.battery_sn_list,
  cap.battery_setting_discharge_list,
  cap.battery_rated_cap_list,
  in_storm.ideal_charge_power,
  in_storm.ideal_discharge_power,
  in_storm.event_end_by,
  cap.rtg_max_charge_rate_w,
  t4.post_code AS zip_code,
  t4.sys_hd_version,
  t4.country,
  t4.country_id,
  t4.province,
  t4.province_id,
  t2.enroll_commit_time,
  -- 与 job 一致：job 读取的 zone_info 字段在上游从未写入，enroll_commit_local_time 恒按 America/New_York 转换
  CONVERT_TZ(t2.enroll_commit_time, 'UTC', 'America/New_York') AS enroll_commit_local_time,
  t2.enroll_approved_time,
  t2.un_enroll_commit_time,
  t2.un_enroll_completed_time,
  t2.rejected_time,
  t2.re_submit_time
FROM (
  -- 表主键为 (source_id, source_table)：每条推送记录只保留一行
  -- Top1：取 contain_ids 中位置最靠后且匹配到事件的 event_id；同一 event_id 匹配多个事件时取最早的事件(id 最小)
  SELECT m.*, ROW_NUMBER() OVER (PARTITION BY m.source_id ORDER BY m.pos DESC, m.event_unify_id ASC) AS rn
  FROM (
    SELECT t1.*, t2.id AS event_unify_id, t2.start_time AS event_start_time, t2.end_time AS event_end_time,
           t2.program_unify_id, t2.partner_event_id,
           t2.ideal_charge_power, t2.ideal_discharge_power, t2.event_end_by
    FROM (
      SELECT s.*,
        -- Java String.hashCode 的无符号值：sum(char_i * 31^(n-i)) mod 2^32，数组为 31^k mod 2^32 (k=0..31)
        array_sum(array_map(i -> ascii(substr(s.hash_key, i, 1)) * element_at([1,31,961,29791,923521,28629151,887503681,1742810335,2487512833,4098453791,2498015937,129082719,4001564289,3789408671,1507551809,3784433119,1353309697,3297894943,3450495425,3886143071,211350913,2256911007,1244764481,4227960543,2217757953,31019807,961614017,4040230751,693101697,11316127,350799937,2284863455], char_length(s.hash_key) - i + 1), array_generate(1, char_length(s.hash_key)))) % 4294967296 AS id_hash
      FROM (
        SELECT
          CAST(a.id AS STRING) AS source_id,
          'ods_hes_rds_iot_storm_merge_push_record_si' AS source_table,
          a.gateway_id,
          CAST(TRIM(t.event_id_str) AS BIGINT) AS event_id,
          CONCAT(CAST(a.id AS STRING), '_', CAST(CAST(TRIM(t.event_id_str) AS BIGINT) AS STRING)) AS hash_key,
          array_position(split(a.contain_ids, ','), t.event_id_str) AS pos,
          STR_TO_DATE(b.onset, '%Y-%m-%d %H:%i:%s') AS start_time,
          STR_TO_DATE(b.ends, '%Y-%m-%d %H:%i:%s') AS end_time,
          a.status AS strom_status,
          a.country_id,
          a.county,
          a.start_fail_count,
          a.end_fail_count,
          a.retry_type,
          a.update_time,
          a.creation_time,
          CAST(b.event_type AS STRING) AS event_type
        FROM ods_hes_rds_iot_storm_merge_push_record_si a
        CROSS JOIN UNNEST(split(a.contain_ids, ',')) AS t(event_id_str)
        -- job 中 storm_alert_info 关联不到即丢弃，故用 INNER JOIN
        INNER JOIN ods_hes_rds_storm_alert_info_si b ON CAST(TRIM(t.event_id_str) AS BIGINT) = b.id
        WHERE TRIM(t.event_id_str) != ''
      ) s
    ) t1
    -- 按网关 + 时间重叠(严格小于)匹配项目事件，INNER JOIN
    INNER JOIN ods_hes_rds_program_event_unify_si t2
      ON t1.gateway_id = t2.gateway_id
      AND t1.start_time < t2.end_time
      AND t2.start_time < t1.end_time
  ) m
) in_storm
LEFT JOIN ods_hes_rds_program_device_unify_si t2
  ON in_storm.gateway_id = t2.gateway_id AND in_storm.program_unify_id = t2.program_unify_id
LEFT JOIN ods_hes_rds_program_unify_si t3 ON in_storm.program_unify_id = t3.id
LEFT JOIN ods_hes_rds_iot_gateway_si t4 ON in_storm.gateway_id = t4.id
LEFT JOIN ods_hes_rds_program_device_cap_si cap ON in_storm.gateway_id = cap.gateway_id
WHERE in_storm.rn = 1;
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