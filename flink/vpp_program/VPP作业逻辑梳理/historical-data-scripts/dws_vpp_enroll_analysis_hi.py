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

table_name = 'dws_vpp_enroll_analysis_si'

query_sql = """
-- 口径对齐 DwsVppEnrollAnalysisJob（主链路：dwd_vpp_program_device_detail_si → dws_vpp_enroll_analysis_si）
-- 1) 分组维度 = DwsEnrollAggProcessFunction.buildGroupKey：14 个维度 + date
-- 2) date 按 program_attending_status 取对应时间字段的日期（UTC，不做时区转换），其他/空状态取 enroll_approved_time
-- 3) id = MD5(维度按 buildGroupKey 顺序用 '||' 拼接，NULL 记为 '')，与 job 写入的主键一致，可直接 upsert 覆盖
-- 4) 维度空串按 NULL 处理（job 的 nullToEmpty/emptyToNull），避免同一 id 出现两行
-- 5) 只统计 enroll_approved_time 或 create_time 非空的设备（job 中两者都为空则跳过）
-- 6) apower_num = battery_sn JSON 数组展开后的 distinct 电池数（非 JSON 时当作单个值）
-- 7) zip_code_num / sys_hd_version_num 业务上等于 device_num
INSERT INTO dws_vpp_enroll_analysis_si (
  id, to_c_program_name, partner, program_name, country, country_id, province, province_id,
  state, state_code, zip_code, sys_hd_version, utility, program_attending_status, `date`,
  device_num, apower_num, user_num, zip_code_num, sys_hd_version_num, program_id
)
SELECT
  MD5(CONCAT_WS('||',
    COALESCE(to_c_program_name, ''),
    COALESCE(partner_name, ''),
    COALESCE(program_name, ''),
    COALESCE(state, ''),
    COALESCE(state_code, ''),
    COALESCE(utility, ''),
    COALESCE(program_attending_status, ''),
    COALESCE(country, ''),
    COALESCE(zip_code, ''),
    COALESCE(CAST(country_id AS VARCHAR), ''),
    COALESCE(province, ''),
    COALESCE(CAST(province_id AS VARCHAR), ''),
    COALESCE(CAST(sys_hd_version AS VARCHAR), ''),
    COALESCE(program_id, ''),
    COALESCE(CAST(stat_date AS VARCHAR), '')
  )) AS id,
  to_c_program_name,
  partner_name AS partner,
  program_name,
  country,
  country_id,
  province,
  province_id,
  state,
  state_code,
  zip_code,
  sys_hd_version,
  utility,
  program_attending_status,
  stat_date AS `date`,
  COUNT(DISTINCT gateway_id) AS device_num,
  COALESCE(ARRAY_LENGTH(ARRAY_FILTER(x -> x IS NOT NULL, ARRAY_UNIQUE_AGG(battery_sn_arr))), 0) AS apower_num,
  COUNT(DISTINCT user_id) AS user_num,
  CAST(COUNT(DISTINCT gateway_id) AS DECIMAL(10,2)) AS zip_code_num,
  CAST(COUNT(DISTINCT gateway_id) AS DECIMAL(10,2)) AS sys_hd_version_num,
  program_id
FROM (
  SELECT
    NULLIF(to_c_program_name, '') AS to_c_program_name,
    NULLIF(partner_name, '') AS partner_name,
    NULLIF(program_name, '') AS program_name,
    NULLIF(country, '') AS country,
    country_id,
    NULLIF(province, '') AS province,
    province_id,
    NULLIF(state, '') AS state,
    NULLIF(state_code, '') AS state_code,
    NULLIF(zip_code, '') AS zip_code,
    sys_hd_version,
    NULLIF(utility, '') AS utility,
    NULLIF(program_attending_status, '') AS program_attending_status,
    CASE program_attending_status
      WHEN '1' THEN DATE(enroll_commit_time)
      WHEN '2' THEN DATE(enroll_approved_time)
      WHEN '3' THEN DATE(rejected_time)
      WHEN '4' THEN DATE(re_submit_time)
      WHEN '5' THEN DATE(un_enroll_completed_time)
      ELSE DATE(enroll_approved_time)
    END AS stat_date,
    CAST(program_id AS VARCHAR) AS program_id,
    gateway_id,
    user_id,
    -- battery_sn 形如 ["SN1","SN2"]，展开为数组并去掉空元素
    CASE
      WHEN battery_sn IS NULL OR battery_sn = '' THEN NULL
      WHEN battery_sn LIKE '[%' THEN ARRAY_FILTER(x -> x IS NOT NULL AND x <> '', CAST(PARSE_JSON(battery_sn) AS ARRAY<VARCHAR>))
      ELSE [battery_sn]
    END AS battery_sn_arr
  FROM dwd_vpp_program_device_detail_si
  WHERE gateway_id <> ''
    AND (enroll_approved_time IS NOT NULL OR create_time IS NOT NULL)
) base
GROUP BY
  to_c_program_name, partner_name, program_name, country, country_id,
  province, province_id, state, state_code, zip_code, sys_hd_version,
  utility, program_attending_status, stat_date, program_id;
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