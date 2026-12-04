import pymysql
import sys
import time
from datetime import datetime, timezone
from threading import Thread, Event

STARROCKS_HOST = 'alb-prod.franklinwh.click'
STARROCKS_PORT = 9030
STARROCKS_USER = 'bigdata'
STARROCKS_PASSWORD = 'BCD7E7609E7212FF736639763D93E1BB'
STARROCKS_DATABASE = 'fwh_bigdata'

# STARROCKS_HOST = 'alb.franklinwh.click'
# STARROCKS_PORT = 9030
# STARROCKS_USER = 'root'
# STARROCKS_PASSWORD = 'AE9A7FF43117D303E0EAC613EBD7956F'
# STARROCKS_DATABASE = 'fwh_bigdata'

table_name = 'dwd_vpp_program_participation_rate_si'

query_sql = """
INSERT INTO dwd_vpp_program_participation_rate_si
WITH gate_base AS (
    SELECT
        id,
        country,
        country_id,
        province,
        province_id,
        post_code,
        active_time,
        local_active_time,
        sys_hd_version,
        CASE
            WHEN post_code REGEXP '[^0-9]' OR post_code IS NULL THEN NULL
            WHEN LENGTH(post_code) > 5 THEN SUBSTRING(post_code, 1, 5)
            WHEN LENGTH(post_code) < 5 THEN LPAD(post_code, 5, '0')
            ELSE post_code
        END AS std_postcode
    FROM ods_hes_rds_iot_gateway_si
    WHERE active_status = 1 AND UPPER(id) NOT LIKE '%TEST%'
)
-- 分支1：postcode 匹配
SELECT
    gate.id AS gateway_id,
    COALESCE(c1.id, c.id, 0) AS program_unify_id,
    1 AS condition_type,
    COALESCE(un.program_attending_status, -1) AS program_attending_status,
    COALESCE(un.to_c_program_name, c.to_c_program_name) AS to_c_program_name,
    COALESCE(c1.partner_name, c.partner_name) AS partner_name,
    COALESCE(c1.program_name, c.program_name) AS program_name,
    gate.country,
    gate.country_id,
    COALESCE(d.province_en, gate.province) AS province,
    gate.province_id,
    COALESCE(c1.state, c.state) AS state,
    gate.post_code AS zip_code,
    COALESCE(c1.utility, c.utility) AS utility,
    b.program_id,
    b.state AS state_code,
    CASE WHEN un.gateway_id IS NOT NULL THEN 1 ELSE 0 END AS is_or_not,
    gate.active_time,
    gate.local_active_time,
    un.enroll_approved_time,
    COALESCE(c1.partner_id, c.partner_id) AS partner_id,
    COALESCE(c1.partner_program_id, c.partner_program_id) AS partner_program_id,
    gate.sys_hd_version
FROM gate_base gate
LEFT JOIN ods_hes_rds_program_device_unify_si un
    ON gate.id = un.gateway_id
LEFT JOIN ods_hes_rds_program_unify_si c1
    ON c1.id = un.program_unify_id
LEFT JOIN ods_hes_rds_program_postcode_si b
    ON gate.std_postcode = b.postcode AND b.program_id IS NOT NULL
LEFT JOIN ods_hes_rds_program_unify_si c
    ON b.program_id = c.postcode_program_id
    AND b.partner_id = c.postcode_partner_id
    AND c.condition_type = 1
    AND c.country_id = gate.country_id
LEFT JOIN ods_hes_rds_world_provinces_si d
    ON gate.country_id = d.country_id AND gate.province_id = d.id
WHERE b.id IS NOT NULL
  AND (un.gateway_id IS NOT NULL OR c.id IS NOT NULL)

UNION ALL

-- 分支2：state 匹配
SELECT
    gate.id AS gateway_id,
    COALESCE(c1.id, c.id, 0) AS program_unify_id,
    2 AS condition_type,
    COALESCE(un.program_attending_status, -1) AS program_attending_status,
    COALESCE(un.to_c_program_name, c.to_c_program_name) AS to_c_program_name,
    COALESCE(c1.partner_name, c.partner_name) AS partner_name,
    COALESCE(c1.program_name, c.program_name) AS program_name,
    gate.country,
    gate.country_id,
    COALESCE(d.province_en, gate.province) AS province,
    gate.province_id,
    COALESCE(c1.state, c.state) AS state,
    gate.post_code AS zip_code,
    COALESCE(c1.utility, c.utility) AS utility,
    COALESCE(c1.program_id, c.program_id) AS program_id,
    d.province_code AS state_code,
    CASE WHEN un.gateway_id IS NOT NULL THEN 1 ELSE 0 END AS is_or_not,
    gate.active_time,
    gate.local_active_time,
    un.enroll_approved_time,
    COALESCE(c1.partner_id, c.partner_id) AS partner_id,
    COALESCE(c1.partner_program_id, c.partner_program_id) AS partner_program_id,
    gate.sys_hd_version
FROM gate_base gate
-- 与 job 一致：省份维表按 (country_id, id) 关联，且 state 分支仅美国(country_id=2)关联省份
LEFT JOIN ods_hes_rds_world_provinces_si d
    ON gate.country_id = 2 AND gate.country_id = d.country_id AND gate.province_id = d.id
LEFT JOIN ods_hes_rds_program_unify_si c
    ON c.condition_type = 2
    AND LOCATE(CONCAT('"', d.province_code, '"'), c.state) > 0
    AND c.country_id = gate.country_id
LEFT JOIN ods_hes_rds_program_device_unify_si un
    ON gate.id = un.gateway_id
    AND un.program_unify_id = c.id
LEFT JOIN ods_hes_rds_program_unify_si c1
    ON c1.id = un.program_unify_id
    AND c1.condition_type = 2
WHERE un.gateway_id IS NOT NULL OR c.id IS NOT NULL;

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