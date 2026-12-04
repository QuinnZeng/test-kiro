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

table_name = 'dwd_vpp_program_device_detail_si'

query_sql = """
INSERT INTO dwd_vpp_program_device_detail_si
SELECT pdu.gateway_id,
       pdu.id,
       pdu.program_unify_id,
       pu.partner_id,
       pu.partner_name,
       pu.program_id,
       pu.program_name,
       pu.partner_program_id,
       pu.program_type,
       pu.utility,
       pdu.source_account_number,
       pdu.device_id,
       pdu.address_street,
       pdu.address_detail,
       pdu.user_mobile,
       pdu.state,
       pdu.state_code,
       pdu.install_id,
       pdu.install_name,
       pdu.apply_address,
       pdu.apply_postcode,
       pdu.utility_user_account,
       pdu.gift_apply_id,
       pdu.program_attending_status,
       pdu.reject_reason,
       pdu.last_attending_status_time,
       pdu.program_register_code,
       pdu.device_program_switch,
       pdu.last_switch_opt_time,
       pdu.user_id,
       pdu.user_email,
       pdu.agreement_url,
       pdu.program_url,
       g.zone_info AS zone,
       g.site,
       pdu.battery_model,
       pdu.battery_model_name,
       pdu.battery_sn,
       pdu.number_of_battery,
       pdu.enroll_commit_time,
       -- 与 job 一致：zone_info 为 NULL 或空串时默认 America/New_York
       CONVERT_TZ(pdu.enroll_commit_time, 'UTC', COALESCE(NULLIF(g.zone_info, ''), 'America/New_York')) AS enroll_commit_local_time,
       pdu.enroll_approved_time,
       pdu.un_enroll_commit_time,
       pdu.un_enroll_completed_time,
       pdu.current_mode_soc,
       pdu.current_mode_name,
       pdu.to_c_program_id,
       pdu.to_c_program_name,
       pdu.create_time,
       pdu.update_time,
       cap.rtg_max_discharge_rate_w,
       cap.rtg_max_wh,
       cap.battery_sn_list,
       cap.battery_setting_discharge_list,
       cap.battery_rated_cap_list,
       cap.rtg_max_charge_rate_w,
       g.post_code AS zip_code,
       g.sys_hd_version,
       g.country,
       g.country_id,
       g.province,
       g.province_id,
       pdu.rejected_time,
       pdu.re_submit_time,
       g.on_line_time AS on_line_time,
       pdu.table_update_time
FROM (
    -- 主表：与 job Top1 一致，按 gateway_id 取 enroll_commit_time 最大（NULL 排最后）、并列取 id 最大的记录
    -- gateway_id 为空的行 job 不会写入（目标表主键 NOT NULL）
    SELECT *
    FROM (
        SELECT *,
            ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY enroll_commit_time DESC NULLS LAST, id DESC) AS rn
        FROM ods_hes_rds_program_device_unify_si
        WHERE gateway_id IS NOT NULL AND gateway_id <> ''
    ) tmp
    WHERE tmp.rn = 1
)  pdu
         LEFT JOIN ods_hes_rds_program_unify_si pu ON pdu.program_unify_id = pu.id
         LEFT JOIN ods_hes_rds_iot_gateway_si g ON pdu.gateway_id = g.id
         LEFT JOIN ods_hes_rds_program_device_cap_si cap ON pdu.gateway_id = cap.gateway_id;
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