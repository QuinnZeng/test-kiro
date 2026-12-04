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

table_name = 'dwm_vpp_event_five_minutes_analysis_si'

query_sql = """
-- 口径以 Flink DwmVppEventFiveMinutesAnalysisJob(FiveMinutesKwhJoinFunction) 为准；依赖 dwm_vpp_event_every_analysis_si 已按 legacy job 口径回刷
-- 维度/风暴/ideal_*_kwh/available_dispatch_kwh 与 every 表同算法，直接复用；SOC 类字段 job 不计算，统一写 NULL
INSERT INTO dwm_vpp_event_five_minutes_analysis_si
SELECT
  ev.id,
  ev.gateway_id,
  d201.utc_time AS device_time,
  ev.partner_event_id,
  ev.partner_name,
  ev.partner_program_id,
  ev.program_name,
  ev.utility,
  ev.country,
  ev.country_id,
  ev.province,
  ev.province_id,
  ev.state,
  ev.state_code,
  ev.zip_code,
  ev.sys_hd_version,
  ev.demand_power,
  ev.ideal_energy,
  ev.start_time,
  ev.start_local_time,
  ev.end_time,
  ev.end_local_time,
  ev.duration,
  ev.event_status,
  ev.event_start_by,
  ev.event_switch,
  ev.event_type,
  ev.backup_state,
  ev.program_tive_type,
  ev.user_id,
  ev.notification_time,
  NULL AS notification_soc,
  ev.zone,
  ev.site,
  ev.is_storm_event,
  ev.error_type,
  ev.program_attending_status,
  ev.start_charge_time,
  ev.start_charge_power,
  ev.default_vpp_soc,
  ev.vpp_soc,
  NULL AS start_charge_soc,
  ev.end_charge_time,
  NULL AS end_charge_soc,
  ev.start_standby_time,
  NULL AS start_standby_soc,
  NULL AS event_start_soc,
  NULL AS event_end_soc,
  NULL AS event_end_mode,
  ev.battery_model,
  ev.battery_model_name,
  ev.battery_sn,
  ev.number_of_battery,
  ev.current_mode_soc,
  ev.current_mode_name,
  ev.backup_power,
  ev.ideal_power,
  -- 差值电量：baseline 为窗口内第一笔（按 utc_time，即到达顺序），所有笔都减去第一笔（第一笔减自身=0）
  -- 当前值或 baseline 为空时记 0（对齐 job）
  CASE WHEN d201.kwh_fhp_di IS NULL OR FIRST_VALUE(d201.kwh_fhp_di) OVER (
    PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time) IS NULL THEN 0
    ELSE d201.kwh_fhp_di - FIRST_VALUE(d201.kwh_fhp_di) OVER (
    PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time)
  END AS total_kwh_fhp_di,
  CASE WHEN d201.kwh_fhp_chg IS NULL OR FIRST_VALUE(d201.kwh_fhp_chg) OVER (
    PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time) IS NULL THEN 0
    ELSE d201.kwh_fhp_chg - FIRST_VALUE(d201.kwh_fhp_chg) OVER (
    PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time)
  END AS total_kwh_fhp_chg,
  -- 平均放电功率 = 差值电量 / ROUND(距第一笔的 UTC 小时数, 6)，结果 ROUND 2 位；距第一笔时长<=0 时为 0
  CASE
    WHEN UNIX_TIMESTAMP(d201.utc_time) - UNIX_TIMESTAMP(FIRST_VALUE(d201.utc_time) OVER (
      PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time)) <= 0 THEN 0
    WHEN d201.kwh_fhp_di IS NULL OR FIRST_VALUE(d201.kwh_fhp_di) OVER (
      PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time) IS NULL THEN 0
    ELSE ROUND(
      (d201.kwh_fhp_di - FIRST_VALUE(d201.kwh_fhp_di) OVER (
        PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time))
      / ROUND((UNIX_TIMESTAMP(d201.utc_time) - UNIX_TIMESTAMP(FIRST_VALUE(d201.utc_time) OVER (
        PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time))) / 3600.0, 6), 2)
  END AS avg_power_discharge,
  -- 平均充电功率 = 差值电量 / ROUND(距第一笔的 UTC 小时数, 6)，结果 ROUND 2 位；距第一笔时长<=0 时为 0
  CASE
    WHEN UNIX_TIMESTAMP(d201.utc_time) - UNIX_TIMESTAMP(FIRST_VALUE(d201.utc_time) OVER (
      PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time)) <= 0 THEN 0
    WHEN d201.kwh_fhp_chg IS NULL OR FIRST_VALUE(d201.kwh_fhp_chg) OVER (
      PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time) IS NULL THEN 0
    ELSE ROUND(
      (d201.kwh_fhp_chg - FIRST_VALUE(d201.kwh_fhp_chg) OVER (
        PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time))
      / ROUND((UNIX_TIMESTAMP(d201.utc_time) - UNIX_TIMESTAMP(FIRST_VALUE(d201.utc_time) OVER (
        PARTITION BY ev.id, ev.gateway_id ORDER BY d201.utc_time))) / 3600.0, 6), 2)
  END AS avg_power_charge,
  ev.`date`,
  ev.to_c_program_id,
  ev.to_c_program_name,
  ev.battery_sn_list,
  ev.battery_setting_discharge_list,
  ev.battery_rated_cap_list,
  ev.program_unify_id,
  ev.enroll_commit_time,
  ev.enroll_commit_local_time,
  ev.enroll_approved_time,
  ev.un_enroll_commit_time,
  ev.un_enroll_completed_time,
  ev.rejected_time,
  ev.re_submit_time,
  ev.ideal_charge_power,
  ev.ideal_discharge_power,
  ev.event_end_by,
  ev.rtg_max_charge_rate_w,
  ev.rtg_max_discharge_rate_w,
  ev.rtg_max_wh,
  ev.ideal_charge_kwh,
  ev.ideal_discharge_kwh,
  ev.opt_out_time,
  ev.available_dispatch_kwh,
  NULL AS offline,
  NULL AS is_participants,
  NULL AS battery_mode
-- 对齐 shouldCalculate201：status 为 NULL/1/2 计算；3/4/5 仅曾活动过（用 opt_out_time > start_time 近似）才计算
FROM (SELECT * FROM dwm_vpp_event_every_analysis_si
      WHERE event_status IS NULL OR event_status IN (1, 2)
         OR (event_status IN (3, 4, 5) AND opt_out_time > start_time))  ev
JOIN (SELECT gateway_id,
       `utc_time`,
       kwh_fhp_di,
       kwh_fhp_chg,
       CASE
           WHEN SUBSTRING(device_time, 12, 8) BETWEEN '00:00:00' AND '00:01:00'
               THEN CAST(CONCAT(DATE_FORMAT(DATE_SUB(TO_DATE(device_time), 1), 'yyyy-MM-dd'), ' 23:59:59') AS DATETIME)
           ELSE device_time
           END AS device_time
FROM ods_hes_kafka_flat_data_201_fix_si)  d201
  -- 201 本地 device_time 先做 00:00:00~00:01:00 归前一天 23:59:59，再与 [start_local_time, end_local_time] 比较（不延长）
  ON ev.gateway_id = d201.gateway_id
  AND d201.device_time >= ev.start_local_time
  AND d201.device_time <= ev.end_local_time;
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
    # query_sql = query_sql_template.format(last_time=last_time, current_time=current_utc_time)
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