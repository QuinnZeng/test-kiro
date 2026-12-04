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

table_name = 'dwm_vpp_wart_smart_event_five_minutes_analysis_si'

query_sql = """
-- 口径对齐 DwmVppWartSmartEventAnalysisJob / WartSmart238JoinFunction（主输出，事件 × 每条238 一行）
-- 依赖：先跑 dwm_vpp_wart_smart_event_every_analysis_hi.py，事件元数据取自 dwm_vpp_event_every_analysis_si（partner_id=6）
-- 1) 可计算事件（job shouldCalculate238）：event_status 为 NULL/1/2；3/4/5 等需曾经 active，离线用 opt_out_time >= start_time 近似
-- 2) 238 匹配：午夜归一化后的 device_time 落在 [start_local_time, end_local_time]，soc/device_utc_time 为空的 238 丢弃
-- 3) baseline 差值法：按到达顺序(≈device_utc_time)第一笔为 baseline，
--    kwh = ROUND(soc × ROUND(SUM(battery_rated_cap_list)/1000,4) / 100, 4)
--    total_kwh_fhp_di = max(baseline_kwh - kwh, 0)，total_kwh_fhp_chg = max(kwh - baseline_kwh, 0)
--    avg_power_* = total / ROUND(距第一笔的UTC秒数/3600, 6)，保留2位；第一笔或间隔<=0 → 0
-- 4) SOC：job 在更新 SOC 追踪前输出本行 → 第一笔 SOC 字段为 NULL；
--    之后 notification/start_charge/end_charge/start_standby/event_start_soc = 第一笔 soc，event_end_soc = 上一笔 soc
INSERT INTO dwm_vpp_wart_smart_event_five_minutes_analysis_si
SELECT
  ev.id,
  ev.gateway_id,
  ev.d_utc_time AS device_time,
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
  CASE WHEN ev.rn = 1 THEN NULL ELSE ev.first_soc END AS notification_soc,
  ev.zone,
  ev.site,
  ev.is_storm_event,
  ev.error_type,
  ev.program_attending_status,
  ev.start_charge_time,
  ev.start_charge_power,
  ev.default_vpp_soc,
  ev.vpp_soc,
  CASE WHEN ev.rn = 1 THEN NULL ELSE ev.first_soc END AS start_charge_soc,
  ev.end_charge_time,
  CASE WHEN ev.rn = 1 THEN NULL ELSE ev.first_soc END AS end_charge_soc,
  ev.start_standby_time,
  CASE WHEN ev.rn = 1 THEN NULL ELSE ev.first_soc END AS start_standby_soc,
  CASE WHEN ev.rn = 1 THEN NULL ELSE ev.first_soc END AS event_start_soc,
  ev.prev_soc AS event_end_soc,
  ev.event_end_mode,
  ev.battery_model,
  ev.battery_model_name,
  ev.battery_sn,
  ev.number_of_battery,
  ev.current_mode_soc,
  ev.current_mode_name,
  ev.backup_power,
  ev.ideal_power,
  -- SOC 下降 = 放电
  CASE WHEN ev.kwh < ev.baseline_kwh THEN ev.baseline_kwh - ev.kwh ELSE 0 END AS total_kwh_fhp_di,
  -- SOC 上升 = 充电
  CASE WHEN ev.kwh > ev.baseline_kwh THEN ev.kwh - ev.baseline_kwh ELSE 0 END AS total_kwh_fhp_chg,
  -- 平均放电功率
  CASE
    WHEN ev.elapsed_sec > 0 AND ev.kwh < ev.baseline_kwh
      THEN ROUND((ev.baseline_kwh - ev.kwh) / ROUND(ev.elapsed_sec / 3600.0, 6), 2)
    ELSE 0
  END AS avg_power_discharge,
  -- 平均充电功率
  CASE
    WHEN ev.elapsed_sec > 0 AND ev.kwh > ev.baseline_kwh
      THEN ROUND((ev.kwh - ev.baseline_kwh) / ROUND(ev.elapsed_sec / 3600.0, 6), 2)
    ELSE 0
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
FROM (
  SELECT m.*,
    ROW_NUMBER() OVER (PARTITION BY m.id ORDER BY m.d_utc_time, m.d_device_time) AS rn,
    FIRST_VALUE(m.kwh) OVER (PARTITION BY m.id ORDER BY m.d_utc_time, m.d_device_time) AS baseline_kwh,
    FIRST_VALUE(m.d_soc) OVER (PARTITION BY m.id ORDER BY m.d_utc_time, m.d_device_time) AS first_soc,
    LAG(m.d_soc) OVER (PARTITION BY m.id ORDER BY m.d_utc_time, m.d_device_time) AS prev_soc,
    TIMESTAMPDIFF(SECOND,
      FIRST_VALUE(m.d_utc_time) OVER (PARTITION BY m.id ORDER BY m.d_utc_time, m.d_device_time),
      m.d_utc_time) AS elapsed_sec
  FROM (
    SELECT e.*,
      d238.device_utc_time AS d_utc_time,
      d238.device_time AS d_device_time,
      d238.soc AS d_soc,
      -- kwh = soc × rated_cap_kwh / 100（容量求和<=0 时为0）
      CASE WHEN e.cap_sum > 0
        THEN ROUND(d238.soc * ROUND(e.cap_sum / 1000.0, 4) / 100.0, 4)
        ELSE 0 END AS kwh
    FROM (
      SELECT a.*, cap.cap_sum
      FROM dwm_vpp_event_every_analysis_si a
      LEFT JOIN (
        SELECT t2.id, SUM(CAST(val AS DOUBLE)) AS cap_sum
        FROM dwd_vpp_program_event_detail_si t2,
             unnest(split(REPLACE(REPLACE(t2.battery_rated_cap_list, '[', ''), ']', ''), ',')) AS s(val)
        WHERE t2.battery_rated_cap_list IS NOT NULL AND t2.partner_id = 6
        GROUP BY t2.id
      ) cap ON a.id = cap.id
      WHERE a.id IN (SELECT id FROM dwd_vpp_program_event_detail_si WHERE partner_id = 6)
        AND (a.event_status IS NULL OR a.event_status IN (1, 2)
             OR (a.event_status NOT IN (0, 1, 2) AND a.opt_out_time IS NOT NULL AND a.opt_out_time >= a.start_time))
    ) e
    JOIN (
      SELECT gateway_id, device_utc_time, soc,
        CASE
          WHEN SUBSTRING(CAST(device_time AS VARCHAR), 12, 8) BETWEEN '00:00:00' AND '00:01:00'
            THEN CAST(CONCAT(DATE_FORMAT(DATE_SUB(TO_DATE(device_time), 1), 'yyyy-MM-dd'), ' 23:59:59') AS DATETIME)
          ELSE device_time
        END AS device_time
      FROM dwd_vpp_device_238_si
      WHERE soc IS NOT NULL AND device_utc_time IS NOT NULL
    ) d238
      ON e.gateway_id = d238.gateway_id
      AND d238.device_time >= e.start_local_time
      AND d238.device_time <= e.end_local_time
  ) m
) ev;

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