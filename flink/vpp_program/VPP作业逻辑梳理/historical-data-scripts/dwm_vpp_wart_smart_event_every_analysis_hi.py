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

table_name = 'dwm_vpp_wart_smart_event_every_analysis_hi'

query_sql = """
-- 口径对齐 DwmVppWartSmartEventAnalysisJob / WartSmart238JoinFunction（every side output，写共用表 dwm_vpp_event_every_analysis_si）
-- 1) 仅 partner_id=6；电量/SOC 只对"可计算"事件统计（job shouldCalculate238）：
--    event_status 为 NULL/1/2 计算；0 不计算；3/4/5 等需曾经 active（_was_active），离线用 opt_out_time >= start_time 近似
-- 2) 238 匹配：午夜归一化后的 device_time 落在 [start_local_time, end_local_time]，soc/device_utc_time 为空的 238 丢弃
-- 3) SOC：notification/start_charge/end_charge/start_standby/event_start_soc = 窗口内第一笔238 soc，event_end_soc = 最后一笔；无匹配为 NULL
-- 4) 电量：kwh = ROUND(soc × ROUND(SUM(battery_rated_cap_list)/1000,4) / 100, 4)，按归一化日期分天逐笔差值累加
INSERT INTO dwm_vpp_event_every_analysis_si
SELECT
  a.id,
  a.partner_event_id,
  a.partner_name,
  a.partner_program_id,
  a.program_name,
  a.utility,
  a.country,
  a.country_id,
  a.province,
  a.province_id,
  a.state,
  a.state_code,
  a.zip_code,
  a.sys_hd_version,
  a.gateway_id,
  a.demand_power,
  a.ideal_energy,
  a.start_time,
  a.start_local_time,
  a.end_time,
  a.end_local_time,
  a.duration,
  a.event_status,
  a.event_start_by,
  a.event_switch,
  a.event_type,
  a.backup_state,
  a.program_tive_type,
  a.user_id,
  a.notification_time,
  t.first_soc AS notification_soc,
  a.zone,
  a.site,
  CASE WHEN c.gateway_id IS NOT NULL THEN 1 ELSE 0 END AS is_storm_event,
  CASE WHEN c.gateway_id IS NOT NULL THEN 1 ELSE 0 END AS error_type,
  -- 设备维表命中则用维表值，未命中保留事件明细自带的 program_attending_status
  CASE WHEN b.gateway_id IS NOT NULL THEN b.program_attending_status ELSE a.program_attending_status END AS program_attending_status,
  a.start_charge_time,
  a.start_charge_power,
  a.default_vpp_soc,
  a.vpp_soc,
  t.first_soc AS start_charge_soc,
  a.end_charge_time,
  t.first_soc AS end_charge_soc,
  a.start_standby_time,
  t.first_soc AS start_standby_soc,
  t.first_soc AS event_start_soc,
  t.last_soc AS event_end_soc,
  NULL AS event_end_mode,
  b.battery_model,
  b.battery_model_name,
  b.battery_sn,
  b.number_of_battery,
  b.current_mode_soc,
  b.current_mode_name,
  a.backup_power,
  a.ideal_power,
  -- 不可计算事件 t 为空 → 0
  COALESCE(t.total_kwh_fhp_di, 0) AS total_kwh_fhp_di,
  COALESCE(t.total_kwh_fhp_chg, 0) AS total_kwh_fhp_chg,
  CASE WHEN a.duration > 0 THEN COALESCE(t.total_kwh_fhp_di / a.duration * 3600, 0) ELSE 0 END AS avg_power_discharge,
  CASE WHEN a.duration > 0 THEN COALESCE(t.total_kwh_fhp_chg / a.duration * 3600, 0) ELSE 0 END AS avg_power_charge,
  TO_DATE(a.start_time) AS `date`,
  a.to_c_program_id,
  a.to_c_program_name,
  a.battery_sn_list,
  a.battery_setting_discharge_list,
  a.battery_rated_cap_list,
  a.program_unify_id,
  a.enroll_commit_time,
  a.enroll_commit_local_time,
  a.enroll_approved_time,
  a.un_enroll_commit_time,
  a.un_enroll_completed_time,
  a.rejected_time,
  a.re_submit_time,
  a.ideal_charge_power,
  a.ideal_discharge_power,
  a.event_end_by,
  a.rtg_max_charge_rate_w,
  a.rtg_max_discharge_rate_w,
  a.rtg_max_wh,
  -- duration<=0 或为空 → 0；功率为空按 0；小时数保留4位
  CASE WHEN a.duration > 0 THEN COALESCE(a.ideal_charge_power, 0) * ROUND(a.duration / 3600.0, 4) ELSE 0 END AS ideal_charge_kwh,
  CASE WHEN a.duration > 0 THEN COALESCE(a.ideal_discharge_power, 0) * ROUND(a.duration / 3600.0, 4) ELSE 0 END AS ideal_discharge_kwh,
  a.opt_out_time,
  -- available_dispatch_kwh：仅放电事件；vpp_soc 空按0、超过100按100；容量/放电功率求和<=0 → 0
  CASE
    WHEN a.event_type IS NULL OR a.event_type != '2' THEN 0
    WHEN a.duration IS NULL OR a.duration <= 0 THEN 0
    WHEN cap.cap_sum IS NULL OR cap.cap_sum <= 0 OR dis.discharge_sum IS NULL OR dis.discharge_sum <= 0 THEN 0
    ELSE ROUND(LEAST(
      ROUND(cap.cap_sum / 1000.0, 4) * (1 - ROUND(LEAST(COALESCE(a.vpp_soc, 0), 100) / 100.0, 4)),
      ROUND(dis.discharge_sum / 1000.0, 4) * ROUND(a.duration / 3600.0, 4)
    ), 3)
  END AS available_dispatch_kwh,
  NULL AS offline,
  NULL AS is_participants,
  NULL AS battery_mode
FROM (
  SELECT * FROM dwd_vpp_program_event_detail_si WHERE partner_id = 6
) a
-- 关联设备维表
LEFT JOIN dwd_vpp_program_device_detail_si b
  ON a.gateway_id = b.gateway_id AND a.program_unify_id = b.program_unify_id
-- 关联风暴表
LEFT JOIN (
  SELECT gateway_id, program_unify_id, partner_event_id
  FROM dwd_vpp_storm_in_event_detail_si
  GROUP BY gateway_id, program_unify_id, partner_event_id
) c ON a.gateway_id = c.gateway_id
  AND a.program_unify_id = c.program_unify_id
  AND a.partner_event_id = c.partner_event_id
-- KWH 逐笔累加 + 按天分组 + 首末 SOC（基于238 SOC）
LEFT JOIN (
  SELECT id,
    SUM(day_kwh_fhp_di) AS total_kwh_fhp_di,
    SUM(day_kwh_fhp_chg) AS total_kwh_fhp_chg,
    MAX(first_soc) AS first_soc,
    MAX(last_soc) AS last_soc
  FROM (
    SELECT id, gateway_id, day, start_day,
      MAX(first_soc) AS first_soc,
      MAX(last_soc) AS last_soc,
      -- 逐笔累加：相邻两笔的 delta，负值累加到放电，正值累加到充电
      CASE
        WHEN MAX(total_match_cnt) <= 1 THEN 0
        WHEN day = start_day AND COUNT(1) = 1 THEN 0
        ELSE COALESCE(SUM(CASE WHEN delta_kwh < 0 THEN ABS(delta_kwh) ELSE 0 END), 0)
      END AS day_kwh_fhp_di,
      CASE
        WHEN MAX(total_match_cnt) <= 1 THEN 0
        WHEN day = start_day AND COUNT(1) = 1 THEN 0
        ELSE COALESCE(SUM(CASE WHEN delta_kwh > 0 THEN delta_kwh ELSE 0 END), 0)
      END AS day_kwh_fhp_chg
    FROM (
      SELECT id, gateway_id, device_time, kwh, day, start_day, total_match_cnt, first_soc, last_soc,
        -- 逐笔差值：当前 kwh - 上一笔 kwh（按到达顺序≈device_utc_time 排序）
        kwh - LAG(kwh) OVER (PARTITION BY id, gateway_id, day ORDER BY device_utc_time, device_time) AS delta_kwh
      FROM (
        SELECT a2.id, a2.gateway_id, flat238.device_time, flat238.device_utc_time,
          -- kwh = soc × rated_cap_kwh / 100（容量求和<=0 时为0）
          CASE WHEN cap2.cap_sum > 0
            THEN ROUND(flat238.soc * ROUND(cap2.cap_sum / 1000.0, 4) / 100.0, 4)
            ELSE 0 END AS kwh,
          SUBSTRING(CAST(flat238.device_time AS VARCHAR), 1, 10) AS day,
          SUBSTRING(a2.start_local_time, 1, 10) AS start_day,
          COUNT(1) OVER (PARTITION BY a2.id) AS total_match_cnt,
          FIRST_VALUE(flat238.soc) OVER (PARTITION BY a2.id ORDER BY flat238.device_utc_time, flat238.device_time) AS first_soc,
          FIRST_VALUE(flat238.soc) OVER (PARTITION BY a2.id ORDER BY flat238.device_utc_time DESC, flat238.device_time DESC) AS last_soc
        FROM (
          SELECT * FROM dwd_vpp_program_event_detail_si
          WHERE partner_id = 6
            AND (event_status IS NULL OR event_status IN (1, 2)
                 OR (event_status NOT IN (0, 1, 2) AND opt_out_time IS NOT NULL AND opt_out_time >= start_time))
        ) a2
        JOIN (
          SELECT gateway_id, device_utc_time, soc,
            CASE
              WHEN SUBSTRING(CAST(device_time AS VARCHAR), 12, 8) BETWEEN '00:00:00' AND '00:01:00'
                THEN CAST(CONCAT(DATE_FORMAT(DATE_SUB(TO_DATE(device_time), 1), 'yyyy-MM-dd'), ' 23:59:59') AS DATETIME)
              ELSE device_time
            END AS device_time
          FROM dwd_vpp_device_238_si
          WHERE soc IS NOT NULL AND device_utc_time IS NOT NULL
        ) flat238
          ON a2.gateway_id = flat238.gateway_id
          AND flat238.device_time >= a2.start_local_time
          AND flat238.device_time <= a2.end_local_time
        LEFT JOIN (
          SELECT t2.id, SUM(CAST(val AS DOUBLE)) AS cap_sum
          FROM dwd_vpp_program_event_detail_si t2,
               unnest(split(REPLACE(REPLACE(t2.battery_rated_cap_list, '[', ''), ']', ''), ',')) AS s(val)
          WHERE t2.battery_rated_cap_list IS NOT NULL AND t2.partner_id = 6
          GROUP BY t2.id
        ) cap2 ON a2.id = cap2.id
      ) row_data
    ) delta_data
    GROUP BY id, gateway_id, day, start_day
  ) event_power
  GROUP BY id
) t ON a.id = t.id
-- available_dispatch_kwh: JSON数组求和（容量）
LEFT JOIN (
  SELECT t2.id, SUM(CAST(val AS DOUBLE)) AS cap_sum
  FROM dwd_vpp_program_event_detail_si t2,
       unnest(split(REPLACE(REPLACE(t2.battery_rated_cap_list, '[', ''), ']', ''), ',')) AS s(val)
  WHERE t2.battery_rated_cap_list IS NOT NULL AND t2.partner_id = 6
  GROUP BY t2.id
) cap ON a.id = cap.id
-- available_dispatch_kwh: JSON数组求和（放电功率）
LEFT JOIN (
  SELECT t3.id, SUM(CAST(val AS DOUBLE)) AS discharge_sum
  FROM dwd_vpp_program_event_detail_si t3,
       unnest(split(REPLACE(REPLACE(t3.battery_setting_discharge_list, '[', ''), ']', ''), ',')) AS s(val)
  WHERE t3.battery_setting_discharge_list IS NOT NULL AND t3.partner_id = 6
  GROUP BY t3.id
) dis ON a.id = dis.id;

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