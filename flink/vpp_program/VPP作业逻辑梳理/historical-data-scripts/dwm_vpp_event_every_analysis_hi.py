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

table_name = 'dwm_vpp_event_every_analysis_si'

query_sql = """
-- 口径以 Flink DwmVppEventEveryAnalysisLegacyJob 为准（prod/test 启动脚本部署的是 legacy job）
-- calc_201：对齐 SocAndKwhJoinFunction.shouldCalculate201，status 为 NULL/1/2 计算；3/4/5 仅"曾活动过"才计算
--           （库里无状态变更历史，用 opt_out_time > start_time 近似 _was_active）；0/6 及其它不计算（SOC=NULL，kWh/平均功率=0）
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
  CASE WHEN a.calc_201 = 1 THEN ai.soc ELSE NULL END AS notification_soc,
  a.zone,
  a.site,
  CASE WHEN c.gateway_id IS NOT NULL THEN 1 ELSE 0 END AS is_storm_event,
  CASE WHEN c.gateway_id IS NOT NULL THEN 1 ELSE 0 END AS error_type,
  -- 维表命中则用维表值（即使为 NULL），未命中保留事件明细自带的 program_attending_status
  CASE WHEN b.gateway_id IS NOT NULL THEN b.program_attending_status ELSE a.program_attending_status END AS program_attending_status,
  a.start_charge_time,
  a.start_charge_power,
  a.default_vpp_soc,
  a.vpp_soc,
  CASE WHEN a.calc_201 = 1 THEN ad.soc ELSE NULL END AS start_charge_soc,
  a.end_charge_time,
  CASE WHEN a.calc_201 = 1 THEN ae.soc ELSE NULL END AS end_charge_soc,
  a.start_standby_time,
  CASE WHEN a.calc_201 = 1 THEN af.soc ELSE NULL END AS start_standby_soc,
  CASE WHEN a.calc_201 = 1 THEN ah.soc ELSE NULL END AS event_start_soc,
  CASE WHEN a.calc_201 = 1 THEN ag.soc ELSE NULL END AS event_end_soc,
  CASE WHEN a.calc_201 = 1 THEN ag.mode ELSE NULL END AS event_end_mode,
  b.battery_model,
  b.battery_model_name,
  b.battery_sn,
  b.number_of_battery,
  b.current_mode_soc,
  b.current_mode_name,
  a.backup_power,
  a.ideal_power,
  CASE WHEN a.calc_201 = 1 THEN COALESCE(t.total_kwh_fhp_di, 0) ELSE 0 END AS total_kwh_fhp_di,
  CASE WHEN a.calc_201 = 1 THEN COALESCE(t.total_kwh_fhp_chg, 0) ELSE 0 END AS total_kwh_fhp_chg,
  -- 平均功率 = 总电量 / ROUND(duration/3600, 4)，结果 ROUND 2 位（对齐 recalcKwhAndAvg）
  CASE WHEN a.calc_201 = 1 AND a.duration > 0 THEN COALESCE(ROUND(t.total_kwh_fhp_di / ROUND(a.duration / 3600.0, 4), 2), 0) ELSE 0 END AS avg_power_discharge,
  CASE WHEN a.calc_201 = 1 AND a.duration > 0 THEN COALESCE(ROUND(t.total_kwh_fhp_chg / ROUND(a.duration / 3600.0, 4), 2), 0) ELSE 0 END AS avg_power_charge,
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
  -- 预期电量 = 功率(NULL按0) * ROUND(duration/3600, 4)；duration 为空或<=0 时为 0（对齐 DeviceDetailDimBroadcastFunction）
  CASE WHEN a.duration > 0 THEN COALESCE(a.ideal_charge_power, 0) * ROUND(a.duration / 3600.0, 4) ELSE 0 END AS ideal_charge_kwh,
  CASE WHEN a.duration > 0 THEN COALESCE(a.ideal_discharge_power, 0) * ROUND(a.duration / 3600.0, 4) ELSE 0 END AS ideal_discharge_kwh,
  a.opt_out_time,
  -- 对齐 calcAvailableDispatchKwh：非放电/时长<=0/容量或放电功率之和<=0 → 0；vpp_soc 空按0、>100 按100；中间值 ROUND 4 位，结果 ROUND 3 位
  CASE
    WHEN a.event_type IS NULL OR a.event_type != '2' THEN 0
    WHEN a.duration IS NULL OR a.duration <= 0 THEN 0
    WHEN cap.cap_sum IS NULL OR cap.cap_sum <= 0 THEN 0
    WHEN dis.discharge_sum IS NULL OR dis.discharge_sum <= 0 THEN 0
    ELSE ROUND(LEAST(
      ROUND(cap.cap_sum / 1000, 4) * (1 - ROUND(LEAST(COALESCE(a.vpp_soc, 0), 100) / 100, 4)),
      ROUND(dis.discharge_sum / 1000, 4) * ROUND(a.duration / 3600.0, 4)
    ), 3)
  END AS available_dispatch_kwh,
  NULL AS offline,
  NULL AS is_participants,
  bm.battery_mode
FROM (
  SELECT *,
    CASE
      WHEN event_status IS NULL OR event_status IN (1, 2) THEN 1
      WHEN event_status IN (3, 4, 5) AND opt_out_time > start_time THEN 1
      ELSE 0
    END AS calc_201
  FROM dwd_vpp_program_event_detail_si
  -- job 排除 partner_id=6，且 start_time/end_time 为空的事件在 SocAndKwhJoinFunction 中直接丢弃
  WHERE partner_id != 6 AND start_time IS NOT NULL AND end_time IS NOT NULL
) a
LEFT JOIN dwd_vpp_program_device_detail_si b
  ON a.gateway_id = b.gateway_id AND a.program_unify_id = b.program_unify_id
LEFT JOIN (
  SELECT gateway_id, program_unify_id, partner_event_id
  FROM dwd_vpp_storm_in_event_detail_si
  GROUP BY gateway_id, program_unify_id, partner_event_id
) c ON a.gateway_id = c.gateway_id
  AND a.program_unify_id = c.program_unify_id
  AND a.partner_event_id = c.partner_event_id
-- kWh：201 原始本地 device_time 落在 [start_local_time, end_local_time]（不延长）内参与匹配；
--      归属日期 00:00:00~00:01:00 归前一天；首日 count>1 取 max-min、count=1 为 0，非首日取 max；总匹配笔数<=1 → 0
LEFT JOIN (
  SELECT id,
    SUM(day_kwh_fhp_di) AS total_kwh_fhp_di,
    SUM(day_kwh_fhp_chg) AS total_kwh_fhp_chg
  FROM (
    SELECT id, gateway_id, day, start_day,
      CASE
        WHEN MAX(total_match_cnt) <= 1 THEN 0
        WHEN day = start_day AND COUNT(1) = 1 THEN 0
        WHEN day = start_day THEN COALESCE(MAX(kwh_fhp_di), 0) - COALESCE(MIN(kwh_fhp_di), 0)
        ELSE COALESCE(MAX(kwh_fhp_di), 0)
      END AS day_kwh_fhp_di,
      CASE
        WHEN MAX(total_match_cnt) <= 1 THEN 0
        WHEN day = start_day AND COUNT(1) = 1 THEN 0
        WHEN day = start_day THEN COALESCE(MAX(kwh_fhp_chg), 0) - COALESCE(MIN(kwh_fhp_chg), 0)
        ELSE COALESCE(MAX(kwh_fhp_chg), 0)
      END AS day_kwh_fhp_chg
    FROM (
      SELECT a2.id, a2.gateway_id, flat201.device_time,
        flat201.kwh_fhp_di, flat201.kwh_fhp_chg,
        flat201.kwh_day AS day,
        SUBSTRING(a2.start_local_time, 1, 10) AS start_day,
        COUNT(flat201.device_time) OVER (PARTITION BY a2.id) AS total_match_cnt
      FROM (
        SELECT * FROM dwd_vpp_program_event_detail_si
        WHERE partner_id != 6 AND start_time IS NOT NULL AND end_time IS NOT NULL
      ) a2
      JOIN (
        SELECT gateway_id, device_time, kwh_fhp_di, kwh_fhp_chg,
          CASE
            WHEN SUBSTRING(device_time, 12, 8) BETWEEN '00:00:00' AND '00:01:00'
              THEN DATE_FORMAT(DATE_SUB(TO_DATE(device_time), 1), 'yyyy-MM-dd')
            ELSE SUBSTRING(device_time, 1, 10)
          END AS kwh_day
        FROM ods_hes_kafka_flat_data_201_fix_si
      ) flat201
        ON a2.gateway_id = flat201.gateway_id
        AND flat201.device_time >= a2.start_local_time
        AND flat201.device_time <= a2.end_local_time
    ) row_data
    GROUP BY id, gateway_id, day, start_day
  ) event_power
  GROUP BY id
) t ON a.id = t.id
-- SOC：时间点后 60 分钟内（UTC，含边界）第一笔 soc 非空的 201（job 中 soc 为空不会占位）
-- start_charge_soc：backup_time 起，仅 gateway_charge_event_id 非空
LEFT JOIN (
  SELECT id, soc FROM (
    SELECT a3.id, b3.soc,
      ROW_NUMBER() OVER (PARTITION BY a3.id ORDER BY IF(b3.soc IS NULL, 1, 0), b3.utc_time) AS rn
    FROM dwd_vpp_program_event_detail_si a3
    JOIN ods_hes_kafka_flat_data_201_fix_si b3
      ON a3.gateway_id = b3.gateway_id
      AND b3.utc_time BETWEEN a3.backup_time AND DATE_ADD(a3.backup_time, INTERVAL 60 MINUTE)
    WHERE a3.partner_id != 6
      AND a3.backup_time IS NOT NULL
      AND a3.gateway_charge_event_id IS NOT NULL
  ) t WHERE rn = 1
) ad ON a.id = ad.id
-- end_charge_soc：job 取 start_time 起 60 分钟（无充电事件ID条件）
LEFT JOIN (
  SELECT id, soc FROM (
    SELECT a4.id, b4.soc,
      ROW_NUMBER() OVER (PARTITION BY a4.id ORDER BY IF(b4.soc IS NULL, 1, 0), b4.utc_time) AS rn
    FROM dwd_vpp_program_event_detail_si a4
    JOIN ods_hes_kafka_flat_data_201_fix_si b4
      ON a4.gateway_id = b4.gateway_id
      AND b4.utc_time BETWEEN a4.start_time AND DATE_ADD(a4.start_time, INTERVAL 60 MINUTE)
    WHERE a4.partner_id != 6
  ) t WHERE rn = 1
) ae ON a.id = ae.id
-- start_standby_soc：backup_time 起，仅 gateway_standby_event_id 非空
LEFT JOIN (
  SELECT id, soc FROM (
    SELECT a5.id, b5.soc,
      ROW_NUMBER() OVER (PARTITION BY a5.id ORDER BY IF(b5.soc IS NULL, 1, 0), b5.utc_time) AS rn
    FROM dwd_vpp_program_event_detail_si a5
    JOIN ods_hes_kafka_flat_data_201_fix_si b5
      ON a5.gateway_id = b5.gateway_id
      AND b5.utc_time BETWEEN a5.backup_time AND DATE_ADD(a5.backup_time, INTERVAL 60 MINUTE)
    WHERE a5.partner_id != 6
      AND a5.backup_time IS NOT NULL
      AND a5.gateway_standby_event_id IS NOT NULL
  ) t WHERE rn = 1
) af ON a.id = af.id
-- event_end_soc/event_end_mode：end_time 起 60 分钟第一笔 soc 非空的 201；若窗口内 soc 全为空，job 中 mode 会被最后一笔覆盖
LEFT JOIN (
  SELECT id, soc, mode FROM (
    SELECT a6.id, b6.soc, b6.mode,
      ROW_NUMBER() OVER (PARTITION BY a6.id
        ORDER BY IF(b6.soc IS NULL, 1, 0), IF(b6.soc IS NULL, NULL, b6.utc_time), b6.utc_time DESC) AS rn
    FROM dwd_vpp_program_event_detail_si a6
    JOIN ods_hes_kafka_flat_data_201_fix_si b6
      ON a6.gateway_id = b6.gateway_id
      AND b6.utc_time BETWEEN a6.end_time AND DATE_ADD(a6.end_time, INTERVAL 60 MINUTE)
    WHERE a6.partner_id != 6
  ) t WHERE rn = 1
) ag ON a.id = ag.id
-- event_start_soc：start_time 起 60 分钟
LEFT JOIN (
  SELECT id, soc FROM (
    SELECT a7.id, b7.soc,
      ROW_NUMBER() OVER (PARTITION BY a7.id ORDER BY IF(b7.soc IS NULL, 1, 0), b7.utc_time) AS rn
    FROM dwd_vpp_program_event_detail_si a7
    JOIN ods_hes_kafka_flat_data_201_fix_si b7
      ON a7.gateway_id = b7.gateway_id
      AND b7.utc_time BETWEEN a7.start_time AND DATE_ADD(a7.start_time, INTERVAL 60 MINUTE)
    WHERE a7.partner_id != 6
  ) t WHERE rn = 1
) ah ON a.id = ah.id
-- notification_soc：notification_time 起 60 分钟
LEFT JOIN (
  SELECT id, soc FROM (
    SELECT a8.id, b8.soc,
      ROW_NUMBER() OVER (PARTITION BY a8.id ORDER BY IF(b8.soc IS NULL, 1, 0), b8.utc_time) AS rn
    FROM dwd_vpp_program_event_detail_si a8
    JOIN ods_hes_kafka_flat_data_201_fix_si b8
      ON a8.gateway_id = b8.gateway_id
      AND b8.utc_time BETWEEN a8.notification_time AND DATE_ADD(a8.notification_time, INTERVAL 60 MINUTE)
    WHERE a8.partner_id != 6
      AND a8.notification_time IS NOT NULL
  ) t WHERE rn = 1
) ai ON a.id = ai.id
-- battery_mode：job 取事件首次到达时该网关最近一笔 mode 非空的 201（不看事件状态），用 create_time 近似首次到达时间，回看 1 天
LEFT JOIN (
  SELECT id, mode AS battery_mode FROM (
    SELECT a9.id, b9.mode,
      ROW_NUMBER() OVER (PARTITION BY a9.id ORDER BY b9.utc_time DESC) AS rn
    FROM dwd_vpp_program_event_detail_si a9
    JOIN ods_hes_kafka_flat_data_201_fix_si b9
      ON a9.gateway_id = b9.gateway_id
      AND b9.utc_time <= a9.create_time
      AND b9.utc_time >= DATE_SUB(a9.create_time, INTERVAL 1 DAY)
    WHERE a9.partner_id != 6
      AND b9.mode IS NOT NULL
  ) t WHERE rn = 1
) bm ON a.id = bm.id
LEFT JOIN (
  SELECT t2.id, SUM(CAST(TRIM(val) AS DECIMAL(20, 4))) AS cap_sum
  FROM (SELECT * FROM dwd_vpp_program_event_detail_si WHERE partner_id != 6) t2,
       unnest(split(REPLACE(REPLACE(t2.battery_rated_cap_list, '[', ''), ']', ''), ',')) AS s(val)
  WHERE t2.battery_rated_cap_list IS NOT NULL
  GROUP BY t2.id
) cap ON a.id = cap.id
LEFT JOIN (
  SELECT t3.id, SUM(CAST(TRIM(val) AS DECIMAL(20, 4))) AS discharge_sum
  FROM (SELECT * FROM dwd_vpp_program_event_detail_si WHERE partner_id != 6) t3,
       unnest(split(REPLACE(REPLACE(t3.battery_setting_discharge_list, '[', ''), ']', ''), ',')) AS s(val)
  WHERE t3.battery_setting_discharge_list IS NOT NULL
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