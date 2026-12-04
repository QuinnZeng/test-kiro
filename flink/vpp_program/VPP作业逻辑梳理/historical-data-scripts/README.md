# VPP 历史回刷脚本 & Flink Job 加工逻辑

本目录下的脚本用于在 StarRocks 上用 `INSERT INTO ... SELECT` 从 ODS / DWD 全量重算 VPP 各层表，口径以对应 Flink job 为准。

> 最近一次核对：2026-12-01。核对方式：逐个对比脚本 SQL 与 job 代码，并用只读 SELECT 在 StarRocks 上把脚本结果和线上 job 结果做比对。
> 文中 `Xxx.java:行号` 指 job 代码出处。

---

## 1. 总览

| 脚本 | 目标表 | 生效 Job（启动脚本） | 本次核对结论 |
|---|---|---|---|
| dwd_vpp_program_device_detail_hi.py | dwd_vpp_program_device_detail_si | DwdVppProgramDeviceJob | **已修**：Top1 排序、时区空串、gateway_id 空值过滤 |
| dwd_vpp_program_device_history_detail_si.py | dwd_vpp_program_device_history_detail_si | DwdVppProgramDeviceJob（history 链路） | **已修**：apply_postcode 来源、经纬度、-1/-2 不拆分、无时间字段兜底 |
| dwd_vpp_program_apower_detail_hi.py | dwd_vpp_program_apower_detail_si | **无**（相关 func 未被引用，表数据停在 2026-07-20） | 未改，需确认是否废弃 |
| dwd_vpp_program_participation_rate_hi.py | dwd_vpp_program_participation_rate_si | DwdVppProgramParticipationRateJob | **已修**：省份关联补 country_id（目前对结果无影响） |
| dwd_vpp_device_register_status_detail_hi.py | dwd_vpp_device_register_status_detail_si | DwdVppUnregisteredDeviceDetailJob | **已修**：pdu Top1 排序 |
| dwd_vpp_program_event_detail_hi.py | dwd_vpp_program_event_detail_si | DwdVppProgramEventDetailJob | **已修**：时区空串、to_c_program_* 取值 |
| dwd_vpp_storm_in_event_detail_hi.py | dwd_vpp_storm_in_event_detail_si | DwdVppStormInEventDetailJob | **已修**：id 算法、按主键 Top1、enroll_commit_local_time 时区、INNER JOIN |
| dwm_vpp_event_every_analysis_hi.py | dwm_vpp_event_every_analysis_si（partner_id≠6） | DwmVppEventEveryAnalysis**Legacy**Job | **已修**：计算前提、battery_mode、SOC、kWh 窗口、avg、ideal、available 等 11 项 |
| dwm_vpp_event_five_minutes_analysis_hi.py | dwm_vpp_event_five_minutes_analysis_si | DwmVppEventFiveMinutesAnalysisJob | **已修**：计算前提、SOC 置空、baseline 排序、空值、avg |
| dwm_vpp_wart_smart_event_every_analysis_hi.py | dwm_vpp_event_every_analysis_si（partner_id=6） | DwmVppWartSmartEventAnalysisJob（side output） | **已修**：计算前提、SOC、238 空值、kwh 舍入等 9 项 |
| dwm_vpp_wart_smart_event_five_minutes_analysis_hi.py | dwm_vpp_wart_smart_event_five_minutes_analysis_si | DwmVppWartSmartEventAnalysisJob（主输出） | **已修**：计算前提、SOC、空值、kwh 舍入、avg |
| dws_vpp_enroll_analysis_hi.py | dws_vpp_enroll_analysis_si | DwsVppEnrollAnalysisJob | **已修**：主键 id 算法（原脚本与线上 0 行匹配）、apower_num、过滤、空串 |
| dws_vpp_event_analysis_hi.py | dws_vpp_event_analysis_si | DwsVppEventAnalysis**Sql**Job | 一致，未改 |
| （无脚本） | dws_vpp_enroll_history_analysis_si | DwsVppEnrollAnalysisJob（history 链路） | 缺脚本，见 §5.2 |

未部署 / 废弃代码（没有启动脚本，或没有被引用）：
- `DwmVppEventEveryAnalysisJob`（新版 every，用 Direct201ProcessFunction / MidnightNormalizer）
- `DwsVppEventAnalysisJob`（DataStream 版）
- `DwsEnrollDimChangeHandler`
- `vpp_program_device/func/` 下的 `DwdParticipationRateJoinFunction`、`ParticipationRateInitSource`、`DwdProgramApowerJoinFunction`、`DwdProgramApowerHistoryJoinFunction`、`DwdStarRocksSinkFunction`
- `UnregisteredDeviceDimFunction`

## 2. 执行须知

**执行顺序**（存在依赖，按层级来）：
1. DWD：program_device_detail → device_history_detail、participation_rate、register_status、program_event_detail → storm_in_event_detail
2. DWM：event_every → event_five_minutes；wart_smart_every → wart_smart_five_minutes（两个 five_minutes 的事件字段都取自 every 表）
3. DWS：enroll_analysis、event_analysis

**写入语义**：所有脚本都只做 upsert，不会删除目标表里已失效的行（比如源数据已删除、分组已变化、窗口已变化的行）。
- detail / event / dwm / dws 这类"快照型"表：如果要和脚本结果完全一致，需要**先停 job、清空目标表**，再跑脚本，然后重启 job。
- **`dwd_vpp_program_device_history_detail_si` 不要清表。** job 是按事件累积的，旧的 (id, 状态, 时间) 行用当前快照还原不出来，清表会丢历史。
- `dwd_vpp_program_participation_rate_si` 主键里包含 `program_attending_status`，job 自己也不删旧状态行。

**占位符**：目前所有脚本都没有用 `{last_time}` / `{current_time}`，全部是全量重算。部分脚本外壳会对 SQL 调用 `str.format`，所以 SQL 里如果要写字面的 `{ }`，必须写成 `{{ }}`。

**性能**：DWM 的 4 个脚本要全量关联 201/238 设备数据（千万级），请在低峰期执行。

---

## 3. DWD 层

### 3.1 dwd_vpp_program_device_detail_si（DwdVppProgramDeviceJob）

- **数据源**：Kafka `ods_hes_rds_program_device_unify_si`（CDC：op / data / before）。
- **Top1**（`DwdProgramDeviceTop1Filter`，在 join 之前做）：按 gateway_id 分区，`enroll_commit_time DESC`（NULL 排最后），并列时 `id DESC`。
  - 用 MapState 保存 id→enroll_commit_time，每来一条消息重算一次。
  - Top1 换成别的行时，按 id 回查 ODS 取整行。
  - op=d 时从 MapState 移除该 id；gateway 下所有行都被删掉后，下发删除。
  - 冷启动时从 ODS 全表加载排序键。
- **维表**（`DwdProgramDeviceJoinFunction`，全部 LEFT JOIN）：
  - `ods_hes_rds_program_unify_si`（id = program_unify_id）：partner / program / utility 等字段。
  - `ods_hes_rds_iot_gateway_si`（id = gateway_id）：zone_info→zone、post_code→zip_code、site、sys_hd_version、country*、province*、longitude/latitude、on_line_time。
  - `ods_hes_rds_program_device_cap_si`（gateway_id）：6 个容量字段。
  - gateway / cap 由 `ProgramDeviceDimBroadcastSource` 每 2 分钟全量刷新；program 用 LRU 缓存，TTL 10 分钟。
  - 维表变更**不会**回刷已写入的结果。
- **字段规则**：
  - `apply_postcode` 取设备表自身；`zip_code` 取 gateway.post_code。
  - `enroll_commit_local_time = CONVERT_TZ(enroll_commit_time, UTC, zone_info)`，zone_info 为 NULL 或空串时用 America/New_York。
  - `on_line_time`：数字时间戳转成 UTC 字符串。
- **定时校正**（`ProgramDeviceResyncSource`）：启动 10 分钟后跑第一轮，之后每 8 小时一轮。
  - 比对 ODS 的 rn=1 行与 DWD 的 id / status / enroll_commit_time，不一致的 gateway 重建 Top1。
  - 单轮最多处理 5000 个；不比维表字段。
- **写入**：Stream Load，主键 gateway_id，op=d 对应 `__op=1`；同时写同名 Kafka topic。

### 3.2 dwd_vpp_program_device_history_detail_si（同上 job，history 链路）

- **不做 Top1**，ODS 每个 id 都参与；维表关联同 3.1。
- **写入触发**（DwdVppProgramDeviceJob.java，`HISTORY_TRIGGER_FIELDS`）：
  - op=c/r：写入。
  - op=u：`program_attending_status`、`enroll_commit_time`、`enroll_approved_time`、`rejected_time`、`re_submit_time`、`un_enroll_completed_time` 任一字段新旧值不同就写入。上游重推时状态可能不变（如 3→3）、只刷新时间，这种也算一次新的状态变化。
  - op=d：丢弃，不删除历史。
- **拆分**（`DwdHistorySnapshotSplitFunction`）：
  - status 为 -1/-2：不拆分，输出 1 条；update_time = enroll_commit_time，为空时保留原 update_time。
  - 其余状态：每个非空的时间字段各拆一条，状态和 update_time 对应关系如下：

    | 时间字段 | program_attending_status | update_time |
    |---|---|---|
    | enroll_commit_time | 1 | 该字段值 |
    | enroll_approved_time | 2 | 该字段值 |
    | rejected_time | 3 | 该字段值 |
    | re_submit_time | 4 | 该字段值 |
    | un_enroll_completed_time | 5 | 该字段值 |

  - 5 个时间字段全为空：原样输出 1 条。
- **主键**：(id, program_attending_status, update_time)，upsert。
- **脚本局限**：只能拆出"每个时间字段的当前值"。同一状态多次重推留下的旧时间行、后来被删掉的 id，这些 job 都会保留，脚本还原不出来，因此**不要清表回刷**。

### 3.3 dwd_vpp_program_participation_rate_si（DwdVppProgramParticipationRateJob）

- **触发源**（4 路 union，每条消息只取出一个 gateway_id，然后整网关重算）：
  1. Kafka `ods_hes_rds_program_device_unify_si`；
  2. Kafka `ods_hes_rds_iot_gateway_si`；
  3. MySQL CDC `program_unify / iot_gateway / program_device_unify`（`ParticipationRateDimCdcTriggerFunction`，相关字段变更才触发；program_unify 变更时反查所有关联网关）；
  4. 启动初始化 `ParticipationRateInitSource`（active_status=1 且 id 不含 TEST 的全部网关）。
- **维表**：JDBC 查 StarRocks ODS，带 LRU 缓存（容量 1 万，TTL 5 分钟）。
  - gate：`active_status=1 AND id NOT LIKE '%TEST%'`，查不到就丢弃。
  - std_postcode：含非数字或为 NULL 时取 NULL；长度大于 5 截前 5 位；不足 5 位左补 0。
- **分支 1：邮编（condition_type=1）**
  - 关联：program_postcode(b) × program_device_unify(un) × program_unify(c：postcode_program_id / postcode_partner_id / condition_type=1 / country_id) × program_unify(c1：id = un.program_unify_id)。
  - 字段：`program_unify_id = COALESCE(c1.id, c.id, 0)`；`program_id = b.program_id`；`state_code = b.state`。
- **分支 2：州（condition_type=2）**
  - 关联 world_provinces(d)：按 (id, country_id) 关联，且只在美国（country_id=2）时关联。
  - c 的条件：`LOCATE('"'+province_code+'"', state) > 0`，并且 country_id 相同。
  - 字段：`state_code = d.province_code`。
- **公共字段**：
  - `is_or_not = un 存在 ? 1 : 0`；`program_attending_status = un 存在 ? un.status : -1`。
  - 其余名称类字段用 `COALESCE(c1, c)`。
- **写入**：Stream Load 整行写入，主键 (gateway_id, program_unify_id, condition_type, program_attending_status)，**从不删除**。
- **已知问题（job）**：c_post 只取结果集第一条且没有 ORDER BY，program_unify 里有 3 组重复配置，导致结果不确定。脚本输出全部匹配行（与线上长期累积后的状态一致）。

### 3.4 dwd_vpp_device_register_status_detail_si（DwdVppUnregisteredDeviceDetailJob）

- **启动全量**（`initFullData`）：每次启动执行一遍 INSERT…SELECT，口径和本脚本一致。
  - 主表：iot_gateway，过滤 `active_status=1`，id 不含 TEST。
  - LEFT JOIN：world_countries / provinces / cities、program_device_cap、pdu Top1、program_unify。
  - pdu Top1：`ROW_NUMBER() OVER (PARTITION BY gateway_id ORDER BY enroll_commit_time DESC, id DESC) = 1`。
- **增量**：program_device_unify 流 ∪ iot_gateway 流，按 gateway_id 分区。
  - `LatestCreateTimeFilterFunction` 按 (enroll_commit_time, id) 维护水位线，比水位线旧的消息丢弃。
  - unify 删除：用 before 行写入，只把 `program_attending_status` 置为 NULL。
  - gateway 删除：物理删除该行。
  - gateway 流：已存在的网关不更新，只补新网关。
  - 维表由 `UnregisteredDeviceDimBroadcastFunction` 广播，每 120 秒刷新一次。
- **写入**：Stream Load，主键 gateway_id。

### 3.5 dwd_vpp_program_event_detail_si（DwdVppProgramEventDetailJob）

- **数据源**：Kafka `ods_hes_rds_program_event_unify_si`；op=d 时取 before 行，打上 `_op=DELETE`。
- **广播维表**（每 120 秒刷新，不过滤 is_deleted）：

  | 维表 | 关联键 | 取的字段 |
  |---|---|---|
  | program_unify | id | partner / program / utility / default_vpp_soc |
  | iot_gateway | id | zone_info→zone、post_code→zip_code、site、sys_hd_version、country*、province*、city_id、经纬度 |
  | program_device_cap | gateway_id | 6 个容量字段 |
  | world_provinces | province_id | pro_latitude / pro_longitude |
  | world_cities | city_id | city_latitude / city_longitude |

- **流式 LEFT JOIN program_device_unify**（`DeviceUnifyJoinFunction`）：
  - key = program_unify_id:gateway_id，状态里只保留最新一条；右流的删除忽略。
  - 关联上时覆盖：state、state_code、device_id、apply_address、install_*、**to_c_program_id/name（pdu 为 NULL 也照样覆盖）**、enroll_* 时间、program_attending_status。
- **字段规则**：
  - 时间：epoch 毫秒格式化为 UTC 字符串。
  - `start/end_local_time`、`enroll_commit_local_time`：按 zone_info 转换，NULL 或空串时用 America/New_York。
  - `isquit = event_status==2 ? 0 : 1`。
  - `gateway_charge_event_id` 非空时：start_charge_time=backup_time，start_charge_power=demand_power，end_charge_time=start_time。
  - `gateway_standby_event_id` 非空时：start_standby_time=backup_time。
- **写入**：主键 id，Stream Load upsert / delete；同时写 Kafka `dwd_vpp_program_event_detail_si`。

### 3.6 dwd_vpp_storm_in_event_detail_si（DwdVppStormInEventDetailJob）

1. **数据源**：Kafka `ods_hes_rds_iot_storm_merge_push_record_si`，op=d 丢弃。
   - `contain_ids` 按逗号拆分，trim 后跳过空串；`event_id = Long`。
2. **关联 storm_alert_info**（id = event_id）：取 start_time=onset、end_time=ends、event_type。关联不到就丢弃（INNER）。
3. **流式 INNER JOIN program_event_unify**：
   - 按 gateway_id 关联，时间重叠条件为 `storm.start < event.end AND event.start < storm.end`（严格小于）。
   - 每个 split 只取第一个匹配到的事件；72 小时处理时间清理状态。
4. **广播维表**：program_unify、iot_gateway（zone_info 只用来做时区转换）、cap；再流式 LEFT JOIN program_device_unify。
5. **字段规则**：
   - `strom_en = 1`（能和事件时间重叠上就是风暴中事件）。
   - `notification_time = creation_time`。
   - 3 个 local_time 按网关 zone_info 转换，空值默认纽约。
   - `id = Math.abs((source_id + "_" + event_id).hashCode())`：脚本用 31^k mod 2^32 常量数组还原 Java hashCode。
   - `enroll_commit_local_time`：**恒按 America/New_York 转换**（见 §6 已知问题 1）。
6. **写入**：主键 (source_id, source_table)，不删除。一条推送记录拆出的多个 event_id 写到同一主键，后写的覆盖先写的。
   - 脚本 Top1：取 contain_ids 中位置最靠后且能匹配上的 split；同一 split 匹配多个事件时取事件 id 最小的。

---

## 4. DWM 层

### 4.1 dwm_vpp_event_every_analysis_si（非 Wart Smart，DwmVppEventEveryAnalysisLegacyJob）

> 新旧两个 every job 写同一张表，prod/test **只部署了 Legacy**，所以以 Legacy 为准。

- **数据源**：
  - 事件：Kafka `dwd_vpp_program_event_detail_si`，排除 partner_id=6；start_time 或 end_time 为空的丢弃。
  - 风暴：Kafka `dwd_vpp_storm_in_event_detail_si`。
  - 201：Kafka `dwd_vpp_device_201_si`。脚本对应的表是 `ods_hes_kafka_flat_data_201_fix_si`。
- **风暴标记**（`StormFlagJoinFunction`）：key = gateway_id:program_unify_id:partner_event_id，状态 TTL 30 天；命中时 `is_storm_event = error_type = 1`，否则 0。
- **设备维表**（`DeviceDetailDimBroadcastFunction`）：维表 `dwd_vpp_program_device_detail_si`，key = gateway_id:program_unify_id，每 120 秒刷新。
  - 命中时覆盖：program_attending_status、battery_*、current_mode_*。
  - 未命中时保留事件自带的 program_attending_status。
- **计算前提 shouldCalculate201**：event_status 为 NULL/1/2 时计算；为 0 时不计算；3/4/5/6 只有曾经出现过 status=1 时才计算。
  - 不计算时：SOC 为 NULL，kWh / avg 为 0。
  - 脚本近似：用 `opt_out_time > start_time` 代替"曾经 active"。
- **SOC**：201 的 UTC 时间落在 [T, T+60min] 内，取第一笔 soc 非空的值。各字段的 T 如下：

  | 字段 | 时间点 T | 附加条件 |
  |---|---|---|
  | notification_soc | notification_time | — |
  | event_start_soc | start_time | — |
  | event_end_soc、event_end_mode | end_time | — |
  | end_charge_soc | start_time | — |
  | start_charge_soc | backup_time | gateway_charge_event_id 非空 |
  | start_standby_soc | backup_time | gateway_standby_event_id 非空 |

- **kWh**：
  - 匹配：用 201 的**原始本地 deviceTime** 判断是否落在 [start_local_time, end_local_time]（两端包含）。
  - 归属日期：00:00:00~00:01:00 归前一天。按天统计 max / min / count。
  - 规则：总匹配笔数 ≤1 时为 0；首日 count>1 取 max−min，count=1 取 0；非首日取 max（设备午夜清零后重新累计）。各天相加。
- **平均功率**：`avg = total / ROUND(duration/3600, 4)`，保留 2 位小数；duration 为空或 ≤0 时为 0。
- **ideal_charge/discharge_kwh**：duration>0 时为 `COALESCE(功率, 0) × ROUND(duration/3600, 4)`，否则为 0。
- **available_dispatch_kwh**：
  - 以下任一情况为 0：event_type≠'2'（含 NULL）、duration≤0、容量和 ≤0、放电功率和 ≤0。
  - 否则为 `MIN(ROUND(Σcap/1000,4) × (1 − ROUND(MIN(vpp_soc,100)/100,4)), ROUND(Σdischarge/1000,4) × ROUND(duration/3600,4))`，保留 3 位。
- **battery_mode**：事件首次到达时该网关最近一笔 mode 非空的 201。脚本近似为 `utc_time ≤ create_time`（回看 1 天）。
- **date**：start_time 的前 10 位（UTC 日期）。
- **写入**：主键 id，Stream Load upsert / delete；同时写 Kafka `dwm_vpp_event_every_analysis_si`（DWS 消费）。
- **脚本残留差异**：
  - notification_soc 实际只有约 37% 一致：job 只在状态变成可计算之后才开始匹配，数仓里没有状态变更历史，还原不了。
  - battery_mode 约 94% 一致。

### 4.2 dwm_vpp_event_five_minutes_analysis_si（DwmVppEventFiveMinutesAnalysisJob）

- **风暴、维表、过滤**：与 4.1 相同。
- **201 匹配**：先把 deviceTime 落在 00:00:00~00:01:00 的归到前一天 23:59:59，再判断是否在 [start_local, end_local] 内。计算前提同 4.1。
- **粒度**：每个事件 × 每笔匹配到的 201 一行，主键 (id, gateway_id, device_time)，**device_time 写的是 201 的 UTC 时间**。
- **指标**：
  - baseline = 窗口内第一笔 201。
  - `total = 当前值 − baseline`，任一为空时为 0。
  - `avg = ROUND(total / ROUND(Δutc秒/3600, 6), 2)`，Δ≤0 时为 0。
- **SOC / event_end_mode / battery_mode / offline / is_participants**：全部为 NULL。
- **写入**：Stream Load upsert；事件删除时由 StarRocksDeleteSink 删除该事件的行。
- **脚本残留差异**：约 20% 的事件，第一笔 201 到达时 job 里事件还是 status=0，被跳过，baseline 变成第二笔，脚本会多出一行、后续差值整体偏大一笔。

### 4.3 dwm_vpp_event_every_analysis_si（Wart Smart，partner_id=6，DwmVppWartSmartEventAnalysisJob side output）

- **数据源**：事件同 4.1，只保留 partner_id=6；设备数据改为 Kafka `dwd_vpp_device_238_si`（soc、utcTime 或 deviceTime 为空的丢弃）。
- **风暴、设备维表、ideal_*、date**：同 4.1。
- **计算前提**：同 shouldCalculate（NULL/1/2，或 3/4/5 且曾经 active）。
- **窗口**：先做午夜归一化（00:00:00~00:01:00 → 前一天 23:59:59），再判断本地 deviceTime 是否落在 [start_local, end_local]（两端包含）。
- **电量**：
  - `rated_cap_kwh = ROUND(Σbattery_rated_cap/1000, 4)`，≤0 时按 0 算。
  - `kwh = ROUND(soc × rated_cap_kwh / 100, 4)`。
  - 按天逐笔差分：每天第一笔只记录不计算；之后负差累加到 di、正差累加到 chg。
  - 保护条件：总笔数为 1 时电量为 0；首日只有 1 笔时这一天不计。
- **avg**：`total / duration × 3600`，duration≤0 时为 0。
- **SOC**：窗口内第一笔 soc 写入 notification / start_charge / end_charge / start_standby / event_start 这 5 个字段；event_end_soc 取最后一笔。
- **available_dispatch_kwh**：同 4.1。
- **写入**：Stream Load upsert（不删除）。

### 4.4 dwm_vpp_wart_smart_event_five_minutes_analysis_si（同上 job 主输出）

- **粒度**：事件 × 每笔匹配到的 238，主键 (id, gateway_id, device_time)，device_time 写 UTC 时间。
- **电量**：baseline 为第一笔，`delta = kwh − baseline_kwh`，`di = max(−delta, 0)`，`chg = max(delta, 0)`。
- **avg**：`ROUND(total / ROUND(Δutc_ms/3600000, 6), 2)`。
- **SOC**：第一行全部为 NULL；之后开始类 SOC 取第一笔，event_end_soc 取**上一笔**。
- **写入**：事件删除时用 StarRocksDeleteSink 删除该事件的行。
- **下游**：VPP-Portal-Manager 的 `selectWattsmartChargeDischargeTracking`。

---

## 5. DWS 层

### 5.1 dws_vpp_enroll_analysis_si（DwsVppEnrollAnalysisJob 主链路）

- **数据源**：Kafka `dwd_vpp_program_device_detail_si`，加上启动时的 `EnrollAnalysisBootstrapSource`（分页读 DWD 整表）。没有维表。
- **处理链**：keyBy(gateway_id) → `DwsEnrollGroupKeyTracker` → keyBy(groupKey) → `DwsEnrollAggProcessFunction`。
- **groupKey**：下面 15 个字段按顺序用 `||` 拼接，NULL 和空串都视为 ''：
  to_c_program_name ‖ partner_name ‖ program_name ‖ state ‖ state_code ‖ utility ‖ program_attending_status ‖ country ‖ zip_code ‖ country_id ‖ province ‖ province_id ‖ sys_hd_version ‖ program_id ‖ date
- **date**：按状态取对应时间字段的前 10 位（UTC 日期）：

  | program_attending_status | 取的时间字段 |
  |---|---|
  | 1 | enroll_commit_time |
  | 2 | enroll_approved_time |
  | 3 | rejected_time |
  | 4 | re_submit_time |
  | 5 | un_enroll_completed_time |
  | 其他 | enroll_approved_time |

- **主键**：`id = MD5(groupKey)`。
- **指标**：
  - device_num = COUNT(DISTINCT gateway_id)
  - apower_num = battery_sn 按 JSON 数组展开后对 SN 去重计数
  - user_num = COUNT(DISTINCT user_id)
  - zip_code_num、sys_hd_version_num 都等于 device_num
- **过滤**：enroll_approved_time 和 create_time 都为空时不计入；gateway_id 为空不计入。
- **维度变更**：Tracker 记住每台设备上次的 groupKey；groupKey 变化时先从旧分组移除，再加入新分组。分组 device_num=0 时删除该行。
- **写入**：主键 id，Stream Load upsert / delete。

### 5.2 dws_vpp_enroll_history_analysis_si（同 job history 链路，**无回刷脚本**）

- **数据源**：Kafka `dwd_vpp_program_device_history_detail_si`（不含 op=d）。
- **拆分**：`DwsEnrollHistoryStatusSplitFunction` 按 5 个时间字段再拆一次（状态 1..5，date 取对应时间字段的日期）。
- **聚合**：groupKey、id、指标、过滤同 5.1，但**只增不减**，不经过 Tracker，也不做冷启动播种。
- 这张表在 job 里会累积历次维度组合，用快照无法还原（只读对比：线上 16651 组里有 8985 组一致）。如果需要脚本，可以参考 5.1 的写法，用 `unnest` 展开 5 个时间字段，另建一个脚本。

### 5.3 dws_vpp_event_analysis_si（DwsVppEventAnalysisSqlJob，Flink SQL）

- **数据源**：Kafka `dwm_vpp_event_every_analysis_si`，用 `fromChangelogStream` 按 id 做 upsert（同一 id 的更新会自动 retract）。
- **粒度（15 维）**：to_c_program_name、program_name、partner_name、country、country_id、province、province_id、state、state_code、zip_code、sys_hd_version、event_end_by、utility、event_status、date（date = start_time 前 10 位）。
- **主键**：`id = MD5(CONCAT_WS('|', 15 维各自 COALESCE 成 ''))`。
- **指标**：
  - event_num = COUNT(*)
  - event_id_num = COUNT(DISTINCT partner_event_id)
  - duration_sum = SUM(duration)
  - total_kwh_fhp_di_sum：只累加 event_type='2' 的 total_kwh_fhp_di
  - total_kwh_fhp_chg_sum：只累加 event_type='1' 的 total_kwh_fhp_chg
  - avg_power_*：AVG，NULL 按 0 参与平均
  - is_storm_event_num = SUM(is_storm_event)
  - rtg_max_discharge_rate_w_sum、rtg_max_wh_sum = SUM
  - ideal_charge_kwh_num：只累加 event_type='1'；ideal_discharge_kwh_num：只累加 event_type='2'
  - zip_code_num、sys_hd_version_num、event_end_by_num = COUNT(*)
- **其他**：mini-batch 5s / 1000 条，状态 TTL 7 天；分组 retract 到 0 时由 connector 删除。
- **脚本**：与 job 的 SQL 逐字相同。

---

## 6. 已知问题（job 侧，本次未改，需评估）

1. **风暴表 `enroll_commit_local_time` 恒按纽约时区。**
   - 原因：`DwdVppStormInEventDetailJob.java:224` 读 `d.getString("zone_info")`，但 `StormEventDimBroadcastFunction` 只把 zone_info 放进局部变量，没有写进 result，所以永远读到 null。太平洋时区网关的值也是按纽约偏移算的。
   - 脚本目前与 job 保持一致。如果修 job，脚本要同步改回 `COALESCE(NULLIF(t4.zone_info,''),'America/New_York')`。
2. **参与率 c_post 只取第一条且没有 ORDER BY**（`ParticipationRateJoinFunction.java:418`）。program_unify 有 3 组重复配置，结果不确定。
3. **参与率表**：un 存在但状态为 NULL 时，job 会往 NOT NULL 主键列写 NULL，Stream Load 会失败。目前 ODS 里没有这种数据。
4. **`dwd_vpp_program_apower_detail_si` 已停更**（2026-07-20 之后没有数据），仓库里没有 job 写它。如果下游还在读这张表，需要确认。
