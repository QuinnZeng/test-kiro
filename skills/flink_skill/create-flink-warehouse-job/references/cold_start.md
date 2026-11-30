# Cold Start Design (冷启动设计)

生成任何**带 State 或本地缓存**的算子时，都必须按本文档设计冷启动。

“冷启动”指算子启动时 State / 缓存为空的情况：
- 首次上线
- 不从 checkpoint / savepoint 恢复启动（换 group、清状态、拓扑不兼容）
- 从 checkpoint 恢复，但**本地缓存（JVM Heap）不在 checkpoint 中**，一定为空

> 参考实现：
> - ✅ 推荐：`bigdata-realtime-warehouse-dwd/.../app/vpp_program_device/`
>   - `func/DwdProgramDeviceTop1Filter.java` —— State 懒播种
>   - `func/DwdProgramDeviceJoinFunction.java` + `func/ProgramDeviceDimBroadcastSource.java` —— 维表冷启动 + 定时广播刷新
>   - `func/ProgramDeviceResyncSource.java` —— 定时校正
> - ❌ 反例：`bigdata-realtime-warehouse-dwd/.../app/fleetview_dwd_device/func/ChatbiDeviceRouterFunction.java`（见文末反例表）

---

## Step 0: 冷启动设计清单（生成代码前必须逐条回答）

- [ ] 重启后**哪些 State / 本地缓存是空的**？逐个列出
- [ ] 每一项属于下面决策表的哪一类？用哪种方案补齐？
- [ ] 维表 CDC 是否会经过 `keyBy`？（会 → 错误，见规则 R1）
- [ ] 有没有一对多聚合结果被缓存？（有 → 见方案 C）
- [ ] 加载失败时作业该重启还是降级？（见规则 R2）
- [ ] 是否需要定时校正兜底？（有 Top1 / 去重 / 聚合 State 的作业建议加，见方案 D）
- [ ] 所有有状态算子是否设置了 `.uid()`？（见规则 R3）

---

## 决策表

| 需要冷启动的数据 | 方案 | 后续如何保持新鲜 | 典型例子 |
|---|---|---|---|
| 只读查找的维表（不随 key 分区） | **A. open() 加载本地缓存（带重试）** | 定时全量刷新 + 广播（Strategy 3）；或维表 CDC 走广播流 | iot_gateway、program_device_cap、t_company、国家/省份 |
| 按 key 分区的 State（属性表拼宽表、Top1 去重、按 key 累积） | **B. 快照懒播种（一次性消费）** | 只靠 CDC 写 State | Top1Filter 的行集合、宽表的属性表 State |
| 一对多聚合（GROUP_CONCAT / COUNT 等） | **C. 不做启动快照兜底，按 key 回查** | 子表变更时按 key 回查 StarRocks 重算 | aPower 列表、配件列表 |
| 以上全部的最后防线 | **D. 定时 resync 源** | 周期比对 ODS 与结果表，连同 State 一起修正 | ProgramDeviceResyncSource |

---

## 通用规则

### R1：维表 CDC 绝不能走 keyBy 路由

没有 keyBy 字段的维表（如 `t_company` 没有 `gateway_id`），如果和事实流 union 后一起 `keyBy`，key 会退化成常量（如 `"unknown"`），**所有维表 CDC 落到同一个 subtask**，其他并行实例的缓存永远停在冷启动快照 → 并行度 > 1 时只有约 1/N 的数据能看到维表变更。

```java
// ❌ WRONG: 维表和事实表同一条流 keyBy
odsStream.keyBy(t -> extractGatewayId(t))      // t_company 返回 "unknown"
         .process(new RouterFunction());        // companyCache 只在一个 subtask 更新

// ✅ CORRECT: 维表拆出来广播（CDC 增量）
BroadcastStream<String> dimCdc = odsStream
        .filter(t -> DIM_TABLES.contains(t.f0)).map(t -> t.f1)
        .broadcast(DIM_STATE_DESC);
factStream.keyBy(...).connect(dimCdc).process(new XxxKeyedBroadcastFunction());

// ✅ CORRECT: 或定时全量刷新 + 广播（Strategy 3，见 join_optimization.md）
```

### R2：加载失败分级处理

| 数据类型 | 重试 | 重试耗尽后 |
|---|---|---|
| 决定结果正确性的（方案 B 快照、主表） | 5 次 × 5s | **抛异常，让作业重启**（fail-fast），不能带着空快照跑出错误结果 |
| 普通维表（方案 A） | 5 次 × 5s | 空缓存启动 + `LOG.error` + Counter 指标；等待下一轮广播刷新补齐 |

优先复用 common 模块的 `StarRocksQueryUtils.executeQueryWithRetry(envConfig, sql, retries)`。

### R3：所有有状态算子必须设置 `.uid()`

没有 uid，拓扑一改作业就无法从 checkpoint 恢复，**每次发版都会变成冷启动**。

```java
.process(new DwdProgramDeviceTop1Filter(envConfig)).name("Top1-Filter").uid("detail-top1-filter");
```

### R4：快照只存需要的字段，并按 subtask 过滤

每个并行实例都会执行 open()，全量加载 = 内存 × 并行度。快照只保留本 subtask 负责的 key：

```java
int maxParallelism = getRuntimeContext().getMaxNumberOfParallelSubtasks();
int parallelism    = getRuntimeContext().getNumberOfParallelSubtasks();
int myIndex        = getRuntimeContext().getIndexOfThisSubtask();

for (JSONObject row : rows) {
    String key = row.getString("gateway_id");
    // 与 keyBy 使用的 key 必须完全一致（类型、格式都一致）
    if (KeyGroupRangeAssignment.assignKeyToParallelOperator(key, maxParallelism, parallelism) != myIndex) {
        continue;
    }
    snapshot.computeIfAbsent(key, k -> new HashMap<>()).put(row.getString("id"), row.getString("enroll_commit_time"));
}
```

> 仅适用于 keyed 算子的方案 B 快照。方案 A 的维表缓存不按 key 分区，不能过滤。

---

## 方案 A：维表本地缓存冷启动（带重试）

```java
private static final int  COLD_START_MAX_RETRIES       = 5;
private static final long COLD_START_RETRY_INTERVAL_MS = 5000L;

@Override
public void open(Configuration parameters) throws Exception {
    gatewayLocalCache = loadWithRetry("iot_gateway",
            "SELECT id, zone_info, site, sys_hd_version FROM ods_hes_rds_iot_gateway_si", "id");
    LOG.info("冷启动维表加载完成: iot_gateway={} 行", gatewayLocalCache.size());
}

private Map<String, JSONObject> loadWithRetry(String name, String sql, String keyField) throws InterruptedException {
    for (int attempt = 1; attempt <= COLD_START_MAX_RETRIES; attempt++) {
        try {
            Map<String, JSONObject> cache = new HashMap<>();
            for (JSONObject row : StarRocksQueryUtils.executeQuery(envConfig, sql)) {
                String key = row.getString(keyField);
                if (key != null) cache.put(key, row);
            }
            return cache;
        } catch (Exception e) {
            LOG.warn("冷启动加载 {} 失败 (attempt {}/{}): {}", name, attempt, COLD_START_MAX_RETRIES, e.getMessage());
            if (attempt < COLD_START_MAX_RETRIES) Thread.sleep(COLD_START_RETRY_INTERVAL_MS);
        }
    }
    LOG.error("冷启动加载 {} 重试耗尽，使用空缓存启动，等待广播刷新补齐", name);
    loadFailCounter.inc();
    return new HashMap<>();
}

// 之后由广播流整体替换（不要 merge，否则维表删除的行永远留在缓存里）
@Override
public void processBroadcastElement(String value, Context ctx, Collector<String> out) {
    Map<String, JSONObject> newData = parse(value);
    if (newData != null && !newData.isEmpty()) {   // 空结果视为查询异常，保留旧缓存
        gatewayLocalCache = newData;
    }
}
```

要点：
- open() 里的加载是为了**消除“广播第一次到达之前”的空窗期**，不能省
- 刷新用**整体替换**；空结果不替换
- 小表（< 10K）可用 LRU 缓存 + 启动预热 + miss 时单条回查（见 `DwdProgramDeviceJoinFunction.lookupProgram`）

---

## 方案 B：按 key 的 State 快照懒播种（推荐）

**核心思想**：open() 读一次快照到内存；某个 key 第一次来消息时，把它的快照**写进 State 后立即从快照删除**。之后只认 State。

```java
/** 该 key 是否已用冷启动快照播种过 */
private transient ValueState<Boolean> seededState;
/** 冷启动快照: key -> (行主键 -> 需要的字段) */
private transient Map<String, Map<String, String>> initRows;

@Override
public void open(Configuration parameters) throws Exception {
    rowsState   = getRuntimeContext().getMapState(new MapStateDescriptor<>("rows", Types.STRING, Types.STRING));
    seededState = getRuntimeContext().getState(new ValueStateDescriptor<>("seeded", Types.BOOLEAN));
    // TTL 需与 rowsState 保持一致，否则 seeded 先过期会导致二次播种
    initRows = loadInitRowsWithRetry();   // 失败抛异常（R2），并按 subtask 过滤（R4）
    LOG.info("冷启动快照加载完成: {} 个 key", initRows.size());
}

@Override
public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
    JSONObject msg = JSON.parseObject(value);
    if ("resync".equals(msg.getString("op"))) { applyResync(msg, ctx, out); return; }   // 方案 D

    seedIfNeeded(ctx);                       // ① 先播种，再处理当前消息

    String id = msg.getJSONObject("data").getString("id");
    if ("d".equals(msg.getString("op"))) rowsState.remove(id);
    else                                 rowsState.put(id, ...);

    emit(ctx, out);                          // ② 只基于 State 计算结果
}

private void seedIfNeeded(Context ctx) throws Exception {
    if (Boolean.TRUE.equals(seededState.value())) return;
    seededState.update(Boolean.TRUE);

    // 取出即删：释放内存，且保证同一 key 不会被二次播种
    Map<String, String> snapshot = initRows.remove(ctx.getCurrentKey());
    if (snapshot == null) return;

    for (Map.Entry<String, String> e : snapshot.entrySet()) {
        if (!rowsState.contains(e.getKey())) {   // 从 checkpoint 恢复的 State 优先，不覆盖
            rowsState.put(e.getKey(), e.getValue());
        }
    }
}
```

**关键约束**：
1. **查找只查 State，不回落到快照**。回落 = 删除后旧值复活
2. 快照**一次性消费**（`initRows.remove(key)`）
3. key 下的所有数据都删光时，**不要清 `seededState`**，否则下次新增会把快照里的旧行再播种一遍
4. 播种时 State 已有的值优先（checkpoint 恢复的数据比快照新）
5. 多张属性表拼宽表时：每张表一个 MapState，`seedIfNeeded` 里逐表播种，**主表也要播种**（否则属性表先变化时没有主表可 JOIN）
6. 状态里只存计算需要的字段（如 Top1 只存排序键）；需要完整行时按主键回查（见 `DwdProgramDeviceTop1Filter.lookupRowById`）

---

## 方案 C：一对多聚合 —— 按 key 回查，不缓存启动快照

```java
// ❌ WRONG: open() 一次性加载 GROUP BY 结果，之后子表 CDC 不刷新 → 永久过期
infiAggCache = query("SELECT gateway_id, GROUP_CONCAT(id) ... GROUP BY gateway_id");

// ✅ CORRECT: 子表变更时按 key 回查重算，并触发宽表重新输出
private void onChildChanged(String gatewayId, Context ctx) throws Exception {
    List<JSONObject> rows = StarRocksQueryUtils.executeQueryWithRetry(envConfig,
            "SELECT GROUP_CONCAT(...) AS apower_ids, COUNT(...) AS apower_num " +
            "FROM ods_hes_rds_iot_infi_si WHERE gateway_id = ?", 3, gatewayId);
    aggState.put(gatewayId, rows.isEmpty() ? EMPTY : rows.get(0));
    reJoinAndEmit(gatewayId, ctx);
}
```

> 若子表变更频繁，改为 MapState 存子表明细（`child_id -> 字段`），输出时现场聚合，走方案 B 播种。
> 注意 ODS 落库与 Kafka 消息之间可能有延迟，回查前可短暂延迟（Timer）或接受由方案 D 兜底。

---

## 方案 D：定时校正源（resync）

Top1 / 去重 / 聚合算子是幂等的，但依赖“消息完整到达”。快照与 Kafka 位点不一致、binlog 空洞、上游写入失败时，算子无从知晓。定时校正直接以 ODS 为准做比对，是最后一道防线。

```java
public class XxxResyncSource extends RichSourceFunction<String> {
    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        sleepInterruptibly(initialDelayMs);          // 首轮延迟：给冷启动追数留时间（如 10 分钟）
        while (running) {
            try {
                // 1. StarRocks 侧比对：ODS 按 ETL 口径算出的结果 LEFT JOIN DWD 结果表，取不一致的 key
                List<String> diffKeys = findDiffKeys();
                if (diffKeys.size() > MAX_KEYS_PER_ROUND) diffKeys = diffKeys.subList(0, MAX_KEYS_PER_ROUND);
                // 2. 批量取这些 key 在 ODS 的全部行（只取 State 需要的字段）
                Map<String, JSONArray> rowsByKey = fetchRows(diffKeys);
                // 3. 发 resync 消息；rows 为空数组表示 ODS 已无该 key，下游下发删除
                for (String key : diffKeys) {
                    JSONObject msg = new JSONObject();
                    msg.put("op", "resync");
                    msg.put("data", new JSONObject().fluentPut("gateway_id", key));
                    msg.put("rows", rowsByKey.getOrDefault(key, new JSONArray()));
                    synchronized (ctx.getCheckpointLock()) { ctx.collect(msg.toJSONString()); }
                }
            } catch (Exception e) {
                LOG.error("定时校正失败，本轮跳过", e);
            }
            sleepInterruptibly(intervalMs);          // 如 8 小时；分段 sleep，cancel 能及时退出
        }
    }
}

// Job 组装：与 CDC 主流 union 后一起 keyBy，保证同 key 进入同一个算子实例
DataStreamSource<String> resync = env.addSource(new XxxResyncSource(...));
resync.setParallelism(1).name("Resync-Source").uid("resync-source");
kafkaStream.union(resync).keyBy(...).process(new XxxTop1Filter(envConfig)).uid("top1-filter");

// 算子侧：整体替换该 key 的 State，标记已播种，强制下发
private void applyResync(JSONObject msg, Context ctx, Collector<String> out) throws Exception {
    rowsState.clear();
    for (Object o : msg.getJSONArray("rows")) { /* put 到 rowsState */ }
    seededState.update(Boolean.TRUE);
    resyncCounter.inc();
    emit(ctx, out, /*force*/ true);
}
```

要点：
- **必须流经有状态算子**，连同 State 一起修正。只 UPDATE 结果表的话，下一条 CDC 又会把错误状态写回去
- 比对 SQL 的口径必须与实时逻辑完全一致（如 `ROW_NUMBER ... ORDER BY enroll_commit_time DESC, id DESC`）
- 单轮设上限，防止异常时一次灌入海量消息
- 可选“首轮全量回灌”开关（重建下游 DWS 聚合状态时用），默认关闭

---

## 反例表（ChatbiDeviceRouterFunction 中的问题，生成代码时禁止）

| # | 反模式 | 后果 | 正确做法 |
|---|---|---|---|
| 1 | `lookupDim`：State miss 后回落到永久快照 | 属性表删除后旧值复活 | 方案 B 懒播种，查找只查 State |
| 2 | 维表 CDC 和事实流一起 `keyBy`，无 key 字段时返回 `"unknown"` | 维表更新只到达一个 subtask | R1：广播或定时刷新 |
| 3 | 一对多聚合只在 open() 加载 | 子表变更后聚合字段永久过期 | 方案 C |
| 4 | 声明了 State 却从未读写，字段只来自启动快照 | 字段在作业重启前永不更新 | 每个快照字段都要有对应的更新路径（CDC / 刷新 / 回查） |
| 5 | 预加载失败只打 WARN | 静默输出大量 NULL 字段 | R2 分级处理 |
| 6 | 兜底读取从未加载过的快照（`getPreloadedData("main", ...)`） | 死代码，属性表先到时不输出 | 主表也纳入方案 B 播种 |
| 7 | 有状态算子未设 `.uid()` | 改拓扑后无法从 checkpoint 恢复 | R3 |
| 8 | 每个 subtask 全量持有快照 | 内存 × 并行度 | R4 按 subtask 过滤 + 消费即删 |

---

## 生成代码后的自检

- [ ] 冷启动加载有重试，失败策略符合 R2
- [ ] 查找路径里没有“State miss → 回落快照”
- [ ] 快照消费即删，且有 `seededState` 防二次播种
- [ ] 维表更新没有经过 keyBy
- [ ] 每个缓存/快照字段都有对应的更新路径
- [ ] 所有有状态算子和 Source 都有 `.uid()`
- [ ] 冷启动加载有 INFO 日志（行数、耗时），失败有 ERROR 日志 + 指标
- [ ] 需要时已加 resync 源，比对口径与实时逻辑一致
