# dashboard-agent 工具实现详解

Dec 3, 2026 · @Quinn Zeng

项目给模型提供 4 个工具：aws\_kb\_tool、search\_schema、validate\_sql、execute\_sql。它们都是本进程里的 Python 异步函数，通过 Claude Agent SDK 注册成一个进程内 MCP 服务。图表不是单独的工具，而是在 execute\_sql 内部生成。本文按代码逐个讲清楚每个工具怎么实现，代码位置都标在文中。

## 1. 工具机制总览

**定义一个工具**：用 SDK 的 `@tool` 装饰器，给出名字、描述和参数类型。函数接收一个 dict，返回 MCP 格式的结果。四个工具的写法都一样，例如 tools/sql\_validator.py：

```python
@tool("validate_sql", description=VALIDATE_SQL_DESC, input_schema={"sql": str})
async def validate_sql(args: dict) -> dict:
    sql = args.get("sql", "")
    result = _check_sql_safety(sql)
    return {"content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}]}
```

| 要素 | 写法 | 说明 |
| --- | --- | --- |
| 名字 | `"validate_sql"` | 模型看到的完整名字是 `mcp__vpp-dashboard__validate_sql`，前缀由 SDK 加，格式是 mcp\_\_服务名\_\_工具名 |
| 描述 | prompts/tool\_descriptions.py 里的常量 | 模型靠描述决定什么时候调用，是“隐式路由”的依据 |
| 参数 | `input_schema={"sql": str}` | SDK 把它转成 JSON Schema 给模型；四个工具都只有一个字符串参数 |
| 返回 | `{"content": [{"type": "text", "text": ...}]}` | MCP 标准格式。结构化结果先 `json.dumps` 成字符串再放进 text |
| 出错 | 不抛异常，把错误信息写进返回内容 | 模型能读到错误并自己修正重试，对话不会中断 |

**注册成 MCP 服务**（local\_mcp\_server.py）：`create_sdk_mcp_server(name="vpp-dashboard", version="3.0.0", tools=[...])` 返回一个服务配置，放进 `ClaudeAgentOptions.mcp_servers`。这是“进程内”服务：不另起进程、不走网络，CLI 要调工具时由 SDK 回调本进程的 Python 函数。

**按环境决定注册哪些工具**：

| 工具 | 注册条件 | 原因 |
| --- | --- | --- |
| validate\_sql | 始终 | 核心流程 |
| execute\_sql | 始终 | 核心流程 |
| aws\_kb\_tool | `ENV_RUN != "LOCAL"`，插在列表第一个 | 需要连 AWS Bedrock，本地通常连不上 |
| search\_schema | `SCHEMA_MODE` 为 hybrid 或 retrieval | full 模式下 schema 已经在 prompt 里，不需要查 |

所以当前各环境（都是 retrieval 模式）的工具：LOCAL 有 3 个（validate\_sql、execute\_sql、search\_schema），DEV/TEST/PROD 有 4 个。

**工具描述原文**（模型实际看到的）：

| 工具 | 描述要点 |
| --- | --- |
| aws\_kb\_tool | 查 VPP 数据库元数据和业务知识：表名、字段、类型、注释、few-shot SQL、业务背景；生成 SQL 需要查表结构或相似查询时使用；非 VPP 问题礼貌拒绝 |
| search\_schema | 查表的详细字段定义；输入逗号分隔的表名，返回完整字段 |
| validate\_sql | 执行前校验 SQL：只允许 SELECT、表白名单、有 LIMIT、无注入、无危险关键字；**必须在 execute\_sql 之前调用** |
| execute\_sql | 在 StarRocks 的 fwh\_bigdata 库执行已校验的 SQL，返回列、行、行数和耗时；只接受通过 validate\_sql 的查询 |

**怎么取工具短名**：Hook 拿到的是带前缀的全名，所以统一用 `tool_name.rsplit("__", 1)[-1]` 取最后一段再比较。

## 2. aws\_kb\_tool：知识库检索

**作用**：给模型查“写 SQL 需要的背景知识”，包括表结构、字段注释和枚举含义、few-shot SQL、业务术语。代码在 tools/kb\_tool.py，约 150 行。

**输入**：`{"query": "放电事件 次数 项目"}`，由模型自己概括的检索词。

**实现步骤**：

1. **模块加载时建 boto3 客户端**：`boto3.client("bedrock-agent-runtime", region_name=KB_REGION)`。配置了 AK/SK 就显式传入，否则用容器的 IAM Role。客户端全局复用，不是每次调用都建。
2. **参数检查**：query 为空就直接返回“Error: query parameter is required.”。
3. **调用 Bedrock `retrieve`**：

```python
response = _bedrock_client.retrieve(
    knowledgeBaseId=KNOWLEDGE_BASE_ID,
    retrievalQuery={"text": query},
    retrievalConfiguration={"vectorSearchConfiguration": {
        "numberOfResults": 6,              # KB_NUM_RESULTS
        "overrideSearchType": "HYBRID",    # 向量 + 关键词混合检索
    }},
)
```

4. **解析每条结果**（`_parse_result_item`）：取文本、分数、数据源 ID，并用 `_extract_source_label` 把 S3 地址变成可读标签。比如 `s3://bucket/path/few-shot.csv` 加块号 35，变成 `few-shot.csv#35`。没有 source-uri 元数据时，退而用 `location.s3Location.uri`。
5. **按分数降序排序，拼成文本**：

```text
--- Source 1 (score: 0.8123, from: schema_dwd_dws.csv#3) ---
<表结构内容>

--- Source 2 (score: 0.7650, from: few-shot.csv#35) ---
<few-shot SQL>
```

头部带来源文件名是有意设计的：后面的 `kb_format_hook` 靠文件名里的 schema / few-shot / glossary 来分类压缩；模型也能从文件名判断这条是表定义还是示例 SQL。

**错误处理**：

| 情况 | 返回给模型 |
| --- | --- |
| 没有检索结果 | “No results found in the VPP knowledge base.” |
| AccessDenied 且错误里有 Rerank | 去掉 rerank 配置重试一次（但当前请求本来就没带 rerank，这条分支走不到） |
| 其他异常 | “Knowledge base query failed: 错误信息”，并记录完整堆栈 |

**返回后还会被 Hook 处理**：`kb_format_hook`（PostToolUse）把 schema 和 few-shot 来源全文保留，其他来源每条截到 200 字，最多保留 5 条，开头加一行摘要 `[KB Summary] 6 results (schema: 2, fewshot: 3)`。压缩结果通过 `updatedMCPToolOutput` 替换工具输出，同时通过 `additionalContext` 给模型一段「怎么用 KB 结果」的规则。

**知识库的数据从哪来**：docs/ 下的 schema\_dwd\_dws.csv、few-shot.csv 等文件上传到 S3，由 Bedrock Knowledge Base 自动切块和向量化。tests/ 下有从 Excel、Markdown 抽取这些 CSV 的脚本（extract\_schema\_metadata.py、extract\_sql\_fewshot.py 等）。

**可以讲的设计点**：为什么用混合检索？用户会直接说出“参与率”“注册状态”“SVCE”这类精确词，纯向量检索对精确关键词不敏感，加上关键词检索能提高命中率。

## 3. search\_schema：本地表结构查询

**作用**：按表名查字段定义。它不连任何外部服务，读的是仓库里的一个 JSON 文件，所以本地环境也能用。代码在 tools/schema\_searcher.py，约 80 行。

**输入**：`{"table_names": "dwm_vpp_event_every_analysis_si, dim_vpp_program_si"}`，逗号分隔。

**数据源**：docs/shema.md（文件名少了一个 c，但代码就是这么引用的），扩展名是 .md 但内容是 JSON，包含 31 张表：

```json
{"database": "...", "tables": [
  {"table_name": "dim_vpp_program_si", "table_comment": "vpp项目信息维度表",
   "columns": [{"column_name": "id", "column_comment": "主键ID", "data_type": "id"}, ...]}
]}
```

**实现步骤**：

1. **懒加载 + 模块级缓存**：第一次调用时读文件，按 `table_name` 建索引存入模块级 dict `_SCHEMA_DATA`，之后直接查内存。读失败只记错误日志，不抛异常。
2. **拆分表名并限流**：按逗号拆开、去空格，超过 `MAX_RETRIEVAL_TABLES`（默认 5）就截断，控制一次返回的 token 量。
3. **精确命中**：输出表名、表注释、字段数，每个字段一行 `字段名 -- 注释`。
4. **没命中就模糊匹配**：用子串包含（忽略大小写）找相似表名，最多给 5 个建议：“Table 'xxx' not found. Did you mean: a, b?”；一个都没有就说 not found。
5. **多张表的结果用空行拼接**后返回。

**返回示例**：

```text
### dwm_vpp_event_every_analysis_si
-- <表注释>
Columns (N):
  program_name -- 项目名称
  event_type -- 事件类型
  start_local_time -- 本地开始时间
  ...
```

**和 aws\_kb\_tool 的区别**：

|  | search\_schema | aws\_kb\_tool |
| --- | --- | --- |
| 查法 | 按表名精确查 | 按自然语言语义检索 |
| 前提 | 模型已经知道要哪张表 | 不需要知道表名 |
| 内容 | 只有字段名和注释 | 表结构 + few-shot SQL + 术语 |
| 依赖 | 本地文件 | AWS Bedrock |
| 适合 | hybrid 模式（prompt 里有表名摘要）、本地开发 | retrieval 模式的线上环境 |

**要知道的局限**：

- JSON 里有 `data_type`，但输出时没带上，模型看不到字段类型。
- retrieval 模式下 prompt 里没有表名列表，模型只能靠 system prompt 规则里提到的几张表名或自己猜，再靠模糊匹配纠正。所以本地（只有 search\_schema）和线上（有 KB）的效果不完全一样。
- 本地 JSON 和知识库里的 schema 是两份数据，表结构变更时要同时更新。

## 4. validate\_sql：SQL 校验

**作用**：执行前的安全与规范检查。校验不通过时返回错误列表，模型按 prompt 规定必须改完再调一次，直到 `valid=true`。代码在 tools/sql\_validator.py，核心是纯函数 `_check_sql_safety(sql)`，全部用正则实现，不连数据库。

**输入**：`{"sql": "SELECT ..."}`。注意：这里的 sql 已经被 PreToolUse 的权限 Hook 改写过，带上了行级权限条件。

**六项检查**（先去掉首尾空白和末尾分号）：

| # | 检查 | 实现 | 结果 |
| --- | --- | --- | --- |
| 1 | 只允许 SELECT | 取第一个单词转大写，不等于 SELECT 就报错 | error |
| 2 | 危险关键字 | 对配置里的 9 个词（DROP、DELETE、UPDATE、INSERT、ALTER、TRUNCATE、CREATE、GRANT、REVOKE）做 `\b词\b` 单词边界匹配，不区分大小写。边界匹配保证 `update_time` 这种列名不会误伤 | error |
| 3 | LIMIT | 没有 LIMIT 就在末尾补 `  LIMIT 1000 `；第一个 LIMIT 的值超过 1000 就替换成 1000 | warning，改写到 sanitized\_sql |
| 4 | 库名白名单 | 正则找 `FROM` / `JOIN` 后的表名，带 `库名.` 前缀的检查库名是否在 `ALLOWED_DATABASES`（只有 fwh\_bigdata） | error |
| 5 | 子查询深度 | 数 SQL 里有几个 SELECT，减 1 后超过 3 就提示简化 | warning |
| 6 | 注入特征 | 4 个正则：分号后跟 DROP/DELETE/UPDATE/INSERT/ALTER；行尾 `--` 注释；`/* */` 块注释；UNION ALL SELECT 从 information\_schema 取数。命中一个就停 | error |

**返回**：

```json
{"valid": true,
 "errors": [],
 "warnings": ["LIMIT not found, auto-added LIMIT 1000"],
 "sanitized_sql": "SELECT ... LIMIT 1000"}
```

`sanitized_sql` 是关键：它带着权限条件和补上的 LIMIT，模型拿它去调 execute\_sql，才能过后面 `sql_security_hook` 的“必须有 LIMIT”检查。

**为什么有了它还要 sql\_security\_hook**：validate\_sql 是模型主动调用的，模型可以跳过它，或者校验通过后自己改了 SQL 再执行。Hook 挂在 execute\_sql 前面，代码强制执行，模型绕不开。两者是“引导”和“强制”的关系。

**正则校验的已知漏洞**（面试被问“正则安全吗”时就讲这些）：

- **误拦**：`WITH ... SELECT` 开头的 CTE 会被第 1 条拒绝；字符串常量里出现 `'CREATE'` 这样的词也会被第 2 条拒绝。
- **LIMIT 判断不分层级**：子查询里有 LIMIT 就算“有 LIMIT”，外层查询可能仍然不限行。
- **LIMIT 替换会误伤**：第一个 LIMIT 超过 1000 时，`re.sub` 会把 SQL 里所有 `LIMIT n` 都改成 1000，子查询里的 `LIMIT 5` 也会变成 `LIMIT 1000`。`LIMIT 0, 2000` 这种写法只看到第一个数字 0，行数上限不生效。
- **第 4 条只查带库名前缀的表**，不带前缀的表默认落在连接指定的库，没有表级白名单。
- **第 5 条数的是 SELECT 字符串出现次数**，不是真实的嵌套层数。

**改进方向**：项目里已经引入了 sqlglot（权限模块在用），校验可以改成基于 AST：判断语句类型是否为 `exp.Select`（含 CTE）、只给最外层加 LIMIT、用 `find_all(exp.Table)` 做表级白名单，上面这些问题能一次解决。

## 5. execute\_sql：执行查询

**作用**：在 StarRocks 上执行 SQL，把结果整理成结构化 JSON 返回给模型，并顺手生成图表。代码在 tools/sql\_executor.py，约 180 行。

**连接池**（`_get_pool`）：

```python
_pool = await aiomysql.create_pool(
    host=STARROCKS_HOST, port=9030, user="bigdata_reader", password=...,
    db="fwh_bigdata", maxsize=5, pool_recycle=3600,
    autocommit=True, connect_timeout=10, charset="utf8mb4",
)
```

| 参数 | 值 | 为什么 |
| --- | --- | --- |
| 驱动 | aiomysql | StarRocks 兼容 MySQL 协议，用异步驱动不阻塞事件循环，流式输出不会卡住 |
| 创建时机 | 第一次调用时创建，模块级单例，`asyncio.Lock` 防并发重复创建；池被关闭就重建 | 启动不依赖数据库可达 |
| maxsize | 5 | 单实例并发不高，避免占太多数仓连接 |
| pool\_recycle | 3600 秒 | 防止长时间空闲的连接被服务端断开后还被拿来用 |
| autocommit | True | 只读查询不需要事务 |
| 账号 | bigdata\_reader | 只读账号，数据库层面兜底，就算 SQL 校验全被绕过也改不了数据 |
| 未配 host | 抛 RuntimeError，被工具入口捕获后转成错误 JSON | 配置错误也不会把对话弄崩 |

**执行（`_execute_query`）**：

1. 从池里取连接，用 `DictCursor`（每行是 dict）。
2. `await asyncio.wait_for(cur.execute(sql), timeout=30)`，超过 30 秒抛 `TimeoutError`。
3. `fetchall()` 取全部行，`cur.description` 取列信息。
4. **列信息**：列名 + 类型。类型由 `_mysql_type_name` 把 MySQL 协议的类型码翻译成文字，比如 8 → BIGINT、246 → DECIMAL、253 → VARCHAR、12 → DATETIME，不认识的归为 STRING。
5. **行数据**：把每个 dict 按列顺序转成数组（比 dict 省 token），每个值过 `_serialize_value`：Decimal → float，date/datetime → ISO 字符串，bytes → UTF-8 字符串，保证能 `json.dumps`。
6. `truncated = 行数 >= 1000`，提示结果可能被 LIMIT 截了。

**返回**：

```json
{"columns": [{"name": "program_name", "type": "VARCHAR"}, {"name": "discharge_cnt", "type": "BIGINT"}],
 "rows": [["SVCE", 42], ["MCE", 17]],
 "row_count": 2, "execution_time_ms": 183, "truncated": false}
```

**错误处理**：都以和正常结果同样的结构返回（columns、rows 为空），只是多一个 `error` 字段：

| 情况 | error 内容 |
| --- | --- |
| 超时 | “Query timed out after 30 seconds. Try adding more filters or reducing the time range.”，直接告诉模型怎么改 |
| 未配置 STARROCKS\_HOST | 配置错误信息 |
| 其他数据库错误（表不存在、列名错、语法错） | “Query execution failed: 数据库原始报错”，模型根据报错改 SQL 重试 |

统一结构的好处：后面的 Hook 和出图逻辑只需要判断 `error` 字段，不用区分异常类型。

**执行成功后顺手出图**（详见下一节）：

```python
if _should_render_chart(result):              # 没有 error 且有行有列
    user_intent = get_bridge_context().get("user_intent", "")
    chart_spec = _render_chart(result["columns"], result["rows"], user_intent=user_intent)
    ctx = get_bridge_context()
    ctx["chart_spec"] = chart_spec            # 存到模块级 dict，等流结束后由 sdk_client 取出发 artifact
```

出图整段包在 try/except 里，失败只打日志，不影响查询结果返回。

**要知道的细节和风险**：

- **超时只管客户端**：`wait_for` 超时后只是不再等，StarRocks 上的查询可能还在跑；那个连接也可能处于半读状态。更稳的做法是在会话级设置 StarRocks 的 `query_timeout`，让服务端自己终止。
- **超时只包了 execute**，`fetchall` 没有超时。
- **同名列会丢数据**：DictCursor 用列名做 key，JOIN 后两列都叫 `cnt` 时，后一列会覆盖前一列。改用普通 Cursor（按位置取值）就没有这个问题。
- **数据库原始报错会原样给模型**，里面有表名列名。不外泄到用户靠的是 prompt 规则“不展示错误和内部细节”。
- **日志里打了前 20 行查询结果**（`print`），生产环境会把业务数据写进日志。
- **出图后那行日志会报错**：存好 spec 后打印用的是 `chart_spec['chart_type']`，但 spec 的键叫 `type`，会抛 KeyError，被 except 捕获后打印“Chart render error (non-fatal)”。图表已经存好了，功能不受影响，但日志会误导排查。
- **完整结果（最多 1000 行）都会返回给模型**，要靠 PostToolUse 的截断 Hook 压到 50 行，而那个 Hook 的返回字段名可能不对（见第 8 节）。

## 6. 图表生成：execute\_sql 内部的出图逻辑

图表不由模型决定，全部是规则。代码在 hooks/auto\_chart.py（约 470 行）。文件名叫 hook，但里面的 `auto_chart_hook` 已是空实现，真正干活的是被 execute\_sql 调用的 `_render_chart(columns, rows, user_intent)`。输出格式遵循 docs/ai-artifact-data-schema.md 里和前端约定的 artifact 结构。

**第一步：选图表类型（`_detect_chart_type`）**，从上到下，命中即停：

1. **用户明确说了图表类型**，在用户原话（转小写）里找关键词，按顺序匹配：
   - 饼图：pie、饼图、环形图、占比图、扇形、扇形图
   - 横向柱状图：horizontal bar、水平柱状图、横向柱状图、条形图排名
   - 柱状图：bar chart、柱状图、柱形图、条形图
   - 折线图：line chart、折线图、趋势图、曲线图
   - 表格：table、表格、列表
2. **只有 1 行**（1 行多列，或 1 行 1 列）→ KPI 卡片 `stat_cards`。
3. **第一列是时间**：列名包含 dt / date / day / month / year / week / hour，并且前 10 行里至少有两个不同的值 → 折线图。
4. **用户问的是排名**：原话有 rank / top / 排名 / 排行 / 最多 / 最高 / 最大 → 横向柱状图。
5. **用户问的是占比**：原话有 占比 / 比例 / proportion / distribution / 分布 / 构成，且不超过 10 行 → 饼图。
6. **其他情况** → 柱状图。

**第二步：判断每列是什么类型（`_classify_column_type`）**。看的是实际值而不是列名或数据库类型：取前 10 行，跳过空值，第一个非空值决定类型。int/float 是数值；字符串先看是否像日期（`2026-06-16` 开头）→ 日期；像 UUID → 文本；能 `float()` 解析 → 数值；否则文本。这样做是因为 StarRocks 的枚举、ID 经常是字符串存的数字，按数据库类型判断会出错。

**第三步：选标签列和数值列（`_find_label_and_value_columns`）**：

- 数值列：第一个数值列；如果有列名包含 count / total / num / amount / sum / rate / device / 数量 / 总数 / 参与率 的数值列，优先选它。
- 标签列：所有文本列；没有文本列就用日期列；都没有就用第 0 列。有多个文本列时，如果第一个文本列的取值几乎不重复（唯一率 ≥ 90%），就只用它；否则多列用 “ - ” 拼成一个标签，比如 `SVCE - CA`。

**第四步：按类型构建 spec**：

| 类型 | 构建函数 | 数据怎么取 | 特殊处理 |
| --- | --- | --- | --- |
| KPI 卡片 `stat_cards` | `_build_stat_cards` | 只取第一行的数值列，每列一张卡 | 没有数值列就用最后一列；一行最多排 4 张 |
| 折线图 | `_build_line_chart` | 第一列做 x 轴，其余数值列各是一条线 | 多条线时显示图例 |
| 柱状图 / 横向柱状图 | `_build_bar_chart` | 标签列做 x 轴，非标签的数值列各是一组柱 | 全部行都画，不截断（注释说截到 20 行，但代码已改成交给前端缩放）；横向柱状图加下钻配置 |
| 饼图 | `_build_pie_chart` | 标签列做名称，数值列做值 | 超过 10 块时保留前 10 块，剩余合成 Others；带下钻配置 |
| 表格 `comparison_table` | `_build_comparison_table` | 表头 + 最多 100 行，值转字符串 | 默认预览 10 行；支持下载、复制、展开 |

其他细节：图表标题就是用户原话的前 100 个字；单位按列名猜（含 kwh / capacity / 电量 → kWh，kw / power / 功率 → kW，rate / ratio / 率 → %，revenue / cost / amount / 收益 → $）；数值转换失败一律当 0。

**生成的 spec 示例**（柱状图）：

```json
{"type": "interactive_chart",
 "title": "今年每个项目的放电事件有多少次？",
 "data": {"chartType": "bar",
          "xAxis": ["SVCE", "MCE"],
          "yAxis": {"name": "discharge_cnt", "unit": ""},
          "series": [{"name": "discharge_cnt", "data": [42, 17]}],
          "legend": false},
 "interactions": {"export": {"enabled": true, "formats": ["png", "csv"]}}}
```

横向柱状图和饼图还会带下钻配置（饼图模板是“展开 {clickedItem} 的详细数据”），横向柱状图是 `drillDown: {"enabled": true, "promptTemplate": "展示 {clickedItem} 的详细数据"}`：用户点某根柱子，前端用这个模板生成一个新问题发给 Agent，实现“点击下钻”。

**spec 怎么到前端**：execute\_sql 把 spec 存进 `_bridge_context["chart_spec"]` → sdk\_client 在模型流式回答结束后 `pop` 出来 → 发 `event: artifact` → 前端用 ECharts 渲染。同一次问答里调了多次 execute\_sql，后一次的 spec 会覆盖前一次，所以只出最后一张图。

**规则的局限**：关键词是子串匹配，列名里碰巧含有 day / date 的非时间列也会被当成时间轴；分不清“对比”和“趋势”这类意图；饼图的前 10 块是按查询顺序取的，不是按值排序。

## 7. 辅助模块与历史遗留

tools/ 目录和 .claude/ 目录里还有几个和工具相关的文件，它们当前都没有在主流程里起作用。面试官翻代码时可能问到，要能说清楚它们是什么、为什么还在。

| 文件 | 是什么 | 现状 |
| --- | --- | --- |
| tools/chart\_renderer.py | 早期的 render\_chart 工具，让模型主动调用来生成原生 ECharts option（tooltip、xAxis、series 等） | 没有注册到 MCP 服务。它引用的 `RENDER_CHART_DESC` 在 tool\_descriptions.py 里已经删了，直接 import 会报错，是死代码 |
| hooks/auto\_chart.py 里的 `auto_chart_hook` | 第二版方案：PostToolUse Hook 在 execute\_sql 之后自动出图 | 空实现，只是占位；出图函数还在这个文件里，被 execute\_sql 调用 |
| tools/kb\_metadata\_cache.py | 按 session\_id 缓存 KB 检索元数据（预签名 URL、分数），给前端展示引用来源用。线程锁保护，key 是 `session_id:序号` | 现在没有任何地方写入，只在 `run_agent_stream` 的 finally 里调 `clear_session` 清理。是知识问答版本的遗留 |
| .claude/skills/knowledge/ | 知识问答版本的 Skill：SKILL.md 让模型用 Bash 执行 scripts/kb\_search.py | 当前 SDK 配置没有加载项目级 Skill，也没有放开 Bash，所以不生效 |

**图表方案的三次演进**（面试讲“踩坑”很好用）：

1. **模型调 render\_chart 工具**：模型要把数据再传一遍给工具，多一轮调用、多一份 token，而且模型有时忘了调。
2. **PostToolUse Hook 自动出图**：不依赖模型，但 Hook 拿到的 `tool_response` 结构不稳定（有时是 list、有时是 dict、有时是字符串），而且 Hook 里读不到请求的 ContextVar，图表时有时无。
3. **在 execute\_sql 内部出图**：直接用工具自己手里的原始结果，结构确定；通过模块级 `_bridge_context` 传给 sdk\_client。这是现在的方案，取舍记录在 docs/chart-rendering-architecture-decision.md。

**旧版知识库 Skill 的实现**（和现在的 aws\_kb\_tool 对比着讲）：

- 模型根据 SKILL.md 的说明，用 Bash 跑 `python3 kb_search.py "用户问题"`。
- 脚本调 Bedrock `retrieve`：HYBRID 检索，并且**真的带了 Cohere Rerank**（`rerankingConfiguration` 指定 cohere.rerank-v3-5 模型和保留条数）。
- 结果里的图片和 PDF 生成 S3 预签名 URL；给模型看的是去掉签名参数的干净 URL，签名版本写到 /tmp/citations.json，由服务端再替换回去给前端。
- 把内容夹在 `KB_ANSWER_START` / `KB_ANSWER_END` 之间打印到标准输出，模型从 Bash 输出里读。

**为什么从 Skill 改成 MCP 工具**：Skill 要放开 Bash，线上安全风险大；每次调用都要起一个 Python 子进程、重新建 boto3 客户端，慢；结果靠解析标准输出，不好控制。MCP 工具在进程内运行、复用客户端、返回结构固定，还能挂 Hook。代价是迁移时把 Rerank 丢了，待补。analysis/02-skill-vs-subagent-kb-architecture.md 里有当时的对比分析。

## 8. 工具和 Hook 怎么配合

工具只管“做事”，安全、权限、压缩都放在 Hook 里。这样工具代码简单，而且就算模型不按规矩调用，约束也一定生效。所有 Hook 都注册为 `matcher=None`（对每个工具都触发），由 Hook 自己判断工具名，不相关就返回 `{}`。

**每个工具前后实际起作用的 Hook**：

| 工具 | 调用前（PreToolUse，按顺序） | 调用后（PostToolUse） |
| --- | --- | --- |
| aws\_kb\_tool | 审计日志 | kb\_format\_hook：压缩结果 + 注入使用规则 |
| search\_schema | 审计日志 | 无 |
| validate\_sql | 审计日志 → permission\_filter\_hook：注入行级权限或拒绝 | 无 |
| execute\_sql | 审计日志 → permission\_filter\_hook → sql\_security\_hook：SELECT、关键字、LIMIT 二次检查 | sql\_result\_formatter\_hook：超过 50 行截断 |

**Hook 能对工具做的四件事**（项目里都用到了）：

| 返回内容 | 效果 | 谁在用 |
| --- | --- | --- |
| `hookSpecificOutput.updatedInput` | 改写工具参数，工具拿到的是改写后的值 | permission\_filter\_hook 替换 sql |
| `permissionDecision: "deny"` + 原因 | 不执行工具，原因作为工具结果回给模型 | permission\_filter\_hook、sql\_security\_hook |
| `additionalContext` | 在工具结果旁边给模型补充一段说明 | kb\_format\_hook |
| `updatedMCPToolOutput` | 替换 MCP 工具的输出 | kb\_format\_hook（sql\_result\_formatter\_hook 写成了 `updatedToolOutput`，见下一节） |

**一轮 SQL 的完整经过**：

1. 模型调 `validate_sql(sql=A)`。
2. 权限 Hook 把 A 改成带权限条件的 A'，通过 `updatedInput` 替换。
3. validate\_sql 校验 A'，补 LIMIT 得到 A''，返回 `sanitized_sql = A''`。
4. 模型调 `execute_sql(sql=A'')`。
5. 权限 Hook 再检查：A'' 里的权限条件已经在范围内，不重复注入。
6. sql\_security\_hook 检查通过。
7. execute\_sql 执行、出图，返回结果。
8. sql\_result\_formatter\_hook 尝试截断大结果。
9. 结果回到模型，模型写总结。

如果模型在第 4 步没用 A''，而是自己重写了一个不带 LIMIT 的 SQL，第 6 步会 deny，原因是“Query must include LIMIT (max 1000). Add LIMIT and call validate\_sql again.”，模型会回到第 1 步。

**工具和 Hook 怎么拿到“当前用户是谁”**：模型调工具时只传 sql 或 query，不会带用户 ID 和权限。所以 `run_agent_stream` 在请求开始时把 user\_id、permission\_scope、user\_intent 等写进 context.py 的模块级 `_bridge_context`。权限 Hook 从这里读权限，execute\_sql 从这里读用户原话来选图表，再把图表写回这里。没用 ContextVar，是因为工具回调不在发起请求的协程上下文里，ContextVar 的值传不过去。

**前端看到的工具进度**：sdk\_client 里的 `_TOOL_DISPLAY` 给每个工具配了中英文进度文案和 step 名，比如 execute\_sql 是 `querying_database`「正在查询数据库...」。工具参数生成完发 running，一轮结束发 done 并带耗时。只有 LOCAL 环境会在进度里显示 SQL，其他环境不暴露。

## 9. 已知问题、改进方向和面试追问

**已知问题汇总**（都是对照代码核实的，按影响从大到小）：

| # | 工具 | 问题 | 影响 | 怎么改 |
| --- | --- | --- | --- | --- |
| 1 | execute\_sql → 截断 Hook | `sql_result_formatter_hook` 返回 `updatedToolOutput`，改写 MCP 工具输出应该用 `updatedMCPToolOutput` | 最多 1000 行全量进入上下文，token 和延迟上升（待本地打日志确认） | 改字段名；或直接在 execute\_sql 里只返回前 50 行给模型，全量只用于出图 |
| 2 | aws\_kb\_tool | 没带 `rerankingConfiguration`，Rerank 没启用；AccessDenied 降级分支是死代码；`KB_NUM_RERANKED` 键名和 settings.py 对不上 | 检索精度依赖召回排序 | 按旧版 kb\_search.py 加上 rerank 配置，先召回更多再精排 |
| 3 | validate\_sql + sql\_security\_hook + prompt | 三处 LIMIT 规则不一致：prompt 说不加、validate 自动加、Hook 要求必须有 | 模型自己改 SQL 时会被拒一次，多一轮调用 | 统一成“系统补 LIMIT”，Hook 发现缺 LIMIT 时用 `updatedInput` 直接补上而不是拒绝 |
| 4 | validate\_sql | 正则校验：CTE 被误拦、子查询 LIMIT 被误改、只有库级白名单 | 误拦和漏拦都可能 | 改用 sqlglot AST |
| 5 | execute\_sql | 超时只在客户端，服务端查询可能继续跑 | 慢查询占用数仓资源 | 设 StarRocks 会话级 `query_timeout` |
| 6 | execute\_sql | DictCursor 遇到同名列会丢数据 | JOIN 结果可能错 | 改用普通 Cursor 按位置取值 |
| 7 | execute\_sql / 图表 | `_bridge_context` 是全局 dict，并发请求会互相覆盖 user\_intent 和 chart\_spec | FastAPI 并发时图表可能串；AgentCore 按会话隔离所以没暴露 | 按 session\_id 分 key 存 |
| 8 | execute\_sql | 日志打印前 20 行业务数据；出图后的日志用错键名打出误导性报错 | 数据合规、排查干扰 | 生产只记行数；把 `chart_type` 改成 `type` |
| 9 | search\_schema | 不输出字段类型；本地 JSON 和知识库是两份 schema | 模型不知道字段类型；两份数据可能不一致 | 输出 data\_type；从同一份源生成 |
| 10 | 历史遗留 | chart\_renderer.py import 即报错，kb\_metadata\_cache.py 无人写入 | 读代码的人会困惑 | 删除或标注废弃 |

**面试常见追问和参考回答**：

- **问：为什么把校验和执行拆成两个工具？** 答：校验失败时模型能拿到具体的错误列表去改，不会把有问题的 SQL 发到数仓。拆开后还能分别挂 Hook：权限注入在两个工具前都做，安全强制检查只在执行前做。代价是每个问题至少多一轮模型调用。
- **问：工具出错为什么不抛异常？** 答：抛异常会中断 Agent 循环，用户只能看到“出错了”。把错误写进返回内容，模型能读到原因（列名错、超时）自己修正。超时的错误信息里还直接写了修改建议。
- **问：为什么用进程内 MCP，而不是独立的 MCP 服务？** 答：工具只给这一个 Agent 用，进程内没有网络开销、不用单独部署，还能直接共享连接池和请求上下文。如果以后多个 Agent 要共用数仓查询能力，再拆成独立服务。
- **问：模型怎么知道先调哪个工具？** 答：靠两样东西：system prompt 的 WORKFLOW 写了顺序，工具描述写了“MUST be called before execute\_sql”。这叫隐式路由，没有代码状态机。模型不按顺序时，关键的约束由 Hook 兜底。
- **问：为什么图表不让模型生成？** 答：规则出图不多一轮模型调用，结果稳定可复现，而且模型不需要看全量数据。缺点是理解不了复杂意图，折中方案是让模型只输出一个图表类型字段，数据组装仍然用规则。
- **问：如果要加一个新工具（比如查实时设备状态的 API），要改哪些地方？** 答：四处。在 tools/ 新建用 `@tool` 定义的函数；在 tool\_descriptions.py 写描述；在 local\_mcp\_server.py 注册；在 sdk\_client 的 `_TOOL_DISPLAY` 加进度文案。涉及数据权限的话，还要在权限 Hook 里加对应的处理。
