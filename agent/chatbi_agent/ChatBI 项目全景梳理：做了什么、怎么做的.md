# ChatBI 项目全景梳理：做了什么、怎么做的

Dec 3, 2026 · @Quinn Zeng

## 一、项目是什么

**一句话：** ChatBI 是 FranklinWH 内部的“用自然语言查数仓”的智能体服务。业务人员在 FleetView 里用中文或英文提问，Agent 自己找表、生成 SQL、过权限和安全校验，再把查询结果用自然语言讲回来。

**它解决的问题：**

- 业务人员（运营、VPP 项目、客服等）想看数据，过去要找数据同学写 SQL，排期慢。
- 数仓有 100 多张表，字段多、命名是英文缩写，非技术同学不知道该查哪张表、哪个字段。
- 直接把数据库账号给 LLM 很危险：可能写出删改语句、越权看到别的客户的数据、拉出手机号邮箱等敏感列。

**技术选型一句话：** FastAPI 对外提供 SSE 流式接口；Claude Agent SDK 驱动 Claude Sonnet 做推理和工具调用；Bedrock Knowledge Base（S3 Vectors 向量存储）存表结构和 SQL 示例；SQL 先经过 sqlglot 语法树校验，再经 DPS 权限服务和 QueryProxy 查询代理去 StarRocks 执行。

**支持的数据领域（README 中的 5 个主题域）：**

| 领域 | 内容 | 知识库 schema 文件 | few-shot 文件 |
| --- | --- | --- | --- |
| vpp | 虚拟电厂 / 需求响应：项目、设备参与、调度事件、风暴事件 | 30 | 148 |
| device | 设备状态、激活、版本、配件、流量卡、黑启动和停电 | 24 | 0 |
| energy | TOU 配置、调度、模板、离线，设备上报的能量和协议日志 | 18 | 0 |
| customer | 用户、安装商、站点、反馈、消息推送 | 26 | 186 |
| operation | 工单、固件升级、CT 测试、设备操作日志 | 18 | 190 |

代码里（schemas/intent.py）把五个域都标成“DWD/DWS 已建”；README 还写着 device 等域“只有 ODS 层”，已经过时。VPP 是最早、最完整的域，路由不出结果时默认归到 VPP。

**面试开场 30 秒版本：** “我做的是公司内部的 ChatBI，业务人员用自然语言问数据，后端是一个基于 Claude Agent SDK 的 Agent。它先判断问题属于哪个业务域，再去向量知识库里检索相关表结构和 SQL 示例，生成 SQL 后走一套语法树级的安全校验和数据权限改写，最后通过查询代理在 StarRocks 上执行，结果流式返回给前端。我主要负责数据权限接入和 SQL 安全校验，以及提示词和领域路由的重构。”（分工是按 git 记录写的，见第十三节；仓库外的工作请自行补充。）

## 二、一次提问从头到尾发生了什么

以 DPS 模式（测试和生产环境的配置）为例。用户在 FleetView 问“这个月 VPP 项目的设备参与率是多少”，后端依次做下面 9 步。面试被问“讲讲整体流程”时，按这个顺序讲即可。

&#91;embedded content: ChatBI 架构 · 一次提问的调用链\]

加粗的 validate\_sql 是安全关口：qp\_query 只执行它校验并改写过的那条 SQL。虚线表示进度和答案通过 SSE 推回前端。

1. **前端发请求**：POST /chat，请求体是 ChatRequest（userId、questionId、envId、content、business\_system 默认 fleetview、scene\_type 默认 sql\_query 等），请求头带 loginToken。
2. **API 层建流**：main.py 收到请求，空问题直接回一句提示；否则返回 StreamingResponse（text/event-stream，带 X-Accel-Buffering: no 防止 Nginx 缓冲），由 run\_agent\_stream 这个异步生成器逐条吐 SSE 事件。
3. **语言识别**：扫描问题里有没有中文字符（或看 extraInfo.language），决定进度提示用中文还是英文。
4. **领域路由**：先推一条 thinking 事件“正在分析查询领域”。再用关键词规则 quick\_route\_to\_domain 打分；置信度低于 0.85 且开了 LLM 路由，才调 Bedrock 上的 Claude 做分类，取置信度更高的结果。路由整体异常时兜底到 device 领域。
5. **写会话上下文**：把 user\_id、login\_token、business\_system、路由出的 domain 等写入 ContextVar 和一个模块级的“桥接上下文”，因为工具函数在 SDK 回调里执行，要靠它拿到用户身份和领域。
6. **取 Agent 客户端**：按 "scene\_type:domain" 从客户端池取 ClaudeSDKClient，没有就新建（每个领域的系统提示词不同，所以按领域分池）；取客户端和发送 query 都有 60 秒超时。
7. **拼用户消息并发给 Claude**：消息里带上当前时间、业务系统、数据领域，再接用户原问题。
8. **Agent 自主调工具**（模型按系统提示词里规定的顺序调用）：
   1. kb\_retrieve：按 business\_system + domain 过滤，去 Bedrock 知识库取最相关的 6 段表结构、术语和 SQL 示例。
   2. dps\_resolve：把要用到的 StarRocks 表名映射成 RDS 源表，问 DPS 当前用户能看哪些表、行过滤条件、敏感列，拿到 decisionId。
   3. 模型写 SQL，然后调 validate\_sql：基础安全检查，再做 DPS 合规检查（拒绝表、未授权表、敏感列），最后把行过滤条件以子查询形式改写进 SQL，并把改写后的 SQL 存进上下文。
   4. qp\_query：核对传入的 SQL 和 decisionId 必须就是刚才校验通过的那条，然后执行保存下来的 SQL 原文，经 QueryProxy 在 StarRocks 上跑，带审计。
   5. 任一步失败，工具把错误文本返回给模型，模型会改 SQL 或改表后重试。
9. **流式输出**：SDK 的流事件被翻译成 SSE。工具开始和结束时推 thinking 事件（如“正在检查数据权限…”“权限检查完成”，带耗时）；工具调用之后的文字逐 token 推 token 事件；最后发一个 remaining=false 的空 token 和 done 事件。

**流式输出里有个细节值得讲：** 一轮回复里如果有工具调用，这一轮的文字会被丢弃（那是模型的“我先查一下”之类的过程话）。第一次工具调用之前的文字先缓存，到这轮结束再一次性发。工具调用之后的文字才逐 token 直推。这样用户看到的是“进度条 + 最终答案”，而不是模型的自言自语。

## 三、代码结构：每个文件管什么

核心代码约 5300 行 Python，都在 src/ 下。面试时被问“项目怎么分层的”，按下表从上往下讲：接入层、Agent 运行时、路由、工具、提示词、工具类。

| 层 | 文件 | 行数 | 职责 |
| --- | --- | --- | --- |
| 接入层 | main.py | 160 | FastAPI 本地/容器入口：POST /chat（SSE）、POST /feedback、GET /health；启动时预热一个 Agent 客户端 |
| 接入层 | agentcore\_main.py | 229 | AWS Bedrock AgentCore Runtime 入口：把 payload 转成 ChatRequest，复用同一个 run\_agent\_stream，再把 SSE 文本解析回事件字典 yield 出去 |
| Agent 运行时 | sdk\_client.py | 515 | 客户端池、ClaudeAgentOptions 构建（模型、环境变量、系统提示词、MCP Server）、领域路由调用、SDK 流事件转 SSE |
| Agent 运行时 | mcp\_server.py | 54 | 用 create\_sdk\_mcp\_server 把工具注册成进程内 MCP Server |
| Agent 运行时 | context.py | 23 | 会话上下文：ContextVar + 模块级 bridge context，供工具拿到 login\_token、domain、DPS 决策 |
| 路由 | services/domain\_router.py | 564 | 关键词三轮匹配 + Bedrock Converse 调 Claude 分类 |
| 工具 | tools/registry.py | 130 | 工具注册中心：按 USE\_DPS\_QUERY\_PROXY 决定工具链 |
| 工具 | tools/kb\_retrieve.py | 171 | Bedrock 知识库检索，带元数据过滤 |
| 工具 | tools/dps\_resolve.py | 277 | 调 DPS 拿权限决策，做表名映射 |
| 工具 | tools/sql\_validator.py | 669 | 安全检查、DPS 合规、敏感列、行策略改写（全项目最核心的代码） |
| 工具 | tools/qp\_query.py | 295 | 已校验 SQL 闸门 + 调 QueryProxy 执行 + 降级 |
| 工具 | tools/sql\_executor.py | 171 | aiomysql 连接池直连 StarRocks（直连模式和降级时用） |
| 提示词 | prompts/system\_prompt.py | 704 | 系统提示词，含按领域注入的业务指导 |
| 提示词 | prompts/tool\_descriptions.py | 273 | 每个工具的描述文本 |
| 工具类 | utils/table\_mapping.py | 679 | StarRocks 表 → RDS 源表的血缘映射（109 条映射）和权限合并 |
| 工具类 | utils/http\_client.py | 174 | 复用的 httpx 异步客户端，封装 JSON-RPC 2.0 的 MCP tools/call |
| 配置 | config.yaml + config/settings.py | — | 按 ENV\_RUN（LOCAL/DEV/TEST/PROD）加载一套配置和功能开关 |
| 数据模型 | schemas/chat.py, schemas/intent.py | — | 请求响应模型；5 个领域枚举、描述、主表清单 |

**仓库里的其他目录：**

- docs/：知识库原文（schema、glossary、fewshot、sql\_rule、doc 五类，每个 .md 旁边一个 .metadata.json），以及设计文档（Agent 架构、知识库设计、DPS 接入方案、表映射说明等）。
- test\_docs/ 和根目录 test\_\*.py：路由准确率测试（带 HTML 报告）、知识库检索测试、few-shot 批量回归、DPS 联调、表映射测试；mock\_mcp\_server.py 用于本地模拟 DPS/QP。
- src/tests/：导入测试、接口测试、行策略改写的单元测试（test\_row\_policy.py）。

## 四、API 层与 Agent 运行时

这一层负责三件事：对外提供流式接口、管理 Claude Agent 客户端、把 SDK 的内部事件翻译成前端能用的 SSE。

### 4.1 两个入口，一套核心逻辑

- **main.py（FastAPI）**：本地调试和容器部署用，端口 15000。/chat 返回 SSE，/feedback 只记日志，/health 返回开关状态和支持的领域。
- **agentcore\_main.py（AWS Bedrock AgentCore Runtime）**：用 BedrockAgentCoreApp 和 @app.entrypoint 注册入口。payload 里 action=4 走反馈，其他走聊天。
- 两个入口都调用 sdk\_client.run\_agent\_stream。AgentCore 入口把 SSE 文本再解析回字典逐个 yield，并把连续的 thinking 文本合并后再发。

**面试说法：**“核心流程只写一份，接入层做适配。本地用 FastAPI 调试，线上可以跑在 AgentCore 托管运行时上，不用改业务代码。”

### 4.2 Claude Agent SDK 怎么用的

ClaudeSDKClient 底层会拉起一个 Claude Code CLI 子进程，Python 侧通过它收发消息。\_build\_options 里配置了这些：

| 参数 | 值 | 为什么 |
| --- | --- | --- |
| model | claude-sonnet-4-6（Bedrock 上为 us.anthropic.claude-sonnet-4-6） | 主推理模型 |
| system\_prompt | build\_system\_prompt(时间, 场景, 领域) | 按领域拼不同的业务指导 |
| mcp\_servers | {"chatbi-agent": create\_sdk\_mcp\_server(...)} | 工具以进程内 MCP Server 形式提供，不用单独部署服务 |
| permission\_mode | bypassPermissions | 服务端无人值守，不能弹权限确认 |
| include\_partial\_messages | True | 拿到 token 级的 StreamEvent，才能做逐字流式输出 |
| env | 区分 anthropic 中转和 Bedrock 两种模式 | 本地走中转，DEV/TEST/PROD 走 Bedrock + IAM Role |
| stderr | 回调写 error 日志 | CLI 子进程报错能被看到 |

**环境变量有个坑：** 本地走 Anthropic 中转时，要显式设 CLAUDE\_CODE\_USE\_BEDROCK=0，并把 AWS\_REGION、AWS\_ACCESS\_KEY\_ID 等全部清空。否则容器里泄漏进来的 AWS 变量会让 CLI 误判为 Bedrock 模式，去加载 AWS 凭证而失败。

### 4.3 客户端池

- **按 "scene\_type:domain" 缓存客户端**：因为系统提示词按领域不同，每个领域一个长驻客户端，避免每次请求都冷启动 CLI 子进程。
- **每个 key 一把 asyncio.Lock**：防止并发请求同时为同一个 key 创建两个客户端。
- **存活检测**：复用前检查 CLI 子进程的 returncode，不为空说明进程已退出，先 disconnect 再重建。
- **启动预热**：FastAPI startup 事件里调用一次 get\_or\_create\_client()。
- **超时**：创建客户端、发送 query 都用 asyncio.wait\_for 包 60 秒（AGENT\_CONFIG.TIMEOUT\_SECONDS）。
- **会话 ID**：session\_id = userId:envId:questionId，每个问题一个会话，不做跨问题的多轮记忆。

### 4.4 进程内 MCP Server 和工具注册

- 每个工具用 @tool(name, description, input\_schema) 装饰成 SDK 工具，返回 {"content": \[{"type": "text", "text": ...}\]} 格式。
- tools/registry.py 根据开关决定工具链：USE\_DPS\_QUERY\_PROXY=true 时是 kb\_retrieve → dps\_resolve → validate\_sql → qp\_query；false 时是 kb\_retrieve → validate\_sql → execute\_sql。execute\_sql 两种模式下都会加载，因为降级时要用。
- mcp\_server.py 把选出的工具交给 create\_sdk\_mcp\_server，名字叫 chatbi-agent。模型看到的工具名是 mcp\_\_chatbi-agent\_\_kb\_retrieve 这种形式，所以 SSE 转换时用 rsplit("\_\_") 取最后一段做展示名。

### 4.5 工具怎么拿到“当前用户是谁”

工具函数由 SDK 回调执行，参数只有模型给的 args，拿不到 HTTP 请求。所以 run\_agent\_stream 在调用模型前，把 login\_token、domain、business\_system 等写进上下文，工具里用 get\_bridge\_context() 读。dps\_resolve 还会把权限决策写回上下文，供 validate\_sql 和 qp\_query 使用。

上下文有两份：ContextVar（session\_context）和模块级全局字典（bridge context）。工具实际读的是全局字典，原因是工具回调不一定和请求在同一个 asyncio 上下文里执行。这个设计在并发下有隐患，见第十四节。

### 4.6 错误处理原则

每个可能失败的环节（场景未启用、路由失败、建客户端超时、query 失败、流中异常）都会给前端发一条友好的中文提示，再补一个 done 事件。前端永远能收到结束信号，不会一直转圈。

## 五、领域路由：先定位业务域，再检索

路由的作用是把问题归到 vpp、device、energy、customer、operation 五个域之一。路由结果决定两件事：知识库检索按哪个 domain 过滤；系统提示词注入哪个域的业务指导。

**为什么要先路由：** 知识库有 600 多个文件，不按域过滤时，“成功率”“调度”这类词会在多个域都命中，检索出别的域的表，SQL 就写错。先缩小范围，检索更准，提示词也更短。

### 5.1 混合策略：关键词优先，LLM 兜底

1. **第零轮：强覆盖规则，置信度 0.95。** 专门处理容易被抢的词：
   - 黑启动 → device。必须排在 operation 的“成功率”之前，否则“黑启动成功率”会被归到运维。
   - 停电、发电机、outage → device。但问题里有风暴、VPP、需求响应时不覆盖，那是 VPP 的 Storm Event。
   - 电网依赖度、自发自用率、峰平谷电量、EMS 工作模式等能源技术指标 → energy。
   - SOH 用正则 (?\<\!\[a-z\])soh(?\!\[a-z\]) 匹配单词边界，避免误伤其他英文单词。
2. **第一轮：高特定性多词组合，置信度 0.90。** 如“控制工单”“升级成功率”“注册用户”“风暴事件”“离线时长”。
3. **第二轮：中等特定性单词，置信度 0.85。** 如“工单”“用户”“vpp”“电量”“设备”。
4. **都没命中：** 默认 vpp，置信度 0.5。原因是 vpp 的数仓建设最完整。
5. **置信度低于 0.85 且 ENABLE\_LLM\_DOMAIN\_ROUTING=true 时调 LLM：**
   - 走 Bedrock Converse API，temperature=0，maxTokens=256，带 adaptive 重试 3 次。
   - 系统提示词列出 5 个域的描述，加上 10 条优先级规则（工单一律 operation、黑启动归 device 等），要求只返回 {domain, confidence, reasoning} 的 JSON。
   - 解析时先用正则抽 JSON；抽不出来就在文本里找域关键词，置信度给 0.6；旧域名（如 alarm、firmware）映射到新域，置信度压到 0.7 以下。
   - LLM 结果的置信度比关键词结果高才采用；LLM 调用异常时保留关键词结果。

**关键词顺序的讲究：** 越具体的词越先匹配，多词组合优先于单词。典型例子是“成功率”包含“功率”：如果先匹配能源域的“功率”，所有“XX 成功率”都会被错归到能源域。

### 5.2 为什么这样设计（面试高频追问）

| 方案 | 延迟 | 成本 | 准确性 | 可解释性 |
| --- | --- | --- | --- | --- |
| 纯关键词 | 毫秒级 | 0 | 词表覆盖范围内很准，词表外就靠默认值 | 能看到命中了哪个词 |
| 纯 LLM | 多一次模型调用 | 每问一次调用 | 泛化好，但偶尔不稳定 | 只有模型给的 reasoning |
| 混合（本项目） | 绝大多数问题毫秒级 | 只有没命中词表的问题才调用 | 规则兜底确定性，LLM 兜底泛化 | 规则命中时有明确原因 |

### 5.3 效果数据

test\_docs/test\_router\_report.html 是一份 2026-10-20 的路由测试报告：用 operation 域全部 89 条中文 few-shot 问题测关键词路由，89 条全部通过（另有 6 条模糊问题跳过）。这份报告是当时版本的路由器跑的，和现在的代码版本不完全一致。面试时可以说“用 few-shot 问题集做路由回归测试”，具体数字以这份报告为准，不要夸大。

### 5.4 已知缺陷（自己先说出来，比被问倒强）

- **LLM 实际上只在“完全没命中”时才会被调用。** 命中的规则至少给 0.85，而触发条件是低于 0.85，所以 0.85 那一档也不会走 LLM。“关键词命中了但命中错了”的情况，LLM 救不回来。
- **LLM 路由是同步 boto3 调用，写在 async 函数里，** 会阻塞事件循环；应改成 run\_in\_executor 或用 aioboto3。
- **路由模型写死**为 us.anthropic.claude-sonnet-4-20250514，注释说“用小模型降成本”，实际用的不是小模型，可以换 Haiku。
- **只能归到一个域。** 跨域问题（比如“VPP 设备的告警数”）只能按一个域检索。

## 六、知识库：让模型知道“该查哪张表、字段什么意思”

知识库解决的是 NL2SQL 最大的问题：模型不认识公司的表。做法是把表结构、业务术语、SQL 示例写成 Markdown，放进 AWS Bedrock Knowledge Base，查询时按语义检索最相关的几段塞进上下文（即 RAG）。

### 6.1 基础设施

| 项目 | 配置 |
| --- | --- |
| 服务 | AWS Bedrock Knowledge Base，ID OW0RJUSD1P，us-east-1 |
| 向量存储 | S3 Vectors（因此只支持 SEMANTIC 语义检索，不支持 HYBRID 混合检索） |
| 原文存放 | S3 桶 fwh-platform-fleetview-test（生产为 -prod），前缀 chatbi/ |
| 每次返回 | Top 6（NUM\_RESULTS=6） |
| 过滤 | 元数据 business\_system 相等，且 domain 相等（andAll） |
| 认证 | 本地用 AK/SK，DEV/TEST/PROD 用 IAM Role |

### 6.2 五类知识，各管什么

下表是按仓库 docs/ 下的 .metadata.json 统计的文件数（中英文各一份，所以大多成对出现）。

| knowledge\_type | 内容 | 文件数（按 domain） | 作用 |
| --- | --- | --- | --- |
| schema | 一张表一个文件：中文名、层级、刷新频率、主键、表描述、字段列表（类型、说明、枚举值） | vpp 30、customer 26、device 24、energy 18、operation 18，共 116 | 让模型知道表名和字段名，避免编造 |
| fewshot | 一个“问题 + 标准 SQL + 元信息（复杂度、涉及表）”的示例一个文件 | operation 190、customer 186、vpp 148，共 524 | 让模型模仿公司口径写 SQL，比如成功率怎么算、时间怎么过滤 |
| glossary | 业务术语、协议日志字段的含义 | 12 | 把“馈电”“SOC”等业务词翻译成字段 |
| sql\_rule | StarRocks 写法规范 | 2（domain=all） | 通用 SQL 规则 |
| doc | 业务说明文档 | 6 | 补充背景 |

### 6.3 文件怎么组织（面试讲“知识库设计”时的要点）

- **一个知识单元一个文件。** 一张表一个 schema 文件（约 4KB），一个示例一个 fewshot 文件。这样检索命中的就是完整的一张表或一个示例，不会被切成半截。
- **中英文双份。** 用户可能用中文问也可能用英文问，两种语言各写一份，语义检索时都能命中。
- **元数据和正文分开。** 每个 xxx.md 旁边一个 xxx.md.metadata.json，里面是 business\_system、knowledge\_type、domain、language 等，Bedrock 同步时把它当作可过滤的属性。fewshot 的元数据还带 complexity 和 tables\_used。
- **schema 文件头部还有 YAML front matter**，写了 table\_name、domain 等，方便人读和脚本处理。

### 6.4 kb\_retrieve 工具做了什么

1. 入参是 query（检索词）和可选的 domain；模型没传 domain 就用路由结果。
2. business\_system 从上下文取，默认 fleetview。
3. 组装过滤条件：只有一个条件时直接用 equals，两个时用 andAll。
4. 调 bedrock-agent-runtime 的 retrieve，overrideSearchType=SEMANTIC，numberOfResults=6。
5. 结果按相关度排序，拼成“--- 知识来源 i（相关度 x，文件 y）---”加正文的格式返回给模型。没结果时提示模型换关键词。

**提示词配合：** 工具描述里明确写了“写 SQL 之前必须先调用本工具”，并给了检索词示例（“固件升级 版本 升级设备数”），引导模型用业务词加表名检索，而不是直接把整句问题丢进去。

### 6.5 这一块面试时容易被追问的点

- **为什么用 Bedrock KB 而不是自建向量库？** 托管服务，同步、向量化、存储、检索一条龙，团队本来就在 AWS 上，IAM 权限统一。代价是检索方式受限（S3 Vectors 只有语义检索）、无法自定义重排。
- **为什么 Top 6？** 一个问题通常需要 1 到 3 张表的结构加 2 到 3 个相似示例，6 段够用，也不会把上下文撑太大。这个值是经验值，没有做系统的召回率实验。如果被追问，就照实说。
- **分块策略：** 仓库里看不到 Bedrock 数据源的分块配置，它在 AWS 控制台里。文件设计上是“一个文件一个知识单元”，目的是让一个文件尽量就是一个块。面试时如实说“分块配置在控制台”，并讲清这个设计意图。

## 七、工具链：五个工具逐个讲

Agent 一共能用 5 个工具，DPS 模式下用其中 4 个。所有工具返回的都是 JSON 文本，出错时也返回结构一致的 JSON（带 error 字段），而不是抛异常。这样模型能读懂错误并自己修正。

| 工具 | 入参 | 返回 | 核心实现 |
| --- | --- | --- | --- |
| kb\_retrieve | query，可选 domain | 6 段知识原文 + 相关度 + 来源文件 | Bedrock retrieve + 元数据过滤（第六节） |
| dps\_resolve | resources：计划用到的 StarRocks 表名列表（1 到 50 张） | decisionId、expiresAt、allowed（每张表的 rowPolicy 和 sensitiveColumns）、denied（带原因）、tableMapping | 表名映射到 RDS 后调 DPS MCP，再映射回来；决策写入上下文（第九节） |
| validate\_sql | sql | valid、errors、warnings、sanitized\_sql（改写后的 SQL）、decisionId、row\_policies\_applied | 安全检查 + DPS 合规 + 行策略改写；通过时把改写后的 SQL 存进上下文（第八节） |
| qp\_query | sql、decisionId | status、columns、rows、rowCount、truncated、execution\_time\_ms | 闸门核对后，经 QueryProxy MCP 执行保存的 SQL；服务不可用时按开关降级 |
| execute\_sql | sql | columns、rows、row\_count、execution\_time\_ms、truncated | aiomysql 连接池直连 StarRocks，30 秒超时，Decimal/日期等转 JSON |

### 7.1 DPS 和 QueryProxy 是怎么调用的

DPS（数据权限服务）和 QueryProxy（查询代理）是公司其他团队提供的服务，对外暴露的是 MCP 接口。ChatBI 这边写了一个很薄的 MCPClient（utils/http\_client.py）：

- 请求是 JSON-RPC 2.0 格式：method 为 tools/call，params 里放工具名和参数。
- 请求头带上用户的 loginToken（DPS 靠它判断是谁），以及 X-Request-Id（值为 questionId，用于串联日志）。
- 全进程共用一个 httpx.AsyncClient：最多 100 个连接、20 个长连接，连接超时 10 秒，关闭 HTTP/2。
- **错误分两类**：
  - 网络错误（httpx.TransportError）和 HTTP 5xx 抛 MCPServiceUnavailable，只有这类允许降级。
  - JSON-RPC 错误、业务错误码、SQL 执行失败抛普通异常，不降级，直接把错误交给模型修正。

**loginToken 的处理：** 非 LOCAL 环境缺 token 时直接报 40101，不调下游。LOCAL 环境才允许用占位 token 方便联调。原因是 QP 只校验 token 是否存在，如果拿假 token 去调用，审计记录就是错的。

### 7.2 qp\_query 的“已校验 SQL 闸门”

这是整个权限链路能闭环的关键，面试一定要讲清楚。

- **问题：** validate\_sql 会把行过滤条件改写进 SQL，但模型拿到 sanitized\_sql 后，传给 qp\_query 的可能不是这条。它可能改了一个字、可能用回原始 SQL、也可能自己另写一条。而 QueryProxy 本身不做权限判定、不改写 SQL，行过滤只在 validate\_sql 里加一次。
- **做法：** validate\_sql 通过时，把“改写后的 SQL + 对应的 decisionId”存进上下文。qp\_query 执行前做四项核对：
  1. 有没有校验过的 SQL。
  2. 传入的 SQL 归一化后（合并空白、去结尾分号）是否和保存的一致。
  3. decisionId 是否和校验时用的一致。
  4. 校验之后权限决策有没有被刷新过。
- **最后执行的是保存下来的 SQL 原文，不是模型传进来的那条。**
- **配套的作废规则：** 每次调用 validate\_sql 先清掉旧的已校验 SQL（这次校验失败，就不能执行上次的）；每次调用 dps\_resolve 也清掉（权限变了，旧 SQL 作废）。

**一句话总结：** 模型只能“提议”SQL，真正执行哪条由代码决定。安全不依赖模型听话。

### 7.3 降级策略

- QueryProxy 不可用（网络错误或 5xx），且 ALLOW\_FALLBACK\_TO\_DIRECT=true 时，才用 execute\_sql 直连 StarRocks。
- 直连执行的是已经改写过行策略的那条 SQL，所以行过滤仍然生效。但 DPS 侧没有这次查询的审计，只能用 error 级日志记录 decisionId 和 SQL 作为补偿。
- 返回结果里带 fallback=true 和原因。
- 配置上 LOCAL、DEV、TEST 允许降级，**PROD 不允许**：生产环境宁可报错，也不能出现没有审计的查询。

## 八、SQL 安全校验：项目最有技术含量的部分

validate\_sql 分三层：基础安全检查（正则）、DPS 合规检查（sqlglot 语法树）、行策略改写（sqlglot 语法树）。贯穿始终的原则是 **fail-closed**：任何无法确定是否安全的情况，一律拒绝，绝不放行。

### 8.1 第一层：基础安全检查（\_check\_sql\_safety）

1. 第一个单词必须是 SELECT。
2. 禁用关键词（按单词边界匹配）：DROP、DELETE、UPDATE、INSERT、ALTER、TRUNCATE、CREATE、GRANT、REVOKE。
3. LIMIT：没写就补 LIMIT 1000；写了但超过 1000 就压到 1000。
4. 库白名单：FROM/JOIN 后面如果带库名，必须是 fwh\_bigdata 或 s3tables\_catalog（冷数据所在的 Iceberg 目录）。
5. 子查询超过 3 层给警告。
6. 注入特征：分号后接写操作、行尾 --、/\* \*/ 注释、UNION 查 information\_schema。

### 8.2 第二层：DPS 合规检查（\_check\_dps\_compliance）

**先用 sqlglot 把 SQL 解析成语法树（StarRocks 方言），解析失败直接判不通过。** 然后找出所有真实表引用，包括逗号连接、JOIN、WHERE 里的子查询、CTE 内部。例如 SELECT \* FROM a, b JOIN c ... WHERE x IN (SELECT y FROM d)，提取结果是 a、b、c、d 四张。

每张表必须落在三种情况之一：

| 情况 | 处理 |
| --- | --- |
| 在 denied 里 | 拒绝，带上 DPS 给的原因 |
| 在 allowed 里 | 记下它的 rowPolicy 和敏感列 |
| 两边都不在 | 拒绝，提示“这张表没有经过 dps\_resolve”。模型先申请 A 表权限、再在 SQL 里偷偷加上 B 表，这种情况会被拦下 |

**CTE 的作用域解析（\_is\_cte\_ref）：** WITH 定义的临时结果集不是真实表，不应该做权限检查。判断规则和 SQL 语义一致：

- 带库名的引用一定是真实表。
- WITH 的主体能看到所有 CTE。
- 第 i 个 CTE 的定义体只能看到它之前的 CTE（RECURSIVE 时还能看到自己）。所以 WITH t AS (SELECT \* FROM t) 里面的 t 是真实表。
- **CTE 和真实表同名直接拒绝。** 实测 WITH t AS (SELECT \* FROM t) SELECT \* FROM t 返回“CTE name must not be the same as a table name”。原因是同名时很容易把真实表误当成 CTE，漏掉权限检查。

**敏感列检查（\_check\_sensitive\_columns）：** 遍历 SQL 中每一个 SELECT（含子查询、CTE、UNION 各分支）的输出列。

- 敏感列出现在输出里，只有包在 COUNT、COUNT(DISTINCT)、APPROX\_COUNT\_DISTINCT 里才放行，因为只有计数不会带出原值。MAX、MIN、GROUP\_CONCAT、CONCAT 都会返回原值，一律拒绝。实测 SELECT MAX(phone), COUNT(DISTINCT phone) 会因为 MAX(phone) 被拒。
- 直接从含敏感列的表 SELECT \* 或 t.\* 拒绝，要求显式列出字段。
- 列名按名称匹配、不区分大小写，不区分是哪张表的。**宁可误拒，不能漏。**

**决策过期：** DPS 决策有 expiresAt（工具描述里写的是默认 60 秒）。校验时如果已过期，要求模型重新调 dps\_resolve。但 qp\_query 执行时不再拦过期，按接口文档由 DPS 在审计里标记 EXPIRED\_DECISION。

### 8.3 第三层：行策略改写（\_apply\_row\_policy）

DPS 给每张表一个 rowPolicy，mode 有三种：

- UNRESTRICTED：不改。
- DENY\_ALL：直接拒绝。
- FILTER：按 condition 加过滤。

其他任何值（缺失、未知 mode、FILTER 没有 condition）都抛 RowPolicyError 拒绝。

**改写方式：把每一处对受限表的引用，替换成带过滤的子查询，并保留原别名。** 下面是用项目代码实际跑出来的结果。策略是 program\_id IN (3, 7) OR state = 'CA'，用户原 SQL 的 WHERE 里本身就有 OR。

```sql
-- 模型写的 SQL
SELECT d.state, COUNT(*) AS cnt
FROM dwd_vpp_program_device_detail_si AS d
WHERE d.status = 2 OR d.status = 3
GROUP BY d.state LIMIT 1000

-- validate_sql 改写后
SELECT d.state, COUNT(*) AS cnt
FROM (SELECT * FROM dwd_vpp_program_device_detail_si
      WHERE (program_id IN (3, 7) OR state = 'CA')) AS d
WHERE d.status = 2 OR d.status = 3
GROUP BY d.state LIMIT 1000
```

**为什么不直接往 WHERE 里拼 AND？** 这是面试重点。

1. **优先级陷阱：** 原 WHERE 是 status = 2 OR status = 3，如果字符串拼成 WHERE status = 2 OR status = 3 AND program\_id IN (...)，AND 优先级高，实际只约束了后半段，status = 2 的行全部泄露。子查询把过滤和原 WHERE 隔离开，和 AND/OR 写法无关。
2. **多处引用：** 同一张表在 JOIN、子查询、CTE 里出现多次，每一处都被替换，不会漏。
3. **列名歧义：** 过滤条件在子查询内部只面对一张表，program\_id 不会和 JOIN 的其他表同名列冲突。
4. **别名不变：** 外层的 d.state、d.status 照常可用，不用改模型的 SQL。

**条件翻译（\_condition\_to\_expr）：** DPS 的条件是 JSON 树，用 sqlglot 的 AST 节点构造，而不是字符串拼接。

| DPS 算子 | 生成的 SQL | 边界处理 |
| --- | --- | --- |
| all\_of / any\_of | (a AND b) / (a OR b) | 空 all\_of 为恒真，空 any\_of 为恒假 |
| EQ / NE | col = v / col <> v | — |
| IN / NOT\_IN | col IN (...) / NOT col IN (...) | 空 IN 为恒假，空 NOT IN 为恒真 |
| IS\_NULL / IS\_NOT\_NULL | col IS NULL / NOT col IS NULL | — |
| CONTAINS\_ITEM | 逗号分隔用 FIND\_IN\_SET；其他分隔符两端补分隔符后 LOCATE | 值里带分隔符直接拒，防止跨元素匹配；补分隔符保证 ;12; 不会匹配 112 |
| IN\_SUBQUERY | col IN (SELECT key FROM resource WHERE ...) | resource 和 key 必须是合法标识符 |

**防注入：**

- 列名、表名必须匹配 ^\[A-Za-z\_\]\[A-Za-z0-9\_\]\*$。
- 值按 value\_type 校验：BIGINT 必须是整数，DECIMAL 必须是数字，DATETIME 必须是日期格式。
- VARCHAR 交给 sqlglot 生成字符串字面量，自动转义引号和反斜杠。
- None、bool、dict、list 这类值直接拒。
- 这样即使 DPS 返回的数据被污染，也拼不进任意 SQL。

### 8.4 从 fail-open 到 fail-closed（可以当成一个故事讲）

git 历史里能看到三个阶段。

1. 2026-11-11（ae30efb data permission）：首次接入 DPS 和 QueryProxy。行策略用正则找 WHERE 关键字后拼字符串，缺少 rowPolicy 时默认 UNRESTRICTED。
2. 2026-11-25（35157a9）：引入 sqlglot，改成子查询替换；加上 qp\_query 的已校验 SQL 闸门；把“服务不可用”和业务错误分开，只有前者可降级。
3. 2026-12-03（562b6df prompt）：补上 CTE 作用域解析、敏感列语法树检查、策略合并报错等，形成现在的全面 fail-closed。

下表是主要改变。

| 场景 | 旧做法的风险 | 现在 |
| --- | --- | --- |
| SQL 解析失败 | 可能跳过权限检查 | 判不通过 |
| rowPolicy 缺失 | 当成 UNRESTRICTED | 拒绝 |
| 未知 mode 或算子 | 忽略 | 拒绝 |
| 表不在决策里 | 可能放行 | 拒绝 |
| 行过滤拼接 | 字符串拼接，有优先级和注入问题 | AST 子查询替换 |
| 模型执行时换 SQL | 执行模型传入的 SQL | 只执行已校验的那条 |

## 九、数据权限 DPS：不同的人看到不同的数据

ChatBI 不自己管权限，而是接入公司统一的 DPS（数据权限服务）和 QueryProxy（查询代理）。目标有三个：表级权限（能不能查这张表）、行级权限（只能看自己负责的项目、地区的数据）、列级权限（经纬度、地址等敏感列不能明文返回），并且每次查询都能审计。

### 9.1 DPS 返回什么

一次 dps\_resolve 的结果叫一个“决策”，主要字段：

| 字段 | 含义 |
| --- | --- |
| decisionId | 决策 ID，执行时要带给 QueryProxy，用于审计关联 |
| issuedAt / expiresAt | 签发和过期时间，默认 60 秒有效 |
| catalogVersion / scopeHash | 权限目录版本和用户权限范围的摘要 |
| allowed\[\] | 每张可查的表：resource、binding（OWNED、ANCHORED、GLOBAL）、rowPolicy、sensitiveColumns |
| denied\[\] | 不可查的表及原因 |

方案文档里的 rowPolicy 示例是 {mode: FILTER, condition: {column: "financier\_id", op: "EQ", value: "999"}}，即只能看某个资方的数据；敏感列示例是 longitude、latitude、gps\_address。

### 9.2 核心难点：表名对不上

- **矛盾：** 知识库和 SQL 里用的是 StarRocks 数仓表名（如 dws\_operation\_order\_agg\_dd\_si），DPS 只认识业务库 RDS 的表名（如 iot\_firmware\_order）。
- **解决：** 在 dps\_resolve 里做双向映射（utils/table\_mapping.py）。

正向映射，StarRocks 表到 RDS 表，按数仓血缘逐层往下追：

1. DWD 表：直接查映射表。代码里有 109 条“DWD 表、ODS 中间表、RDS 源表”的对应关系，覆盖客户、运维、设备、能源、基础数据五个域，来源是《数仓表映射关系-全域汇总》。一张 DWD 表通常对应多张 RDS 表，例如 dwd\_customer\_user\_detail\_si 依赖 ter\_user、iot\_gateway、world\_countries 等 8 张表。
2. DWS 表：先查 DWS 到 DWD 的映射，再递归到 RDS。例如 dws\_operation\_order\_agg\_dd\_si 依赖 4 张工单 DWD 表。
3. ADS 表：先到 DWS 或 DWD，再递归。
4. 找不到映射：按同名表送给 DPS，并打 warning 日志。

反向映射，RDS 权限合并回 StarRocks 表，按“最严格原则”：

- 依赖的 RDS 表里任何一张被拒绝，整张 StarRocks 表拒绝。
- 任何一张 RDS 表不在决策里（DPS 既没说允许也没说拒绝），视为拒绝，原因是 NOT\_IN\_DECISION。
- 行策略合并：任一 DENY\_ALL 就是 DENY\_ALL；多个 FILTER 用 all\_of 合并，必须同时满足；全部 UNRESTRICTED 才是 UNRESTRICTED。
- 同一张 RDS 表在 allowed 里出现多次，全部保留，合并时取最严格。
- 有策略缺失或不合法，整张表按 INVALID\_ROW\_POLICY 拒绝。
- 敏感列取所有依赖表敏感列的并集。

**面试说法：**“一张数仓宽表是多张业务表加工出来的，用户只要对其中任何一张没权限，就不能看这张宽表；行过滤条件取交集。这是保守但安全的做法，宁可让用户查不到，也不能越权。”

### 9.3 决策在上下文里怎么流转

1. dps\_resolve 把映射后的决策存进上下文的 dps\_decision。里面有 StarRocks 表名为 key 的 allowed/denied，也留了原始 RDS 权限和映射关系供调试。同时清掉已校验 SQL。
2. validate\_sql 读取 dps\_decision 做合规检查和改写。没有决策就直接报错，要求先调 dps\_resolve。
3. qp\_query 校验 decisionId 和已校验 SQL 一致后执行，QueryProxy 侧用 decisionId 关联审计记录。

### 9.4 环境开关

| 开关 | LOCAL | DEV | TEST | PROD |
| --- | --- | --- | --- | --- |
| USE\_DPS\_QUERY\_PROXY（走 DPS + QP） | 是 | 是 | 是 | 是 |
| ALLOW\_FALLBACK\_TO\_DIRECT（QP 挂了可直连） | 是 | 是 | 是 | 否 |
| ENABLE\_LLM\_DOMAIN\_ROUTING | 是 | 是 | 是 | 是 |

### 9.5 这一块的风险点（被追问时如实讲）

- **行策略里的列名是 RDS 表的列名，却被直接用在 StarRocks 表上。** 这依赖数仓加工时保留了同名列（如 financier\_id）。如果宽表改了列名，SQL 会执行报错。报错是 fail-closed 的，不会越权，但用户就查不了了。
- **VPP 域的表不在映射表里。** 映射表只覆盖客户、运维、设备、能源、基础数据，所以 VPP 表会按同名送 DPS。DPS 如果不认识，就会被判 NOT\_IN\_DECISION 拒绝。这需要和 DPS 侧确认 VPP 表是否已经注册。
- **映射表是手工维护的 Python 常量**，数仓新增表需要同步改代码。更好的做法是从数仓血缘元数据自动生成。

## 十、Prompt 设计：系统提示词 + 工具描述两条线

模型的行为由两部分文本约束。系统提示词告诉它“你是谁、业务是什么、怎么写 SQL、怎么输出”。工具描述告诉它“每个工具什么时候用、参数怎么给、报错怎么改”。

### 10.1 系统提示词的组装（build\_system\_prompt）

按顺序拼四块：

1. **BASE\_SYSTEM\_PROMPT**：角色（FranklinWH ChatBI 助手，服务运营人员）、5 个域的总览表、通用规则（用用户的语言回答、加粗重点、给业务建议）。
2. **SQL\_QUERY\_PROMPT**：
   - 库名和分层（DWD、DWS、DWM、DIM、ADS）。
   - 工作流程（标了 CRITICAL，第一步必须先 kb\_retrieve，不许猜表名）。
   - VPP 15 张表清单。
   - 关键字段的枚举值（如设备 status 0 离线、1 正常、2 告警、3 故障；VPP 参与状态 1 到 5 和 -1）。
   - SQL 规范：只写 SELECT、用别名、除法用 NULLIF 防零、日期格式、不对用户暴露原始表名。
   - 输出格式：数据摘要、趋势对比、业务建议三段，并附一个完整示例。
3. **DOMAIN\_GUIDANCE\[domain\]**：按路由结果注入一个域的指导，包括主题、核心表、常用维度、指标口径。例如 VPP 的参与率 = 已注册设备 / 合格设备，执行率 = 成功执行事件 / 总事件。旧域名（alarm、firmware、user、installer、site、tou）通过 LEGACY\_DOMAIN\_TO\_NEW 映射到新的五个域。
4. **当前时间和当前域**。

**设计思路：** 通用部分固定，域相关部分按需注入。五个域的指导全塞进去会很长，也会让模型在不相关的域里找表。这也是客户端池要按域分开的原因。

### 10.2 工具描述写了什么（prompts/tool\_descriptions.py）

工具描述是模型决定“调不调、怎么调”的主要依据，所以写得很详细：

- **kb\_retrieve**：必须在写 SQL 前调；列出五个域的主要表；给出“检索词 → 会拿到什么表”的示例。
- **dps\_resolve**：解释 allowed、denied、rowPolicy 三种 mode 各该怎么做。用 OK/BAD 对照列出敏感列的写法：COUNT(DISTINCT longitude) 可以；MAX(longitude)、SELECT \*、CONCAT 不行。并提醒不要让 CTE 和真实表同名。
- **validate\_sql**：列出常见错误和对应修法，比如表被拒就去掉这张表、决策过期就重新 dps\_resolve。
- **qp\_query**：强调必须原样传 sanitized\_sql；改了 SQL 要重新校验；重新 dps\_resolve 后旧校验作废。并给出完整的四步调用示例。

**设计思路：** 描述里写的规则和代码里的校验一一对应：描述引导模型一次写对，代码保证写错了也过不去。错误信息也写成“告诉模型下一步怎么做”的形式（如“Call dps\_resolve first, then call validate\_sql again”），让模型能自己修正。

### 10.3 问题（也是可讲的改进点）

- **系统提示词里的工作流程没有跟上 DPS 模式。** 它写的是 kb\_retrieve → validate\_sql → execute\_sql，没提 dps\_resolve 和 qp\_query。DPS 模式下模型实际上是从工具描述里学到新流程的。两处说法不一致，模型可能先尝试调 execute\_sql。不过 DPS 模式下 execute\_sql 没有注册给模型，调不到。应该按 USE\_DPS\_QUERY\_PROXY 生成对应的流程文字。
- **“当前时间”在客户端创建时就固化了。** 系统提示词在 \_build\_options 里生成，客户端又长期复用，所以服务跑了三天，提示词里还是三天前的日期。缓解措施是用户消息里会拼上请求带的 currentTime，但这个字段是可选的。缺省时，“上周”“本月”这类相对时间会算错。应该每次请求都在用户消息里带服务端当前时间。
- **提示词里硬编码了表清单和字段枚举**，和知识库是两份数据，有不一致的风险。

## 十一、数据层：ChatBI 查的是什么样的数仓

ChatBI 不直接查业务库，而是查 FleetView 2.0 的实时数仓（StarRocks，库名 fwh\_bigdata）。用的是只读账号 bigdata\_reader。下面的数字来自 src/docs/FV2.0\_实时数仓表清单.md（2026-10-13 版）。

### 11.1 链路

1. **RDS（MySQL 业务库）→ Kafka：** Flink CDC 实时同步，按业务域分成统一 Topic（如 bigdata\_ods\_customer）。
2. **Kafka → DWD：** Flink DataStream 清洗、关联，写入 StarRocks 明细宽表。
3. **DWD → DWS → ADS：** Flink 聚合统计，得到汇总表和应用层表。

| 层 | 表数 | 说明 |
| --- | --- | --- |
| ODS | 63 | 客户域 31 + 运维域 32，一张 RDS 表对应一张 ODS 表 |
| DWD | 20 | 明细宽表，一张通常由多张 ODS 表关联而来 |
| DWS | 17 | 按天或按维度的汇总 |
| ADS | 3 | 面向看板的应用层表 |
| 合计 | 103 | 这份清单只覆盖客户和运维域；VPP、设备、能源域的表在知识库 schema 里 |

**表名后缀的含义（\_si 有 schema 文档佐证，\_dd/\_di 是按命名惯例推断，面试前和数仓同学确认）：** \_si 表示实时增量（Flink Streaming），\_dd 表示按天，\_di 表示按天增量。例如 dws\_customer\_user\_register\_trend\_dd\_si 是按天汇总、实时更新的用户注册趋势表。

### 11.2 冷热分离

- **热数据：** StarRocks 里的表。以设备上报的 201 报文表 dwd\_common\_device\_201\_si 为例，只保留近 31 天。
- **冷数据：** AWS S3 Tables（Apache Iceberg 格式）里的归档副本，在 StarRocks 里通过外部目录访问，要写三段式全名 s3tables\_catalog.fwh\_bigdata.<表名>。
- **模型怎么知道查哪个：** 冷表在知识库里有单独的 schema 文件（s3\_table\_ 前缀），注意事项里写明“超过 30 天的历史数据请用归档表”。另外，validate\_sql 的库白名单里专门放行了 s3tables\_catalog。
- README 里写的是“1 年以前的数据是冷数据”，和 schema 文档的 31 天不一致。面试时以 schema 文档为准，或者只说“热表保留近期数据，历史归档到 Iceberg”。

### 11.3 跟 ChatBI 的关系（面试要能串起来）

- 数仓是实时的，所以 ChatBI 回答的是接近实时的数据。
- DWD 宽表已经把多表关联做好了，模型写 SQL 时基本不用多表 JOIN，准确率更高。这是“为什么不直接查业务库”的主要理由之一。另外两个理由是：分析查询不应该打到线上业务库；StarRocks 的列式存储适合聚合。
- 宽表的血缘（哪张 DWD 来自哪些 RDS 表）正是第九节权限映射的依据。

## 十二、配置、部署与运行

### 12.1 配置怎么组织

- 一个 config.yaml 里有 LOCAL、DEV、TEST、PROD 四套配置。运行时由环境变量 ENV\_RUN 选一套，默认 LOCAL；AgentCore 入口默认 DEV。
- config/settings.py 把配置读成常量（模型名、KB ID、DPS/QP 地址、StarRocks 连接、开关），启动时打印一遍关键配置，方便排查。
- 重要参数：
  - Agent 超时 60 秒，工具超时 30 秒。
  - StarRocks 连接池 5 个连接，每 3600 秒回收。
  - SQL 超时 30 秒，SQL 最多 1000 行。
  - DPS 超时 30 秒，QP 超时 60 秒。

### 12.2 模型调用的两种方式

| 环境 | 方式 | 模型 ID |
| --- | --- | --- |
| LOCAL | Anthropic 兼容的内部中转服务（ANTHROPIC\_BASE\_URL） | claude-sonnet-4-6 |
| DEV / TEST / PROD | AWS Bedrock，用 IAM Role 鉴权 | us.anthropic.claude-sonnet-4-6 |
| 领域路由（所有环境） | Bedrock Converse API，代码里写死 | us.anthropic.claude-sonnet-4-20250514 |

### 12.3 部署形态

- **AWS Bedrock AgentCore Runtime**：agentcore\_main.py 是入口，启动时把 ENV\_RUN、KB 配置等打印到 CloudWatch 做诊断。
- **FastAPI**：uvicorn 启动，端口 15000，用于本地开发或容器化部署。
- 仓库里没有 Dockerfile 或部署脚本，具体线上用哪种形态、怎么发布，面试前按实际情况补充。

### 12.4 可观测性

- utils/logger.py 是结构化日志：每条带 traceId、timestamp、level、service、env，并可以附加 questionId、userId 等字段。
- 关键节点都有日志：
  - 路由结果和置信度。
  - 检索条数和最高相关度。
  - DPS 允许和拒绝的表数、decisionId、耗时。
  - 校验通过或失败的原因。
  - QP 返回行数和耗时。
  - 降级时的 error 日志。
  - 整个请求的 TOTAL 耗时。
- SDK 的 ResultMessage 里有 total\_cost\_usd，每次请求的模型费用会打印出来。
- 首 token 耗时单独计算并打印。
- 前端点赞、点踩的反馈通过 /feedback（或 AgentCore 的 action=4）写进日志，目前只记录、没有入库分析。

### 12.5 测试

- 路由：用 few-shot 问题集批量跑 quick\_route\_to\_domain，生成 HTML 报告。
- 知识库：test\_kb\_retrieve.py、test\_kb\_direct.py 直接调 Bedrock 检索看命中。
- few-shot 回归：test\_all\_domains\_fewshot.py 等批量跑示例问题。
- 权限：test\_row\_policy.py 测行策略改写，test\_table\_mapping.py 测表映射，test\_dps\_integration.py 和 mock\_mcp\_server.py 做 DPS/QP 联调。

## 十三、关键数字与个人贡献

### 13.1 背下来的数字（都能在仓库里找到出处）

| 数字 | 含义 | 出处 |
| --- | --- | --- |
| 5 | 数据域：vpp、device、energy、customer、operation | schemas/intent.py |
| 0.95 / 0.90 / 0.85 / 0.5 | 路由四档置信度；低于 0.85 才调 LLM | services/domain\_router.py、sdk\_client.py |
| 116 / 524 | 知识库 schema 文件数 / few-shot 文件数（中英双份） | docs/ 下 metadata.json 统计 |
| Top 6、SEMANTIC | 每次检索返回条数、检索方式 | config.yaml KB\_CONFIG |
| 4 个工具 | DPS 模式工具链 kb\_retrieve → dps\_resolve → validate\_sql → qp\_query | tools/registry.py |
| 1000 行 / 30 秒 | SQL 行数上限 / SQL 超时 | config.yaml STARROCKS\_CONFIG |
| 200 行 | QueryProxy 单次最多返回行数 | tool\_descriptions.py 的 qp\_query 描述 |
| 60 秒 | Agent 超时；DPS 决策默认有效期 | config.yaml、dps\_resolve 描述 |
| 1 到 50 张 | dps\_resolve 一次可查的表数 | tools/dps\_resolve.py |
| 109 条 | StarRocks 到 RDS 的表映射 | utils/table\_mapping.py |
| 103 张 | FV2.0 数仓客户和运维域表数（ODS 63、DWD 20、DWS 17、ADS 3） | src/docs/FV2.0\_实时数仓表清单.md |
| 89/89 | operation 域中文问题关键词路由通过数（2026-10-20 报告） | test\_docs/test\_router\_report.html |

**没有的数字不要编。** 仓库里没有端到端 SQL 准确率、用户量、平均响应时间、单次成本的统计。如果你有线上数据（比如从日志的 TOTAL 耗时和 total\_cost\_usd 统计出来的），补进这张表。没有就说“还在试点阶段，用 few-shot 问题集做回归验证”。

### 13.2 谁做了什么（按 git 记录）

下表只反映这个仓库的提交记录，不包括仓库外的工作（如知识库上传、和 DPS 团队对接、线上部署）。你的提交作者名是 Q000589。

| 时间 | 作者 | 内容 |
| --- | --- | --- |
| 2026-12-03 | 你 | SQL 校验全面 fail-closed：CTE 作用域、敏感列语法树检查、策略合并报错 |
| 2026-11-25 | 你 | 引入 sqlglot 子查询改写、qp\_query 已校验 SQL 闸门、降级只限服务不可用 |
| 2026-11-11 | 你 | 接入 DPS + QueryProxy：dps\_resolve、qp\_query、MCP 客户端、表映射、工具链切换 |
| 2026-10-26 至 11-10 | 你 | 五域体系的系统提示词、工具描述、领域定义和路由规则重写 |
| 2026-10-19 | 你 | 本地中转模式（Anthropic 兼容接口，清空 AWS 变量） |
| 2026-10-26 至 11-09 | f000761 | 设备协议日志表 schema 和 glossary；路由优化（一次加了 75 行，很可能是第零轮强覆盖规则） |
| 2026-10-19 | Rufus | VPP 域 schema 和 few-shot |
| 2026-08-31 | R000518 | 工程初始化（项目骨架） |

### 13.3 面试时怎么讲个人贡献

按上表，你最能讲深的是三块。面试时不要说“整个项目都是我做的”，但可以说“项目骨架建好后，我负责了以下三块”。

1. **数据权限接入和 SQL 安全（主打）：** 从接入 DPS 到两次安全加固，完整经历了“正则拼接 → AST 改写 → fail-closed”的演进。这是最有深度、最能体现工程能力的部分。
2. **Prompt 和领域体系：** 把旧的 10 个细分领域（alarm、firmware、user 等）收敛成 5 个主题域，重写系统提示词和工具描述，并用旧域名映射保持兼容。
3. **本地开发体验：** 中转模式的环境变量坑。

如果你实际还做了仓库外的工作（比如写 few-shot、和数仓对接血缘、部署上线），补到这里。

## 十四、已知问题、取舍与改进方向

下面的问题是这次通读代码时发现的，按严重程度排序。面试被问“项目有什么不足、下一步做什么”时，挑第 1、3、6、7 条讲最有说服力。前两条是真实的安全问题，建议先在项目里修掉，再作为“我发现并修复了”来讲。

| # | 问题 | 影响 | 改进 |
| --- | --- | --- | --- |
| 1 | **工具读的上下文是模块级全局字典**（set\_bridge\_context 整个替换）。两个请求并发时，后到的会覆盖先到的。 | A 用户的工具可能拿到 B 用户的 loginToken 和 DPS 决策，即跨用户越权；已校验 SQL 也会串。 | 按会话隔离：用 {session\_id: ctx} 字典，或确认 SDK 工具回调是否继承 ContextVar 后只用 ContextVar；同时每个客户端同一时刻只服务一个请求。 |
| 2 | **配置文件里提交了明文密钥**：LOCAL 的中转 API Key、KB 的 AWS AK/SK，各环境的 StarRocks 密码。 | 泄露风险；若模型能用内置文件工具（第 9 条）会更危险。 | 轮换密钥，改用 Secrets Manager 或环境变量，从 git 历史里清除。 |
| 3 | **同一个领域的并发请求共用一个 ClaudeSDKClient**，锁只保护创建过程。 | 两个请求的 query 和 receive\_response 可能串流；一个客户端的对话历史是否按 session\_id 隔离，需要对照 SDK 文档确认。 | 改成真正的池：每个领域多个客户端，借出、归还，用完清上下文；或按请求新建。 |
| 4 | **知识库部分文件永远检索不到。** sql\_rule 的 domain 是 all，设备/能源日志 glossary 的 domain 是 chatbi\_device、chatbi\_energy，而检索过滤是 domain 等于路由结果。 | 通用 SQL 规范和 8 份日志术语白写了；另外 device、energy 域没有 few-shot。 | 过滤改成 domain IN (当前域, all)（Bedrock 支持 in/orAll），统一 glossary 的 domain 取值；补 device、energy few-shot。 |
| 5 | **启动预热的 key 不对。** 预热调用 get\_or\_create\_client() 不带参数，建的是 default:default，而真实请求用 sql\_query:vpp 这样的 key。 | 预热白做，每个领域的第一个请求仍然冷启动。 | 启动时按 5 个领域各预热一个 sql\_query:\<domain>。 |
| 6 | **系统提示词里的“当前时间”在客户端创建时固化**，客户端又长期复用。 | 请求不带 currentTime 时，“上周”“本月”会按旧日期算。 | 每次请求在用户消息里带服务端当前时间。 |
| 7 | **系统提示词的工作流程还是直连版**（kb\_retrieve → validate\_sql → execute\_sql），和工具描述里的 DPS 流程矛盾。 | 模型可能先走错路、多一轮工具调用，增加延迟和费用。 | 按 USE\_DPS\_QUERY\_PROXY 生成对应的流程文字。 |
| 8 | **路由的 LLM 只在完全没命中时触发**；是同步 boto3，阻塞事件循环；只能归到一个域。 | 关键词命中错了救不回；高并发下整体变慢；跨域问题检索不全。 | 调整阈值或用 LLM 复核 0.85 那档；run\_in\_executor；允许返回 Top 2 域。 |
| 9 | **allowed\_tools=\[\] 加 bypassPermissions，没有显式禁用 Claude Code 内置工具**（Bash、Read 等），而 cwd 就是放着 config.yaml 的 src/。 | 内置工具能否被调用要以所用 SDK 版本的行为为准（本机未装 SDK，未验证）。如果能，提示词注入可以读到密钥。 | 用 disallowed\_tools 或 SDK 的工具白名单只放行 mcp\_\_chatbi-agent\_\_\*。 |
| 10 | **顶层 WITH 被第一层安全检查拒掉**（第一个单词必须是 SELECT，实测返回 Got: WITH）。 | DPS 层精心实现的 CTE 作用域解析只对嵌套在子查询里的 WITH 生效；模型写 CTE 会先被拒一次。 | 第一层也改成 AST 判断：根节点是 Select、Union 或带 With 的 Select 即可。 |
| 11 | **LIMIT 用正则判断**：子查询里有 LIMIT 时外层不再补（实测 SELECT \* FROM (SELECT \* FROM t LIMIT 10) x 原样返回）。直连模式的 execute\_sql 只计算 truncated 标记，并不截断。 | 直连模式可能拉回大结果集。DPS 模式下 QP 有 200 行上限，影响小。 | 用 AST 给最外层加或压 LIMIT；fetchmany。 |
| 12 | **直连模式没有“已校验 SQL”闸门**，execute\_sql 执行模型传入的任意 SQL。 | 直连模式下安全完全依赖模型听话先调 validate\_sql；好在数据库账号是只读的。 | 复用 qp\_query 的闸门逻辑。 |
| 13 | **表映射手工维护，且不含 VPP 域。** | 新表要改代码；VPP 表靠 DPS 认识同名表。 | 从数仓血缘元数据自动生成。 |
| 14 | **没有端到端评测、没有多轮对话、反馈只记日志。** | 无法量化 SQL 准确率；用户无法追问“那上个月呢”。 | 用 few-shot 的标准 SQL 做结果集比对评测；按 conversationId 保留上下文；反馈入库做 bad case 分析。 |

### 14.1 设计上的取舍（被问“为什么这么做”时用）

- **为什么让模型自己调工具，而不是写死流水线？** 检索词、用哪几张表、报错后怎么改，都需要理解问题，写死做不到。但安全相关的顺序和检查不交给模型，而是用代码闸门保证。这是“灵活性给模型，底线给代码”。
- **为什么行过滤在 ChatBI 里做，而不是让 QueryProxy 做？** 这是接口分工决定的：QP 只执行和审计，不改写 SQL。所以 ChatBI 必须保证发给 QP 的就是改写过的 SQL，这就是闸门存在的原因。
- **为什么宁可误拒？** 数据权限出错的代价（客户数据泄露）远大于用户查不到数据的代价。误拒时模型会根据错误提示改写法，大多数情况能自己恢复。
- **为什么 PROD 禁止降级？** 降级后没有 DPS 审计，生产环境宁可不可用，也不能有不可追溯的查询。

## 十五、面试速记卡：20 个最常被追问的点

面试前快速过一遍。每条先说答案，展开时去对应章节找细节。

| # | 问题 | 一句话答案 | 章节 |
| --- | --- | --- | --- |
| 1 | 项目是做什么的 | 业务人员用自然语言查 StarRocks 实时数仓，Agent 找表、写 SQL、过权限和安全校验后执行，流式返回结论 | 一 |
| 2 | 整体流程 | 路由 → 取客户端 → kb\_retrieve → dps\_resolve → validate\_sql → qp\_query → SSE 输出 | 二 |
| 3 | 为什么用 Claude Agent SDK | 自带工具调用循环、流式事件和进程内 MCP Server，不用自己写 agent loop；可以跑在 Bedrock 上 | 四 |
| 4 | 工具怎么提供给模型 | @tool 装饰函数，create\_sdk\_mcp\_server 注册成进程内 MCP Server，按开关选工具链 | 四 |
| 5 | 流式输出怎么做 | include\_partial\_messages 拿 token 级事件；工具轮的文字丢弃，只推进度；工具之后的文字逐 token 推 | 二、四 |
| 6 | 客户端池怎么设计 | 按 scene:domain 缓存，每个 key 一把锁，检查子进程 returncode 自动重建 | 四 |
| 7 | 领域路由怎么做 | 关键词三轮（0.95/0.90/0.85），低于 0.85 调 LLM，取置信度高的 | 五 |
| 8 | 为什么先路由 | 缩小检索范围、缩短提示词，避免“成功率”这类词在多个域串表 | 五 |
| 9 | 知识库怎么建 | Bedrock KB + S3 Vectors；五类知识，一个单元一个文件，中英双份，metadata.json 做过滤 | 六 |
| 10 | 检索参数 | 语义检索、Top 6、按 business\_system + domain 过滤 | 六 |
| 11 | SQL 安全怎么保证 | 三层：正则基础检查、sqlglot 语法树合规检查、行策略改写；全部 fail-closed | 八 |
| 12 | 行策略怎么加 | 把受限表替换成 (SELECT \* FROM t WHERE 策略) AS 原别名，避开 AND/OR 优先级、多处引用、列名歧义 | 八 |
| 13 | 敏感列怎么处理 | 输出列里只允许包在 COUNT / COUNT(DISTINCT) 里；MAX/MIN/CONCAT 和 SELECT \* 都拒 | 八 |
| 14 | 模型不听话怎么办 | 已校验 SQL 闸门：qp\_query 只执行 validate\_sql 保存的那条，SQL 和 decisionId 都要对上 | 七 |
| 15 | DPS 表名对不上怎么办 | 按数仓血缘把 StarRocks 表映射到 RDS 表，权限按最严格原则合并回来 | 九 |
| 16 | DPS / QP 挂了怎么办 | 只有网络错误和 5xx 才降级直连，且执行的仍是改写过的 SQL；PROD 禁止降级 | 七 |
| 17 | 为什么查数仓不查业务库 | 宽表已关联好、SQL 简单准确；不压线上库；列式存储适合聚合 | 十一 |
| 18 | 历史数据怎么查 | 热表保留近期，历史在 S3 Tables（Iceberg），用 s3tables\_catalog 三段式名字查 | 十一 |
| 19 | 项目最大的问题 | 全局上下文在并发下会串用户、客户端共享、部分知识因 domain 取值不对检索不到、没有端到端评测 | 十四 |
| 20 | 你做了什么 | DPS 权限接入和 SQL 安全（从字符串拼接到 AST + fail-closed）、五域提示词和路由重构、本地中转模式 | 十三 |
