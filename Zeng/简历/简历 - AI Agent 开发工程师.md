# 简历 - AI Agent 开发工程师

## 个人信息

**Quinn Zeng** · 求职意向：AI Agent 开发工程师（LLM 应用 / NL2SQL / 数据智能）

电话：【待填】 · 邮箱：【待填】 · 所在城市：【待填】 · 工作年限：【待填】年

**个人概述**：有大数据背景的 Agent 开发工程师，交付过两个上线的企业级智能问数 Agent（ChatBI、VPP Dashboard Agent）。熟悉 Claude Agent SDK、MCP、RAG 与 NL2SQL，重点在 Agent 的工程化：安全与权限用代码兜底、确定性逻辑不交给模型、用评测驱动迭代。

## 专业技能

- **Agent 框架**：熟练使用 Claude Agent SDK（ClaudeSDKClient、@tool、PreToolUse / PostToolUse Hooks、流式事件、会话管理）；用过 LangChain / LangGraph 多 Agent，主导过向单 Agent 架构的迁移；理解 Tool / Skill / SubAgent 的选型取舍。
- **MCP 与工具设计**：进程内 MCP Server、远程 HTTP MCP 服务接入；工具按场景动态注册；工具间用前置条件互相约束，错误信息写成“发生了什么 + 下一步做什么”，让模型自我修正。
- **RAG**：AWS Bedrock Knowledge Base、S3 Vectors、Cohere Rerank；知识分类型建模、metadata 过滤、按知识单元切分、中英双语文档；了解混合检索、Query Rewrite 与 Hit@K 评估。
- **NL2SQL**：Schema Linking、业务术语表与 Few-shot 设计、领域路由；用 sqlglot AST 做 SQL 安全校验、行级权限注入与敏感列控制；执行准确率评估。
- **Prompt 与上下文工程**：模块化 System Prompt 拼装、按域注入指导、工具结果截断压缩、三种 Schema 注入模式（full / hybrid / retrieval）。
- **工程与部署**：Python（asyncio、FastAPI、SSE、aiomysql、httpx、pytest + hypothesis）；AWS Bedrock、Bedrock AgentCore Runtime、Bedrock Guardrail；Langfuse / LangSmith（OpenTelemetry）可观测；主备模型自动切换。
- **数据背景**：Flink、Spark、Kafka、StarRocks、Iceberg，熟悉数仓分层与指标口径，能从数据层保障 Agent 的取数准确率。
- **AI 编程**：日常使用 Claude Code 与 Kiro；编写过生产用 Claude Code Skill。

## 工作经历

**FranklinWH（户用储能）· 大数据 / AI Agent 开发工程师** · 【起止时间】

- 负责 VPP Dashboard 智能助手：将 V2 LangGraph 多 Agent 架构迁移为 Claude Agent SDK 单 Agent 架构，并部署到 AWS Bedrock AgentCore 生产环境。
- 参与公司 ChatBI 智能问数平台：覆盖 VPP、设备、能源、客户、运营 5 个数据域，接入公司 DPS 权限服务与 QueryProxy 审计。
- 同时负责实时数仓开发（Flink + StarRocks），为 Agent 提供口径一致的 DWS / ADS 汇总表。

【如有其他公司经历，按“公司 · 职位 · 时间 + 2–3 条职责”的格式补在这里】

## 项目经历

### VPP Dashboard 智能分析 Agent · 核心开发

**技术栈**：Claude Agent SDK / 进程内 MCP / Hooks / Bedrock Knowledge Base + Cohere Rerank / sqlglot / StarRocks / FastAPI + SSE / Bedrock AgentCore / Langfuse

**项目描述**：面向 VPP 运营人员的 NL2SQL 分析 Agent。用户用自然语言提问（如“各州设备注册分布”），系统生成并校验 StarRocks SQL、按用户权限过滤、执行后自动出 ECharts 图表，并流式返回结论。首字 < 2s，端到端 5–10s，图表渲染 < 100ms。

**主要工作与成果**：

- **架构迁移**：将 V2 LangGraph（Controller Agent 显式路由到 KB / Query 子 Agent）迁移为 Claude Agent SDK 单 Agent 隐式路由；中间件改为 PreToolUse / PostToolUse Hooks，工具改为进程内 MCP，单次工具调用开销从约 100ms 降至 < 1ms。
- **四层 SQL 防护**：Prompt 约束 → validate_sql（只读、库白名单、自动 LIMIT、注入特征检测）→ 执行前 Hook 独立二次校验 → 只读账号。拦截原因回喂模型自动修正，而不是报错给用户。
- **行级权限**：在 PreToolUse Hook 中用 sqlglot AST 向每个 SELECT（含子查询、JOIN、CTE）注入权限条件；设计“子集保留 / 部分重叠取交集 / 完全越权拒绝”策略，异常一律 fail-closed；用 hypothesis 属性测试覆盖边界。权限逻辑与模型完全解耦，Prompt 注入也绕不过。
- **图表稳定性**：独立出图工具常被模型跳过，改为在 execute_sql 内规则渲染，有数据必出图、零额外 token；用 bridge context 解决 ContextVar 无法跨 SDK I/O 线程传递的问题。
- **上下文与口径**：设计 full / hybrid / retrieval 三种可配 Schema 模式，生产采用知识库检索 + Rerank；大结果截断为 50 行回喂模型。从业务方用例逐个分析 bad case，沉淀为 Prompt 规则和 Few-shot。
- **生产化**：SSE 四类事件协议（thinking / token / artifact / done），过滤工具轮中间文字；主备模型在限流、过载、超时时自动切换；FastAPI + AgentCore 双入口共用核心流程；Langfuse + OTel 链路追踪。

### ChatBI 智能问数平台 · 核心开发

**技术栈**：FastAPI / Claude Agent SDK（Claude Sonnet，Bedrock）/ MCP / Bedrock Knowledge Base（S3 Vectors）/ sqlglot / DPS + QueryProxy / StarRocks

**项目描述**：服务 FleetView 业务系统的企业级问数 Agent，业务人员用中英文提问，系统自动路由数据域、检索知识库、生成并校验 SQL，在权限范围内查询数仓并流式返回结论。工具链为 kb_retrieve → dps_resolve → validate_sql → qp_query。

**主要工作与成果**：

- **混合领域路由**：“强覆盖 → 多词组合 → 单词”三层关键词规则（0.95 / 0.90 / 0.85），未命中时调 LLM 分类，并有两层降级；为每个误路由 case 加规则并建立路由回归测试，多数请求无需调用 LLM。
- **知识库体系**：从“整份 CSV 堆文档”改为 6 种 knowledge_type（schema / glossary / fewshot / query_pattern / sql_rule / doc），一个知识单元一个文件，带 metadata 按域过滤；覆盖约 60 张表、约 260 条 Few-shot（中英双语）。
- **权限与安全加固**：接入 DPS 表 / 行 / 列级权限，维护数仓表→RDS 表血缘映射并按最严格原则合并；行策略用子查询包裹改写，规避 OR 优先级与注入问题。审查并整改 7 类 fail-open 问题（未知算子放行、CTE 同名绕过、敏感列聚合泄露等）。
- **工具门禁**：qp_query 只执行校验通过并保存在上下文中的 SQL，比对 SQL 与 decisionId，每次查询留审计；生产关闭直连降级，宁可不可用也不绕过审计。
- **性能与体验**：按 scene:domain 的客户端池 + 启动预热 + 子进程存活检测；SSE 推送思考步骤；异步连接池与 30s 查询超时。
- **评测体系**：路由准确率、检索 Hit@K、端到端执行准确率三层评估；/feedback 差评回流到 glossary 与 Few-shot。

### Flink 数仓作业生成 Skill（Claude Code）· 独立开发

- 将团队实时数仓开发规范封装为 Claude Code Skill：输入 SQL，生成 Flink 1.20 DataStream 作业、StarRocks Bean 与 Stream Load Sink。
- 采用渐进式披露组织 Skill（SKILL.md + references + assets 模板 + 生成脚本），内置分层规范、类型映射与 Join 策略，遇到 JOIN 时先与用户确认广播流或维表查询方案。

## 教育背景

**【学校】 · 【专业】 · 【学历】** · 【起止时间】

## 自我评价

- 把模型当作概率性组件来工程化：需要推理的交给模型，必须发生的（安全、权限、出图）交给代码；安全边界在代码里，不在 Prompt 里。
- 从 bad case 出发迭代：每条 Prompt 规则、路由规则都对应一个真实问题，并配回归测试。
- 数据 + AI 复合背景：懂数仓口径与查询性能，能从数据层和 Agent 层两端提升 NL2SQL 准确率。

---

**投递前核对（导出前删除本段）**

- [ ] 填写所有【】占位：联系方式、工作年限、起止时间、教育背景；确认职位名称
- [ ] 核对 ChatBI 中你亲自负责的部分，删掉不是你做的条目
- [ ] 补充效果数字：路由准确率、检索 Hit@K、端到端执行准确率、日活用户或查询量（没有就不写，不编数字）
- [ ] 考虑是否加一条精简的“VPP 实时数仓”项目，突出数据背景
