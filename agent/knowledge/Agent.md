# Agent

# 理解Agents

## 什么是Agent

Agent（智能体）是一个通过动态协调大语言模型（LLM）和工具（Tools）来完成复杂任务的智能系统。

## Agent与Chain的区别

| 特性 | Chain（链） | Agent（智能体） |
| --- | --- | --- |
| 执行方式 | 硬编码的、固定流程的"线性流水线" | 采用 LLM 作为推理引擎，具备自主决策能力 |
| 灵活性 | 预定义的执行顺序 | 动态决定任务拆解、工具选择和执行顺序 |
| 形象比喻 | 流水线机器人 | 拥有大脑的机器工人 |

## Agent的核心能力/组件

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/Q35O85pBKV8QLl9V/img/1246a66d-a9ac-4f63-b24b-ac2ef67c5482.png)

| 组件 | 说明 |
| --- | --- |
| 大模型（LLM） | 作为大脑，提供推理、规划和知识理解能力 |
| 记忆（Memory） | 具备短期记忆（上下文）和长期记忆（向量存储），支持快速知识检索 |
| 工具（Tools） | 调用外部工具（如API、数据库）的执行单元 |
| 规划（Planning） | 任务分解、反思与自省框架实现复杂任务处理 |
| 行动（Action） | 实际执行决策的能力 |

> 为什么要调用第三方工具？

> 因为大模型虽然非常强大，但也具备一定的局限性：

*   不能回答实时信息
    
*   处理复杂数学逻辑问题仍然非常初级
    

> 因此可以借助第三方工具来辅助大模型的应用

## Agents 模块的关键组件

### 工具

LangChain 提供了广泛的入门工具，也支持自定义工具。

使用步骤：

1.  Agent接收任务后，通过大模型推理选择合适的工具处理任务。
    
2.  一旦选定，LangChain将任务输入传递给该工具，工具处理输入生成输出。
    
3.  输出经过大模型推理，可用于其他工具的输入或作为最终结果返回给用户
    

### 工具集 Toolkots

在构建Agent时，通常提供给LLM 的工具不仅仅只有一两个，而是一组可供选择的工具集（Tool 列表），这样可以让LLM在完成任务时有更多的选择。

### 智能体/代理Agent

智能体、代理Agent可以协助我们做出决策，调用响应的API。底层的实现方式是通过LLM决定下一步执行什么动作。

### 代理执行器 AgentExecutor

AgentExecutor 本质上是一个代理运行时，复杂协助智能体的决策和实际的工具执行

注意：AgentExecutor 是一个很好的起点，但是当你开始拥有更多定制化的代理时，他就不够灵活了，为了解决这个问题，LangChain构建了LangGraph，使其成为这种灵活、高度可控的运行时。

# Agent 的类型

Agent 的核心类型有两种

## Function Call 模式

特点

*   基于结构化函数调用
    
*   直接生成工具调用参数
    
*   效率更高，适合工具明确的场景
    

工作流程示例

```python
第1步：找到Search工具：{"tool": "Search", "args": {"query": "LangChain最新版本"}}
第2步：执行Search工具
```

## ReAct 模式

**特点**

*   基于文本推理的链式思考（Reasoning + Acting）
    
*   具备反思和自我纠错能力
    
*   通过自然语言描述决策过程
    
*   适合需要明确推理步骤的场景（如智能客服、问答系统、任务执行等）
    

**ReAct 核心概念：**

*   推理（Reasoning）：分析当前状态，决定下一步行动
    
*   行动（Acting）：调用工具并返回结果
    

典型 AgentType：

```python
# 第1种：零样本推理（可以在没有预先训练的情况下尝试解决新的问题）
AgentType.ZERO_SHOT_REACT_DESCRIPTION

# 第2种：无记忆对话
AgentType.STRUCTURED_CHAT_ZERO_SHOT_REACT_DESCRIPTION

# 第3种：带记忆对话
AgentType.CONVERSATIONAL_REACT_DESCRIPTION
```

工作流程示例

```python
问题：我想要查询xxx
    ↓
思考：我需要先搜索最新信息 → 行动：调用Search工具 → 观察：获得3个结果
    ↓
思考：需要抓取第一个链接 → 行动：调用scrape_website工具 → 观察：获得工具结果
    ↓
最后：获取结果
```

## 两种模式对比

| 特性 | Function Call 模式 | ReAct 模式 |
| --- | --- | --- |
| 底层机制 | 结构化函数调用 | 自然语言推理 |
| 输出格式 | JSON/结构化数据 | 自由文本 |
| 适合场景 | 需要高效工具调用 | 需要解释决策过程 |
| 典型延迟 | 较低（直接参数化调用） | 较高（需生成完整文本） |
| LLM 要求 | 需支持函数调用（如 gpt-4） | 通用模型即可 |

# Agent 中工具的使用

```python
# 获取 Agent 的实例
agent = create_react_agent(
    llm=llm,
    prompt=prompt_template,
    tools=[search_tool]
)

# 获取 AgentExecutor 的实例
agent_executor = AgentExecutor(
    agent=agent,
    tools=[search_tool],
    verbose=True,
    handle_parsing_errors=True,
    max_iterations=6  # 可选：限制最大迭代次数，防止无限循环
)
```

## handle\_parsing\_errors 参数详解

作用：用于控制Agent 在解析工具调用或输出时发生错误的容错行为

**handle\_parsing\_errors = True 的作用：**

*   自动捕获错误并修复：当解析失败时，Agent 不会直接崩溃，而是将错误信息传递给LLM ，让 LLM 自行修正并重试
    
*   降级处理：如果重试后仍然失败，Agent 会返回一个友好的错误消息，而不是抛出异常
    

| 场景 | **handle\_parsing\_errors = True** | **handle\_parsing\_errors = False** |
| --- | --- | --- |
| 解析成功 | 正常执行 | 正常执行 |
| 解析失败 | 自动修复或降级响应 | 直接抛出异常 |
| 使用场景 | 生产环境 | 开发调试（快速发现问题） |