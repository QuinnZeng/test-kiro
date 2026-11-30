# Tool

# Tools 概述

## 什么是tools

Tools用于扩展大预言模型（LLM）的能力，使其能够与外部系统、API或自定义函数交互，从而完成仅靠文本生成无法实现的任务。

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/NpQlK57gPYkXBqDv/img/3dd81574-d886-448f-a878-9c75d8a88fd3.png)

核心定位：

*   借助工具，AI应用才能从“认识世界“走向“改变世界”
    
*   Tools是Agent、Chain或LLM可以用来与世界互动的接口
    
*   本质上是封装了特定功能的可调用模块
    

Tools特点

| 特点 | 说明 |
| --- | --- |
| 增强 LLM 功能 | 让 LLM 突破纯文本生成的限制，执行实际操作（如调用搜索引擎、查询数据库、运行代码等） |
| 支持智能决策 | 在 Agent 工作流中，LLM 根据用户输入动态选择最合适的 Tool 完成任务 |
| 模块化设计 | 每个 Tool 专注一个功能，便于复用和组合（例如：搜索工具 + 计算工具 + 天气查询工具） |

## Tool的四个要素

| 要素 | 类型 | 说明 |
| --- | --- | --- |
| `name` | str | **必选**，工具的名称，在提供给 LLM 或 Agent 的工具集中必须是唯一的 |
| `description` | str | **可选但建议**，工具的功能描述，LLM 或 Agent 将使用此描述作为上下文来决定是否使用该工具 |
| `args_schema` | Pydantic BaseModel | **可选但建议**，工具输入的 JSON 模式，可用于提供更多信息（如 few-shot 示例）或验证预期参数 |
| `return_direct` | boolean | 仅对 Agent 相关，当为 True 时，调用工具后 Agent 将停止并将结果直接返回给用户 |

Tool的工作流程

```python
步骤1：将 name、description 和 JSON 模式作为上下文提供给 LLM
    ↓
步骤2：LLM 根据提示词推断出需要调用哪些工具，并提供具体的调用参数信息
    ↓
步骤3：用户需要根据返回的工具调用信息，自行触发相关工具的回调
```
> 注意：如果工具具有精心选择的名称、描述和JSON模式，则模型的性能将更好。通过Agent可以让工具的调用动作被自主接管。

# 自定义工具

## 两种自定义方式

| 方式 | 说明 | 特点 |
| --- | --- | --- |
| `@tool` 装饰器 | 自定义工具的最简单方式 | 默认使用函数名称作为工具名称，使用函数的文档字符串作为工具描述 |
| `StructuredTool.from_function()` | 类方法创建 | 提供更多配置选项，支持同步/异步实现的规范 |

## 方式一：@tool装饰器

```python
from langchain.tools import tool

@tool
def add_number(a: int, b: int) -> int:
    """两个整数相加"""
    return a + b

# 查看工具属性
print(f"name = {add_number.name}")              # add_number
print(f"description = {add_number.description}")  # 两个整数相加
print(f"args = {add_number.args}")               # {'a': {'title': 'A', 'type': 'integer'}, ...}
print(f"return_direct = {add_number.return_direct}")  # False

# 调用工具
res = add_number.invoke({"a": 10, "b": 20})
print(res)  # 30
```

输出

```python
name = add_number
description = 两个整数相加
args = {'a': {'title': 'A', 'type': 'integer'}, 'b': {'title': 'B', 'type': 'integer'}}
return_direct = False
30
```

## 方式而：StructuredTool.from\_function()

```python
from langchain_core.tools import StructuredTool

def search_function(query: str):
    return "LangChain"

search1 = StructuredTool.from_function(
    func=search_function,
    name="Search",
    description="useful for when you need to answer questions about current events"
)

print(f"name = {search1.name}")           # Search
print(f"description = {search1.description}")
print(f"args = {search1.args}")           # {'query': {'title': 'Query', 'type': 'string'}}

search1.invoke("hello")  # 'LangChain'
```

输出

```python
name = Search
description = useful for when you need to answer questions about current events
args = {'query': {'title': 'Query', 'type': 'string'}}
'LangChain'
```

完整配置示例

```python
from langchain_core.tools import StructuredTool
from pydantic import Field, BaseModel

class FieldInfo(BaseModel):
    query: str = Field(description="要检索的关键词")

def search_function(query: str):
    return "LangChain"

search1 = StructuredTool.from_function(
    func=search_function,
    name="Search",
    description="useful for when you need to answer questions about current events",
    args_schema=FieldInfo,
    return_direct=True,
)
```

return\_direct 参数详解

| return\_direct 值 | 行为 |
| --- | --- |
| `False`（默认） | 工具执行结果会返回给 Agent，让 Agent 决定下一步操作 |
| `True` | 中断 Agent 循环，直接结束流程，将结果返回给用户 |

# 核心概念

## tool与agent关系

```python
┌─────────────────────────────────────────────────────────────┐
│                         Agent                               │
│  ┌─────────┐    ┌─────────┐    ┌─────────┐                  │
│  │  LLM    │───▶│ 决策    │───▶│ 执行    │                 │
│  │ (大脑)  │    │ (推理)  │    │ (行动)  │                   │
│  └─────────┘    └─────────┘    └────┬────┘                  │
│                                      │                      │
│                                      ▼                      │
│  ┌─────────────────────────────────────────────────────┐    │
│  │                    Tools 工具集                     │    │
│  │  ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐  ┌─────┐        │    │
│  │  │搜索 │  │计算 │  │文件 │  │数据库│  │API  │        │    │
│  │  └─────┘  └─────┘  └─────┘  └─────┘  └─────┘        │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

## 自定义工具方式对比

| 特性 | @tool 装饰器 | StructuredTool.from\_function() |
| --- | --- | --- |
| 代码量 | 少 | 较多 |
| 配置灵活性 | 一般 | 高 |
| 异步支持 | 有限 | 完整 |
| 适用场景 | 简单工具 | 复杂工具、需要详细配置 |