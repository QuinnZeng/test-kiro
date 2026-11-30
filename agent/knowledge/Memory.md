# Memory

# Memory 概述

## 为什么需要Memory

大多数的大模型应用程序都会有一个会话接口，允许我们进行多伦的对话，并有一定的上下文记忆能力。

但实际上，模型本身不会记忆任何上下文的，只能依靠用户本身的的输入取产生输出。

如何实现记忆功能？

需要额外的模块取保存我们的模型对话的上下文信息。然后在下一次请求时，把所有的历史信息都输入给模型，让模型输出最终的结果。

在LangChain 中，提供这个功能的模块就成为Memory（记忆），用于存储用户和模型交互的历史信息。

## Memory 的设计理念

Memory 的工作流程：

```python
1. 输入问题：({"question": ...})
        ↓
2. 读取历史消息：从 Memory 中 READ 历史消息 ({"past_messages": [...]})
        ↓
3. 构建提示（Prompt）：读取到的历史消息和当前问题会被合并，构建一个新的 Prompt
        ↓
4. 模型处理：构建好的提示会被传递给语言模型进行处理，语言模型根据提示生成一个输出
        ↓
5. 解析输出：输出解析器通过正则表达式 regex("Answer: (.*)") 来解析，返回一个回答 ({"answer": ...}) 给用户
        ↓
6. 得到回复并写入 Memory：新生成的回答会与当前的问题一起写入 Memory，更新对话历史
```
> **问题：**一个链如果接入了Memory 模块，其会与Memory 模块交互几次呢？

> 链内部会与 Memory 模块进行两次交互：读取和写入

| 交互时机 | 操作 |
| --- | --- |
| 收到用户输入时 | 从记忆组件中查询相关历史信息，拼接历史信息和用户的输入到提示词中传给 LLM |
| 返回响应之前 | 自动把 LLM 返回的内容写入到记忆组件，用于下次查询 |

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/meonar5R4wENJqXx/img/281576b5-9cf8-4323-ab95-23da1765a730.png)

# Memory 模块的使用

## Memory 模块的设计思路

| 层次 | 方式 | 说明 |
| --- | --- | --- |
| 层次1 | 最直接的方式 | 保留一个聊天消息列表 |
| 层次2 | 简单的新思路 | 只返回最近交互的K条信息 |
| 层次3 | 稍微复杂一点的 | 返回过去 k 条消息的简洁摘要 |
| 层次4 | 更复杂 | 从存储的消息中提取实体，并仅返回有关当前运行中引用的实体的消息 |

> LangChain的设计：LangChain构建了一些可以直接使用的Memory 工具，用于存储联调消息的一系列集成。

## ChatMessageHistory（基础）

ChatMessageHistory 是一个用于存储和管理对话消息的基础类，它直接操作消息对象（如HumanMessage、AIMessage等）是其他记忆组件的底层存储工具。

**特点**

*   纯粹是消息对象的“存储器”，与记忆策略（如缓冲、窗口、摘要等）无关
    
*   不涉及消息的格式化（如转换成文本字符转）
    

## ConversationBufferMemory

ConversationBufferMemory是一个基础的对话记忆组件，专门用于按原始顺序存储完整的对话历史。

使用场景：对话轮次较少，依赖完整上下文的场景（如简单的聊天机器）

| 特点 | 说明 |
| --- | --- |
| 完整存储 | 完整存储对话历史 |
| 简单 | 无裁剪、无压缩 |
| 集成性 | 与Chain/Models无缝集成 |
| 返回格式 | 支持两种返回格式（通过rerurn\_message 参数控制） |

返回格式

| return\_messages | 返回类型 |
| --- | --- |
| False（默认） | 返回拼接的纯文本字符串 |
| True | 返回消息对象列表（List\[BaseMessage\]） |

PromptTemplate 与ChatPromptTemplate的区别

| 特性 | 普通PromptTemplate | ChatPromptTemplate |
| --- | --- | --- |
| 历史存储时机 | 仅执行后存储 | 执行前存储用户输入+执行后存储输出 |
| 首次调用显示 | 仅显示问题 | 显示完整问答对 |
| 内部消息类型 | 拼接字符串 | List\[BaseMessage\] |

## ConversationChain

ConversationChain实际上是对ConversationBufferMemory和 LLMChain 进行了封装，并提供了一个默认格式的提示词模板，从而简化了初始化ConversationBufferMemory的步骤。

## ConversationBufferWindowMemory

我们知道ConversationBufferMemory能够无限的将历史对话信息填充到History 中，从而给大模型提供上下文的背景，但这会导致内存量十分大，并且消耗的token是非常多的，此外，每个大模型都存在最大输入的Token限制。

过久远的对话数据往往并不能对当前轮次的问答提供有效的信息，LangChain给出的解决方式是：ConversationBufferMemory模块。

该记忆类会保存一段时间内对话交互的列表，仅使用最近 k 个交互。这样就使缓存区不会变得太大。

特点

| 特点 | 说明 |
| --- | --- |
| 窗口控制 | 适合长对话场景 |
| 集成性 | 与Chain/Models 无缝集成 |
| 返回格式 | 支持两种返回格式 |

## 其他 Memory 模块

### ConversationTokenBufferMemory

ConversationTokenBufferMemory是LangChain中一种基于Token数量控制的对话记忆机制。如果字符数量超出指定数目，它会切掉这个对话的早期部分，以保留与最近的交流相对应的字符数量。

特点

| 特点 | 说明 |
| --- | --- |
| Token精准控制 | 基于Token数量而非对话轮次 |
| 原始对话保留 | 保留原始对话内容 |

### ConversationSummaryBufferMemory

ConversationSummaryBufferMemory是LangChain中一种混合型记忆机制，它结合了ConversationBufferMemory（完整对话记录）和ConversationSummaryMemory（摘要记忆）的有点，在保留最近对话原始记录的同事，对较早的对话内容进行智能摘要。

特点

| 特点 | 说明 |
| --- | --- |
| 保留最近N条原始对话 | 确保最新交互的完整上下文 |
| 摘要较早历史 | 对超出缓冲区的就对话进行压缩，避免信息过载 |
| 平衡细节与效率 | 既不会丢失关机细节，又能处理长对话 |

### ConversationEntityMemory

ConversationEntityMemory是一种基于实体的对话记忆机制，它能够智能地识别、存储和利用对话中出现的实体信息（如人名、地点、产品等）及其属性/关系，并结构化存储，使AI具备更强的上下文理解和记忆能力。

好处：解决信息过载问题

*   长对话中大量冗余信息会干扰关键事实记忆
    
*   通过对实体摘要，可以压缩非重要细节（如删除寒暄、保留价格/时间等硬性事实）
    

对比：ConversationSummaryMemory 和 ConversationEntityMemory

| 维度 | ConversationSummaryMemory | ConversationEntityMemory |
| --- | --- | --- |
| 存储形式 | 自然语言文本（一段话） | 结构化字典（键值对） |
| 下游如何利用信息 | 需大模型"读懂"摘要文本 | 无需依赖模型的"阅读理解能力"，直接通过字段名查询 |
| 防错可靠性 | 低（依赖大模型的注意力） | 高（通过代码强制检查） |

### ConversationKGMemory

ConversationKGMemory是一种基于知识图谱（Knowledge Graph）的对话记忆模块，它比ConversationEntityMemory更进一步，不仅能识别和存储实体，还能捕捉实体之间的复杂关系，形成结构化的知识网络。

特点

| 特点 | 说明 |
| --- | --- |
| 知识图谱结构 | 将对话内容转化为（头实体、关系、尾实体）的三元组形式 |
| 动态关系推理 | 支持实体间关系推理 |

### VectorStoreRetrieverMemory

VectorStoreRetrieverMemory是一种基于向量检索的先进记忆机制，它将对话历史存储在向量数据库中，通过语义相似度检索相关信息，而非传统的线性记忆方式。每次调用时，就会查找与该记忆关联最高的 k 个文档。

适用场景：这种记忆特别适合需要长期记忆和语义理解的复杂对话系统

## 知识点总结

Memory 模块类型对比

| Memory 类型 | 存储方式 | 适用场景 |
| --- | --- | --- |
| ChatMessageHistory | 完整消息列表 | 基础存储 |
| ConversationBufferMemory | 完整对话历史 | 短对话、依赖完整上下文 |
| ConversationBufferWindowMemory | 最近 K 轮对话 | 长对话、只需近期上下文 |
| ConversationTokenBufferMemory | 基于 Token 数量 | 精确控制 Token 用量 |
| ConversationSummaryMemory | 摘要形式 | 长对话、需要核心信息 |
| ConversationSummaryBufferMemory | 混合（摘要+原始） | 平衡细节与效率 |
| ConversationEntityMemory | 实体结构化存储 | 需要实体识别和关系 |
| ConversationKGMemory | 知识图谱三元组 | 复杂实体关系推理 |
| VectorStoreRetrieverMemory | 向量数据库 | 语义相似度检索 |

# Memory 工作流程图

```python
┌─────────────────────────────────────────────────────────────┐
│                    Memory 工作流程                           │
│                                                             │
│  ┌─────────┐                         ┌─────────┐            │
│  │  用户   │ ─── 输入问题 ──────────▶│  Chain  │            │
│  └─────────┘                         └────┬────┘            │
│                                           │                 │
│                                           ▼                 │
│                                    ┌─────────────┐          │
│                             ┌───── │   Memory    │ ◀────┐  │
│                             │      │   (读取)    │       │  │
│                             │      └─────────────┘       │  │
│                             │                            │  │
│                             ▼                            │  │
│                      ┌─────────────┐                     │  │
│                      │  构建 Prompt │                    │  │
│                      │ (历史+问题)  │                    │  │
│                      └──────┬──────┘                    │  │
│                             │                           │  │
│                             ▼                           │  │
│                      ┌─────────────┐                    │  │
│                      │    LLM      │                    │  │
│                      │   (推理)    │                    │  │
│                      └──────┬──────┘                    │  │
│                             │                           │  │
│                             ▼                           │  │
│                      ┌─────────────┐                    │  │
│                      │  输出解析    │                    │  │
│                      └──────┬──────┘                    │  │
│                             │                           │  │
│                             ▼                           │  │
│  ┌─────────┐         ┌─────────────┐                    │  │
│  │  用户   │ ◀────── │   回复      │ ──── 写入 ─────────┘  │
│  └─────────┘         └─────────────┘                       │
└─────────────────────────────────────────────────────────────┘
```