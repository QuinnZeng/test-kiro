# Prompt

1.  **提示词模板（Prompt Template）**
    

## 为什么推荐提示词模板？

| 对比项 | 字符串拼接 | 提示词模板 |
| --- | --- | --- |
| 可读性 | 差（变量多时混乱） | 清洗（变量占位） |
| 维护性 | 查（修改容易出错） | 易维护、可复用 |
| 变量校验 | 无 | 自动校验 |
| 复杂场景 | 难以支持 | 支持（对话/RAG/Agent） |
| 生态集成 | 无 | 与LangChain无缝集成 |
| 调试追踪 | 困难 | 便于调试与日志追踪 |

## 提示词机制演进

| 时代 | 模型接口 | Prompt工具 | 输入/输出格式 |
| --- | --- | --- | --- |
| 旧时代 | LLM | PromptTemplate | 纯文本字符串 |
| 新时代 | ChatModel | ChatPromptTemplate | 消息列表 |

PromptTemplate **vs** ChatPromptTemplate：

| 特性 | PromptTemplate | ChatPromptTemplate |
| --- | --- | --- |
| 输出格式 | 纯文本字符串 | 消息列表 |
| 角色支持 | ❌ 无 | ✅ system/user/assistant |
| 对话历史 | ❌不支持 | ✅支持 |
| 适用场景 | 简单提示 | 聊天、对话、多轮交互 |