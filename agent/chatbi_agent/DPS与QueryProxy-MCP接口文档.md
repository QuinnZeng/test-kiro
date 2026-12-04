# DPS / Query Proxy MCP 接口文档

本文说明如何通过 **MCP（Model Context Protocol）** 调用两个服务的核心接口，供 Agent（如 ChatBI）直接把它们作为工具使用。

| 服务 | MCP 工具 | 对应的 REST 接口 | 作用 |
|---|---|---|---|
| dps-service | `dps_resolve` | `POST /dps/v1/permissions/resolve` | 解析当前用户对一批业务表的数据权限 |
| query-proxy | `qp_query` | `POST /qp/v1/query` | 用只读账号执行 SQL 并返回结果 |

MCP 工具和 REST 接口**共用同一套业务逻辑**，请求参数、错误码、返回内容完全一致，只是调用方式不同。

---

## 1. 调用流程

Agent 查询数据的标准顺序是**先解析权限，再执行 SQL**：

```
1. dps_resolve(clientId, resources=[要查的表...])
      → 得到 decisionId、允许的表（allowed）、被拒绝的表（denied）、
        每张允许的表的行策略（rowPolicy）和敏感列（sensitiveColumns）
2. Agent 只使用 allowed 里的表，按 rowPolicy 给 SQL 加上行过滤条件，
   不返回 sensitiveColumns 里的明文列
3. qp_query(clientId, decisionId, sql)
      → 得到查询结果（最多 200 行）
```

注意：

- `qp_query` **不做权限判定，也不会解析或改写 SQL**，权限完全靠调用方在第 2 步自觉落实。
- `decisionId` 有有效期（默认 60 秒，见 `dps.decision.ttl-seconds`），过期后再用于查询，会在审计里被标记为 `EXPIRED_DECISION`，但不会被拦截。过期后建议重新调用 `dps_resolve`。

---

## 2. 连接方式

| 项目 | 说明 |
|---|---|
| 协议 | MCP **Streamable HTTP**，无状态，只返回 JSON，不使用 SSE |
| 端点 | `POST /mcp`（两个服务各自提供，路径相同） |
| 默认地址 | dps-service：`http://<host>:8080/mcp`；query-proxy：`http://<host>:8080/mcp`（端口以实际部署为准，两个服务在同一台机器上时需要错开） |
| 身份 | 请求头 `loginToken: <用户令牌>`，与 REST 接口一致 |
| 追踪（可选） | 请求头 `X-Request-Id`，只有 `dps_resolve` 会写进决策审计 |
| 请求格式 | `Content-Type: application/json`，JSON-RPC 2.0 |
| 支持的协议版本 | `2025-06-18`、`2025-03-26`、`2024-11-05`（按客户端请求的版本协商） |
| 支持的方法 | `initialize`、`notifications/*`、`ping`、`tools/list`、`tools/call` |
| 不支持 | `GET /mcp`（无服务端推送）和 `DELETE /mcp`（无会话）都返回 `405` |

说明：

- 这两个服务目前**没有**在网关路由表里（网关只有 `/api-xxx/**` 那些前缀）。Agent 可以直接访问服务地址；如果要经网关访问，需要在网关新增路由（例如 `/api-dps/**` 转发到 `dps-service`，`/api-qp/**` 转发到 `query-proxy`，`StripPrefix=1`），到时 MCP 端点就是 `/api-dps/mcp` 和 `/api-qp/mcp`。
- 令牌**每个请求都要带**，因为服务是无状态的，没有会话。令牌过期要在客户端刷新请求头。
- MCP 端点是协议端点，返回体由 JSON-RPC 规定，**不使用**业务接口的 `{code, message, data}` 包装；业务错误放在工具结果里（见 3.3）。

### 2.1 客户端配置示例

Claude Code：

```bash
claude mcp add --transport http dps http://<dps-host>:8080/mcp --header "loginToken: <令牌>"
claude mcp add --transport http query-proxy http://<qp-host>:8080/mcp --header "loginToken: <令牌>"
```

通用的 `.mcp.json` 写法：

```json
{
  "mcpServers": {
    "dps": {
      "type": "http",
      "url": "http://<dps-host>:8080/mcp",
      "headers": { "loginToken": "<令牌>" }
    },
    "query-proxy": {
      "type": "http",
      "url": "http://<qp-host>:8080/mcp",
      "headers": { "loginToken": "<令牌>" }
    }
  }
}
```

---

## 3. dps-service：`dps_resolve`

### 3.1 工具说明

解析当前登录用户对指定业务表的数据权限。必须在执行 SQL 之前调用。

### 3.2 入参（`arguments`）

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `clientId` | string | 是 | 接入方标识，由 DPS 管理员登记，例如 `chatbi` |
| `resources` | string[] | 是 | 要查询的业务表名，1 到 50 张，空字符串会被忽略，重复会去重 |

### 3.3 返回

`tools/call` 的结果里，`content[0].text` 是 JSON 字符串，`structuredContent` 是同样内容的 JSON 对象：

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "decisionId": "dps-1762400000000-1a2b3c4d",
    "catalogVersion": 12,
    "scopeHash": "9f2c1d3e4a5b6c7d",
    "issuedAt": "2026-11-06T02:30:00Z",
    "expiresAt": "2026-11-06T02:31:00Z",
    "allowed": [
      {
        "resource": "iot_gateway",
        "binding": "OWNED",
        "sensitiveColumns": ["longitude", "latitude", "gps_address"],
        "rowPolicy": { "mode": "FILTER", "condition": { "column": "financier_id", "op": "EQ", "value": "999", "value_type": "BIGINT" } }
      }
    ],
    "denied": [
      { "resource": "user_mfa_config", "reason": "NO_PERMISSION" }
    ]
  }
}
```

`isError` 在 `code != 200` 时为 `true`，业务错误码在文本里。

| 字段 | 说明 |
|---|---|
| `decisionId` | 本次决策 ID，必须传给 `qp_query` |
| `catalogVersion` | 权限配置版本 |
| `scopeHash` | 设备范围条件摘要，用于审计核对 |
| `issuedAt` / `expiresAt` | 签发/过期时间，**UTC**，格式 `yyyy-MM-dd'T'HH:mm:ss'Z'` |
| `allowed[].binding` | 表类型：`OWNED`（设备主表）、`ANCHORED`（挂在设备上）、`GLOBAL`（全局） |
| `allowed[].sensitiveColumns` | 敏感列，**不能返回明文** |
| `allowed[].rowPolicy` | 行策略，见 3.4 |
| `denied[].reason` | `NOT_REGISTERED`（表未登记）或 `NO_PERMISSION`（无权限，具体原因只写审计，不对外暴露） |

### 3.4 行策略 `rowPolicy`

```json
{ "mode": "UNRESTRICTED | FILTER | DENY_ALL", "condition": { ... } }
```

| mode | 含义 | Agent 应该怎么做 |
|---|---|---|
| `UNRESTRICTED` | 不限行 | 不加行过滤条件 |
| `FILTER` | 按 `condition` 过滤 | 把条件翻译成 SQL 的 `WHERE`，用 `AND` 与原条件相连 |
| `DENY_ALL` | 一行都不能看 | 不要查询这张表 |

`condition` 的语法：

- `{"all_of": [条件, ...]}`：全部满足（AND）。
- `{"any_of": [条件, ...]}`：任一满足（OR）。
- 叶子条件：`{"column": "列名", "op": "运算符", "value": 值, "values": [值...], "value_type": "类型", ...}`。
  - `op`：`EQ`、`NE`、`IN`、`NOT_IN`、`IS_NULL`、`IS_NOT_NULL`、`CONTAINS_ITEM`、`IN_SUBQUERY`。
  - `value_type`：`BIGINT`、`VARCHAR`、`DATETIME`、`DECIMAL`，值要按这个类型写进 SQL。
  - `CONTAINS_ITEM`：列是用 `separator` 指定的分隔符（如逗号）拼接的字符串，判断是否包含 `value`。
  - `IN_SUBQUERY`：`{"column": "gateway_id", "op": "IN_SUBQUERY", "via": {"resource": "iot_gateway", "key": "id", "condition": {...}}}`，即 `gateway_id IN (SELECT id FROM iot_gateway WHERE <condition>)`。

### 3.5 错误码

业务错误在 `code` 里，同时 `isError=true`：

| code | 含义 | 处理建议 |
|---|---|---|
| 40001 | 参数错误（`clientId` 缺失、`resources` 为空或超过 50 张） | 修正参数 |
| 40101 | `loginToken` 缺失、无效或过期，或是终端 APP 用户 | 重新登录取令牌 |
| 40301 | `clientId` 未登记或已停用 | 联系 DPS 管理员 |
| 40302 | 用户不具备该接入方的入口菜单 | 提示用户未开通 |
| 50301 | 依赖不可用（令牌解析、菜单服务、配置、审计写入） | 稍后重试 |

---

## 4. query-proxy：`qp_query`

### 4.1 工具说明

用只读账号执行一条 SQL，返回结果。单次最多 200 行，超过会截断并标记 `truncated`；查询超时 30 秒。

### 4.2 入参（`arguments`）

| 参数 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `clientId` | string | 是 | 接入方标识，与 `dps_resolve` 使用的一致 |
| `decisionId` | string | 是 | `dps_resolve` 返回的 `decisionId`，用于审计关联 |
| `sql` | string | 是 | 只读 SQL，必须已按 `rowPolicy` 加上行过滤条件 |
| `datasource` | string | 否 | 数据源，默认 `starrocks` |

### 4.3 返回

成功：

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "status": "OK",
    "requestId": "qp-3f9a1b2c",
    "columns": [ { "name": "id", "type": "BIGINT" }, { "name": "name", "type": "VARCHAR" } ],
    "rows": [ [1, "device-a"], [2, "device-b"] ],
    "rowCount": 2,
    "truncated": false
  }
}
```

SQL 执行失败（`code` 仍为 200，`isError=true`，看 `data.status`）：

```json
{
  "code": 200,
  "message": "success",
  "data": {
    "status": "FAILED",
    "requestId": "qp-3f9a1b2c",
    "error": { "category": "RESOURCE_LIMIT", "message": "查询执行失败" }
  }
}
```

| 字段 | 说明 |
|---|---|
| `status` | `OK` 或 `FAILED` |
| `rowCount` | 返回行数（最多 200） |
| `truncated` | 是否被截断（实际行数超过 200） |
| `error.category` | `RESOURCE_LIMIT`（超时或资源不足）、`EXECUTION_FAILED`（SQL 执行失败）、`SERVICE_DEGRADED`（数据库连接异常）、`PARAM_ERROR`（参数错误） |

数据库的原始报错**不会**返回给调用方，只给类别。

### 4.4 错误码

| code | 含义 |
|---|---|
| 40001 | 参数错误（`sql`、`decisionId` 或 `clientId` 缺失），`data.error.category` 为 `PARAM_ERROR` |
| 40101 | `loginToken` 缺失（只校验是否存在，不校验真伪） |

查询完成后，服务会通过 Kafka 向 DPS 发一条使用回报（成功和失败都发），DPS 按 `decisionId` 与决策记录关联，发现决策不存在、`clientId` 不一致或决策已过期时，会在审计里标记异常。

---

## 5. 协议示例（curl）

下面以 dps-service 为例，query-proxy 完全相同，只是工具名和参数不同。

### 5.1 initialize

```bash
curl -s http://<host>:8080/mcp \
  -H "Content-Type: application/json" \
  -H "Accept: application/json, text/event-stream" \
  -H "loginToken: <令牌>" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"demo","version":"1.0"}}}'
```

返回：

```json
{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{"listChanged":false}},"serverInfo":{"name":"dps-service","version":"1.0.0"}}}
```

随后客户端发 `notifications/initialized`（没有 `id`），服务返回 `202`，无响应体。

### 5.2 tools/list

```bash
curl -s http://<host>:8080/mcp -H "Content-Type: application/json" -H "loginToken: <令牌>" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
```

返回工具列表，每个工具含 `name`、`description` 和 `inputSchema`（JSON Schema）。

### 5.3 tools/call

```bash
curl -s http://<host>:8080/mcp -H "Content-Type: application/json" -H "loginToken: <令牌>" \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"dps_resolve","arguments":{"clientId":"chatbi","resources":["iot_gateway","program_device"]}}}'
```

返回：

```json
{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"{\"code\":200,...}"}],"structuredContent":{"code":200,"message":"success","data":{...}},"isError":false}}
```

query-proxy：

```bash
curl -s http://<host>:8080/mcp -H "Content-Type: application/json" -H "loginToken: <令牌>" \
  -d '{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"qp_query","arguments":{"clientId":"chatbi","decisionId":"dps-1762400000000-1a2b3c4d","sql":"SELECT id FROM iot_gateway WHERE financier_id = 999 LIMIT 10"}}}'
```

### 5.4 协议层错误

JSON-RPC 的协议错误（区别于业务错误）：

| 情况 | HTTP | `error.code` |
|---|---|---|
| 请求体不是合法 JSON | 400 | -32700 |
| 请求结构不合法 | 200 | -32600 |
| 方法不存在 | 200 | -32601 |
| 工具不存在或缺少 `name` | 200 | -32602 |
| 服务内部异常 | 200 | -32603 |

工具执行本身出错（业务错误、参数 JSON 格式错误等）**不走协议错误**，而是 `result.isError = true`，错误内容在 `content` 里，方便大模型读到后自行修正。

---

## 6. 配置

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `dps.decision.ttl-seconds`（dps-service） | 60 | 决策有效期（秒） |
| `mcp.instructions`（两个服务，可选） | 空 | 会在 `initialize` 的返回里作为 `instructions` 提供给客户端，用于说明调用顺序等使用须知 |

---

## 7. 安全须知

- MCP 端点和 REST 接口的鉴权方式完全一致（`loginToken`），MCP 没有额外放宽。
- 这两个端点只应在内网暴露，不要直接开放到公网；如果经网关暴露，需要在网关层加访问控制。
- 无状态设计意味着没有会话 ID，也没有服务端推送；不要依赖 `Mcp-Session-Id`。
- `qp_query` 本身不拦截未按行策略改写的 SQL，Agent 侧的约束（工具描述里已写明）不能代替服务端的校验，后续如果需要强约束，应由代理在执行前校验 `decisionId` 的有效期和行策略。
