# Noder × Xray Agent 对接规范（spec）

> 状态：Draft v1.1（基于 Noder `main@39eef44` 现状与生产实践修订）  
> 角色：Noder = 控制面（权威状态/鉴权/计费生命周期）；Xray Agent = 线路机数据面执行器（对 Xray 用户做增删改查停并上报结果）。  
> 适用：**landing / Xray 线路机**。**SOCKS5 为独立零 Agent 业务线**（GOST `auth-list` 热加载，见 Noder `service_socks5.go:GetGostNodeAuthList`），不在本规范范围内。

## 1. 背景与目标

Mall 通过 Noder `/api/service/subscriptions/*` 完成 `activate(pending) → release(active) → extend/quota/revoke`。Noder 已将期望下发写入 `CredentialDeployment(desired_state, applied_state)`，但 **Agent 未接入**（`grantReadiness.agent_online` 恒 `false`，无 `/api/agent/*`）。

**目标**：定义 Noder↔Xray Agent 的职责、信任与 HTTP 接口契约，使 Agent 能自动化完成数据面用户 **增 / 删 / 改 / 查 / 停 / 启**，并与 `desired/applied` 收敛。

**非目标（v1 不强制）**：Noder 主动推送到 Agent（线路机常在 NAT 后）；SOCKS5 GOST 自动化；端到端探测强阻断（接口预留，见 §7）。

## 2. 现状依据（Noder）

| 项 | 位置/说明 |
|---|---|
| 数据模型 | `internal/model/models.go`：`AgentNode`(token/heartbeat/metadata)、`EndpointAgentBinding`、`CredentialDeployment(credential_id,endpoint_id,agent_node_id, desired_state, applied_state, last_sync_at, last_error)` |
| desired_state 写入 | `release`/加油包恢复 → `active`（`internal/handler/service_subscription.go` `createDesiredDeployments`）；`revoke` → credential+deployment `revoked`（`internal/db/domain.go:RevokeCredential`） |
| 就绪 | `grantReadiness.agent_online=false`（硬编码）；landing `route_ok/egress_ip_match` 当前非真实探测（见 `doc/mall-attach-noder.md` D5/v3.5 口径） |
| Mall 契约 | `doc/mall-attach-noder.md`（activate/release/extend/quota/revoke/get，`X-Service-Token`，`{code,message,data}`） |

## 3. 总体架构

**选型：Pull 为主 + 心跳 / 增量与快照拉取 + 差异上报**。Agent 周期向 Noder 同步期望部署并收敛到 Xray；Noder 作为被动控制面，不依赖入站直连 Agent。

```mermaid
flowchart LR
  Mall -->|X-Service-Token| NoderSvc["/api/service/subscriptions/*"]
  NoderSvc -->|写 desired_state| Deploy[(credential_deployments)]
  Agent[Xray Agent] -->|X-Agent-Token: heartbeat/sync/report| NoderAgent["/api/agent/v1/*"]
  NoderAgent <--> Deploy
  Agent -->|gRPC HandlerService / StatsService| Xray[Xray-core]
```

- **最终一致**：`desired_state` 为权威目标；允许短暂不一致，禁止静默丢失。
- **作用域**：Agent 以 `(agent_node_id, endpoint_id)` 收敛；部署主键 `(credential_id, endpoint_id, agent_node_id)`。
- **同步周期**：默认 15s（可配 5–60s，Noder 可经 heartbeat 下发 `sync_interval_sec`）；网络异常指数退避上限 5min。
- **差异同步与流量优化**：
  - 平常周期拉取优先带 `since_revision` 获取增量变更；
  - 启动、长时间离线重连或定时（如每 1 小时）执行一次全量快照比对；
  - 上报必须遵循**差异上报**（仅上报发生状态变化或失败的项），杜绝无脑全量上报风暴。

## 4. 身份、信任与安全（对 Agent 的硬性要求）

1. **注册/绑定（Noder 运维前置）**
   - `AgentNode{id,name,status,metadata}`；`metadata`(JSON) 建议含能力/版本；凭据存储对齐现有敏感字段策略（后续可加密）。
   - `EndpointAgentBinding(endpoint_id, agent_node_id, status='active')`。默认 **1 endpoint : 1 active agent**；多绑仅用于明确 HA 语义并由 Noder 校验。
2. **认证**：`X-Agent-Token: <token>`（**仅 HTTPS**；隧道内网亦须认证）。Noder 校验归属 `AgentNode`；失败 `401 {"code":401,"message":"invalid agent token"}`。**不得**复用 `X-Service-Token`/`X-Admin-Token`。
3. **授权**：Agent 仅可访问其绑定 endpoint 的 deployment/凭证快照；越权 `403`。
4. **最小暴露与脱敏**：仅下发必要凭证字段（§5.2）；Agent 本地状态文件限 `0600` 权限；日志/错误**严格脱敏**（password/uuid/token 严禁全量输出）。
5. **运行托管**：systemd/容器托管、自动重启；具备本地 Xray 进程守护与状态感知通道（优先 **gRPC `HandlerService` AlterInbound Add/Remove User**）；上报 `agent_version/xray_version/capabilities`。
6. **重试**：HTTP 5–10s 超时；Noder 5xx/网络错误仅重试，不篡改本地已确认 applied 状态。

## 5. Noder Agent API v1

- **前缀**：`/api/agent/v1`（请求头 `X-Agent-Token` 必填）
- **响应外壳**：成功 `{ "code":0, "message":"success", "data":{...} }`；错误 `{ "code":<http或业务码>, "message":"...", "error":"<ERR_CODE>" }`
- **身份校验**：由 token 解析 `agent_node_id`；如 path/参数含 `agent_id`/`endpoint_id` 必须校验一致与授权。

### 5.1 心跳

`POST /api/agent/v1/heartbeat`

```json
// request
{
  "agent_version": "1.0.0",
  "xray_version": "1.8.x",
  "hostname": "line-hk-01",
  "capabilities": ["xray.vless", "xray.vmess", "xray.trojan", "xray.shadowsocks", "traffic", "probe"],
  "endpoints": [
    { "endpoint_id": 123, "inbound_tag": "in-443", "ready": true }
  ]
}
```
```json
// response.data
{
  "server_time": "2026-11-09T14:00:00Z",
  "sync_interval_sec": 15
}
```

Noder 行为：更新 `AgentNode.status` 与 `last_heartbeat_at`。`grantReadiness.agent_online` 基于最近心跳窗口（如 90s）计算（替换当前硬编码 `false`）。

### 5.2 拉取期望部署（CRUD/停启的权威来源）

`GET /api/agent/v1/deployments?endpoint_id=123&since_revision=1710000000100&limit=500&cursor=`

- `endpoint_id`（可选）：指定端点；缺省为该 Agent 绑定的全部端点。
- `since_revision`（可选）：增量同步时间戳/版本号。若提供，只返回 `revision > since_revision` 的变更条目（含 revoked 墓碑记录）；无变更返回空数组 `items: []`。
- `limit` / `cursor`（可选）：分页参数。

```json
{
  "code": 0,
  "message": "success",
  "data": {
    "agent_id": "ag_xxx",
    "generated_at": "2026-11-09T14:00:00Z",
    "has_more": false,
    "next_cursor": null,
    "items": [
      {
        "deployment_key": { "credential_id": "cred_uuid", "endpoint_id": 123, "agent_node_id": "ag_xxx" },
        "desired_state": "active",
        "revision": "1710000000123",
        "grant": {
          "grant_id": "grant_uuid",
          "status": "active",
          "format": "landing",
          "expires_at": "2026-12-09T12:00:00Z",
          "traffic_quota_bytes": 107374182400,
          "traffic_used_bytes": 32212254720
        },
        "endpoint": {
          "endpoint_id": 123,
          "inbound_tag": "in-443",
          "server_address": "1.2.3.4",
          "server_port": 443,
          "protocol": "vless"
        },
        "credential": {
          "credential_id": "cred_uuid",
          "scheme": "vless",
          "email": "c_<cred>@<exit>",
          "uuid": "<uuid>",
          "username": null,
          "password": null,
          "flow": "xtls-rprx-vision",
          "cipher": null
        }
      }
    ]
  }
}
```

**Noder 组装规则与凭证映射（必须）**：
1. **下发范围**：仅下发 agent 绑定且需收敛的项（`desired_state in {active, revoked, disabled}`）；`desired=active` 时必须结合 grant/credential 权威状态（未撤销、未到期、未超额）。
2. **不可变路由键**：`email` 作为 Xray 用户全局唯一、不可变标识（`c_<cred>@...`），用于 gRPC `RemoveUser` 与流量统计定位。
3. **`inbound_tag` 明确性**：Noder 下发或 Agent 本地明确 `endpoint_id <-> inbound_tag` 关联，确保 gRPC 调用定向准确。
4. **Protobuf 账户字段映射规则**：
   - `vless`：`uuid` -> ID, `flow` -> Flow, 加密默认 `none`。
   - `vmess`：`uuid` -> ID, `alterId` 默认 0, 加密默认 `auto`。
   - `trojan`：`password` -> Password。
   - `shadowsocks`：`password` -> Password, `cipher` -> CipherType。
5. **分页与全量对齐约束**：若存在分页（`has_more: true`），Agent 必须拉完所有分批组装成完整目标视图后，方可执行快照对比，严禁单页处理导致误删。

### 5.3 上报应用结果

`POST /api/agent/v1/deployments/report`

> **上报原则**：**仅上报状态发生变化（applied_state/error 变动）或上一次失败重试的项**。正常稳定运行态无需全量重复上报。

```json
// request
{
  "items": [
    {
      "credential_id": "cred_uuid",
      "endpoint_id": 123,
      "applied_state": "active",
      "revision": "1710000000123",
      "applied_at": "2026-11-09T14:00:05Z",
      "error": null,
      "xray_user_key": "c_<cred>@<exit>"
    }
  ]
}
```
```json
// response.data
{
  "accepted": 1,
  "conflicts": [
    {
      "credential_id": "cred_uuid_old",
      "endpoint_id": 123,
      "reason": "stale_revision",
      "current_revision": "1710000000200"
    }
  ]
}
```

- `applied_state`：`active | revoked | disabled | failed | unknown`。
- `conflicts` 处理规则：
  - Noder 发现 `report.revision < deployment.current_revision` 时，拒绝该条目更新并加入 `conflicts` 列表（`reason="stale_revision"`）。
  - Agent 收到 `conflicts` 后，**丢弃本地对应的过时状态**，并以当前最新 revision 触发重新拉取与收敛。
- **软删除与墓碑（Tombstone）机制**：
  - 对 `applied_state=revoked` 的项，Noder 至少保留软删除标记（Tombstone）7 天，以保证增量同步能下发给离线 Agent，避免记录硬删除后造成 Agent 状态不一致。

## 6. 状态机与“增删改查停”映射

Xray 原生 API 原语限制：Xray-core gRPC `HandlerService` 仅暴露 `AddUserOperation` 与 `RemoveUserOperation`，**无原生 `UpdateUser` 原语**。

| desired_state | 含义 | Agent 动作（幂等收敛） | Xray 典型操作序列 | applied_state |
|---|---|---|---|---|
| `active` | 启用（release/恢复） | 若不存在则添加；若配置/revision 变更新增覆盖 | 1. 存在且配置变：`RemoveUser` 继而 `AddUser`<br>2. 不存在：`AddUser`<br>3. 存在且配置一致：无操作 | `active` / `failed` |
| `disabled` | 停用（欠费/超额/临时） | 阻断通行；Xray 移除并本地标记 | `RemoveUser(email)`，本地持久化标记为 disabled | `disabled` / `failed` |
| `revoked` | 撤销（退款/终止） | **彻底移除**，清理所有本地引用与状态 | `RemoveUser(email)`，清除本地缓存与路由标记 | `revoked` / `failed` |

**详细 CRUD / 停启映射规则**：
- **增**：本地无该用户 且 `desired=active` -> `AlterInbound(AddUser)` -> 成功置 `active`。
- **删**：`desired=revoked` -> `AlterInbound(RemoveUser)`（若返回不存在亦视为成功）-> 清理本地凭据 -> 成功置 `revoked`。
- **改**：本地已存在该 email 但 `revision` 升级或关键参数（uuid/password/flow）不一致 -> **必须原子执行 `RemoveUser(email)` 再 `AddUser(new)`** -> 成功置 `active`。严禁因“用户已存在”而静默跳过更新。
- **查**：GET deployments 与本地状态比对，通过 gRPC `StatsService` 间接核验用户存在性。
- **停 / 启**：`disabled` 与 `active` 切换。`disabled` 在 Xray 层面等价于移除用户，但本地保留元数据；重新 `active` 时重新执行 `AddUser`。

## 7. 可选扩展（P1/P2）

### 7.1 P1 流量上报与计费幂等

`POST /api/agent/v1/traffic/report`

Agent 通过 Xray gRPC `StatsService.QueryStats(pattern="user>>>c_<cred>@<exit>>>>traffic>>>", reset=true)` 周期采集（如每 60s）。

```json
// request
{
  "report_id": "b1b0f580-c081-42cb-b70d-327c1514781a",
  "endpoint_id": 123,
  "observed_at": "2026-11-09T14:01:00Z",
  "items": [
    {
      "credential_id": "cred_uuid",
      "grant_id": "grant_uuid",
      "uplink_bytes": 1048576,
      "downlink_bytes": 5242880
    }
  ]
}
```
```json
// response.data
{ "accepted": true }
```

- **幂等要求**：请求必须携带全局唯一 `report_id`。网络重试时必须保持相同的 `report_id`。Noder 端记录已处理的 `report_id`（TTL 24h），若遇重试请求直接返回成功，**严禁重复加算扣费**。
- **超额联动**：Noder 累加 `traffic_used_bytes`，超额后触发将 `desired_state` 置为 `disabled`，下一次同步下发给 Agent 移除通行权。

### 7.2 P2 真实探测上报

`POST /api/agent/v1/probe/report`

Agent 本地通过 `exit_route_tag` 探测落地连通性（`generate_204` HTTP 204、出口出口 IP 一致性校验）。Noder 汇总用于驱动 `grantReadiness.route_ok/egress_ip_match`。

## 8. 幂等、一致性与故障处理（Agent 核心硬性约束）

1. **Xray 重启断连与内存易失性自愈（Critical）**：
   - Xray-core gRPC 动态注入的用户完全驻留在进程内存中。
   - Agent 必须实时监控与 Xray 的 gRPC 连接状态（或定时探活）。
   - **一旦检测到 Xray 重启、崩溃恢复或 gRPC 断连重建，Agent 必须立即将本地缓存的所有当前有效的 `active` 用户全部重新向 Xray `AddUser`（全量自动灌入）**，确保服务不因 Xray 重启而中断。
2. **幂等性保障**：
   - 以 `email (c_<cred>@...)` 作为唯一键。
   - `AddUser` 遇到 `already exists` 且配置无变动 -> 视作成功。
   - `RemoveUser` 遇到 `user not found` -> 视作成功。
3. **全量 Reconcile 防护**：
   - 启动或长期离线后执行全量收敛时，必须完整获取 Noder 快照数据后，以“快照为准”执行多删、少增、异改。
   - 若同步拉取失败，**严禁清空本地正在生效的 Xray 用户**（保持最后已知良好配置）。
4. **单调 Revision 与错误处理**：
   - 严格按 `revision` 单调推进，忽略逆向旧版本。
   - 遇到非法 scheme、不支持的加密套件等不可恢复错误，置 `applied_state=failed`，记录脱敏 `last_error` 并上报 Noder，同时退避重试，严禁阻塞其他正常凭证。
5. **本地持久化缓存**：
   - Agent 建议将当前生效的凭证集合与 applied revision 持久化至本地文件（如 `/var/lib/xray-agent/state.json`，权限 0600），以便 Agent 自身重启后无需等待 Noder 即可恢复本地对账基准。

## 9. Noder 侧实现清单（对接落地）

1. `internal/handler/agent_auth.go`：`X-Agent-Token` → `AgentNode` 鉴权、授权及上下文注入。
2. `internal/handler/agent_sync.go`：
   - `heartbeat`（更新心跳与在线状态）；
   - `deployments`（支持 `since_revision` 增量与分页，组装带 `inbound_tag` 的快照）；
   - `deployments/report`（校验 revision，记录 conflicts，更新 applied_state/last_sync_at/last_error）；
   - （P1）`traffic/report`（基于 `report_id` 幂等累加流量）。
   - `RegisterAgentRoutes(r)` 挂载 `/api/agent/v1/*`（`cmd/server/main.go` 注册）。
3. `internal/db` 查询优化：按 binding 组装快照（join deployment + grant + credential + endpoint），维护单调 `revision` 与软删除 tombstone。
4. `internal/handler/service_subscription.go`：`grantReadiness.agent_online` 对齐真实心跳窗口（90s）。
5. 测试：鉴权/越权/幂等 report/revision 冲突/快照组装；`go test ./...`。

## 10. 联调验收（最小闭环）

1. `activate(pending)` → 客户端不可用；`release` → `desired=active`，Agent Upsert，`applied=active`，订阅可用。
2. `revoke` → `desired=revoked`，Agent 执行 `RemoveUser`，`applied=revoked`。
3. `quota` 超额停用后恢复 → `desired=active`，Agent 自动重加用户。
4. **Xray 重启容灾测试**：手动 `systemctl restart xray`，验证 Agent 能在数秒内自动感知并将全部用户重灌回 Xray。
5. **增量与幂等测试**：重复上报相同 report 不产生副作用；过期 revision 返回 `stale_revision` conflict；流量重试上报不重复计费。
6. **网络中断测试**：断网期间保持现有通行能力；恢复后按最新快照全量对齐收敛。
7. 越权 token / 错绑 endpoint → `401/403`，无凭据泄露。

---
**版本记录**：
- v1 Draft：初始模型与 Mall v3.5 对接规范。
- v1.1 Revision：补充 Xray 内存易失性自愈要求、Xray 无 Update 原语下的 Upsert 行为准则、`inbound_tag` 闭环、增量同步与全量快照防护、流量上报 `report_id` 幂等及 conflict 响应定义。
