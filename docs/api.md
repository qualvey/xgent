# Xray Agent API 文档

> 范围：本仓库（数据面 Agent）实际实现并调用的接口梳理。源码依据：`internal/model/types.go`、`internal/client/noder.go`、`internal/sync/engine.go`、`internal/xray/manager.go`、`internal/sync/store.go`、`config/config.go`、`cmd/agent/main.go`。规范对照：`spec.md`、`noder-alignment.md`。
> 生成日期：2026-11-14。凡标注“未实现”均为 spec 有定义但本仓库无代码实现，勿当已上线使用。

## 1. 总览

Agent 是纯客户端角色：**不对外暴露任何 HTTP 服务**（`cmd/agent/main.go:24-93` 无 `http.Server`/`HandleFunc`），只做两类出向调用。

| 方向 | 对端 | 协议 | 接口数 | 说明 |
|---|---|---|---|---|
| 北向（Noder 控制面） | `noder.base_url` | HTTP JSON `POST`/`GET` | 5 已实现 | 心跳、拉部署、上报结果、流量上报、全量对账（§2） |
| 南向（本地 Xray-core） | `xray.grpc_addr` | gRPC | 4 已实现 | `HandlerService.AlterInbound`、`ListInbounds`，`StatsService.QueryStats`、`GetSysStats`（§3） |
| 本地诊断（Prometheus/探针） | `127.0.0.1:9199` | HTTP | 0（仅 spec §9.3/§9.4 规划） | `/healthz` `/readyz` `/metrics` 本仓库**未实现**（§4） |

北向调用全由 `internal/client/noder.go:94-171 doRequest` 发出；调度全由 `internal/sync/engine.go:196-263 Start` 驱动（心跳 15s 定时、部署同步动态间隔、全量对账 30s±5s、流量定时）。

## 2. 北向 API：Agent → Noder（` /api/agent/v1/*`）

### 2.0 通用约定

- **BaseURL**：`config.noder.base_url`（`config/config.go:16-21`），末尾 `/` 自动 trim（`noder.go:29-37`）。必填，无默认值；可被 env `NODER_BASE_URL` 覆盖。
- **请求头**（`noder.go:114-118`，每次请求自动带）：
  | 头 | 值 | 说明 |
  |---|---|---|
  | `X-Agent-Token` | `config.noder.token`（env `XRAY_AGENT_TOKEN` 可覆盖） | 必填鉴权；401 见 §2.6 |
  | `X-Request-ID` | `req_<uuidv4>`（`noder.go:40-42`） | 全链路追踪，错误信息与日志均携带 |
  | `Content-Type` / `Accept` | `application/json` | 固定 |
- **超时**：`config.noder.timeout_sec`（默认 10s，`config.go:65-66,112-114`），`http.Client.Timeout`。
- **响应外壳**（`model/types.go:4-11`）：
  ```json
  { "code": 0, "message": "success", "data": { ... } }
  { "code": 401, "message": "invalid agent token", "error": "ERR_UNAUTHORIZED" }
  ```
  `resp.Code != 0` 即视为业务失败，client 直接返回 `fmt.Errorf("... returned code %d")`（`noder.go:180-181,207-209,236-240,262-264`）。
- **HTTP 非 2xx 处理**（`noder.go:134-154`）：先尝试按外壳解析出 `Code/Message/Error` 装入 `APIError{Status,Code,Message,ErrCode,RequestID}`；非 JSON（网关 502 HTML 等）则 body 截断 1024 字符（`truncateBody`）后装入 `APIError`。
- **通用错误判定**（`noder.go:61-85`）：`IsUnauthorized` = HTTP 401；`IsConflict` = HTTP 409 或 message/errCode 含 `stale_revision`（触发全量重拉，见 §2.6）。

### 2.1 心跳 `POST /api/agent/v1/heartbeat`

- 客户端：`NoderClient.Heartbeat`（`noder.go:173-184`）。调用方：`engine.go:265-306 sendHeartbeat`，`Start` 启动时发一次 + 每 15s 定时（`engine.go:218-230`）。
- 请求体 `HeartbeatRequest`（`types.go:20-26`）：

  | 字段 | 类型 | 实际发送值（engine 组装） |
  |---|---|---|
  | `agent_version` | string | 硬编码 `"1.0.0"`（`engine.go:278`） |
  | `xray_version` | string | 硬编码 `"26.10.x"`（`engine.go:279`） |
  | `hostname` | string | `config.hostname`（默认 `os.Hostname()`） |
  | `capabilities` | string[] | 固定 `["xray.vless","xray.vmess","xray.trojan","xray.shadowsocks","traffic","probe"]` |
  | `endpoints` | object[] | 本地 `config.endpoints` 全量映射：`{endpoint_id, inbound_tag, ready}`，`ready = xrayMgr.IsHealthy()`（`engine.go:265-276`） |

- 响应 `HeartbeatResponseData`（`types.go:28-31`）：`{ server_time: RFC3339, sync_interval_sec: int }`。
- 副作用：`sync_interval_sec > 0` 则更新部署同步间隔，按 5s~300s 钳制（`engine.go:165-186 updateSyncInterval` + `engine.go:303-305`）。失败仅打 `WARN` 日志重试，401 打 `ERROR`（不断连、不退出）。

### 2.2 拉取期望部署 `GET /api/agent/v1/deployments`

- 客户端：`NoderClient.GetDeployments(endpointID, sinceRevision, limit, cursor)`（`noder.go:186-211`）。调用方：`engine.go:362-395 fetchAllDeployments`，**分页拉全**后才做收敛对比：
  - query 参数：`endpoint_id?`（本实现恒为 nil，即拉绑定全部端点）、`since_revision?`（增量；全量快照时省略）、`limit`（本实现恒 500）、`cursor?`（翻页）。
  - 循环条件：`resp.HasMore && NextCursor != ""` 则继续；否则结束（`noder_test.go:81-122` 覆盖单页；`syncloop_test.go` 覆盖多轮）。
- 响应 `DeploymentsResponseData`（`types.go:77-83`）：`{ agent_id, generated_at, has_more, next_cursor?, items[] }`。
- 单条 `DeploymentItem`（`types.go:68-75`）：

  | 块 | 字段 | 说明 |
  |---|---|---|
  | `deployment_key` | `credential_id, endpoint_id, agent_node_id` | 部署主键 |
  | — | `desired_state` | `active \| disabled \| revoked` |
  | — | `revision` | 字符串单调版本（毫秒时间戳）；`compareRevision` 数值优先比较（`engine.go:74-100`） |
  | `grant` | `grant_id, status, format, expires_at?, traffic_quota_bytes, traffic_used_bytes` | 可用性判定依据 |
  | `endpoint` | `endpoint_id, inbound_tag, server_address, server_port, protocol` | `inbound_tag` 优先用本地 `config.endpoints` 映射覆盖（`engine.go:538-541`） |
  | `credential` | `credential_id, scheme(vless/vmess/trojan/shadowsocks), email, uuid?, username?, password?, flow?, cipher?` | `email` 为幂等键；缺失时按 `c_<credential_id>@<inbound_tag>` 构造（`engine.go:65-72 BuildUserKey`） |

- 拉取失败策略（`engine.go:493-521`）：401 直接返回；409/`stale_revision` 清空本地 `last_revision` 后全量重拉；其他错误（断网/5xx）**保持最后已知良好状态，严禁清空 Xray 用户**。

### 2.3 上报部署结果 `POST /api/agent/v1/deployments/report`

- 客户端：`NoderClient.ReportDeployments(items)`（`noder.go:213-229`）。**空数组短路**：`len==0` 直接返回 `{Accepted:0}` 不发 HTTP。
- 调用方：`engine.go:696-749 reportChanges`，仅在收敛产生变更时调用（**差异上报**，无变更不打扰 Noder；`engine.go:523-525`）。
- 请求体 `DeploymentsReportRequest{items[]}`，单条 `DeploymentReportItem`（`types.go:86-94`）：

  | 字段 | 必填 | 说明 |
  |---|---|---|
  | `credential_id` / `endpoint_id` | 是 | 主键 |
  | `applied_state` | 是 | `active \| disabled \| revoked \| failed`（`applyState` 映射，`engine.go:922-975`） |
  | `revision` | 是 | 本次生效的期望版本 |
  | `applied_at` | 是 | `time.Now()` 数据面生效时间 |
  | `error` | 否 | `failed` 时必填，已脱敏（`logger.MaskError`，`engine.go:588-594`） |
  | `xray_user_key` | 是 | Xray 侧 email |

- 响应 `DeploymentsReportResponseData{accepted, conflicts[]}`（`types.go:107-110`），`ConflictItem{credential_id, endpoint_id, reason, current_revision}`（`types.go:100-105`）。
- 冲突处理：`reason == stale_revision`（大小写不敏感，`engine.go:751-758`）→ 本地该条目 `Revision="0"` 作废 + `last_revision=""`，同锁内立即全量重拉一次（防循环限深 1，`engine.go:645-660`）。HTTP 409 同语义（`IsConflict`）。

### 2.4 流量上报 `POST /api/agent/v1/traffic/report`

- 客户端：`NoderClient.ReportTraffic(req)`（`noder.go:231-242`），返回仅判 `code==0`。
- 调用方：`engine.go:992-1072 collectAndReportTraffic`，`traffic.enabled=true` 时每 `traffic.interval_sec`（默认 60s）触发（`engine.go:257-260,978-990`）。无 stats 或无映射用户时直接返回，不上报空包。
- 数据来源：`xrayMgr.QueryTraffic(ctx, "user>>>", true)`（`reset=true` 读后清零），按 `user>>><email>>>>traffic>>>(uplink|downlink)` 解析，按 `endpoint_id` 分组，**每组一个独立 `report_id`** 上报。
- 请求体 `TrafficReportRequest`（`types.go:119-125`）：`{ report_id: <uuidv4, engine.go:1048>, endpoint_id, observed_at: time.Now(), items: [{credential_id, grant_id(*注), uplink_bytes, downlink_bytes}] }`。
  - *注：当前实现 `TrafficItem.GrantID` 未从 store 回填，实际发出为空字符串（`engine.go:1021-1024` 仅填 `CredentialID`），服务端如需 grant 级计费需注意。
- 幂等：`report_id` 为 UUID 每批新值；重试语义依赖服务端去重（spec 要求 24h TTL，Noder 侧实现）。

### 2.5 全量对账 `POST /api/agent/v1/state/sync`

- 客户端：`NoderClient.SyncState(req)`（`noder.go:244-267`）。`Present==nil` 置空数组再发。业务层 `code==409` 或 message 含 `stale_revision` 转为 `APIError{Status:409}` 供调用方识别。
- 调用方：`engine.go:770-912 doStateSyncLocked`，每 `stateSyncInterval=30s ± 5s jitter`（`engine.go:150,246-255`）**即使无变更也上报**全量 present。
- 请求体 `StateSyncRequest`（`types.go:140-143`）：`{ last_revision, present: [{credential_id, endpoint_id, revision, applied_state, xray_user_key}] }`。
- 响应 `StateSyncResponseData{server_time, next_sync_sec?, drift[]}`（`types.go:154-158`），`drift.reason ∈ missing | extra | revision_mismatch | state_mismatch | stale_revision`。
  - `next_sync_sec>0` 同 heartbeat 动态调间隔；`server_time` 仅算时钟偏移打 DEBUG。
  - `extra`：本地移除（Xray `RemoveUser` + 置 `revoked` + 上报）；其余原因：本地对应条目 `Revision="0"` 作废并同锁内全量重拉（`engine.go:843-911`）。
  - 401/409 处理同 §2.6。

### 2.6 错误码与调用方行为矩阵

| HTTP | 外壳 `code/error` | client 映射 | Engine 行为 |
|---|---|---|---|
| 200 + `code:0` | — | 正常返回 `Data` | 按各接口副作用推进 |
| 200 + `code!=0` | 业务码 | `fmt.Errorf("... returned code %d")`（非 `APIError`） | 当普通失败打 WARN，下轮重试 |
| 401 | `ERR_UNAUTHORIZED` 等 | `APIError{Status:401}` → `IsUnauthorized==true` | 打 ERROR/WARN 日志，不清空状态、不退出（heartbeat/report/state-sync 均有分支） |
| 409 / `stale_revision` | `reason:stale_revision` | `IsConflict==true`（report 的 conflicts 数组另行处理） | 清 `last_revision` + 同锁内全量重拉（deployments/report/state-sync） |
| 5xx / 超时 / 非 JSON | 网关 HTML 等 | `APIError`（body 截断 1024）或 url 错误 | 打 WARN，下轮重试；**严禁清空 Xray 生效用户** |

### 2.7 未实现的 Noder 接口（spec 有、Agent 无调用）

| 接口 | spec 位置 | 现状 |
|---|---|---|
| `POST /api/agent/v1/probe/report` | `spec.md:247` §7.2 | `internal/client`、`internal/sync`、`internal/model` 均无任何引用，未实现 |

## 3. 南向 API：Agent → Xray-core（gRPC，`internal/xray/manager.go`）

连接：`Manager.Connect` `grpc.DialContext(+WithBlock)` 明文（`manager.go:66-94`），默认地址 `config.xray.grpc_addr`（默认 `127.0.0.1:10085`，`config.go:68-70`）。健康：`IsHealthy` 判 `Ready|Idle`（`manager.go:109-117`）；`StartHealthWatcher` 1s ticker + `WaitForStateChange` 实时监听，断连 2s 超时重连，`uptime` 回退即判定 Xray 重启并触发 `onReconnect` 全量自愈（`manager.go:153-292`，订阅方 `engine.go:156-160,308-358 ReapplyAllActiveUsers`）。

| gRPC 方法 | Agent 封装 | 用途 | 关键语义 |
|---|---|---|---|
| `HandlerService.AlterInbound(AddUserOperation{User{Email, Account}})` | `AddUser`（`manager.go:356-397`） | 增/改用户 | 按 `scheme` 构造 proto（见下表）；`already exists` 向上抛由 `UpsertUser` 处理 |
| `HandlerService.AlterInbound(RemoveUserOperation{Email})` | `RemoveUser`（`manager.go:400-443`） | 删/停用户 | `not found / does not exist` **视为成功**（§8 幂等） |
| `HandlerService.AlterInbound` 组合 | `UpsertUser(ctx, tag, u, forceRecreate)`（`manager.go:447-463`） | Xray 无原生 Update，用删后增模拟 | `forceRecreate==true` 或 `AddUser` 报 `already exists` 时 `Remove→Add` |
| `StatsService.QueryStats{Pattern, Reset}` | `QueryTraffic`（`manager.go:466-498`） | 流量采集 | Engine 传 `pattern="user>>>"`, `reset=true`；返回 `map[statName]value` |
| `HandlerService.ListInbounds{IsOnlyTags:true}` + `StatsService.GetSysStats{}` | `probeWithUptime/Probe`（`manager.go:120-151`） | 健康探活 + 重启检测 | 任一失败即不健康；`uptime` 变小即 Xray 重启 |
| `HandlerService.GetInboundUsers{Tag}`（空 email=全量） | `ListInboundUsers`（`manager.go`）→ `[]model.XrayUserInfo` | 合规巡检快照 | 过滤空/nil 条目；按 scheme 解码为 `{email, scheme, uuid, password, flow, cipher}`，解码失败置 `scheme=unknown` |

协议→proto 映射（`manager.go:294-353 buildProtoUser`）：

| `credential.scheme` | 必填 | proto Account | 备注 |
|---|---|---|---|
| `vless` | `uuid` | `vless.Account{Id, Flow, Encryption:"none"}` | 缺 `uuid` 报错 `uuid is required for vless`（不可恢复，Engine 不重试直接 `failed`） |
| `vmess` | `uuid` | `vmess.Account{Id, Security AUTO}` | 同上 |
| `trojan` | `password` | `trojan.Account{Password}` | 缺 `password` 同理 |
| `shadowsocks` | `password` (+`cipher?`) | `shadowsocks.Account{Password, CipherType}` | `cipher` 大小写/`-`→`_` 归一后查表，未知则回退 `CHACHA20_POLY1305` |
| 其他 | — | — | `unsupported protocol scheme`，Engine 置 `applied_state=failed` 上报 |

`desired_state`→gRPC 映射（`engine.go:922-975 applyState`，`desiredToOp` 在 `engine.go:683-692`）：`active→UpsertUser`；`disabled/revoked→RemoveUser`（Xray 层面等价移除，区别只在本地 `applied_state` 语义）；未知 → `failed` + `unknown desired_state`。

## 4. 本地诊断接口（规划中，未实现）

`spec.md:320-365` §9.3/§9.4 定义 `127.0.0.1:9199` 上的 `GET /metrics`（Prometheus 文本，指标 `xray_agent_sync_total` 等 8 项）、`GET /healthz`（`{"status":"ok"}`）、`GET /readyz`（`{ready, state_file_loaded, xray_connected, last_successful_sync_age_sec, active_users_count}`）。**本仓库 `cmd/`、`internal/` 无任何 HTTP server 实现**（`grep HandleFunc|http.Server|9199|healthz` 仅命中 spec 文本），运维监控暂只能依赖 stdout 结构化日志 + `state.json` 落盘文件。

## 5. 调度、重试与本地状态速查

- 定时（`engine.go:196-263`）：heartbeat 固定 15s；deployments 动态间隔（初值 `noder.sync_interval_sec` 默认 15s，可被 heartbeat/state-sync 下发 5~300s 覆盖）；state-sync 30s±5s；traffic `traffic.interval_sec` 默认 60s；**合规巡检 audit `xray.audit_interval_sec` 默认 10s（钳制 5~300s）**；Xray watcher 有效 1s（`healthCheckSec>2` 归一到 1s）。
- 合规巡检（`engine.go: doAuditLocked`）：`GetInboundUsers` 全量快照 vs 本地 `applied_state=active` 期望，异常分 `missing/extra/mismatch`（仅处理 `c_` 前缀用户）；自愈（重建/移除）+ 经 `deployments/report` 上报（失败置 `failed`+脱敏 error 主动上报，成功按原语义确认）；异常指纹未变不重复上报；`failed` 用户跳过（归 doSync 重试）；单 tag 拉取失败不阻断其他 tag；Xray 不健康或与 doSync/doStateSync 并发时跳过。
- gRPC 重试（`engine.go:410-457 applyWithRetry`）：最多 5 次，退避 1s/2s/4s/8s（`backoffForAttempt` 上限 30s，`engine.go:31-40`）；不可恢复错误（`unsupported protocol`/`unknown desired_state`/`is required for`）不重试；连续失败 ≥3 打 WARN。
- 本地快照 `state.json`（`sync/store.go:1-107`）：`{agent_id, last_sync_time, last_revision, users{email→LocalUserState}}`，写临时文件 + `0600` + 原子 rename；启动加载、收敛后 `Save`；`0600` 为硬性要求。敏感字段（uuid/password）**明文落盘**，仅日志侧脱敏。
- 脱敏（`engine.go:1079-1081` 转调 `internal/logger`）：email 保留前 3 字符+domain 其余 `***`；error 文本正则抹 UUID/密钥为 `********`；上游非 JSON body 截断 256/1024 字符。

## 6. 配置→接口参数对照

| `config.example.yaml` | env | 默认 | 影响接口 |
|---|---|---|---|
| `noder.base_url` | `NODER_BASE_URL` | 必填无默认 | 全部北向 §2 |
| `noder.token` | `XRAY_AGENT_TOKEN` | 必填无默认 | `X-Agent-Token` 头 |
| `noder.sync_interval_sec` | — | 15 | 部署同步初值，可被服务端下发覆盖 |
| `noder.timeout_sec` | — | 10 | 全部北向 HTTP 超时 |
| `xray.grpc_addr` | — | `127.0.0.1:10085` | 全部南向 §3 |
| `xray.health_check_sec` | — | 5（实际 watcher 归一 1s） | 探活频率 |
| `xray.audit_interval_sec` | — | 10（钳制 5~300） | 合规巡检周期 §5 |
| `traffic.enabled / interval_sec` | — | true / 60 | §2.4 开关与周期 |
| `endpoints[].endpoint_id/inbound_tag` | — | — | heartbeat 上报 + `inbound_tag` 路由 |
| `agent_id/hostname/state_file` | — | `""`/hostname/`./state.json` | heartbeat 字段 + 快照路径 |
