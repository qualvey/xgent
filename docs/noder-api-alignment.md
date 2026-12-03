# Noder × Xray Agent 接口对接与研发对齐规范 (v2.0 全配置与四维审计)

> **文档目的**：本文档定义 Noder（控制面 Control Plane）与 `xray-agent`（边缘数据面守护进程 Edge Data Plane Daemon）之间的全套通信契约、数据模型、API 交互时序与四维健康检查巡检审计规范。  
> **核心使命**：彻底替代 3x-ui 单体面板，实现完全声明式、动态可热更、高可用自愈的边缘代理节点调度架构。  
> **适用版本**：`xray-agent v1.0.0+` 与 `noder` 控制面。  
> **生效路由前缀**：`/api/agent/v1`

---

## 1. 架构定位与设计共识

### 1.1 架构分层
- **Noder 控制面 (`/home/ryu/code/noder`)**：
  - 掌握全局拓扑视图与业务逻辑（订单、授权、节点分配、出入口配对）。
  - 下发声明式网络拓扑配置（Inbound、Outbound、Routing）与用户凭证（Credential Deployments）。
  - 维护单调递增版本号（`revision`），裁决并发冲突。
  - 存储并展示边缘节点的四维巡检健康状态。
- **Xray-Agent 数据面 (`/home/ryu/code/xray-agent`)**：
  - 极轻量、无状态/弱状态 Go 守护进程，驻留于各代理线路机（Edge Node）。
  - 通过原生 gRPC（`HandlerService`、`StatsService`、`RoutingService`）直接与本地 `xray-core` 进程通信。
  - 主动向 Noder 轮询/对账并上报本地收敛状态（**Pull 模式为主，Agent 不对公网暴露 HTTP 服务**）。
  - 内置**四维健康检查与巡检审计（Audit）引擎**，定期校验 Inbound、User、Outbound、Routing 实际运行时状态与上游期望的一致性，支持异常自愈与指纹差异上报。

### 1.2 鉴权与通用头（Headers）
所有由 Agent 发往 Noder 的 HTTP 请求均必须包含以下 Header：

| Header 键名 | 示例值 | 说明 |
|---|---|---|
| `X-Agent-Token` | `ag_tok_hk01_xyz890` | Agent 预共享令牌，Noder 根据该 Token 解析绑定的 `agent_node_id` |
| `X-Request-ID` | `req_9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d` | 链路追踪 ID，前缀 `req_` |
| `Content-Type` | `application/json` | JSON 载荷 |
| `Accept` | `application/json` | 期望 JSON 响应 |

### 1.3 统一响应外层结构
```json
// 业务成功 (HTTP 200)
{
  "code": 0,
  "message": "success",
  "data": { ... }
}

// 业务失败 (HTTP 4xx / 5xx)
{
  "code": 400,
  "message": "human readable error message",
  "error": "ERR_INVALID_TOKEN"
}
```

---

## 2. API 接口契约详解

### 2.1 基础心跳：`POST /api/agent/v1/heartbeat`
- **调用时机**：Agent 定期（默认 15s）上报健康状态与受管端点。
- **请求 Body**：
```json
{
  "agent_version": "1.0.0",
  "xray_version": "26.10.x",
  "hostname": "line-hk-01",
  "capabilities": ["xray.vless", "xray.trojan", "xray.shadowsocks", "traffic", "multidim.audit"],
  "endpoints": [
    {
      "endpoint_id": 123,
      "inbound_tag": "in-443",
      "ready": true
    }
  ]
}
```
- **响应 Data**：
```json
{
  "server_time": "2026-11-16T12:00:00Z",
  "sync_interval_sec": 15
}
```

---

### 2.2 全网络拓扑下发：`GET /api/agent/v1/config`
- **功能**：由 Noder 统一向 Agent 下发本节点的入站（Inbounds）、落地机出站（Outbounds）以及分流路由（Routing Rules）。
- **请求参数**：无（通过 `X-Agent-Token` 自动关联本 Agent 节点）
- **响应 Data**：
```json
{
  "revision": "1710000000200",
  "inbounds": [
    {
      "tag": "in-443",
      "protocol": "vless",
      "listen": "0.0.0.0",
      "port": 443,
      "network": "tcp",
      "security": "reality",
      "server_names": ["cdn.jsdelivr.net", "aws.amazon.com"],
      "dest": "cdn.jsdelivr.net:443",
      "public_key": "9yG7hQp7Yy-7_w9Xy0abcdef1234567890",
      "private_key": "mB7v...",
      "short_ids": ["abcd1234", "fedc4321"]
    },
    {
      "tag": "in-8443",
      "protocol": "trojan",
      "listen": "0.0.0.0",
      "port": 8443,
      "network": "ws",
      "security": "tls",
      "server_names": ["node01.example.com"]
    }
  ],
  "outbounds": [
    {
      "tag": "direct",
      "protocol": "freedom"
    },
    {
      "tag": "block",
      "protocol": "blackhole"
    },
    {
      "tag": "landing-hk-01",
      "protocol": "socks",
      "server_address": "10.0.8.2",
      "server_port": 1080
    }
  ],
  "routing": {
    "domain_strategy": "AsIs",
    "rules": [
      {
        "rule_tag": "rule-block-ads",
        "outbound_tag": "block",
        "domain": ["geosite:category-ads-all"]
      },
      {
        "rule_tag": "rule-hk-exit",
        "outbound_tag": "landing-hk-01",
        "inbound_tags": ["in-443"],
        "user": ["regexp:@landing-hk-01$"]
      },
      {
        "rule_tag": "rule-default",
        "outbound_tag": "direct"
      }
    ]
  }
}
```

---

### 2.3 凭证部署拉取：`GET /api/agent/v1/deployments`
- **请求参数**：
  - `endpoint_id`（可选，int64）：筛选指定端点
  - `since_revision`（可选，string）：增量拉取单调递增版本号游标
  - `limit`（可选，int，默认 500）
  - `cursor`（可选，string）：分页游标
- **响应 Data**：
```json
{
  "agent_id": "ag_hk_01",
  "generated_at": "2026-11-16T12:00:00Z",
  "has_more": false,
  "next_cursor": null,
  "items": [
    {
      "deployment_key": {
        "credential_id": "cred_01hx",
        "endpoint_id": 123,
        "agent_node_id": "ag_hk_01"
      },
      "desired_state": "active",
      "revision": "1710000000301",
      "grant": {
        "grant_id": "gr_9988",
        "status": "active",
        "format": "landing",
        "expires_at": "2026-12-16T12:00:00Z",
        "traffic_quota_bytes": 107374182400,
        "traffic_used_bytes": 104857600
      },
      "endpoint": {
        "endpoint_id": 123,
        "inbound_tag": "in-443",
        "server_address": "1.2.3.4",
        "server_port": 443,
        "protocol": "vless"
      },
      "credential": {
        "credential_id": "cred_01hx",
        "scheme": "vless",
        "email": "c_cred_01hx@landing-hk-01",
        "uuid": "4f187a50-6a0c-4ef0-9519-74e50ebdb684",
        "flow": "xtls-rprx-vision"
      }
    }
  ]
}
```

---

### 2.4 部署结果上报：`POST /api/agent/v1/deployments/report`
- **请求 Body**：
```json
{
  "items": [
    {
      "credential_id": "cred_01hx",
      "endpoint_id": 123,
      "applied_state": "active",
      "revision": "1710000000301",
      "applied_at": "2026-11-16T12:00:05Z",
      "error": null,
      "xray_user_key": "c_cred_01hx@landing-hk-01"
    }
  ]
}
```
- **响应 Data**：
```json
{
  "accepted": 1,
  "conflicts": []
}
```

---

### 2.5 全量对账与漂移感知：`POST /api/agent/v1/state/sync`
- **请求 Body**：携带本地当前全量 Present 列表及上一轮已知版本号。
```json
{
  "last_revision": "1710000000301",
  "present": [
    {
      "credential_id": "cred_01hx",
      "endpoint_id": 123,
      "revision": "1710000000301",
      "applied_state": "active",
      "xray_user_key": "c_cred_01hx@landing-hk-01"
    }
  ]
}
```
- **响应 Data**：
```json
{
  "server_time": "2026-11-16T12:00:30Z",
  "next_sync_sec": 30,
  "drift": []
}
```

---

### 2.6 四维健康检查与巡检异常上报：`POST /api/agent/v1/health/report`
- **调用时机**：
  - 巡检引擎（默认 10s 周期）比对实际运行的 Inbound、User、Outbound、Routing 与期望配置。
  - **差异上报原则**：采用指纹（Fingerprint）去重，仅在状态发生变化（新发现异常或异常自愈恢复）时上报。
- **请求 Body**：
```json
{
  "agent_version": "1.0.0",
  "xray_version": "26.10.x",
  "hostname": "line-hk-01",
  "overall_status": "degraded",
  "dimensions": {
    "inbound": "healthy",
    "user": "healthy",
    "outbound": "degraded",
    "routing": "healthy"
  },
  "anomalies": [
    {
      "dimension": "outbound",
      "resource_key": "landing-hk-01",
      "error_type": "missing",
      "detail": "outbound absent in xray runtime, attempted reheal",
      "observed_at": "2026-11-16T12:01:00Z"
    }
  ],
  "observed_at": "2026-11-16T12:01:00Z"
}
```
- **响应 Data**：
```json
{
  "accepted": true
}
```

---

### 2.7 流量幂等上报：`POST /api/agent/v1/traffic/report`
- **请求 Body**：
```json
{
  "report_id": "bfd9943f-0ad4-4d89-9be4-5390ebc91102",
  "endpoint_id": 123,
  "observed_at": "2026-11-16T12:01:00Z",
  "items": [
    {
      "credential_id": "cred_01hx",
      "grant_id": "gr_9988",
      "uplink_bytes": 1048576,
      "downlink_bytes": 10485760
    }
  ]
}
```
- **幂等要求**：Noder 必须对 `report_id` 进行 24 小时去重缓存；重试上报坚决不加算。

---

## 3. 四维巡检审计（Audit）与自愈规则

| 巡检维度 | 校验项 | 探测手段 | 异常类型 | 自愈策略与边界 |
|---|---|---|---|---|
| **Inbound** | 端口监听、协议匹配、TLS/Reality 密钥与证书 | Xray `ListInbounds` + ReceiverSettings | `missing` / `mismatch` / `port_conflict` | 缺失时自动调用 `AddInbound`；参数漂移时先 `RemoveInbound` 再 `AddInbound`；若因宿主机端口被占报 `port_conflict`，则标记 failed 并上报告警 |
| **User** | 用户 Email、UUID、密码、Flow、Cipher 套件 | Xray `ListInboundUsers` 解码比对 | `missing` / `mismatch` / `extra` | 缺失调用 `UpsertUser`；凭证不匹配强制原子重建（Remove + Add）；本地多余 `c_` 用户自动移除并同步回传 Noder；静态非 `c_` 用户绝对不触碰 |
| **Outbound** | 落地机 Tag、协议、远端地址与端口 | Xray `ListOutbounds` + ProxySettings | `missing` / `mismatch` / `extra` | 缺失调用 `AddOutbound`；漂移先删后建；废弃出站调用 `RemoveOutbound` |
| **Routing** | 分流 RuleTag、出站目标关联、出口覆盖率 | Xray `ListRoutingRules` + RuleSpec | `missing` / `mismatch` / `extra` | 缺失调用 `AddRoutingRule`；废弃规则调用 `RemoveRoutingRule`；检测所有活跃落地机出站是否具备有效分流路径 |

### 3.1 异常指纹防刷屏算法
各维度发现的异常集合按规范排序拼装为字符串：
$$\text{fingerprint} = \text{Join}\left( \text{Sort}\left( \left[ \text{dimension} \mid \text{error\_type} \mid \text{resource\_key} \mid \text{detail} \right] \right), \text{";"} \right)$$
- 若 $\text{fingerprint} == \text{lastFingerprint}$：跳过上报（避免定时器每轮无意义刷日志打满 Noder 数据库）。
- 若 $\text{fingerprint} \ne \text{lastFingerprint}$ 且非空：立即调用 `/api/agent/v1/health/report`。
- 若 $\text{fingerprint} == \text{""}$ 且上一轮非空：立即上报一次 `overall_status="healthy"`，标识自愈成功闭环。

---

## 4. 业务完整时序（Mall -> Noder -> Agent -> Xray）

```mermaid
sequenceDiagram
    autonumber
    actor Mall as 商城主控 (Mall)
    participant Noder as Noder 控制面
    participant Agent as Xray Agent
    participant Xray as Xray-core (gRPC)

    Note over Noder,Agent: 阶段 1：节点注册与网络拓扑下发
    Agent->>Noder: GET /api/agent/v1/config
    Noder-->>Agent: 200 返回 Inbounds(in-443), Outbounds(landing-hk), RoutingRules
    Agent->>Xray: gRPC AddInbound + AddOutbound + AddRoutingRule
    Agent->>Agent: 落盘 managed_inbounds, managed_outbounds 到 state.json

    Note over Mall,Xray: 阶段 2：用户开通订阅 (Activate)
    Mall->>Noder: POST /internal/subscription/activate (user_uuid, plan)
    Noder->>Noder: 创建 CredentialDeployment (desired=active, rev=101)
    Agent->>Noder: GET /api/agent/v1/deployments (since_revision=100)
    Noder-->>Agent: 200 返回 user item (desired=active, rev=101)
    Agent->>Xray: gRPC AlterInbound(AddUser)
    Xray-->>Agent: OK
    Agent->>Noder: POST /api/agent/v1/deployments/report (applied=active, rev=101)
    Noder-->>Agent: 200 { accepted: 1 }

    Note over Agent,Xray: 阶段 3：四维巡检与自愈 (Audit Loop)
    Agent->>Xray: 定期探测 ListInbounds, ListInboundUsers, ListOutbounds, ListRoutingRules
    alt 检测到 Xray 进程被意外杀死重启 (Uptime Reset)
        Agent->>Agent: 发现内存用户与出入站全空
        Agent->>Xray: 自动从 state.json 全量灌入 Inbounds, Outbounds, Routing, Users
        Agent->>Noder: POST /api/agent/v1/health/report (overall_status=healthy)
    end

    Note over Mall,Xray: 阶段 4：用户到期/退款阻断 (Release / Revoke)
    Mall->>Noder: POST /internal/subscription/release (user_uuid)
    Noder->>Noder: 更新 CredentialDeployment (desired=revoked, rev=102)
    Agent->>Noder: GET /api/agent/v1/deployments (since_revision=101)
    Noder-->>Agent: 200 返回 user item (desired=revoked, rev=102)
    Agent->>Xray: gRPC AlterInbound(RemoveUser)
    Agent->>Noder: POST /api/agent/v1/deployments/report (applied=revoked, rev=102)
    Note over Mall,Xray: 阻断立即生效
```

---

## 5. 控制面（Noder）需配套落地的开发任务清单

为配合 Agent 现已实现的四维能力，Noder 侧需在 `/api/agent/v1` 下新增与补充以下实现：

1. **`GET /api/agent/v1/config` 端点支持**：
   - 根据 Agent 绑定的节点模型，生成该节点对应的入站配置（协议、监听端口、Reality 公私钥、证书）、绑定的落地机出站以及分流路由规则；
   - 携带全局 `revision` 版本号。
2. **`POST /api/agent/v1/health/report` 接收与持久化**：
   - 接收 Agent 差异上报的四维巡检健康状态；
   - 存入 `agent_node_health_logs` 表，并在管理后台提供节点四维状态（Inbound/User/Outbound/Routing）红绿灯可视化与告警通知。
3. **数据库表与迁移（Migrations）**：
   - `node_inbounds`：管理节点的入站监听规范与 Reality 密钥；
   - `node_outbounds`：管理落地机专线出口；
   - `node_routes`：管理分流策略；
   - `agent_node_health_reports`：保存巡检报告与异常列表。
