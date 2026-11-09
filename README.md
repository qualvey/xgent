# Xray Agent

Noder 数据面执行器，部署在线路机（Landing / Line Server）上，负责从 Noder 控制面拉取凭证期望（`desired_state`），收敛至本地 Xray-core 实例，并上报应用状态（`applied_state`）与流量数据。

---

## 核心特性

- **Pull 架构与自愈**：适应 NAT / 防火墙环境，主动向 Noder 轮询并同步状态。
- **Xray 重启容灾（零丢凭证）**：通过 gRPC 保活探测实时监控 Xray 进程，Xray 重启/断网恢复后**秒级全量自愈重灌**（内存态用户自动还原）。
- **无 Update 原语的原子 Upsert**：在 Xray 原生仅支持 `AddUser` / `RemoveUser` 的限制下，支持配置原子轮转（`RemoveUser` -> `AddUser`）。
- **增量同步与全量对齐**：支持 `since_revision` 增量拉取及分页保护，杜绝误删在用凭证。
- **差异上报风暴抑制**：仅上报状态变动或失败项，支持 `stale_revision` 冲突判定。
- **安全与合规**：`state.json` 强限制 `0600` 权限，日志脱敏（遮蔽敏感 UUID/密码/邮箱）。
- **P1 流量上报幂等**：基于 `report_id` UUID 防重试重复扣费。

---

## 目录结构

```
.
├── cmd/
│   └── agent/
│       └── main.go          # 程序入口、信号监听与生命周期管理
├── config/
│   ├── config.go            # 配置模型与环境变量覆盖
│   └── config_test.go       # 配置测试
├── internal/
│   ├── client/
│   │   ├── noder.go         # Noder HTTP 客户端（心跳/拉取/上报）
│   │   └── noder_test.go    # 客户端单元测试
│   ├── model/
│   │   └── types.go         # 契约数据结构模型
│   ├── sync/
│   │   ├── engine.go        # 核心收敛引擎（状态机收敛/定时调度/流量采集）
│   │   ├── engine_test.go   # 收敛引擎与 Xray 自愈全流程测试
│   │   ├── store.go         # 本地 0600 持久化状态快照
│   │   └── store_test.go    # 状态持久化与权限测试
│   └── xray/
│       └── manager.go       # Xray gRPC 控制器与重连监控
├── config.example.yaml      # 配置文件示例
├── spec.md                  # 对接规范（v1.1）
├── noder-alignment.md       # Noder 接口研发对齐文档
└── xray-agent.service       # systemd 服务模板
```

---

## 快速开始

### 编译
```bash
go build -o bin/xray-agent ./cmd/agent
```

### 运行单元测试
```bash
go test -v ./...
```

### 运行
```bash
./bin/xray-agent -config config.example.yaml
```
