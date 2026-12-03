# Xray Agent

Noder 数据面执行器，部署在线路机（Landing / Line Server）上，负责从 Noder 控制面拉取凭证期望（`desired_state`），收敛至本地 Xray-core 实例，并上报应用状态（`applied_state`）与流量数据。

---

## 核心特性

- **Pull 架构与自愈**：适应 NAT / 防火墙环境，主动向 Noder 轮询并同步状态。
- **Xray 重启容灾（零丢凭证）**：通过 gRPC 保活探测实时监控 Xray 进程，Xray 重启/断网恢复后**秒级全量自愈重灌**（内存态用户自动还原）。
- **无 Update 原语的原子 Upsert**：在 Xray 原生仅支持 `AddUser` / `RemoveUser` 的限制下，支持配置原子轮转（`RemoveUser` -> `AddUser`）。
- **增量同步与全量对齐**：支持 `since_revision` 增量拉取及分页保护，杜绝误删在用凭证。
- **差异上报风暴抑制**：仅上报状态变动或失败项，支持 `stale_revision` 冲突判定。
- **Xray 合规巡检**：每 `xray.audit_interval_sec`（默认 10s）核对 Xray 实际用户与上游期望，异常自愈并主动上报 Noder。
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
│   ├── logger/
│   │   ├── logger.go        # 结构化日志与凭据自动脱敏中间件
│   │   └── logger_test.go   # 脱敏测试
│   ├── model/
│   │   ├── types.go         # 契约数据结构模型
│   │   └── types_test.go    # 序列化测试
│   ├── sync/
│   │   ├── engine.go        # 协调器（生命周期管理、优雅排空、工作协程编排）
│   │   ├── engine_test.go   # 协调器生命周期与启停排空单测
│   │   ├── interfaces.go    # 细粒度接口定义（遵循接口隔离原则 ISP）
│   │   ├── reconciler_user.go # 用户凭证收敛执行器
│   │   ├── reconciler_node.go # 入站/出站/路由配置收敛执行器
│   │   ├── worker_traffic.go  # 流量采集与上报 Worker
│   │   ├── worker_audit.go    # 多维合规巡检与指纹过滤 Worker
│   │   ├── store.go         # 本地 0600 持久化状态快照与 StateStore 接口
│   │   └── store_test.go    # 状态持久化与并发拷贝安全测试
│   └── xray/
│       ├── manager.go       # Xray gRPC 控制器与重连监控
│       └── manager_test.go   # gRPC 操作与自愈重连测试
├── Makefile                 # 标准构建、代码风格与竞态测试脚本
├── config.example.yaml      # 配置文件示例
├── docs/api.md              # 对接 API 文档 (私有 spec 不随开源发布)
└── xray-agent.service       # systemd 服务模板
```

---

## 快速开始

### 编译
```bash
make build
# 或直接编译
GOWORK=off go build -o bin/xray-agent ./cmd/agent
```

### 代码检查与单测
```bash
# 代码格式化与静态检查
make fmt
make lint

# 运行全量单元测试与并发竞态检测
make test-race
```

### 运行
```bash
./bin/xray-agent -config config.example.yaml
```
## todo
