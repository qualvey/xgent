# 入站控制（Inbound）下一步计划：替换 3x-ui，成为 Noder 边缘楔子

> 目标：Agent 从"只管用户"扩展到"管入站"，单机替换 3x-ui 的手工运维。
> 前提判断（已验证代码）：Agent 当前**完全不碰 Xray 进程与配置文件**（`xray-agent.service` 仅 `Wants=xray.service`，Xray 需外部预装+手写 config）；好消息是 Xray-core 原生支持 `AddInbound/RemoveInbound` gRPC 动态热加载（`command_grpc.pb.go`），且已有 `ListInbounds` 可做比对。

## 1. 总体设计（推荐方案）

**声明式收敛，复用现有 Pull 模型**：Noder 存 inbound 期望 → Agent 周期拉取 → 与 Xray 实际比对 → 收敛。这与现有用户收敛（desired/applied、指纹去重、差异上报）是同一套方法论，不要另起一套。

**渲染位置**：Noder 下发**协议无关的精简 schema**（端口、transport、TLS/Reality 参数），Agent 侧内嵌 Go template 渲染成 Xray 原生 config。Noder 不耦合 xray-core 版本细节，版本适配只改 Agent。

**应用方式：动态 API 为主，配置文件为灾备**
- 主路径 `AddInbound/RemoveInbound`：加新 inbound 不影响现存连接；改存量 inbound 才做 remove+add（只断该 inbound，不断整机）。远优于整机 restart。
- 注意坑：动态 inbound 纯内存，Xray 重启即丢 → 启动顺序必须是 **先重建 inbounds，再重灌 users**（现有 `ReapplyAllActiveUsers` 前加一步）。`state.json` 记录 agent 拥有的 tag+配置 hash，做归属判定（`ListInbounds` 分不清静态/动态）。
- 首次冷部署：`xray-agent bootstrap` 子命令渲染最小 Xray config（含 API 入口）+ 起 systemd，之后切动态接管。

**证书与密钥分工**
- TLS（域名）：本机 acme（acme.sh/certbot）申请续期，Agent 只消费**路径约定**；到期巡检告警（audit 扩展）。
- Reality：私钥本机生成一次落盘 0600，**公钥上报 Noder**（Noder 组装客户端订阅链接用）；SNI/域名/shortId 由 Noder 下发。
- 订阅链接组装归 Noder（它有 grant+credential+endpoint+inbound 全量），Agent 不碰。

## 2. 分阶段交付

### Phase 0：契约冻结（Noder × Agent 对齐，1 周）
- 定义 endpoint 维度的 inbound 期望 schema，MVP 只定 4 个模板：`vless+tcp+reality+vision`、`vless+ws+tls`、`trojan+tls`、`ss`。
- 字段：`inbound_tag / protocol / port / transport{type,path,host} / security{none|tls|reality} / tls{cert_path,key_path,domain,alpn} / reality{sni,short_id,fp} / sniffing`。
- 下发通道：复用 `GET deployments` 顺带？否——独立 `GET /api/agent/v1/endpoints/config`（低频、带 revision），与用户快照解耦。
- 上报通道：复用 `deployments/report`（扩展 `applied_state` 到 inbound）或新增 `inbounds/report`；reality 公钥回传字段一并定。

### Phase 1：Agent 侧收敛（本仓库，2 周）
1. `config`：新增 `xray.bootstrap`（首发渲染开关、Xray 二进制/config 路径）。
2. `internal/xray`：`EnsureInbound(spec)`（List→比对 hash→Add/Remove）、`ListInboundTags`。
3. `internal/sync`：启动顺序 inbound→user；audit 扩展到 inbound 层（端口/TLS 参数漂移+证书到期告警+自愈上报）；`state.json` 加 `managed_inbounds`。
4. `bootstrap` 子命令：渲染 config → 写文件 → systemctl enable/start → 健康检查。
5. 测试：mock gRPC `AddInbound/ListInbounds` 单测 + 一台staging 实机验证（加/改/删/Xray 重启重建）。

### Phase 2：Noder 侧（另仓库，2 周）
endpoint inbound 期望 CRUD + 下发接口 + reality 公钥回传 + 订阅链接组装 + 3x-ui 用户迁移导入（3x-ui db → credential）。

### Phase 3：证书生命周期 + 替换验收（1~2 周）
acme 续期 hook、到期巡检阈值、reality 轮换流程；双跑（3x-ui 与新栈并行）→ 灰度切流 → 回滚预案（保留旧 config 快照 + 一键回切）→ 验收（§11 扩展：inbound 变更不断连、Xray 重启自愈、证书到期告警）。

## 3. 待拍板（我的倾向 inline）
1. **改存量 inbound 是否允许瞬断该 inbound？** 倾向允许（低频操作，提前窗口期执行），换来架构简单；不接受则需双 inbound 灰度，复杂度×3。
2. **证书首期是否本机 acme？** 倾向是，Noder 下发证书内容放到 Phase 3+（涉及私钥传输安全方案）。
3. **inbound tag 命名空间**：倾向 Noder 侧强制 `endpoint_id` 绑定校验 + Agent state 记录归属，不搞特殊前缀（现有 `in-443` 风格可沿用）。

## 4. 非目标
- 不接管 Xray 二进制升级（ansible/包管理做）。
- 不做流量可视化面板（Noder/Mall 侧做）。
- 不兼容 3x-ui 的 config.json 手工魔改项，原样迁移需求一律走"重建 inbound"而非"导入解析"。
