# Xray Agent — 项目宪法 (SITE.md)

> 生效: 2026-12-03 | 维护: 仓库所有者 | 约束所有 AI Agent 与人工作流

## 1. 核心身份

- **名称**: xray-agent (Noder 数据面执行器)
- **使命**: 部署于 Landing/线路机, Pull 方式收敛 `desired_state` 至本地 Xray-core, 上报 `applied_state` 与流量
- **受众**: Noder 控制面、运维、Xray 线路机
- **语气**: 精确、客观、可验证

## 2. 分支与开源治理 (硬性)

- **私有主干 `main`**: 含 `spec.md` / `noder-alignment.md` 等私有对接规范, **永不推送到 `origin`**. `main` 不绑定任何 remote upstream (`git branch --unset-upstream main`), 禁止 `git push` 触及.
- **开源分支 `public`**: 唯一可公开分支. 已移除私有 `spec`、补充 `LICENSE` (MIT)、`gitignore` 忽略 `bin/`/`state.json`/`config.yaml`/`xray/`/私有 spec. 仅此分支跟踪 `origin`.
- **Remote**: `origin = git@github.com:qualvey/xgent.git` (SSH). 仅 `public` 执行 `git push -u origin public`; 新分支默认不设 upstream.
- **校验**: 推送前执行 `git branch -vv` 确认仅 `public [origin/public]` 有上游; `git remote show origin` 应仅显示 `public tracked`.

```bash
# 正确
git checkout public && git push origin public
# 禁止
git push origin main
git push --all
```

## 3. 敏感数据与 `.gitignore` (硬性)

- 已忽略且永不 `git add -f`: `bin/`、`/agent`、`state.json`/`state.json.tmp.*`、`config.yaml`、`/xray/`、`.idea/`/`.vscode/`; `public` 额外忽略 `spec.md`/`noder-alignment.md`
- `config.example.yaml:14` 仅占位符 `replace-with-your-x-agent-token`; 真实 `X-Agent-Token` 走 `XRAY_AGENT_TOKEN` 环境变量或未跟踪的 `bin/config.yaml` (明文, 已验证 `agt_live_...` 仅本地)
- `state.json` 落盘为明文 `uuid/password` (设计如此, `0600`), 日志侧由 `internal/logger/logger.go:14,37,94` 脱敏为 `******`

## 4. 架构与文件结构

```
cmd/agent/main.go | config/ | internal/client,logger,model,sync,xray | docs/ | Makefile
spec.md / noder-alignment.md  # 私有, 仅 main
LICENSE                      # 仅 public
```

## 5. 工作流约束

- 验证优先: 改动后跑 `make fmt && make lint && make test-race`
- 日志禁止明文: 任何 `slog` 字段 `password/uuid/token/private_key/secret/email/error` 必须经 `MaskUser`/`MaskError`
- 分支同步: `main` 新特性需 `git checkout public && git merge main` (保留 `public` 对 spec 的删除)

## 6. 路线图

- [x] 忽略配置与私有 spec, 补充 MIT LICENSE
- [x] 建立 `public` 开源分支并推送至 `qualvey/xgent`
- [ ] 持续保持 `public` 与 `main` 代码同步 (除 spec)
