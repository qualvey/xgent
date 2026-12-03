
### TC-06: Xray 重启全量自动灌入与自愈
- **测试目的**：验证由于 Xray 动态注入用户完全驻留在内存，在 Xray 重启进程后 Agent 能自愈重灌。
- **执行步骤**：
  1. 确保系统中至少有 1 个 `active` 状态的用户；
  2. 重启本地 Xray 进程：
     ```bash
     sudo systemctl restart xray
     ```
  3. 观察 Agent 控制台输出。
- **预期结果**：
  1. Agent 的健康探针探测到 gRPC 断开，触发重连；
  2. 重连成功后，触发 `RegisterOnReconnect` 监听器；
  3. Agent 打印：`[INFO] Xray connection recovered! Starting automatic re-apply of all active users...`；
  4. Agent 将本地 `state.json` 中的全部 `active` 用户自动调用 `AddUser` 重新注入 Xray；
  5. 整个自愈过程在 3~5 秒内自动完成，无需控制面参与。

---