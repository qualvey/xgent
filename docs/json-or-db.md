Ran list repository files
Ran search for state.json usage
Ran list internal/sync files
Analyzed store.go:L1-150
Analyzed state.json:L1-46
Analyzed spec.md:L260-350

从当前的架构定位和工程实践来看：**现阶段不需要、也不推荐升级为外部数据库；即使是嵌入式数据库（如 SQLite / bbolt），目前也还不是必须的。**

核心结论是：**`xray-agent` 只是边缘节点（Data Plane），真正的权威数据源（Source of Truth）在上游控制面（Noder）。本地的 `state.json` 本质上是一个「本地状态快照与断电恢复缓存」，而非真正的业务数据库。**
以下从架构定位、现有优势、局限性演进以及如果升级的选型建议做详细剖析：

---

### 一、 为什么当前用 `state.json` 就足够了？

1. **数据规模极其有限**
   - 单台边缘线路机（Edge Node）挂载的用户数通常在 **几十 ~ 几千**（即便是超大节点一般也不过上万）。
   - 几千个用户的凭证与状态快照，JSON 序列化后体积仅在 **几百 KB 到 1~2 MB** 之间。
2. **读写模型与性能**
   - **读**：Agent 启动时一次性加载到内存中的 `sync.RWMutex` + `map[string]*LocalUserState`，运行时的增删查改全部在内存纳秒级完成。
   - **写**：只有在每次 Reconcile 收敛变动后才会触发一次落盘（批处理写入，不是每秒几千次的 OLTP 事务）。
3. **数据安全性已得到保障**
   - 当前代码已采用 **「写临时文件 (`.tmp.<nano>`) + `0600` 权限 + POSIX `os.Rename` 原子替换」** 机制。即便是突发断电或 Agent 异常崩溃，也不会产生半损坏的残缺文件。
4. **运维排障与可观测性极佳**
   - 生产排障时，运维工程师可以直接在宿主机执行 `cat state.json | jq .`、`grep` 查看当前节点有哪些用户、版本号 (`revision`) 是多少、哪些处于 `failed` 状态。
   - 不需要机器上安装额外的 CLI 工具（如 `sqlite3` 或 `redis-cli`）。
5. **部署与交叉编译零负担**
   - 纯 Go 标准库（`encoding/json` + `os`），没有 CGO 依赖，可以轻松跨平台交叉编译（Linux amd64、arm64、甚至轻量路由器架构），二进制产物纯静态单文件。

---

### 二、 什么时候才真正需要从 JSON 升级？

如果出现以下几种场景，JSON 文件才成为真正的技术瓶颈：

| 触发场景 | 问题所在 |
|---|---|
| **单机用户量达数万~十万级** | 每次任何用户变更都需要把全量用户 map 重新 `json.MarshalIndent`，造成瞬时 CPU 飙高和写放大。 |
| **引入高频离线日志/流量缓冲** | 如果要求在**上游 Noder 长时间断网**时，Agent 本地能够离线缓存数百万条流量采集记录（点对点追加、不断写盘），JSON 无法支撑 append-only 的大吞吐写入。 |
| **细粒度原子单条事务更新** | 业务要求每次单个用户的微小变动必须立即可靠落盘，不能接受全量快照的批量刷新。 |

---

### 三、 如果未来升级，应该选什么？（选型建议）

如果后续真有上述需求，**绝对不建议升级为独立数据库服务（如 MySQL / PostgreSQL / Redis）**，这会破坏边缘 Agent 的无状态与轻量特性，引入外部依赖与单点故障。推荐的选择是：

1. **首选方案：嵌入式 KV 数据库 —— `bbolt` (BoltDB)**
   - **原因**：纯 Go 实现（无 CGO），单个文件，天然支持 ACID 事务，基于 mmap，读取速度等同于内存，稳定度经受过 etcd 等顶级分布式系统的考验。
   - **适用**：KV 读写、凭证存储、单条精准更新。
2. **次选方案：嵌入式纯 Go SQLite —— `modernc.org/sqlite`**
   - **原因**：支持复杂 SQL 条件查询，纯 Go 编译无 CGO 依赖。
   - **缺点**：对于 Agent 仅按 `email` 或 `credential_id` 寻址的场景而言偏重，存在一定 SQL 解析开销。

---

### 四、 当前阶段的最佳优化路径

现阶段无需替换为 DB，建议按如下方向保持架构弹性与性能：

1. **接口抽象（解耦底层存储）**
   在 `internal/sync/store.go` 中抽象出 Interface，例如：
   ```go
   type StateStore interface {
       Load() error
       Save() error
       GetUser(email string) (*LocalUserState, bool)
       SetUser(u *LocalUserState)
       RemoveUser(email string)
       GetAllActiveUsers() []*LocalUserState
   }
   ```
   未来若需要切成 `bbolt`，只需增加一个实现类，对 `sync.Engine` 的上层调用完全透明。
2. **写盘防抖/节流（Debounce）**
   如果增量同步非常频繁，可以在内存变更后通过 Timer 做小幅防抖（如 500ms 内合并多次变更只写一次盘），避免磁盘 IO 颠簸。