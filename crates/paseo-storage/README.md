# paseo-storage

对应需求为 [核心 PRD §3.1 W1.3](../../docs/prd/rust-paseo-core.md)。本 crate 只实现显式 home 下的持久化与索引，不绑定生产目录或端口。`Storage::open(home).await` 返回可廉价克隆的 facade，daemon 应按 home 打开一次并共享克隆。

| API | 磁盘布局与行为 |
| --- | --- |
| `HomeStorage` | `config.json` 对象、`server-id` / `local-credential` 换行文本、`daemon-keypair.json` v2 / 32 字节标准 Base64 密钥。支持 BOM 配置、私有原子落盘、稳定 server-id、凭据轮换和删除；密钥由 relay 层生成后保存，也可传生成闭包实现首次创建。损坏密钥报错，不静默更换身份。 |
| `JsonRegistry` | `projects/projects.json`、`projects/workspaces.json` 均为 Node 格式数组，分别以 `projectId` / `workspaceId` 索引。未知字段保留；无效或重复 ID 阻止打开，避免覆盖损坏文件。 |
| `AgentStorage` | 启动扫描旧 `agents/<id>.json` 和现行 `agents/<cwd-directory>/<id>.json`，重复 ID 选最新 `updatedAt`，保留全部旧路径用于移动和删除。损坏文件跳过并通过 `load_issues()` 报告不含内容的诊断。 |
| `TimelineStore` | Rust 扩展 `timelines/<agent-id>.jsonl`，逐行追加 `seq / timestamp / item`，保留 `turnId`、`providerMessageId` 等附加字段；自动恢复序号，崩溃留下的未结束末行在尾读时忽略、追加前截断。 |
| `CreationStore` | 沿用 Node SHA-256 收据 `.json` 与资源 `.claim` owner 文本。请求 lease 串行化同一 key 的执行，fingerprint 冲突拒绝覆盖；claim 原子排他发布，同 owner 重入、异 owner 冲突。 |

所有异步磁盘工作均通过 `spawn_blocking` 执行。配置、身份和收据替换使用同目录私有临时文件、文件同步和 rename；Unix 下同步目标目录。索引按 32 个独立 `RwLock` 分片；磁盘写入期间不持有索引锁，成功后才发布缓存。每个 Agent 独立排队，注册表因兼容单一 JSON 数组而分别按文件排队。已进入磁盘线程的写事务会在调用者取消后继续完成，避免磁盘与缓存分离。

`get`、`list_all`、`list_active`、Agent 的 workspace 过滤均只读缓存。列表是跨分片的弱一致快照；单记录修改按自己的写队列提交。外部文件修改在重新打开 store 后生效，不在每个请求中重新扫描。配置层保留原始 JSON 设置，由 daemon/provider 消费层负责其运行时 schema 和迁移；本 crate 不执行 provider 程序。Agent ID 和目录分量拒绝路径穿越；cwd 映射遵循 Node `path.win32.parse` 的跨平台规则，但拒绝映射为 `.` 或 `..` 的不安全 cwd。

Node v0.18.2 的 timeline store 本身只有内存，历史恢复来自 Provider；新增 JSONL 不修改 Agent JSON，也不会自动导入 Provider 原生日志。`tail(id, N)` 从文件尾反向按 8 KiB 读取，内存只保留所需行和一个不超过 4 MiB 的行缓冲，返回 `bytes_read` 供验证。完整但损坏的 JSON 行报错，不静默吞掉；未结束的最后一行视为崩溃残留。追加与尾读既有本地每 Agent 队列，也有文件锁，独立 store 的同时追加不会重复序号。

创建调用应在整个资源分配/提示词发送期间持有 `CreationLease`：先 `begin(kind, key, request_fingerprint(&request), initial_snapshot).await`，再 `read()` 检查已有 phase 和 `in_flight`，在首次副作用前用 `save()` 持久化阶段，然后 `claim()` 声明资源并提交结果。已完成请求直接返回已有 snapshot；遗留 `inFlight` 或 `outcomeUnknown: true` 必须由调用者调和，存储层不重发副作用。`claim` 的 `resource_exists` 由资源所有者检查后提供；存在本 owner 的 claim 时允许重入。调用方负责 phase/revision 状态机，不能把重复 `begin` 当成每次都要执行创建的信号。

跨 store 的短提交用最多 64 个 `.locks/` 文件协调。执行租约为 `.leases/<identity>` 文件上的排他文件锁；获得与回收租约文件都先取得相同 stripe 锁并使用非阻塞尝试，防止 unlink 后仍有等待者锁住旧 inode 的竞争。租约文件随过期收据删除，崩溃在写收据之前遗留的孤立租约也会过期。

TTL 引擎由宿主显式启动，并在停机时等待结束，例如：

```rust,ignore
use paseo_storage::{Storage, TtlPolicy};
use std::time::Duration;

let store = Storage::open(isolated_home).await?;
let cleanup = store.creations.start_cleanup(
    TtlPolicy::default(),
    Duration::from_secs(60),
)?;
// 把 store 的克隆交给 daemon 请求处理器。
cleanup.shutdown().await?;
```

默认终态收据保留 24 小时，未执行/损坏收据及孤立 claim 保留 7 天。年龄依据 mtime；claim 的 owner 收据仍存在时不会单独删除。活动租约、未调和的 `inFlight` / `outcomeUnknown`、未来 mtime、符号链接和未知文件均保留。每轮默认最多扫描 256 个目录项，保留游标推进根目录和租约目录；必要时下一遍清掉先于 owner 收据遇到的孤立 claim。可以用 `cleanup_at` 做可复现的管理扫描；`CleanupReport` 返回删除、保留和错误计数，不含数据内容或凭据。错误不会终止后续目录项处理。

验证命令（全部存储测试使用 `tempfile`，不打开服务端口）：

```sh
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-1c-storage-index cargo test -p paseo-storage
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-1c-storage-index cargo clippy -p paseo-storage --all-targets -- -D warnings
```

27 个测试覆盖原子替换/失败回滚/取消、并发更新、旧目录迁移和重复文件清理、无盘索引读取、timeline 多实例追加/崩溃恢复/Unicode 分块、请求 singleflight、claim 冲突、活动租约与未知结果保护、TTL 游标与定时引擎。`tests/node_oracle.mjs` 只向具有隔离标记的 tempfile home 写数据；真实 Node v0.18.2 创建文件 → Rust 读取/修改 → Node 读取和幂等重放已验证。默认使用本机 CLI 嵌套依赖中的只读 server；其他机器可用 `PASEO_NODE_SERVER_ROOT` 指向同版本包。若未安装 Node baseline，只有真实往返测试跳过，冻结的指纹和 cwd 向量仍执行。

实测证据：16 MiB 以上样本的 `tail 10` 仅读取一个 8 KiB 块，并能跳过不可解析的前部历史，读取量减少超过 99.95%。9,000 个遗留文件（4,500 收据 + 4,500 claim）在每轮 37 项预算下全部回收，首次 debug 测试单次记录为 776 ms / 306 轮；这不是与 Node 的耗时对比，也不是稳定性能基准，其他并行任务会影响耗时。整体 daemon 的 P99、RSS 与生产割接不属于本 crate 验证结论，未作达标声明。
