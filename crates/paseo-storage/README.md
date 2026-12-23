# paseo-storage

对应需求为 [核心 PRD §3.1 W1.3](../../docs/prd/rust-paseo-core.md)。本 crate 只实现显式 home 下的持久化与索引，不绑定生产目录或端口。`Storage::open(home).await` 返回可廉价克隆的 facade，daemon 应按 home 打开一次并共享克隆。

| API | 磁盘布局与行为 |
| --- | --- |
| `HomeStorage` | `config.json` 对象、`server-id` / `local-credential` 换行文本、`daemon-keypair.json` v2 / 32 字节标准 Base64 密钥。支持 BOM 配置、私有原子落盘、稳定 server-id、凭据轮换和删除；密钥由 relay 层生成后保存，也可传生成闭包实现首次创建。损坏密钥报错，不静默更换身份。 |
| `JsonRegistry` | `projects/projects.json`、`projects/workspaces.json` 均为 Node 格式数组，分别以 `projectId` / `workspaceId` 索引。未知字段保留；无效或重复 ID 阻止打开，避免覆盖损坏文件。 |
| `AgentStorage` | 启动扫描旧 `agents/<id>.json` 和现行 `agents/<cwd-directory>/<id>.json`，重复 ID 选最新 `updatedAt`（时间相同则按排序后最后一个路径），保留全部有效路径用于移动和删除。损坏文件跳过并通过 `load_issues()` 报告不含内容的诊断。 |
| `TimelineStore` | Rust 扩展 `timelines/<agent-id>.jsonl`，逐行追加 `seq / timestamp / item`，保留 `turnId`、`providerMessageId` 等附加字段；`tail` 优先倒读热文件，完整快照/追加会验证历史，崩溃留下的半行或首次损坏行之后的内容先写入 0600 隔离文件，再发布有效前缀。范围查询使用稀疏、分批、带版本戳与记录校验的 Timeline 索引；已知热追加只更新最后一个开放批次，外部改写安全重建。 |
| `CreationStore` | 沿用 Node SHA-256 收据 `.json` 与资源 `.claim` owner 文本。请求 lease 串行化同一 key 的执行，fingerprint 冲突拒绝覆盖；claim 原子排他发布，同 owner 重入、异 owner 冲突。 |

所有异步磁盘工作均通过 `spawn_blocking` 执行。配置、身份和收据替换使用同目录私有临时文件、文件同步和 rename；Unix 下同步目标目录。索引按 32 个独立 `RwLock` 分片；磁盘写入期间不持有索引锁，成功后才发布缓存。每个 Agent 独立排队，注册表因兼容单一 JSON 数组而分别按文件排队。已进入磁盘线程的写事务会在调用者取消后继续完成，避免磁盘与缓存分离。

`get`、`list_all`、`list_active`、Agent 的 workspace 过滤均只读缓存。列表是跨分片的弱一致快照；单记录修改按自己的写队列提交。外部文件修改在重新打开 store 后生效，不在每个请求中重新扫描。配置层保留原始 JSON 设置，由 daemon/provider 消费层负责其运行时 schema 和迁移；本 crate 不执行 provider 程序。Agent ID 和目录分量拒绝路径穿越；cwd 映射遵循 Node `path.win32.parse` 的跨平台规则，但拒绝映射为 `.` 或 `..` 的不安全 cwd。

Node v0.18.2 的 timeline store 本身只有内存，历史恢复来自 Provider；新增 JSONL 不修改 Agent JSON，也不会自动导入 Provider 原生日志。`tail(id, N)` 从热文件尾反向按 8 KiB 读取，内存只保留所需行和一个不超过 4 MiB 的行缓冲，返回 `bytes_read` 供验证。tail 不会修复或隔离损坏历史；普通追加/完整快照在稳定事务锁下校验历史，半行或完整无效行之后的所有剩余字节被精确隔离后才截断。带 head/generation 的条件追加先比对有效前缀，不匹配时不会改动任何历史字节。Sidecar 以最多 128 行为一批索引偏移，校验源身份/版本与自身校验和；范围读取二分定位并解析命中批次。已知内部追加只扫描未满批次与新行；意外文件替换/改写会丢弃缓存并重建。

**归档读回（[PRD §3.1.1](../../docs/prd/rust-paseo-core.md)）**：`compact_archive(id, through_seq)` 发布一个 SHA-256 命名的 JSONL 前缀及 `<id>.archive.json` 清单。它只复制物理事件，不压缩、不自动清理旧段，也不授权删除热文件。新冷段使用 `.cold`，避免和另一合法 Agent 的热文件重名；仍可按清单读旧 `.jsonl` 段和新旧混合链，v3 的可选 `cold:true` 与段序一起纳入根摘要，不按目录猜测替代文件。旧版读者不认识新路径，升级读者后再启用新发布。`read_archive_range` 在同一 Agent 的事务锁下独立读取冷副本，既有锁可共享；`read_range` 保留退休空洞并拼接热后缀。`snapshot` 始终核验整段及与热文件重叠的字节，固定文件描述符及边界，换版、追加和旧归档被移除不改变旧快照。`scan` 为流式接口，可能在已经回调部分行后发现错误；只有整个调用成功后才能提交消费结果。

`extend_archive(id, through_seq)` 要求已有非空归档和完整热源，返回 `TimelineArchiveChain`。它在同一事务中核对旧链和热前缀，按物理行续封，不以序号差填补空洞。最多 8 段，每个新增块最多 1,048,576 行；空间不够时按每腾一槽需重写的旧字节选择连续段归并，保留区间外文件。仍放不下时拒绝换根，可显式调用 `compact_archive` 整封。不含压缩段的多段或缩短后的清单用 v3，含压缩段的用 v4，绑定有序段描述和最高已封物理序号；缩短不允许写入器复用已封序号。只在全部文件同步后一次切换清单，旧文件不会自动删除。

每个 129 至 1,048,576 行的未压缩新段同时写入私有 `.cidx`，清单记录索引 SHA-256。冷分页按末序号二分，尾页按物理行号定位；每批最多 128 行，校验所读批次的原始字节摘要。每个 Store 与其克隆共享 8 个缓存分片，每片最多 8 个目录和 56 个窗口，每个窗口至多 128 条批次记录。冷文件换版、索引损坏或丢失时回退完整扫描，不修复或覆盖损坏文件；更小或更大的段及 v0/v1 清单仍走完整扫描。`read_range` 只复用已核对的冷热重叠版本；同一 Store 持锁成功完成的纯追加可更新缓存中的核对结果，外部追加或改写须重新核对。时间戳和摘要用于发现文件损坏，不抵御同时伪造清单和文件的写入者。

`compact_compressed_archive(id, through_seq)` 将完整热源的非空前缀封成一个 `.zarc`，不删除热数据。每段最多 8192 个独立帧，每帧最多 128 行且原文不超过 4 MiB + 1 B。分页校验所有段的内置目录，并验证所读帧；损坏时报错，不按 JSONL 回退。每个 Store 共 8 个压缩目录槽，同一条链按段位置错开，复用时仍核对路径、清单边界与文件版本。

**显式裁剪**：先封段，再用 `trim_archive_prefix(id, through_seq)` 裁去与当前清单末序号、历史封存水位完全一致的热前缀，至少保留一条完整热记录。此后写入依赖冷段、清单和 `<id>.trim.json` 凭据。再次封段并裁剪用 `advance_trimmed_archive(id, through_seq)`，不要重用要求完整热源的接口。以热文件原子替换为提交点，`<id>.trim.wal` 记录前后两代；中断后由存储层核验并回退或重做，不能手动删 WAL。推进结果不明时可用相同序号重试。

**没有裁剪凭据时**，热文件丢失只能恢复已归档前缀；若只剩序号高于归档末行的热后缀，可以只读拼接，但不允许写入、修复或执行原热文件偏移上的 marker redo。`tail` 不用于验证全量一致性：热文件缺失或独立后缀不足 N 行时才从归档补齐，`bytes_read` 计入冷热历史的实际读取量（包括失败批次及回退，不含清单和索引）；`complete_len` 始终只计热文件完整行字节。`control`、`children_snapshot` 可在无待处理 marker redo 的只读模式下读取同代元数据。

**旧冷段与孤立索引 TTL（[PRD §3.1.1](../../docs/prd/rust-paseo-core.md)）**：`store.timelines.cleanup_archives(ArchiveTtlPolicy::default()).await?` 显式推进一批；`cleanup_archives_at(policy, now)` 支持指定时钟。默认 7 天，按文件 mtime 而非失去引用的时间计算，满期可收，未来时间保留。每批最多检查 256 个目录项（含无关文件），克隆共享游标；`cycle_complete` 表示本次遍历到末尾，再次调用开始新一遍。查看 `errors` 和 `skipped_active`，忙锁及扫描期间变更的文件留待后续轮次。`unlinked_bytes` 是已删除目录项的逻辑长度，固定快照仍能用原 FD 重放，不承诺这些字节已从磁盘释放。

只在清单有效非空、仅含 `.cold` 或 `.zarc` 且没有缩短水位欠账时回收。规划和提交都跳过存在裁剪 WAL 的 Agent。按 Agent 分组，锁外流式验证现行冷链与候选，旧段须被现行链逐行原样覆盖；`.cidx` 须通过格式与摘要检查。非阻塞重新获取该 Agent 的事务锁，复核根和文件版本，目录同步后才 unlink 并再次同步。预算只限制目录项数；验证大段会读取完整冷文件，应在后台按需调用。缺失清单、旧格式混合根、唯一或损坏的冷数据、热源、隔离证据和已删除 Agent 的整条历史都不由此入口清理。与其他存储事务一样，要求写入方遵守同一锁协议，不能防御可任意改写目录的进程。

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
CARGO_INCREMENTAL=1 cargo test --offline --locked -p paseo-storage
CARGO_INCREMENTAL=1 cargo clippy --offline --locked -p paseo-storage --all-targets -- -D warnings
# 万级 Agent 建索引与无盘查询；百万行二次裁剪、持久追加与跨段读
cargo test --offline --locked -p paseo-storage --release --test agent_scale -- --nocapture
cargo test --offline --locked -p paseo-storage --release --test timeline_scale -- --ignored --exact million_row_advance_reopen_writers_and_pages --nocapture
# 归档 TTL、真实跨进程中断、锁外校验与锁内重查
CARGO_INCREMENTAL=1 cargo test --offline --locked -p paseo-storage --test timeline_archive_cleanup
CARGO_INCREMENTAL=1 cargo test --offline --locked -p paseo-storage --lib archive_cleanup_
# 8 槽归并与显式整封对照、SIGKILL、双百万行段与窗口复读
cargo test --offline --locked -p paseo-storage --release --lib archive_v3_ -- --include-ignored --nocapture --test-threads=1
# 单独测百万行冷归档，需约 210 MiB 临时磁盘空间
CARGO_INCREMENTAL=1 cargo test --offline --locked -p paseo-storage --test timeline_scale million_row_archive_index_vs_full_scan -- --ignored --nocapture
```

27 个测试覆盖原子替换/失败回滚/取消、并发更新、旧目录迁移和重复文件清理、无盘索引读取、timeline 多实例追加/崩溃恢复/Unicode 分块、请求 singleflight、claim 冲突、活动租约与未知结果保护、TTL 游标与定时引擎。`tests/node_oracle.mjs` 只向具有隔离标记的 tempfile home 写数据；真实 Node v0.18.2 创建文件 → Rust 读取/修改 → Node 读取和幂等重放已验证。默认使用本机 CLI 嵌套依赖中的只读 server；其他机器可用 `PASEO_NODE_SERVER_ROOT` 指向同版本包。若未安装 Node baseline，只有真实往返测试跳过，冻结的指纹和 cwd 向量仍执行。

实测证据：16 MiB 以上样本的 `tail 10` 仅读取一个 8 KiB 块，并能跳过不可解析的前部历史，读取量减少超过 99.95%。9,000 个遗留文件（4,500 收据 + 4,500 claim）在每轮 37 项预算下全部回收，首次 debug 测试单次记录为 776 ms / 306 轮；这不是与 Node 的耗时对比，也不是稳定性能基准，其他并行任务会影响耗时。整体 daemon 的 P99、RSS 与生产割接不属于本 crate 验证结论，未作达标声明。
