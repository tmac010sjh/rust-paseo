# W4.3 隔离迁移演练、灰度切流与回滚验证包 PRD

- 子项目：`rp-4c-cutover-readiness-pack`
- 版本：v0.1（预研合同，2026-12-08）
- 上位需求：[核心 PRD](rust-paseo-core.md) §1.2.3、§3.4、§4、§5。
- 状态：前置 `rp-4a-node-client-compat-e2e`、`rp-4b-high-concurrency-bench` 尚未完成；本轮交付上限 25%，不得宣称生产可割接。

## 1. 目标与边界

交付可重复的隔离迁移与回滚验证工具包。先冻结离线合同，再在前置交付可用后接入真实 Rust 存储、Daemon、官方客户端及性能报告。任何阶段都不执行生产切换、不停止生产 Node Daemon、不读写真实 `~/.paseo/`、不连接生产 6767 端口、不使用生产 Relay 身份。

本轮的输入是手工构造、已脱敏的 v0.18.2 风格数据，覆盖配置、身份文件、Project、Workspace、Agent、扩展字段及不透明文件。它模拟生产目录布局，但没有生产数据来源。脚本不是生产数据导出器，不接收真实 home 参数。以后如需读取生产快照，须先补充脱敏规则、明确快照一致性边界并更新本 PRD。

“零丢失零损坏”的当前口径为**脱敏输入 → 隔离快照 → 加载副本**的路径集合、目录集合、字节数、SHA-256 完全一致；不把有意脱敏说成与原始生产字节一致，也不把复制成功说成 Rust 已加载成功。

## 2. 冻结 CLI 合同 v1

```text
python3 -B scripts/cutover_verify.py --dry-run [--report NEW_REPORT.json]
python3 -B -m unittest discover -s tests -p 'test_cutover_*.py' -v
python3 -B scripts/cutover_oracle.py [--node-baseline READ_ONLY_GETPASEO_ROOT]
```

- `--dry-run` 必选；没有执行生产模式的选项，没有任意 shell/服务管理入口。
- 每次在脚本自己创建的临时目录内生成 source-home、snapshot-home、load-home 与路由状态；结束自动清理。
- 仅向 `127.0.0.1:0` 申请并持有两个隔离端口作路由模型地址，不发出网络请求、不启动 Daemon。
- stdout 仅输出一份 JSON；退出 0 表示**离线原型检查**通过，2 表示检查/参数/IO 失败。失败输出固定错误码，不带原始文件内容、异常文本或凭据。
- `--report` 只创建新文件（0600），拒绝覆盖、符号链接和 `.paseo` 路径。stdout 与报告内容相同。
- Oracle 脚本只导入只读 Node v0.18.2 模块，加载本脚本生成的临时副本；不运行 Node Daemon，也不调用可能生成身份的 `loadOrCreate*` API。无基线时明确失败，不假装通过。

## 3. 冻结数据结构 v1

### 3.1 合成语料

`tests/fixtures/cutover/synthetic_home.json`：

```json
{"schema_version":1,"synthetic":true,"empty_dirs":["creations/empty"],"files":{"config.json":{"encoding":"json","value":{"version":1}}}}
```

`encoding` 只允许 `json`、`text`、`base64`；路径必须为规范 POSIX 相对路径，无 `..`、绝对路径或 `.paseo` 分量。身份与 credential 都是公开测试值，不可用于远端连接。语料内的工作目录路径仅作为元数据，不创建、不访问。

### 3.2 完整性清单（仅内部使用）

每个相对路径记录 `kind`（file/dir）；文件另记 `bytes`、`sha256`。清单包含未知文件和空目录，拒绝软链接、硬链接、FIFO 等特殊文件；不静默跳过。源文件另以 inode、设备号、权限、mtime/ctime 检查读取前后未被改写。摘要由排序后的规范 JSON 求 SHA-256。报告仅公布总数与聚合摘要，不公布路径、文件级摘要或身份值。

### 3.3 演练路由与回滚日志

```json
{"schema_version":1,"generation":0,"active":"node","endpoint":"127.0.0.1:<isolated-port>"}
```

- `route.json` 是隔离模型的唯一活动路由；候选 active 为 `rust`，generation 加 1。
- `rollback.json` 先持久化原始路由及候选路由，再通过同目录临时文件 + fsync + `os.replace` + 父目录 fsync 更新 route。
- 锁覆盖读取、日志与替换，检查完整原始/候选状态，拒绝过期或意外路由；第二次 rollback 幂等。
- 演练计时包含回滚日志读取、原子替换、fsync 与状态复核，要求 < 10,000 ms。此数据仅表示本机文件路由模型，不承诺真实 WS/Relay 重连在十秒内恢复。
- 当前原型不实现进程启停、生产路由适配器、跨主机事务或新旧存储双写；实际灰度写入隔离与回灌策略是正式阶段门禁。

### 3.4 结构化报告

必有：`schema_version:1`、`status:passed|failed`、`scope:offline_rehearsal`、`ready_for_production:false`、`checks`、`snapshot`、`rollback`、`pending_gates`；失败有固定 `error_code`。

`snapshot` 提供 `files`、`directories`、`bytes`、`manifest_sha256`、`agents`、`projects`、`workspaces`；`rollback` 提供 `elapsed_ms`、`budget_ms:10000`、`restored`。通过只代表实际执行的检查，真实未执行事项必须列在 pending_gates，不以 skipped 冒充 passed。

Oracle 报告只公布投影摘要是否匹配、计数和只读检查；原始投影在进程间内部传递，不输出到日志。它对照 Python 原型与 Node 真实加载器，并非 Rust 差分验收。

## 4. 本轮离线验收

1. 完整复制配置/身份/Agent/Project/Workspace/不透明文件/空目录，源保持不变，三份清单相等。
2. 最小结构投影保留已归档 Agent、元数据、关联；对旧 `featureValues`、默认字段与 `allowedHosts` 做明确的 Node 对照。
3. 删除、添加、单字节破坏、格式损坏、重复 ID、路径逃逸、链接/特殊文件等用例应失败；失败不暴露文件内容。
4. 原子切换、十秒内文件路由回滚、重复回滚、替换失败后的日志恢复、并发锁与过期状态检查可离线重现。
5. Node Oracle 用同份合成语料调用 AgentStorage 与 FileBacked Project/Workspace Registry，确认无记录被静默跳过且文件不变。

## 5. 正式阶段门禁与未决差异

- 当前仓库 `paseo-storage`、`paseo-daemon` 与 CLI 均为占位实现：**尚不能证明 Rust 实际加载及写回零损坏**。前置完成后适配其真实 CLI，不预造不存在的启动参数。
- 接入 W4.1 的真实 Node/CLI 兼容报告，W4.2 的同口径负载报告，P99 < 50ms、RSS < 35 MiB 等阈值由其真实测量决定。
- 官方 `app.paseo.sh` + Relay：独立 home/端口、新生成的隔离身份、隔离 relay/mock relay；人工或自动页面全流程、Noise 互通、断线重连、终端、灰度失败回滚，均待真实集成验证。
- 原子文件路由是算法原型，正式入口需要说明哪个进程消费路由、旧长连接如何排空、新旧 home 如何隔离及回滚后写入如何保全。禁止拿文件 rename 时间当完整服务恢复时间。
- 生产切换仍需独立授权；本任务不提供可意外执行的生产切换开关。

## 6. 文件路径台账（本子项目）

| 路径 | 职责 |
| --- | --- |
| `docs/prd/rp-4c-cutover-readiness-pack.md` | 需求、CLI/数据合同、未决差异与本台账 |
| `scripts/cutover_verify.py` | 纯标准库离线快照/路由/回滚原型 |
| `scripts/cutover_oracle.py` | 隔离 Node 差分对照驱动 |
| `tests/cutover_node_oracle.mjs` | 只读 Node 加载器适配 |
| `tests/fixtures/cutover/synthetic_home.json` | 无生产数据的固定语料 |
| `tests/test_cutover_verify.py` | 离线完整性、安全边界与故障注入测试 |
| `docs/CUTOVER.md` | 操作流程、报告口径、官方客户端/Relay 门禁 |
| `docs/validation/rp-4c-pre-research.json` | 本轮脱敏验收证据 |

按用户范围约束不修改 `AGENTS.md` 或 `docs/ROADMAP.md`，台账维护在本 PRD。
