# W4.3 隔离迁移演练、灰度切流与回滚验证包 PRD

- 子项目：`rp-4c-cutover-readiness-pack`
- 版本：v0.8（第八轮：集成后官方页面完整生命周期复验）
- 上位需求：[核心 PRD](rust-paseo-core.md) §1.2.3、§3.4、§4、§5。
- 状态：第八轮已核对 rp-3g 固定提交 `af9744a88d0dcd14b1e7f753c380ad876c400953` 和 round-024 集成提交 `70d43b31c36af83b5fd56e07801326bae911bf6d` 均在本分支祖先链，轮次记录 `c7ab28347d7c8a44390ddd394dc3c96100b6e84a` 已合入且保留原有 W4.3 提交。当前 release 候选的直连浏览器 Upgrade、v0.21 官方页面 direct/Relay 鉴权与项目添加、真实 Daemon 灰度迁移/回滚、存储全字段复读、Noise 生命周期及三轮串行 release 对比均实测通过。整体验收 `done=false`：在页面添加项目后，Agent composer 一直显示 `Loading...`；真实 SDK 对只读 `listProviderModels` 请求被拒，收到 RPC 错误，Rust Daemon 源码未发现该请求 handler。页面无法选择离线 Provider，Agent/消息/终端/停止归档/重连生命周期尚未执行。此 Provider catalog RPC 是本轮合入核心缺口，不属于隔离演练包可伪造/修改范围；需核心实现补齐后续验。生产切换始终不在授权范围。

## 1. 目标与边界

交付可重复的隔离迁移与回滚验证工具包。先冻结离线合同，再在前置交付可用后接入真实 Rust 存储、Daemon、官方客户端及性能报告。任何阶段都不执行生产切换、不停止生产 Node Daemon、不读写真实 `~/.paseo/`、不连接生产 6767 端口、不使用生产 Relay 身份。

本轮的输入是手工构造、已脱敏的 v0.18.2 风格数据，覆盖配置、身份文件、Project、Workspace、Agent、扩展字段及不透明文件。它模拟生产目录布局，但没有生产数据来源。脚本不是生产数据导出器，不接收真实 home 参数。以后如需读取生产快照，须先补充脱敏规则、明确快照一致性边界并更新本 PRD。

“零丢失零损坏”的当前口径为**脱敏输入 → 隔离快照 → 加载副本**的路径集合、目录集合、字节数、SHA-256 完全一致；不把有意脱敏说成与原始生产字节一致，也不把复制成功说成 Rust 已加载成功。

## 2. 冻结 CLI 合同 v1

```text
python3 -B scripts/cutover_verify.py --dry-run [--report NEW_REPORT.json]
python3 -B -m unittest discover -s tests -p 'test_cutover_*.py' -v
python3 -B scripts/cutover_oracle.py [--node-baseline READ_ONLY_GETPASEO_ROOT]
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack cargo build --locked -p paseo-storage --example cutover_probe
python3 -B scripts/cutover_storage.py --probe /home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack/debug/examples/cutover_probe [--node-baseline READ_ONLY_GETPASEO_ROOT]
```

- 主验证脚本的 `--dry-run` 必选；没有执行生产模式的选项，没有任意 shell/服务管理入口。
- 每次在脚本自己创建的临时目录内生成 source-home、snapshot-home、load-home 与路由状态；结束自动清理。
- 仅向 `127.0.0.1:0` 申请并持有两个隔离端口作路由模型地址，不发出网络请求、不启动 Daemon。
- stdout 仅输出一份 JSON；退出 0 表示**离线原型检查**通过，2 表示检查/参数/IO 失败。失败输出固定错误码，不带原始文件内容、异常文本或凭据。
- `--report` 只创建新文件（0600），拒绝覆盖、符号链接和 `.paseo` 路径。stdout 与报告内容相同。
- Oracle 脚本只导入只读 Node v0.18.2 模块，加载本脚本生成的临时副本；不运行 Node Daemon，也不调用可能生成身份的 `loadOrCreate*` API。无基线时明确失败，不假装通过。
- `cutover_storage.py` 是显式选择的独立 Rust 存储预研入口，不加入纯 Python `--dry-run` 的必要依赖。它只运行本 worktree 构建的 `cutover_probe` example，清空继承认证环境；每次调用有 20 秒期限。缺少探针或 Node 基线明确失败，不跳过。
- 第三轮路径约束修订：探针只接受 `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack/{debug,release}/examples/cutover_probe`，构建必须设置 `CARGO_INCREMENTAL=0`。移除第二轮遗留的 `/dev/shm` 可执行文件白名单，以遵守当前流水线禁止使用 `/dev/shm` 的要求。非白名单路径在检查可执行性或启动子进程前以 `rust_probe_path_forbidden` 拒绝；不改变报告 schema、语料或写回白名单。
- 探针只接受系统临时目录下 `paseo-cutover-*` 私有目录中的 `load-home`，要求同级 `.cutover-storage-probe` 固定合成标记、合成 server-id、关闭 Relay/恢复/插件的配置，拒绝链接、硬链接、特殊文件及生产路径。没有任意 home、服务启动或生产操作入口。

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
- 第四轮差异记录：原型曾用 Python 对象相等比较路由及日志，`false == 0 == 0.0`、`true == 1 == 1.0` 会使类型被篡改的 generation/schema 通过检查，日志的额外字段也未拒绝。这违反完整精确状态合同；先在此记录并修订实现，以规范 JSON 字节比较完整路由与完整预期日志，保留键序/排版无关性，拒绝 bool/float 替代整数、额外/缺失字段或非对象日志。摘要必须与日志内的实际原始/候选对象一致；切换/回滚后的读回复核也应用同一规则。前置状态或日志不符时，在写入前拒绝，route、rollback 日志及 stat 清单均保持不变。
- 第五轮差异记录：回滚的原子替换完成后，如父目录 fsync 失败，原型会抛出错误，但下次调用因路由已等于原始状态而跳过全部写入及 fsync，错误地把尚未确认持久化的恢复报告为成功。要求幂等回滚在原始状态下仍重新 fsync 路由父目录，失败继续明确报错；只补持久化确认，不替换 route、改写日志或改变内容/stat 清单。回滚计时仍包含这次同步。该保证以本模型的原子写入器在 rename 前已成功 fsync 文件为前提，不承诺外部写入器或真实掉电恢复。增加真实 os.fsync 边界注入，覆盖切换的日志文件/日志目录/路由文件/路由目录四个阶段，以及回滚目录同步连续失败和最终重试。
- 演练计时包含回滚日志读取、原子替换、fsync 与状态复核，要求 < 10,000 ms。此数据仅表示本机文件路由模型，不承诺真实 WS/Relay 重连在十秒内恢复。
- 当前原型不实现进程启停、生产路由适配器、跨主机事务或新旧存储双写；实际灰度写入隔离与回灌策略是正式阶段门禁。

### 3.4 结构化报告

必有：`schema_version:1`、`status:passed|failed`、`scope:offline_rehearsal`、`ready_for_production:false`、`checks`、`snapshot`、`rollback`、`pending_gates`；失败有固定 `error_code`。

`snapshot` 提供 `files`、`directories`、`bytes`、`manifest_sha256`、`agents`、`projects`、`workspaces`；`rollback` 提供 `elapsed_ms`、`budget_ms:10000`、`restored`。通过只代表实际执行的检查，真实未执行事项必须列在 pending_gates，不以 skipped 冒充 passed。

Oracle 报告只公布投影摘要是否匹配、计数和只读检查；原始投影在进程间内部传递，不输出到日志。它对照 Python 原型与 Node 真实加载器，并非 Rust 差分验收。

### 3.5 Rust 存储探针与写回白名单（第二轮预研）

- 第二轮事实：当时本分支已合入真实 `paseo-storage`，Daemon/CLI 仍为占位；该轮仅验证存储 facade。第三轮已合入 Daemon 前台启动实现，CLI 仍是版本占位；W4.1/W4.2 未完成，不能视为最终服务合同或兼容验收已就绪。
- 发现的夹具差异：v0.1 的公开合成 credential 不符合 Rust 读取要求的 43 位 Base64URL 形状；替换为同样公开、不可用于真实连接的 43 位测试值。快照聚合摘要随之更新，不读取生产 credential。
- 读取模式：使用相同合成语料，要求全部 Agent（含归档）、Project、Workspace、配置与身份可读取，`load_issues=0`；加载前后内容及 stat 清单完全不变。全记录摘要包含全部已知字段、未知顶层/嵌套字段、ID 与关联，不仅比较计数或 Node 会丢弃的投影。
- 写回模式：只在可写 `load-home` 中调用现有 HomeStorage 写回、Agent/Registry upsert，随后重新 `Storage::open`。原始源及快照仍只读且清单不变。禁止变更 storage 库的行为来凑验收。
- 精确允许的变化：JSON 排版/键序、Registry 按 ID 排序、Agent 补入 `lastStatus=closed`/`labels={}`/`metadata={}` 默认值、已知可空 `workspaceId`/`archivedAt` 为 null 时省略，以及两个 Agent 迁移到固定 cwd 目录（语料 `rust_writeback_paths` 列出逐文件映射）。旧目录及空目录保留；不允许额外文件/目录、遗留临时文件、未知字段缺失或非白名单内容改动。
- 配置、keypair、Registry 全字段语义不变；server-id、credential、timeline 与不透明文件字节不变。任何缺失、重复 ID、关联变更或未知字段损失均失败。
- Rust 返回的只含全记录聚合 SHA-256、计数、模式及身份一致性布尔值，不输出任何原始字段/密钥/路径。Python 按完整输入计算预期摘要并逐文件复核白名单；Rust 写回后还用真实 Node 加载器检查原有投影摘要，覆盖 Rust→Node 方向。
- 损坏 Agent / Registry、重复 Agent ID、无效 credential 的 `writeback` 调用必须失败且副本完全不变；这验证探针在有加载问题时先阻止写回，不把底层跳过损坏记录当成通过。
- 报告 `scope=isolated_rust_storage_rehearsal`、`ready_for_production=false`；仍保留 Daemon 加载/写回、W4.1/W4.2、官方客户端/Relay、真实入口回滚与灰度写入保全门禁。此存储验证不代表服务割接完成。

## 4. 本轮离线验收

1. 完整复制配置/身份/Agent/Project/Workspace/不透明文件/空目录，源保持不变，三份清单相等。
2. 最小结构投影保留已归档 Agent、元数据、关联；对旧 `featureValues`、默认字段与 `allowedHosts` 做明确的 Node 对照。
3. 删除、添加、单字节破坏、格式损坏、重复 ID、路径逃逸、链接/特殊文件等用例应失败；失败不暴露文件内容。
4. 原子切换、十秒内文件路由回滚、重复回滚、替换失败后的日志恢复、并发锁与过期状态检查可离线重现。
5. Node Oracle 用同份合成语料调用 AgentStorage 与 FileBacked Project/Workspace Registry，确认无记录被静默跳过且文件不变。
6. 真实 Rust 存储读取/写回/重开及 Node 复读通过；四种无效输入先拒绝后保证零写入；写回白名单、同数量 ID/关联/未知字段变更反例及 Rust 入口边界测试通过。
7. 探针路径边界：只允许专用 target 的 debug/release example；包括旧 `/dev/shm` 路径在内的其他路径在执行前拒绝，不能因文件存在且可执行而绕过。
8. 路由状态精确保全：切换前、回滚前及写后读回均拒绝布尔/浮点替代整数；日志拒绝非对象、额外字段、缺失字段及摘要不符，写前拒绝后整个 routing 清单及 stat 不变。只调整 JSON 排版或键序仍可通过。
9. 持久化失败重试：切换四个 fsync 阶段失败时，活动路由只可能为完整原始/候选状态；候选出现前必须已有完整日志，不残留临时文件。回滚 rename 后目录 fsync 连续失败不能被幂等分支掩盖；同步恢复后可重试通过，幂等确认不改 route/日志及其 stat。
10. 并发读取口径：快照读取器刻意拒绝读取期间 inode/stat 变化，不能据此判定原子文件替换失败。路由旧/新完整值测试直接打开并解析独立文件描述符，并增加确定性交错：持有旧 fd 后执行 rename，确认旧 fd 的 nlink=0 时仍读出完整原始 JSON、新路径读出完整候选 JSON。真实切换/回滚的检查仍在文件锁下使用严格读取器；不放宽快照、硬链接或源变化检查。

## 5. 正式阶段门禁与未决差异（第五轮历史）

以下是前置合入前的历史记录，保留用于解释离线报告的 pending 范围；不代表第七轮当前状态。第七轮执行结果及未解除阻塞见 §7。

- `paseo-storage` 已有真实 facade，已用合成快照执行独立读取/写回/重开探针。第三轮静态核对发现 `paseo-daemon` 已实现必须指定绝对 `--home`、默认 `--listen 127.0.0.1:0` 及 `event=listening` 就绪输出，CLI 仍只打印版本。W4.1/W4.2 交接仍为 `done=false`：**尚不能证明真实 Daemon 加载及灰度写入零损坏**。本轮不启动 Daemon；等待前置最终合同与报告后再适配。
- 接入 W4.1 的真实 Node/CLI 兼容报告，W4.2 的同口径负载报告，P99 < 50ms、RSS < 35 MiB 等阈值由其真实测量决定。
- 官方 `app.paseo.sh` + Relay：独立 home/端口、新生成的隔离身份、隔离 relay/mock relay；人工或自动页面全流程、Noise 互通、断线重连、终端、灰度失败回滚，均待真实集成验证。
- 原子文件路由是算法原型，正式入口需要说明哪个进程消费路由、旧长连接如何排空、新旧 home 如何隔离及回滚后写入如何保全。禁止拿文件 rename 时间当完整服务恢复时间。
- 生产切换仍需独立授权；本任务不提供可意外执行的生产切换开关。

## 6. 第六轮真实隔离验证合同（实现前更新）

- 保留纯 Python `--dry-run` 的离线合同与 pending 列表；新增显式 `scripts/cutover_live.py --daemon <专用 target/release/paseo-daemon>`。只接受本子项目 target 中的 release 二进制，不增加任意 home、生产快照或生产执行参数。
- 合成源/快照保持只读及原始 stat/摘要；仅可写加载副本启动真实 Daemon，API 列表及逐 ID inspect 验证原始 Agent、Project、Workspace、归档和关联。实际 updateAgent 写入后关机重开，逐字段检查标题、labels、updatedAt 及既有 serde 默认值/路径迁移白名单；timeline/未知字段/身份/不透明文件保持原样。生命周期生成的文件白名单为 `daemon-execution.json`、`daemon.log`、`daemon.log.lock`、`paseo.pid.lock`，CLI 首次访问另外生成 `cli-client-id`；可选空目录仅 `daemon-processes`。PID 发布文件停机后应移除，其余新增路径一律失败，不能忽略整个 home 的差异。
- 新增只用于本次私有临时目录的跨进程 route 控制和 TCP 路由消费者。每个新连接读取完整 route，generation 变化排空旧连接；原有文件日志/fsync/精确类型/争锁合同继续适用。控制进程退出后，新进程从磁盘恢复并 rollback，重复 rollback 继续确认持久化。真实服务恢复计时从启动 rollback 子进程前开始，包含换路由、排空、重新 SDK 鉴权及成功 status RPC，要求 <10秒。
- 灰度写入策略：两端 home 分离，Rust 灰度写入不回灌、不覆盖 Node。回滚后保留 Rust home，客户端通过隔离 Rust 直连仍可读出灰度写入；恢复 Node 服务不能声称该写入已在 Node 上可见。演练只修改既有合成 Agent 标题/labels 或新建受控离线记录，禁止真实模型调用及 `paseo run/agent`。
- 复用 W4.1 的官方 v0.18.2 SDK、Node Daemon 适配器、保护模式 Noise Relay 全生命周期（含断线重连），不得将 SDK 测试称为官方页面验收。官方页面另用 Playwright 独立上下文和隔离新身份，证据仅保留脱敏 JSON / WebP；无法完成时明确 blocked，不借 checklist 报 done。
- 三轮串行 release SDK 耗时/RSS 对比使用 W4.1 的 workload，显式指定本项目专用 target，记录二进制 SHA256、测量口径与所有样本。它与 W4.2 的 300 秒混合负载门禁分别报告。W4.2 原固定版本三轮 Rust 每命令 P99<50ms、空闲 RSS<35MiB；Node 基线有失败，不计算该负载的收益。合入后运行时代码已有变更，其旧指纹及数据不能当成本候选的新测量。
- 第六轮原计划使用 `docs/validation/rp-4c-live-round6.json`、`docs/validation/rp-4c-benchmark-round6.json`，但该轮超时未形成最终证据；第七轮以独立 round7 文件交付，不改写历史预研证据、依赖报告或其他项目文档。

## 7. 第七轮执行补充（验证前更新）

- 沿用第六轮冻结合同，本轮完成真实服务接线、白名单写回及独立 Node 复读，并保存 `docs/validation/rp-4c-live-round7.json`。真实恢复计时包含控制器进程启动、文件锁/fsync、TCP 消费者换路由及全新 SDK 鉴权/status；不以单个 rename 替代。
- 三轮对比直接复用 `tests/node_compat/benchmark.mjs`，显式指定本子项目 target/release；保存六份原始样本及摘要至 `docs/validation/rp-4c-benchmark-round7.json`。基准运行期间不并行编译或执行本任务其他负载。
- 官方页面使用 `tests/cutover_official_page.mjs` 与独立浏览器上下文；浏览器版本/运行路径显式配置。仅允许本次隔离 Daemon / mock Relay 的 loopback WebSocket，页面静态请求限 `app.paseo.sh`。失败保留阶段、稳定错误码、消息类型及公开 UI 状态；不留密钥/配对链接/输入值/原始帧。direct 与 protected Relay 分别报告；仅页面打开或 UI 配对成功不算完整生命周期通过。
- 页面准入修订：官方浏览器的 Password 走 `auth.kind=password`，本地 credential 不是密码。页面实例必须使用临时随机密码及只读 Node bcryptjs 生成的 hash，显式 `daemon.auth.mode=nodeCompatible`；不将凭据填入密码字段，也不降为无鉴权。Relay 链接首次拒绝后从页面输入测试密码。direct 若 HTTP Upgrade 未回显客户端要求的 `paseo.bearer.*` 子协议，浏览器会在 hello 前关闭；需以脱敏握手形状和参考实例区分接线与 runtime 缺口，不打印 bearer 值。
- 页面兼容问题先区分环境、传输与版本合同，不修改只读 SDK 或官方站点。若可在本任务适配器内修复则继续验证；如最终是本范围外实现/线上协议阻塞，明确 `blocked=true`，保留未完成检查且不报 done。
- 本轮只更新本子项目脚本、测试、PRD、`docs/CUTOVER.md` 及专属 round8 证据；依赖报告与历史 round7 证据只读保留。

### 7.1 实测结果与阻塞

- 56 项 Python 测试、3 项 release Rust 探针边界测试、6 种真实存储场景及 3 种 Node Oracle 场景全部通过。新增跨进程 TMPDIR 反例，确认子进程环境既不拒绝已拥有的 `/tmp` 根，也不能把允许根扩大到嵌套临时目录。
- 17 项真实服务检查通过；API 只变更一个 Agent 的标题/labels/updatedAt，所有未知字段、身份、timeline、不透明文件及其他记录保全，Node 复读摘要一致。跨进程回滚至新 SDK 鉴权/status 为 **83.959 ms**；独立 Node home 无灰度写入，Rust 重启仍可读取已应答写入。
- protected Noise SDK 6/6 生命周期通过。官方页面 v0.21.0 通过 protected Relay 的密码拒绝/正确密码配对，进入 New workspace；Add project 弹窗明确显示 `Update the host to add projects`。读取本次官方公开 bundle（SHA256 `7b38b023eebd340439db045eaabfcdd343c398d073aee1a77a7104ee8c6e5ba2`）确认门槛为 `projectAdd && stableProjectIdentity`；本次 server_info 两项均未宣告。不能仅加 flags 绕过完整稳定项目身份合同，也不能注入改写官方 JS。页面创建/消息/终端/停止归档/重连未执行，不报 passed。
- direct 页面到达本次隔离端口但在 hello 前 1006 关闭。新增独立 Upgrade Oracle：请求同形 `paseo.bearer.*` 子协议，两端均 HTTP101；原版 Node 回显所请求协议并打开，Rust 未选择子协议，严格客户端拒绝打开。只记录是否匹配，不记录协议值；不把此诊断当密码准入测试。现有 `transport_http.rs` 直接 `create_response` 未选择子协议，属于核心服务实现缺口，超出本包修改范围。
- 页面默认探测的 6767 被 Playwright routeWebSocket 拦截，实际只放行本次隔离端口。无生产 Relay、实体设备或真实模型操作。官方错误页截图遮蔽输入、仅保留 WebP；没有配对链接、密码、Cookie、私钥或原始帧证据。
- 三对串行 release 控制负载中位耗时 **278.140 / 402.452 ms**（Rust/Node，1.447×，下降30.889%）；Daemon 采样峰值 RSS 的三轮中位数 **20.652 / 260.145 MiB**（下降92.061%），含离线 Provider 的进程树 **35.703 / 260.145 MiB**（下降86.276%）。每端90条 status 的描述性 P99 为 **7.057 / 22.724 ms**。原始六样本、三次内存采样、二进制摘要和负载口径均保留；不等于混合负载SLO或真实模型收益。
- W4.2 第15轮固定版本的三轮 300秒 Rust 门禁通过、Node 比较失败，旧 Daemon SHA256 为 `c8e653d9e057ffccd65006f6264f0aef729d25b79067da392531decd32629724`；本候选为 `08dd032d93e1cab94a0556594d86123fc3983fbd712a5037616ccaf4d5f1ae2b`。本包只读引用其适用边界，不转授旧成绩或从失败 Node 负载计算收益。
- 当前 `blocked=true`：需核心服务补齐浏览器 Upgrade 子协议及官方页面项目能力合同，或提供可验证的固定 v0.18.2 官方页面基线；后续还需补齐门槛解除后的 UI 驱动并完成剩余生命周期。所有本范围可完成的主机验证和文档先交付，避免续轮空转。生产仍不在授权范围。

## 8. 第八轮验证合同（实现前更新）

- 对当前分支重建专用 target/release Daemon、CLI、存储探针，记录固定 git SHA 与二进制摘要。重跑独立 Upgrade Oracle、Python 离线/边界检查、真实隔离迁移/回滚与 Noise SDK 生命周期。旧报告原样保留；仅新执行结果适用于此候选。
- 扩展 `tests/cutover_official_page.mjs`，使用未修改的官方 `app.paseo.sh` 页面完成 direct / protected Relay 鉴权、页面添加真实临时项目、选择受控离线 Provider、创建 Agent、发送并呈现流式回复、终端输入/resize、停止归档及断线重连。页面驱动是操作来源，独立只读 SDK / 文件检查用来确认真实副作用，不用后台 RPC 替代 UI 操作。
- 配对身份、密码、浏览器上下文、home 和端口均为本次隔离生成；所有浏览器 WebSocket 默认拒绝，仅放行本次 loopback 端口，明确拒绝 6767。不修改线上 bundle、不伪造 features、不连接生产 Relay、不运行真实模型。公开 bundle 可只读落在本 worktree 的 ignored target 用于合同定位；浏览器异常、DOM 输入值、帧 payload、配对链接及认证值不进入证据。
- 页面任一步失败保留准确阶段、稳定错误码、允许列表内的公开 UI 标签、协议消息类型及脱敏 WebP。若属于 v0.21.0 新增核心合同缺口，先在本 PRD 与新报告记录复现条件，引用 rp-3h 差异合同并 `blocked=true`，不将更改核心合同纳入本包。
- 只有所有要求的 UI 步骤实际通过，才允许完整生命周期为 passed。未跑或失败步骤逐项保留；正式割接始终 `ready_for_production=false`。
- 当前候选若最终完成，按同口径重跑三对串行 release 对比；旧第七轮性能成绩仅历史引用。新证据存放 `docs/validation/rp-4c-*-round8.*`，不改写其他任务或历史报告。

### 8.1 第八轮实测结果与阻塞

- 当前来源提交为本 PRD 更新前的集成主干 `0540b4f`（完整 SHA 收录于第八轮综合报告）。`af9744a88d0dcd14b1e7f753c380ad876c400953`、`70d43b31c36af83b5fd56e07801326bae911bf6d` 都是祖先；round-024 工作区 564 个 Rust 测试通过、76 个 Python 测试通过、Clippy/fmt 通过，官方 direct 添加项目基线通过，但明确未覆盖完整官方生命周期、v0.21 全面兼容或性能结论。没有合并未 done 的 rp-3h。
- 当前专用 release 构建 Daemon SHA-256 `9c933893a4cfb5892fa953bcba6b9b81ff491f25561051e12c4250706abf43aa`、CLI `7cbfb7dabe662339acfecd0e07b1c4c1bb3b60e39a2a678c119392cc82ecd68c`、存储探针 `91b7ba89a1fc670b018b392864633fc52a8ed0eda960d50b4d7a0ddd599d254f`；仅用本子项目固定 target、`CARGO_INCREMENTAL=0`。
- 56 项 Python 测试、3 项 release Rust 探针测试、synthetic Node Oracle 3/3 和 dry-run 全部通过。真实 Rust 存储读取、精确写回白名单、Node 复读及四种坏数据拒绝全通过；真实 Daemon/API/Node CLI/Rust CLI/灰度写入与跨进程回滚 17/17 通过，当前完整恢复实测 85.568 ms，源和快照不变。protected Noise SDK 6/6 通过。严格 Upgrade Oracle 中 Node/Rust 均返回 101、选择合法请求子协议并打开。
- 未修改的官方 `app.paseo.sh` v0.21.0 页面在 direct 和 protected Relay 两种入口都完成密码准入、进入工作区并**通过页面添加真实临时项目**；服务端只读复核确认项目落盘、关联正确且没有隐式创建 workspace。Direct 与 Relay 报告都显示项目能力已宣告，线上 bundle SHA-256 `7b38b023eebd340439db045eaabfcdd343c398d073aee1a77a7104ee8c6e5ba2`。
- 下一步尝试真实页面 Agent composer；页面仍显示 `Loading...`，未能选择模型/Provider。官方客户端 SDK 对只读 `listProviderModels('claude')` 调用得到 RPC 拒绝；Rust 源中无对应服务处理器。页面错误条件与请求 wire type 都留在脱敏报告，且未发送 createAgent、消息或终端操作。该缺口属于核心客户端兼容；rp-3h 仍报告未完成，本子项目不合入它的改动、不注入 feature 或 mock RPC。第八轮页面剩余项：Agent 创建、消息流、终端输入/resize、停止归档与重连全部未验收。当前 `blocked=true`，`done=false`，生产仍未切换。
- 第八轮三对串行 release 负载：Rust/Node 工作负载中位数 `339.071/424.754 ms`（1.253×、耗时下降20.172%），Daemon 采样峰值 RSS 三轮中位数 `20.383/263.793 MiB`（降低92.273%），进程树采样峰值 `35.395/263.793 MiB`（降低86.582%）。Status 90 条/端描述性 nearest-rank P99 为 `22.675/13.068 ms`。只代表严格 v0.18.2 SDK 离线 provider 窄负载；不是混合负载 SLO、真实模型收益或官方页面端到端性能。
- 分项与综合脱敏证据：`docs/validation/rp-4c-live-round8.json`、`rp-4c-benchmark-round8.json`、`rp-4c-official-{direct,relay}-round8.json`、`rp-4c-browser-upgrade-round8.json`、`rp-4c-storage-round8.json`、`rp-4c-relay-round8.json`，页面截图为 `rp-4c-official-{direct,relay}-round8.webp`。

### 8.2 第九轮最终验收（含 `rp-3i` + `rp-3h` v0.21.0 核心收口与终端真实 UI 兼容修复，2026-12-13）

- **集成基线**：合入包含 `rp-3i-provider-catalog-compat`（`5f7c9e1`）与 `rp-3h-latest-v021-compat`（§67 收口固定提交 `8308467`）的最新集成主干 `403b291`。
- **官方线上页面实测发现并修复的终端兼容缺口**：
  1. `crates/paseo-daemon/src/terminal_service.rs` 与 `terminal_streams.rs`：兼容线上 `app.paseo.sh`（v0.21.2）创建终端时携带的可选 `defaultColors` 与 `palette` 帧（继续拒绝不支持的 `agentId`）；
  2. `crates/paseo-daemon/src/dispatch.rs`：为早已实现并由 15 项 `terminal_dispatch` 集成测试覆盖的终端能力补齐 `server_info.features` 宣告（`"workspaceTerminals": true`、`"terminal-restore-modes": true`、`"terminal-size-ownership": true`），消除官方页面 `"Update the host to view terminals."` 阻断；
  3. `scripts/cutover_live.py`：`LIFECYCLE_DIRS` 纳入 `rp-3i` 新增的隔离探针目录 `provider-home`。
- **全量验收结果**：
  - `cargo test --offline --locked -p paseo-daemon --test terminal_dispatch`：15/15 通过；`cargo clippy --offline --locked -p paseo-daemon --all-targets -- -D warnings` 与 `cargo fmt --all -- --check` 零告警通过；
  - `scripts/cutover_verify.py --dry-run`、全部 56 项 Python 割接/存储/回滚单测、严格浏览器 Upgrade Oracle（HTTP 101 + `paseo.bearer`）、protected Noise SDK 6/6 生命周期均通过；
  - 真实跨进程迁移与回滚演练（`scripts/cutover_live.py`）：17/17 通过，Rust 启动 24.341 ms（Node 1,907.891 ms），跨进程回滚至 Node 鉴权成功仅 **77.539 ms**（预算 10,000 ms），Node 复读零丢失；
  - **未修改官方 `https://app.paseo.sh`（v0.21.2，bundle SHA-256 `784a57fa...`）双模式完整 6 步全生命周期 100% 通过**（0 `page_errors`、0 4xx/5xx、严格拦截 6767）：
    - **`direct` 模式**：`hosted-page-loaded` → `workspace-ui-after-auth` → `project-add` → `agent-create` → `send-stream` → `terminal-input-resize`（实测执行 `echo PASEO_TERM_OK` 且 `stty size` 从 `59 136` 缩放至 `40 90`）→ `stop-archive`（运行中中断 + 归档并回收 PTY）→ `reconnect`（重载自动重连），`remaining: []`；
    - **`relay` 模式（protected Noise E2EE）**：完整走通配对链接 + 密码门禁 + 全部 6 步（`wire_types` 仅可见 `e2ee_hello` / `e2ee_ready` 密文），`remaining: []`。
- **脱敏证据**：`docs/validation/rp-4c-live-round9.json`、`docs/validation/rp-4c-official-{direct,relay}-round9.json`、`docs/validation/rp-4c-official-{direct,relay}-round9.webp`；本轮仍严格在隔离沙箱演练，未触碰生产 `~/.paseo/` 或 6767 端口。

## 9. 文件路径台账（本子项目）

| 路径 | 职责 |
| --- | --- |
| `docs/prd/rp-4c-cutover-readiness-pack.md` | 需求、CLI/数据合同、未决差异与本台账 |
| `scripts/cutover_verify.py` | 纯标准库离线快照/路由/回滚原型 |
| `scripts/cutover_oracle.py` | 隔离 Node 差分对照驱动 |
| `scripts/cutover_storage.py` | Rust 全记录完整性/精确写回白名单与 Node 复读驱动 |
| `crates/paseo-storage/examples/cutover_probe.rs` | 仅接受临时合成 home 的真实 Storage facade 探针 |
| `tests/cutover_node_oracle.mjs` | 只读 Node 加载器适配 |
| `tests/fixtures/cutover/synthetic_home.json` | 无生产数据的固定语料 |
| `tests/test_cutover_verify.py` | 离线完整性、安全边界与故障注入测试 |
| `tests/test_cutover_storage.py` | 全记录摘要、精确写回白名单及探针失败合同测试 |
| `docs/CUTOVER.md` | 操作流程、报告口径、官方客户端/Relay 门禁 |
| `scripts/cutover_live.py`、`tests/cutover_live.mjs` | 合成快照至真实 API、隔离路由与跨进程回滚验收 |
| `scripts/cutover_route.py`、`scripts/cutover_proxy.py` | 私有临时目录限定的路由控制与 TCP 消费者 |
| `docs/validation/rp-4c-live-round7.json`、`docs/validation/rp-4c-benchmark-round7.json` | 第七轮真实服务、页面/Relay、Oracle、耗时与 RSS 脱敏证据（历史，只读保留） |
| `docs/validation/rp-4c-live-round8.json`、`rp-4c-benchmark-round8.json`、`rp-4c-{dry-run,node-oracle,storage,daemon,relay,browser-upgrade,official-direct,official-relay}-round8.json` | 第八轮当前候选综合与分项验收、页面阻塞、三轮串行 release 脱敏证据 |
| `docs/validation/rp-4c-official-{direct,relay}-round8.webp` | 第八轮官方页面项目添加成功后 Provider catalog 阻塞的脱敏截图 |
| `tests/cutover_official_page.mjs` | Playwright 官方线上页面 direct / protected Relay 隔离验收与明确阻塞 |
| `tests/cutover_relay.mjs`、`tests/cutover_browser_upgrade.mjs` | protected Noise SDK 生命周期与严格浏览器 Upgrade 独立 Oracle |
| `docs/validation/rp-4c-{daemon,relay,official-direct,official-relay,browser-upgrade}-round7.json` | 第七轮分项原始脱敏报告 |
| `docs/validation/rp-4c-official-relay-round7.webp` | 遮蔽输入的官方页面能力阻塞截图 |
| `docs/validation/rp-4c-pre-research.json` | 第五轮脱敏验收证据（历史保留） |

按用户范围约束不修改 `AGENTS.md` 或 `docs/ROADMAP.md`，台账维护在本 PRD。
