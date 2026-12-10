# rust-paseo 隔离迁移与灰度回滚演练

本包当前为 W4.3 的 **85% 预研交付**（按第五轮监督合同调整，旧轮次为 50%/70%），需求及合同见 [W4.3 PRD](prd/rp-4c-cutover-readiness-pack.md)，上位验收见 [核心 PRD](prd/rust-paseo-core.md)。它能复现离线快照检查、真实 Rust 存储读取/写回及原子文件路由回滚；Daemon、官方客户端/Relay 与高负载门禁仍待前置项目交付。本包没有生产执行模式。

## 本轮可复现的命令

在本 worktree 根目录运行：

```bash
python3 -B scripts/cutover_verify.py --dry-run
python3 -B -m unittest discover -s tests -p 'test_cutover_*.py' -v
python3 -B scripts/cutover_oracle.py
```

第一条只需要 Linux 和 Python 3.10+ 标准库。Oracle 另需 Node 与本机只读 `@getpaseo/server`、`@getpaseo/relay` v0.18.2；默认模块根目录是 `/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo`，可通过 `--node-baseline` 指定只读模块根目录。Oracle 不运行 Daemon、Provider 或 CLI，不消耗模型 API。

若要保留 dry-run 报告：

```bash
python3 -B scripts/cutover_verify.py --dry-run --report /tmp/cutover-rehearsal-new.json
```

报告必须是不存在的新 `.json` 文件，权限 0600；已有文件、符号链接或任何 `.paseo` 路径会被拒绝。正常结果退出 0；检查失败退出 2，只输出固定错误码。报告不包含 credential、私钥、Cookie、文件正文、相对文件列表或临时目录路径。`--help` 输出 CLI 用法。

## 快照检查实际做了什么

输入固定为 [合成语料](../tests/fixtures/cutover/synthetic_home.json)，没有读取任何真实 `~/.paseo/`。其中的目录名、对话文本、身份和 credential 都是公开测试值；密钥来自 RFC 7748 的公开测试向量，绝不能用于远端验证。语料里的 Linux/Windows 工作目录字符串只作为元数据保留，不会访问或创建这些目录。

脚本每次创建一个私有临时目录，生成 `source-home`，将源目录/文件设为只读，再复制到 `snapshot-home` 和 `load-home`。它核对：

- 文件及空目录集合完全一致，所有文件的字节数和 SHA-256 一致；包括不透明二进制文件、未知顶层字段和嵌套扩展元数据。
- 源及快照读取前后的 inode、设备号、权限、mtime/ctime 和内容清单一致。读取可能影响 atime，atime 不属于当前保证。
- 副本使用独立 inode；拒绝软链接、硬链接和特殊文件，拒绝路径逃逸及重叠源/目标。读取期间发现源变化时失败，不生成成功报告。
- 最小离线投影保留活动/归档 Agent、Project/Workspace 关联及默认字段，并显式兼容 `allowedHosts → hostnames` 和 `featureValues → providerOptions`（当前值优先）。

`cutover_verify.py --dry-run` 中 `load-home` 的加载者是 Python 原型，**不是 Rust 存储模块**。它只验证约定投影与合成输入的网络/启动安全配置，不是完整 Node Schema 校验器。配置固定为 `127.0.0.1:0`、Relay 关闭、恢复 Agent 关闭、插件关闭。默认命令不启动服务，也不发出任何网络请求。真实 Rust 存储验证是下面显式选择的独立入口。

“零丢失”当前指**已脱敏合成输入至两个副本**的字节完整性，以及本节后续探针验证的全记录存储语义保全。没有原始生产数据与脱敏后快照之间的等价性证明，也没有真实 Daemon 的灰度写入证明。正式阶段必须将数据脱敏的有意变化单独列账，不能把这些变化隐去。

## 独立 Node Oracle 与已发现的静默丢失

`cutover_oracle.py` 在另一个私有临时目录生成相同的只读合成 home，使用真实 v0.18.2 的 `AgentStorage`、`FileBackedProjectRegistry`、`FileBackedWorkspaceRegistry` 与 `PersistedConfigSchema` 加载数据。身份文件只调用纯 import，不调用会 chmod 或再生身份的 `loadOrCreate*` API。

Oracle 子进程清除继承的认证、代理及 Node 注入变量，并指定临时 HOME/PASEO_HOME。结果只公布投影摘要和计数；原始投影不输出。Python 负责检查调用前后源和副本完全未改写。

当前语料基线为 **2 Agent、1 Project、1 Workspace、10 文件、7 目录**。对照覆盖字段默认值、旧配置折叠、中文路径、Windows cwd、归档记录与扩展元数据。

| 注入故障 | Node v0.18.2 真实加载结果 | 本包检查 |
| --- | --- | --- |
| 无故障 | 2 Agent / 1 Project / 1 Workspace | 投影摘要一致，文件不变 |
| 一个 Agent JSON 损坏 | 报错后跳过该记录，仅 1 Agent | Python 拒绝损坏；记录数检查能发现丢失 |
| Workspace 索引 JSON 损坏 | 报错后工作区列表为 0 | Python 拒绝损坏；记录数检查能发现丢失 |

不能只用“加载器没有抛出异常”或“进程退出 0”判断完整性，必须同时比对全部 ID/关联、记录数、全字段及允许的写回差异。Node 会忽略部分未知顶层字段；下面的全记录校验覆盖了仅比较 Node 投影会漏掉的未知字段损失。

## 真实 Rust 存储预研入口

当前分支已有可独立使用的 `paseo-storage`。第三轮静态核对确认 Daemon 已具备前台启动与随机回环端口就绪输出，CLI 仍是版本占位，W4.1/W4.2 尚未完成；本轮继续验证独立存储入口，不启动 Daemon。先构建专用 example，再运行隔离驱动：

```bash
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack cargo build --locked -p paseo-storage --example cutover_probe
python3 -B scripts/cutover_storage.py --probe /home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack/debug/examples/cutover_probe
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack cargo test --locked -p paseo-storage --example cutover_probe
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack cargo clippy --locked -p paseo-storage --example cutover_probe -- -D warnings
```

探针路径只允许本子项目专用 Cargo target 的 debug/release example：`/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack/{debug,release}/examples/cutover_probe`。第三轮移除了旧 `/dev/shm` 路径白名单；编译和测试必须使用上述 target 与 `CARGO_INCREMENTAL=0`，其他探针路径在启动前拒绝。脚本不接收任意数据目录。Rust 端还独立校验临时父目录、合成标记、固定合成 server-id、安全配置及无链接输入；不会调用身份生成、Provider、TTL 或服务启动 API。超时为 20 秒，错误只输出固定码。

两个正常场景都使用相同的 **10 文件、7 目录、2 Agent、1 Project、1 Workspace** 合成源，并各自创建只读源、只读快照和加载副本：

- **只读加载**：实际调用 Rust `Storage::open`、HomeStorage 读取和索引列表，再重新打开。完整记录摘要、身份和所有 ID/关联一致，加载副本的内容及 stat 清单不变，`load_issues=0`。
- **写回/重开/Node 复读**：在可写副本中写回配置、三个身份文件、全部 Agent 及两种 Registry；重新打开 Rust 校验全部字段，再用真实 Node v0.18.2 加载器复读，Node 投影摘要一致。未知顶层字段也参与 Rust 全记录摘要，避免被 Node Schema 的裁剪掩盖。

写回允许的变化仅为 JSON 排版/键序、Registry 排序、文档列明的 Agent 默认字段与可空字段省略，以及语料 `rust_writeback_paths` 逐项列出的两个 cwd 路径迁移。旧目录、空目录、timeline 和不透明文件必须保留；配置/keypair/Registry 全字段语义不变，server-id 与 credential 字节不变。多一个目录或临时文件、少一个未知字段、同数量 ID 替换或关联改变都失败。原始源和快照在两个场景结束后仍须完全未改写。

四个实际 Rust 负例覆盖损坏 Agent、损坏 Workspace Registry、重复 Agent ID 和无效 credential。探针均在第一次写入前失败，副本内容及 stat 清单不变。另有 Rust 边界测试直接验证合成标记、关闭网络/恢复/插件、软/硬链接及目录别名检查；Python 离线测试覆盖写回白名单与摘要反例。

第二轮修正了旧语料中不符合 Rust 读取要求的公开测试 credential，改为 43 位 Base64URL 形状。它仍是公开合成值，不能用于连接；快照字节数从 1953 变为 1954，聚合摘要随之更新。没有读取生产 credential。

该入口通过仅代表 **合成快照的真实 Rust 存储读写兼容**，不覆盖 Daemon 启动、客户端、Relay、生产快照脱敏或真实入口恢复时间。其报告固定为 `scope=isolated_rust_storage_rehearsal`、`ready_for_production=false`。

## 原子切换与十秒回滚原型

离线模型在脚本临时目录的 `routing/` 中运行。它向内核申请并持有两个 `127.0.0.1:0` 端口，以 `node` 和 `rust` 命名两个模型目标；这两个 socket 不 listen、不 connect。真实 6767 端口不会被使用。

`route.json` 保存唯一活动目标及 generation。切换流程为：

1. 在有一秒获取期限的文件锁下确认当前路由等于原始状态。
2. 将原始路由、候选路由及其摘要写入 `rollback.json`，文件 fsync，原子 rename，再 fsync 父目录。
3. 同样原子更新 `route.json` 为候选路由，并读回复核。
4. 从日志读取原始状态；仅当当前路由等于原始或候选状态时执行回滚，其他状态视为过期操作并拒绝覆盖。
5. 更新 route 为原始状态，fsync 并读回复核；重复回滚保留 route 与日志内容及 stat，仍同步父目录以确认之前 rename 的持久化。

回滚计时包含获取锁、读取日志、替换、fsync 及读回复核，预算为 `< 10,000 ms`。超时会明确失败，即使原始状态已经恢复也不能返回通过。锁被占用时有界失败，不无限等待。回滚日志保留到整个临时目录清理，用于故障注入后的重试。

第四轮修复了精确状态检查中的类型缺口：Python 对象比较会把 `false`、`0` 和 `0.0` 当作相等，旧实现在 generation 被改成布尔或浮点数时仍可能允许切换/回滚。现在对路由、完整日志及写后读回使用规范 JSON 字节比较，忽略键序和排版，保留类型差异。日志的字段集合、原始/候选状态和两个摘要都必须精确匹配；非对象、额外/缺失字段、类型替换以及重算摘要后的不同状态一律拒绝。四项新增测试覆盖切换前 4 种状态替换、回滚前 8 种替换、29 种损坏日志及两种写后读回异常；写前拒绝时整个 routing 内容和 stat 清单不变，恢复正确日志后仍可幂等回滚。

第五轮修复了回滚的持久化重试缺口：若 rename 已成功、父目录 fsync 失败，第一次调用会报错，但旧实现第二次调用因路由已恢复而跳过 fsync，提前报告成功。现在幂等分支仍同步父目录，持续的同步失败继续报错；故障解除后可重试通过，route、日志及 stat 不变。该保证以本模型写入器在 rename 前已成功 fsync 文件为前提；没有模拟真实掉电或外部写入器。新测试逐一注入切换的日志文件、日志目录、路由文件、路由目录四次 fsync 失败，验证状态可恢复、日志顺序正确且不残留临时文件；另覆盖目录同步的所有权与链接边界。

本轮还校正了并发读取测试的口径。快照读取器必须拒绝读取期间 stat 变化；原子 rename 取消旧 inode 的链接会触发这一保守检查。路由原子性测试直接打开并解析文件描述符，并确定性验证持有旧 fd 跨越 rename 时，旧 fd 仍读到完整原始值，新路径读到完整候选值。真实切换/回滚的前置与读回检查始终在锁内进行，快照读取的源变化和硬链接限制继续生效。

这测量的是**同主机文件路由模型**。没有代理或 Daemon 消费此路由，没有连接排空、Relay 重新注册、进程重启或写入回灌操作，也没有暴露跨进程的恢复 CLI。不能将几毫秒/几十毫秒的 rename 结果宣传为真实服务恢复耗时。正式适配器与进程中断恢复入口需在依赖就绪后补齐。

故障测试包含切换日志写入失败、活动路由替换失败、日志损坏、过期路由、争锁、并发切换/读取、超出回滚预算，以及复制期源变化。失败后原始数据仍留在独立源目录，禁止用回滚脚本覆盖生产数据。

## 前置完成后的隔离验证流程（当前未执行）

下面是正式阶段的门禁清单，当前报告对应项保持 pending。启动参数和验证入口必须从前置项目的最终 CLI/报告合同读取，本轮不假设未实现的参数已存在。

| 阶段 | 操作与隔离条件 | 必留证据 / 通过条件 |
| --- | --- | --- |
| 输入确认 | 用已批准的只读、已脱敏快照；明确一致性时间点、脱敏字段与 ID 映射；拒绝活动生产目录 | 脱敏差异台账、完整路径/字节清单的私有证据及公开聚合摘要 |
| Daemon 实际加载 | 在存储探针通过的基础上，使用独立临时 `--home`、内核随机 loopback 端口、关闭恢复 Agent/插件/生产 Relay；使用最终 Rust 启动接口 | 所有 ID/关联/字段投影一致，无静默跳过；经真实 API 读写后只出现白名单变化 |
| W4.1 互通 | 调用依赖交付的 Node 客户端及 CLI 隔离验收，不连接 6767 | status/project/workspace/create/send/timeline/stop/archive 等真实报告全部通过 |
| W4.2 负载 | 使用其最终 release 同口径负载入口，全部 fake Provider 与临时 home | P99 < 50ms、空闲 RSS < 35 MiB、0 崩溃/超时/孤儿；记录真实样本与测量窗口 |
| 官方客户端 | 用隔离新身份配对 `https://app.paseo.sh`；不得导入快照里的身份或公开测试密钥 | Hello/Auth、列项目、创建隔离 Agent、消息与流式输出、终端输入/resize、停止/归档、重连的端到端证据 |
| Relay | 优先本地 mock relay；若验证真实中继，只使用专用测试注册/身份与获准目标，绝不抢占生产 server-id | Noise 加解密、protected security、断线心跳/重连、无生产入口影响的实测记录 |
| 灰度模型接线 | 说明真实入口的路由消费者；仅向独立 Rust home 写入，旧 Node home 保持独立；小批测试会话后逐步增加 | 新旧连接排空、鉴权、错误率、关联数据及数据差异有可复核证据 |
| 回滚实测 | 对隔离真实入口注入故障，切回隔离 Node；从触发起计时，到客户端重新鉴权并完成请求止 | 完整服务恢复 <10秒；新写入的保全/回灌策略通过，不丢会话；多次重试及进程中断恢复通过 |

任何官方页面流程的自动化都应使用 Playwright 从页面驱动，先用隔离测试数据，保留可重放脚本；截图转换为 WebP，证据中去掉配对链接、身份密钥、credential、Cookie 与 Token。当前没有新增本地网页或门户入口。

生产入口 `yalerx.culab.top` / `pd-*.culab.top` 与生产 Node 均不属于本轮操作对象。以上隔离门禁全通过后仍需单独授权生产切换窗口，届时先更新本 PRD 的入口及写入保全合同。当前版本没有可绕过这些条件的 `--execute` 开关，也不包含 systemctl/kill/iptables/Cloudflare 修改命令。

## 报告解释与本轮证据

- `status: passed`：实际执行的离线检查全部通过。
- `scope: offline_rehearsal`：只证明合成快照与文件路由算法。
- `ready_for_production: false`：固定为 false；不能用于自动批准生产割接。
- `pending_gates`：默认 dry-run 仍包含未执行的 Rust 存储验证；独立存储报告将其替换为 Daemon 加载/写回。两者均保留 W4.1、W4.2、官方页面/Relay、真实入口回滚与写入保全。
- `rollback.measurement: local_file_route_model_only`：限定耗时口径。

本轮固定脱敏结果见 [预研验证证据](validation/rp-4c-pre-research.json)：49/49 Python 测试、3/3 Rust 边界测试、6/6 真实 Rust 存储场景和 3/3 Node Oracle 场景通过。性能提升和内存降低均未测量；不引用文件路由时间作为 Daemon 性能数据。预研 PRD、原型、Oracle、独立语料和离线测试已齐备，按第五轮监督合同将进度设为 85%，`pre_research_done=true`、`done=false`、`blocked=true`。复核时 W4.1 第六轮为 75%、W4.2 第八轮为 80%，两者均 `done=false`；等待监督器在前置完成并合入后唤醒。
