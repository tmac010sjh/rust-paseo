# rust-paseo 隔离迁移、灰度切流与回滚验证包

本包已完成真实 Daemon 的隔离迁移、API 写回检查、跨进程路由恢复、protected Noise SDK 生命周期及当前候选三轮串行 release 对比。第八轮已补齐浏览器子协议、项目身份门禁并在官方页面 direct/Relay 都实测添加项目；完整 Agent 生命周期仍阻塞：官方 v0.21.0 页面持续显示 `Loading...`，只读 SDK 的 `listProviderModels` RPC 被拒，Agent/消息/终端/停止归档/重连都未执行。不能报完成或批准生产切换。详情见 [W4.3 PRD](prd/rp-4c-cutover-readiness-pack.md) §8 和[第八轮报告](validation/rp-4c-live-round8.json)。第七轮证据保留作历史记录，不代表当前代码状态。

本包没有生产执行模式。所有输入都来自公开合成语料，所有实例使用临时 home 和随机回环端口；不读取真实 `~/.paseo/`，不连接 6767，不访问生产 Relay，不停止宿主机 Node Daemon。演练成功也不意味着已获得生产割接授权。

## 复现入口

在当前 worktree 根目录运行。离线自动验收只依赖 Python 标准库：

```bash
python3 -B scripts/cutover_verify.py --dry-run
python3 -B -m unittest discover -s tests -p 'test_cutover_*.py' -v
python3 -B scripts/cutover_oracle.py
```

真实验证使用本子项目专用 target。构建和测试必须保留这两个环境变量，不使用 `/dev/shm`：

```bash
export CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack
cargo build --release --locked -p paseo-daemon -p paseo-cli
cargo build --release --locked -p paseo-storage --example cutover_probe
python3 -B scripts/cutover_storage.py --probe "$CARGO_TARGET_DIR/release/examples/cutover_probe"
python3 -B scripts/cutover_live.py --daemon "$CARGO_TARGET_DIR/release/paseo-daemon"
node tests/cutover_relay.mjs
node tests/node_compat/benchmark.mjs
```

最后一条连续执行三对 Rust/Node 样本，交替先后顺序；运行期间不要并行执行本任务的构建或其他负载。它会从显式 `CARGO_TARGET_DIR` 选择 release 二进制。SDK/Node Oracle 默认读取只读的 `@getpaseo/cli` 安装树，严格核对 server/client/protocol/CLI 为 v0.18.2；不改安装内容。缺少基线或二进制会失败，不会跳过后返回通过。

保留新报告时，Python 入口可加 `--report NEW.json`；relay/benchmark 入口也支持 `--report NEW.json`。报告拒绝覆盖；Python 报告权限为 0600，且拒绝 `.paseo` 路径和符号链接；Node 报告限定在本 worktree 的现有目录内。报告只留计数、摘要、耗时、固定错误码及安全状态，不留密码、credential、密钥、Cookie 或原始帧。

## 快照与写回的完整性口径

输入固定为 [合成语料](../tests/fixtures/cutover/synthetic_home.json)：**10 文件、7 目录、1954 字节、2 Agent、1 Project、1 Workspace**。它模拟 v0.18.2 home 布局，没有生产数据来源；公开测试身份只用于本地回环，绝不能用来远端配对。语料中的 Linux/Windows cwd 只是元数据，不会创建或访问这些目录。

脚本生成 `source-home`，设为只读后复制为只读 `snapshot-home` 和独立 inode 的 `load-home`。路径集合、空目录、字节数和 SHA-256 必须完全相同；读取前后的 inode、设备号、权限、mtime/ctime 必须不变。atime 不属于保证。软链接、硬链接、特殊文件、路径逃逸和读取中源变化都会失败。

`--dry-run` 用 Python 加载最小投影，**仅证明离线快照和文件路由算法**。它不启动 Daemon、不发网络请求，其 `pending_gates` 始终按该命令实际范围保留。不能因后续独立报告已通过而把离线命令伪装成真实服务测试。

真实 Rust 存储入口验证全部已知/未知字段、ID、关联、归档记录和身份的读写及重开。允许的写回变化只有 JSON 排版/键序、Registry 排序、既有 serde 默认值/可空字段省略及语料逐项列出的 cwd 路径迁移。timeline、不透明文件和身份字节保持不变。四种真实负例——损坏 Agent、损坏 Registry、重复 ID、无效 credential——必须在首次写入前失败，副本内容/stat 清单不变。

真实 Node 加载器会跳过部分损坏数据，且 Schema 会裁剪部分未知字段。因此不能只看进程退出 0、记录数或 Node 投影；本包同时校验全记录摘要、精确写回白名单、所有 ID/关联及未知字段。Node Oracle 对坏 Agent/Registry 的静默丢失检查独立保留。

## 真实服务演练与十秒回滚

`cutover_live.py` 只接受本项目 target 下的 `release/paseo-daemon`，不接受任意 home。它建立一个私有 `/tmp/paseo-cutover-*` 根目录，写入固定合成标记，只给 `load-home` 写权限。真实 Rust Daemon 加载副本，独立 Node 测试 Daemon 使用另一份临时 home，两端完全分离。Provider 路径均显式指向不可用程序；此演练不调用真实模型。

17 项服务检查覆盖：

- 经代理连接 Node，启动独立控制器子进程切到 Rust，旧连接排空，再以 SDK 重新鉴权并验证 status PID。
- 通过真实 API 核对全部 Agent（含归档）、Project、Workspace 和关联；原版 Node CLI → Rust、Rust CLI → 原版 Node 的 status/list/inspect 查询通过。
- 通过 `updateAgent` 改动一个合成 Agent 的标题/labels，确认应答与实际读取一致；只停止本次隔离 Rust 实例以注入候选故障。
- 新控制器进程从磁盘恢复路由日志并回滚；从启动该进程之前计时，直到新 SDK 连接完成鉴权并成功取得 Node status。第七轮证据为 **83.959 ms**；第八轮固定新二进制重验 **85.568 ms，预算 <10,000 ms**。
- 再启动一个回滚进程，核对 route/journal 的字节及 inode/mtime/ctime 不变；重启 TCP 消费者后仍读到已持久化的回滚状态。
- 重启 Rust 副本，确认已应答的灰度写入仍在；Node home 仍为空且独立。原始源与快照始终不变。

停机后逐文件复核 API 写回：只允许活动 Agent 的 title、labels、updatedAt 及既有路径/default 变化；另外精确允许生命周期文件 `daemon-execution.json`、`daemon.log`、`daemon.log.lock`、`paseo.pid.lock`、`cli-client-id` 和可选空目录 `daemon-processes`。PID 发布文件必须移除，其他新增路径均失败。再把副本封为只读，让真实 Node v0.18.2 加载器复读；投影必须一致，副本不可被改写。

**写入保全策略是保留 Rust home 待审查，不自动合并到 Node。**回滚恢复入口后，Rust 的新写入不在 Node 上可见。演练会在清理前验证它可从重启后的 Rust 读取，随后删除本次全部临时数据；这不是生产双写、回灌或生产数据灾难恢复证明。

### 路由消费者和持久化边界

`scripts/cutover_route.py` 提供 `init/switch/rollback`，只附着同一用户拥有、权限 0700、带固定标记的 `/tmp/paseo-cutover-*` 根目录。子进程重定向的 `TMPDIR` 不会扩大或移动这个边界。路由端点只允许显式 `127.0.0.1:<非6767端口>`；拒绝 DNS、通配地址、重复端点和非法 generation/schema 类型。

`scripts/cutover_proxy.py` 是真正消费 `route.json` 的 TCP 代理，监听随机回环端口，上限 64 条连接。每个新连接读取完整路由；generation 改变时排空旧连接。它透传已有鉴权流量，不终止认证；遇到不可信路由会断开连接并退出。

控制器退出后，另一个进程可使用相同私有根执行 `rollback --root <同一演练根>`；真实回滚入口及重复调用已由 `cutover_live.py` 自动执行。此入口没有创建生产目录、重启系统服务或改宿主机路由的权限。根目录由演练驱动管理并在结束清理，不提供生产路径覆盖开关。

算法持有有界文件锁，先写原始/候选完整状态及摘要至 journal，fsync 文件、原子 rename、fsync 父目录，再原子更新活动 route。回滚只接受完整原始/候选状态；过期状态拒绝覆盖。即使 route 已回到原始值，幂等分支仍 fsync 父目录，避免掩盖上次 rename 后的同步失败。测试覆盖每个 fsync 阶段失败、rename 失败、争锁、并发读取、日志篡改和进程间恢复；没有模拟真实掉电或跨主机事务。

离线报告中的 `measurement=local_file_route_model_only` 仍只是文件算法耗时。真实服务报告的 `rollback_child_spawn_to_new_sdk_auth_and_successful_node_status` 才包含本次消费者排空、重新鉴权及 RPC。两种计时不能混用，也不承诺真实 Relay/跨主机入口在相同时间恢复。

## 官方页面与隔离 Noise Relay

`node tests/cutover_relay.mjs` 已通过 **6/6**：protected Noise 协商、密文中转及 credential/业务明文不外泄、受控离线 Provider 创建/消息/流式 timeline、控制连接断线重连与历史、停止/归档、关闭后路由/连接回收。SDK 是真实 v0.18.2，Relay 是本次随机端口的 ciphertext router；这不是官方页面或生产 `yalerx.culab.top` 的验收。

页面使用 Playwright 的全新上下文，显式给予 hosted origin 本地网络权限；只允许本次 Daemon/Relay 的回环 WebSocket，其他 WebSocket 一律拦截，静态 HTTP 仅允许 `app.paseo.sh`。页面自动探测默认 6767 的尝试已在发出网络请求前拦截。密码为每次随机生成的隔离测试密码，临时 config 显式启用 `nodeCompatible` 和 bcrypt hash，绝不把 local credential 当密码。

本机重放示例（Playwright 包/浏览器路径按现有安装设置）：

```bash
export PLAYWRIGHT_BROWSERS_PATH=/tmp/rust-atool-playwright/browsers
node tests/cutover_official_page.mjs /tmp/rust-atool-playwright/node_modules/playwright/index.mjs relay
node tests/cutover_official_page.mjs /tmp/rust-atool-playwright/node_modules/playwright/index.mjs direct
node tests/cutover_browser_upgrade.mjs
```

## 第八轮官方页面实测：项目能力已过，Provider catalog 阻塞

使用当前 release Daemon 与 Chromium 159，direct 和 protected Noise Relay 两种官方 `app.paseo.sh` v0.21.0 页面都完成隔离密码鉴权、进入工作区并由页面添加真实临时项目。两条路径都通过 SDK 只读复核：项目记录已落盘、根路径匹配、无隐式 workspace。Direct 的浏览器子协议严格握手对 Node 与 Rust 都返回 HTTP 101、选择请求协议并打开。页面 `server_info` 报告 `projectAdd` 与 `stableProjectIdentity` 均为 true；Bundle SHA-256 为 `7b38b023eebd340439db045eaabfcdd343c398d073aee1a77a7104ee8c6e5ba2`。

添加项目后官方 composer 的 Provider 状态仍为 `Loading...`。用真实 v0.18.2 SDK 对同一隔离 daemon 发只读 `listProviderModels('claude')` 请求，收到 RPC 拒绝；源码没有对应 Provider catalog handler。故无法通过官方 UI 选择离线 Provider，不能继续创建 Agent 或启动受控消息；没有用 SDK 替代 UI，更没有尝试真实模型。Agent 创建、消息流、终端输入/resize、停止归档与页面重连均列为未执行。此项需要核心 Daemon 兼容实现（参见 [rp-3h v0.21 合同 PRD](../../target/experiments/pi-parallel-dev/live/worktrees/rp-3h-latest-v021-compat/docs/prd/rp-3h-latest-v021-compat.md) §4），不能在 W4.3 伪造 feature/mock RPC。

| 检查 | 第八轮结果 | 脱敏证据 |
| --- | --- | --- |
| direct 官方页面 | 鉴权、workspace、project-add 通过；Provider models RPC 被拒，流程 blocked | [JSON](validation/rp-4c-official-direct-round8.json)、[WebP](validation/rp-4c-official-direct-round8.webp) |
| protected Relay 官方页面 | 密码拒绝提示、正确密码、E2EE 建连、workspace、project-add 通过；同一 Provider RPC 门槛 blocked | [JSON](validation/rp-4c-official-relay-round8.json)、[WebP](validation/rp-4c-official-relay-round8.webp) |
| 严格 WebSocket Upgrade | Node/Rust HTTP 101；均正确选择子协议并打开 | [Oracle](validation/rp-4c-browser-upgrade-round8.json) |
| Provider catalog / Agent lifecycle | `listProviderModels` RPC 拒绝；仅观察加载状态，未创建 Agent 或发消息；终端、停止归档、重连未执行 | [第八轮报告](validation/rp-4c-live-round8.json) |

每次独立浏览器上下文仅放行该次临时 daemon/relay loopback 端口，页面尝试访问默认生产端口 6767 会在发起网络请求前被拦截并留类别记录。截图遮蔽输入框并仅留 WebP；不保留配对链接、credential、浏览器 trace 或原始帧。失败 JSON 只保留阶段、固定错误码、协议类型名和允许列表中的公开 UI 状态。

### 历史：第七轮页面状态（非当前候选）

第七轮当时 direct 在 hello 前关闭、Relay 项目功能缺失；Upgrade 子协议也未选。第八轮已修复这些具体门槛并通过页面 project-add 与握手复验。原 round7 JSON/WebP 原封不动保留作历史记录，禁止将其旧阻塞误写为当前结果。

### 当前候选第八轮三轮对比

[第八轮六样本报告](validation/rp-4c-benchmark-round8.json) 用当前 Daemon SHA-256 `9c933893a4cfb5892fa953bcba6b9b81ff491f25561051e12c4250706abf43aa`，同一 0.18.2 SDK、每端 30 个 status、Project/Workspace 以及离线 Claude create/send/cancel/archive 工作流，样本顺序 Rust/Node、Node/Rust、Rust/Node。

| 指标 | Rust | Node | 描述性结果 |
| --- | ---: | ---: | --- |
| 工作负载中位耗时 | 339.071 ms | 424.754 ms | 1.253×，耗时降低 20.172% |
| Daemon 采样峰值 RSS 三轮中位数 | 20.383 MiB | 263.793 MiB | 降低 92.273% |
| 进程树采样峰值 RSS 三轮中位数 | 35.395 MiB | 263.793 MiB | 降低 86.582%，可能重复计算共享页 |
| Status 90 条/端 nearest-rank P99 | 22.675 ms | 13.068 ms | Rust 本项慢于 Node，不能声称所有指标提速 |

三对串行release测试仅是离线窄工作负载，不是混合负载 SLO、真实模型、官方 UI 性能或 lifetime memory peak。与历史 round7 的不同二进制结果分别记录，不能拼样本、转授或当作同一版本趋势。

W4.2 的 [第15轮固定版本报告](validation/rp-4b-high-concurrency-round15.json) 单独保留原结论：三对 300 秒窗口，50 长连接、20 CLI/s、10 个 20Hz 离线 Pi 子进程。Rust 长连接各命令 P99 最高 27.901 ms，空闲 RSS 20.617–20.816 MiB，负载 VmHWM 31.699–32.180 MiB，三轮 Rust 门禁通过。但第三轮 CLI logs P99 为 83.677 ms，不能说所有请求 P99<50 ms；Node 三轮都有失败，因此该负载不计算收益。

W4.2 固定 Daemon 指纹为 `c8e653d9e057ffccd65006f6264f0aef729d25b79067da392531decd32629724`，本候选为 `08dd032d93e1cab94a0556594d86123fc3983fbd712a5037616ccaf4d5f1ae2b`。本包没有重跑当前二进制的 300 秒混合负载，不把依赖的旧指纹成绩转授给当前候选；本轮三对窄负载结果也不能替代它。

## 判定与后续清单

| 检查 | 本轮状态 | 证据 |
| --- | --- | --- |
| 离线自动验收 / 安全与故障测试 | 第八轮通过，56 Python 测试、3 Rust 探针测试 | [dry-run](validation/rp-4c-dry-run-round8.json)、[综合报告](validation/rp-4c-live-round8.json) |
| Rust 存储读写及 Node 复读 | 6/6 通过；Node 存储 Oracle 3/3 通过 | [存储报告](validation/rp-4c-storage-round8.json)、[Node Oracle](validation/rp-4c-node-oracle-round8.json) |
| 真实服务迁移/CLI/灰度/跨进程回滚 | 17/17 通过，85.568 ms | [服务报告](validation/rp-4c-daemon-round8.json) |
| protected Noise SDK 生命周期 | 6/6 通过 | [Relay 报告](validation/rp-4c-relay-round8.json) |
| direct/Relay 官方页面及 Upgrade | 鉴权、Project add、Upgrade 通过；Provider catalog RPC 拒绝，后续 lifecycle blocked | [综合报告](validation/rp-4c-live-round8.json) |
| 三轮串行 release 对比 | 通过，6 样本；Rust status P99 22.675 ms，未优于 Node | [基准报告](validation/rp-4c-benchmark-round8.json) |
| 生产快照脱敏、生产 Relay 与割接 | 不在本包授权范围 | 需另行定义输入、入口、长连接排空和写入回灌策略 |

报告中的 `status:passed` 只代表对应命令实际执行的范围，`ready_for_production:false` 始终保留。解除页面阻塞后，应使用新证据文件重跑，补齐剩余 UI 驱动；如计划实际生产切换，应另行获得授权并先更新 PRD，不增加能意外覆盖真实 home 的快捷开关。
