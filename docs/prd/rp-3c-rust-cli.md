# W3.3 纯 Rust 单二进制 CLI 实施合同

- 子项目：`rp-3c-rust-cli`；阶段：第 17 轮 PR checkout 后端接入与最终 CLI 验收。
- 上位需求：[rust-paseo-core.md](rust-paseo-core.md) §2.1、§3、§4.2。
- 对照：本机只读 `@getpaseo/cli` v0.18.2 `dist/chunks/`；禁止连接生产 Daemon。
- 前置：协议、存储、Provider 与 Daemon 已合入；CLI 使用正式 session envelope 和 requestId 关联，不另建 wire schema。

## 第 17 轮 PR checkout 接入与验收计划

集成分支 `65d9d1880040b00e1aaca59edca06c91ddcf3d5f`（含后端交付 `6de73a2`）已合入通过验收的 Git/Daemon PR checkout 公共能力；后端合同见 [rp-3f-pr-worktree-checkout.md](rp-3f-pr-worktree-checkout.md)。因此第 16 轮“合法 PR checkout 必须返回 UNSUPPORTED_REQUEST”的 CLI 测试假设失效，本轮先记录差异，再只更新 CLI 专属测试与证据，不修改后端能力或历史验证结果。

验收使用真实 CLI 子进程、当前 Rust Daemon 公共库、离线 Provider、临时 home 与随机/Unix 监听。临时普通仓库与本地 bare origin 合成 `refs/pull/<n>/head` / `refs/merge-requests/<n>/head`，用 `run --new-workspace worktree --worktree-mode checkout-pr --pr-number <n>` 验证缺省及显式 forge、`--no-wait` / wait、请求参数投影、真实 HEAD/文件内容、分支命名和 workspace/Agent 持久化重开。更新同号 PR 后再次创建须取得新 HEAD；主仓库与既有工作区不得被覆盖。保留非法输入在连接前失败的覆盖，并补缺 ref 的合法请求失败且不残留 Agent/workspace/临时 refs/分支的回归。

本次采用后端已声明的有界 origin 合成 ref profile，不要求真实 forge API、fork metadata、tracking 或跨项目路由；不扩大 `checkout-pr` 的产品合同。构建与测试全部设 `CARGO_INCREMENTAL=0`，target 固定 `/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3c-rust-cli`；完整 CLI 测试、fmt、严格 Clippy 与 release 构建通过后阶段提交。独立 Node Oracle 与三轮串行请求/RSS 矩阵沿用可复现脚本对最终集成版本复验，结果写入 `docs/validation/rp-3c-cli-round17-*.json`。所有路径/凭据均隔离，证据只保留脱敏摘要。

新增 `tests/support/pr_checkout.rs` 接入既有 live fixture，真实 CLI 正向覆盖缺省及五种显式 forge、Unix/WS、wait/no-wait、`--worktree` 别名、同号 PR head 更新及重复 checkout 独立分支。GitLab MR ref 指向与 pull ref 不同的提交，避免只比较命令成功；共 7 个实际 worktree 的 HEAD、内容、分支、Agent/workspace 关联、持久化重开及主仓库未变均通过。缺 ref、未知 forge、非法 slug 的失败保留空 Agent/workspace/project、Git refs/worktree 列表不变、无 Provider prompt 投递及 owned 目录无残留的断言。规定的完整 CLI 测试为 **49 passed / 0 failed**（live 12），fmt、严格 CLI Clippy 与 release 构建全部通过。测试/实现固定源码提交为 `fca5e621795a71fef16bb88942ee7533b2e56301`，release 二进制 SHA-256 为 `82f6f7b108cc6adceb7c7bc8cf83245c3c392a0fde62c9cd759803e9ecc015e3`；Oracle/基准执行前后均确认源码无变动，后续提交只补文档与证据。

独立 Node v0.18.2 Oracle：JSON 投影 27 组、时间线 5 组历史/30 组 logs、结构化输出/workspace-source 13+12 组，以及真实隔离 Node Daemon/Provider 的 release CLI 子进程 30 项全部通过。保留纯函数 Oracle 与真实后端 E2E 的验证边界，不把本地 PR fixture 记为真实 forge API 验收。

三轮串行 2×2 请求/RSS 矩阵全部通过，每格每轮 30 样本、预热 3 次。Rust CLI→Rust Daemon 每轮 P50 为 **7.174/7.100/7.109ms**，P99 为 **7.911/7.460/7.632ms**；P50 中位数 **7.109ms**，Node 同组合中位数 **115.155ms**，比值 **16.20×**。CLI 峰值 RSS P50 中位数 **13.758 vs 62.297MiB**（降低 **77.92%**）；Daemon VmRSS：Rust **18.355–18.504MiB**、Node **262.328–265.746MiB**。口径为 release 新 CLI 进程 + endpoint 发现 + 认证 + 空 `ls --all --global --json` + 退出，暖文件缓存；不能外推到全部命令、冷磁盘、真实模型或高负载。

脱敏完整门禁见 `docs/validation/rp-3c-cli-round17-gate.json`，原始汇总见同前缀 `projection-oracle`、`timeline-oracle`、`structured-oracle`、`live-oracle`、`requests` JSON。第 16 轮唯一后端阻塞现已解除，本 CLI 子项目在本 PRD 与有界 origin PR profile 范围内完成，报告 `done: true` 并交外层监督器独立验收；历史轮次的差异/失败说明保留，不修改无关历史证据。

## 第 16 轮收尾范围与差异

接续超时前未提交的 CLI Clippy 修复：对大 RunArgs variant 使用 Box，收紧借用与嵌套条件，不改变命令行、wire 或 JSON 合同；使用严格 Clippy、fmt 与规定的整包测试验证后阶段提交。

`--output-schema` 属于已声明的 CLI 参数范围，原版不仅转发 `outputSchema`，还由 CLI 负责 schema 文件/内联对象解析、提示词包装、等待、JSON 提取及校验，最多在同一个 Agent 上补发两次修正请求；`--no-wait` 与该选项互斥。当前实现无条件拒绝该选项，与原版存在差异。本轮补齐这些 CLI 职责，以隔离确定性 Provider 和 Node Oracle 验证，不跨范围修改 Provider/Daemon。结构化输出 JSON/YAML 序列化返回校验后的业务对象，quiet 仍返回 Agent ID，table 仍显示 run 摘要。

新增 `structured.rs` 与 `tests/fixtures/structured_peer.py`，schema 使用纯 Rust `jsonschema` draft-07 校验，不启用网络/文件引用解析；文档内 `$ref` 正常解析，外部引用明确报 `INVALID_OUTPUT_SCHEMA`。校验错误细节沿用 Rust validator 文案，不承诺 AJV 错误字符串字节相同。新增 `examples/structured_contract.rs` / `scripts/cli_structured_oracle.mjs`，直接导入只读原版 `agent-response-loop.js` 与 workspace-source 函数，对 13 组结构化输出和 12 组 workspace 模式向量独立差分通过；脱敏记录见 `docs/validation/rp-3c-cli-round16-structured-oracle.json`。

本轮指定 target 的 `cargo test -p paseo-cli` 为 47 项通过；覆盖真实 Rust Daemon/离线 Provider 的结构化成功、同 Agent 修正、JSON/YAML/table/quiet、空输出/超时/无效结果有界失败，以及 wire peer 的 timeline 回退、permission/error 不重试。`checkout-branch` 新增真实本地 Git E2E；非法 worktree 参数在连接前拒绝，合法 `checkout-pr` 发正式 `checkoutSource: {kind: change_request, number, forge?}`，Rust 后端仍明确 `UNSUPPORTED_REQUEST` 且不分配资源。严格 CLI Clippy、fmt 与 release 构建均通过；脱敏门禁汇总见 `docs/validation/rp-3c-cli-round16-gate.json`。

Release CLI 对隔离原版 Node Daemon 的真实子进程 Oracle 为 30 项通过，比第 14 轮增加 schema 内联/文件成功、no-wait 互斥、无效输出有界失败的差分。原版 `run --json` 会在 stderr 打印 workspace 提示，Oracle 仅从原版 run 的 stderr 尾部解析错误 JSON、从 stdout 对拍成功业务对象；Rust 的 stdout/stderr 干净断言保留。该变更只影响验证脚本，不把原版提示写进证据。

三轮串行 2×2 矩阵每格每轮 30 样本、预热 3 次均通过。Rust CLI→Rust Daemon P50 为 8.603/8.192/7.736ms（中位数 8.192ms），各轮 P99 为 13.604/14.951/8.843ms；Node CLI→Node Daemon P50 中位数 152.973ms，同口径快 18.67×。CLI 峰值 RSS P50 中位数 13.633 vs 62.383MiB（降低 78.15%）；Daemon VmRSS：Rust 17.641–17.766MiB、Node 261.535–261.688MiB。口径仍为 release 冷 CLI 进程 + endpoint 发现 + 认证 + 空 `ls --all --global --json` + 退出，暖文件缓存，不代表全命令或高负载保证。原始脱敏结果见 `docs/validation/rp-3c-cli-round16-{live-oracle,requests}.json`。

`checkout-pr` 当前由 Rust Daemon `PersistentDirectory::create_worktree_workspace` 明确拒绝，CLI 已保证合法正式 source 字段和无副作用非法输入校验。PR 拉取与 forge 接口属于 Daemon/Git 后端能力；在该公共接口可用前，不把该模式声明为 Rust 正向 E2E 已完成。

## 第 14 轮接口解阻与正向 E2E 验收

Daemon 接口变更已合入当前 worktree（`4b845bc`，对应核心 PRD §5.3）：`daemon.get_status.request`、`hosts.*` CRUD、`import_agent_request`、worktree workspace 创建，以及 Agent 创建时的 `initialPrompt`、per-agent `env`/`modeId`/`images` 均有隔离后端覆盖。CLI 的旧代码仍基于 `creationLifecycle: false` 拒绝 `run --env` / `--mode`，第 13 轮 CLI E2E 也把 host/import 记为预期 `UNSUPPORTED_REQUEST`；该行为已与真实公开路由不符。

本轮修复限于 CLI crate 和本 PRD：删去基于旧 profile 位的 CLI 预先拒绝，让 daemon 按正式请求契约验证并接收 env/mode；将 CLI live E2E 改成真实正向路径，覆盖 host 注册/查询/禁用/删除、import 创建、worktree + 原子初始提示、env/mode/images 传递及时间线附件投影。验证必须使用当前 Rust Daemon 库、临时 home、临时 Git 仓库/端口和离线 Provider 子进程；不得连接生产 6767 或读取生产 Paseo 数据。原先针对明确非法输入的无副作用断言保留。

第 14 轮验收结果：指定隔离 target 的 `cargo test -p paseo-cli` 为 41 项通过，`cargo fmt --all -- --check` 通过；release CLI 对隔离 upstream Node Daemon 完成 26 项真实子进程 Oracle。另新增 CLI→Rust Daemon 正向 E2E，覆盖 env/mode/images + worktree/原子初始提示、import、hosts CRUD 和 daemon 状态 RPC。三轮串行 2×2 矩阵每格每轮 30 个样本、每格每轮预热 3 次：Rust CLI→Rust Daemon 每轮 P50 为 6.239/6.566/12.373ms，中位数 6.566ms；Node CLI→Node Daemon 三轮 P50 中位数 221.803ms，本轮同口径比值 33.78×。CLI 峰值 RSS 中位数为 13.777/61.961MiB（降低 77.77%）；Daemon VmRSS：Rust 16.547–16.676MiB、Node 263.605–266.914MiB。所有数字仅针对隔离、暖文件缓存、空 `ls --all --global --json` 基准；不代表其他命令、冷磁盘或负载下保证。脱敏原始证据见 `docs/validation/rp-3c-cli-round14-live-oracle.json` 与 `docs/validation/rp-3c-cli-round14-requests.json`。严格 `cargo clippy -p paseo-cli --all-targets -- -D warnings` 当前仍被既有 CLI lint（enum variant 尺寸、嵌套条件等）拦截，本轮未扩大范围重写这些无关模块。

## 第 13 轮验收增量

指定隔离 target 的 `cargo test -p paseo-cli` 全部 40 项通过；release CLI 对隔离 upstream Node Daemon/确定性 Provider 的真实进程 Oracle 26 项通过，包含 send 的 Node 完成 JSON、持续 follow 两轮消息、host 注册与状态差分、格式及 quiet 输出。send 回归核实每个逻辑发送生成新的 UUID v4 `messageId`，相同文本重复发送会产生独立 timeline 用户消息；follow 的 SIGINT/SIGTERM handler 在就绪提示输出前注册。

重新执行三轮串行 2×2 CLI/Daemon 矩阵，每格每轮 30 次采样、每格先预热 3 次。定义为启动 CLI 进程 + 发现 endpoint + 认证 hello + 空 `ls --all --global --json` + 退出，暖文件缓存。Rust CLI→Rust Daemon 每轮 P50 为 6.876/6.754/6.699 ms（中位数 6.754 ms），各轮 P99 为 15.095/7.344/7.552 ms；对应 Node CLI→Node Daemon 的 P50 中位数 118.163 ms，按中位数比为 17.50×。Rust/Node CLI 峰值 RSS P50 中位数为 13.617/62.113 MiB，降低 78.08%；Rust/Node Daemon VmRSS 三轮分别为 15.594–15.801/251.043–251.430 MiB。测试过程仅使用临时 home 与隔离监听；此数字不代表所有命令或高负载表现。

端到端不宣告完成：合入的 Rust Daemon 仍缺 `hosts.*`、`import_agent_request` 和 daemon 状态 RPC 路由，也不支持 worktree/原子 `initialPrompt` 创建与每 agent env/mode/image。CLI 对协议已知能力发出正式请求或明确报错，不制造成功结果。虽然 Node Oracle 的 host 管理通过对拍、import 按原版明确拒绝，但这不能替代 Rust Daemon 正向覆盖；上述缺口需由 Daemon 所有者补齐公开接口后再完成最终全量验收。

## 第 11 轮验收增量

复跑规定的 `CARGO_INCREMENTAL=0` 隔离 target CLI 测试：40 项通过。Release 二进制在隔离的 upstream Node Daemon/确定性 Provider 上完成 26 项真实子进程 Oracle 检查，包括状态 JSON、inspect/ls/logs/workspace/project、send、follow 多轮事件、JSON/YAML/quiet 和 host 注册持久字段对拍；真实 provider 不支持 import 的路径按原版拒绝，不作为成功导入证明。没有访问生产 home、生产 Daemon 或生产 provider。

三轮、每个 2×2 组合 30 次串行采样的隔离请求基准通过。定义为新 CLI 进程启动 + endpoint 发现 + 认证握手 + `ls --all --global --json` + 退出，暖文件缓存；Rust CLI/Rust Daemon 的各轮 P50 为 7.980/6.619/6.822ms、P99 为 13.329/9.895/9.510ms，三轮 P50 中位数 6.822ms；Node 同组合 P50 中位数 143.823ms，Rust 为 21.08× 更快。CLI 峰值 RSS P50 中位数 13.742 vs 62.219 MiB（降低 77.91%）；Daemon VmRSS 各轮 Rust 为 15.363–15.492 MiB、Node 为 260.258–262.828 MiB。这里只表示本基准样本，不代表全命令或负载下延迟/RSS 保证。

完成的主要执行闭环和验证仍不等于目标全部完成：当前 Rust Daemon 没有 `hosts.*`、`import_agent_request` 或 daemon 状态 RPC 路由，agent 创建仍拒绝原子 `initialPrompt`/worktree，并不应用 per-agent env/mode/image。CLI 对这类能力保持协议调用或明确失败，不伪造成功；Node Oracle 中受支持的 host 管理路径已作差分，import 只证明明确失败兼容。不得改动 Daemon owner 范围来把缺口标成 CLI 已解决。进度维持未完成，待 Daemon 公共接口/路由可用后补正向端到端覆盖。

## 第 10 轮验收增量

恢复并复跑 40 项 CLI 测试通过。首次扩展 Oracle 在 host 注册项对拍失败；三轮 2×2 基准在原版 Node CLI 连接隔离 Rust Daemon 的 `ls` 失败（`LIST_AGENTS_FAILED`）。先记录差异，再对照原版 SDK 及 Daemon 公共接口定位：CLI 范围的问题直接修复，外部 Daemon 问题保留脱敏证据和明确阻塞，不能删掉失败组合伪报整个矩阵通过。Oracle 的动态目录只比较同一注册 ID 的持久字段，诊断仅记录差异路径，禁止保存凭据或原始连接配置。

## 第 9 轮验收增量

恢复第 8 轮超时前的未提交变更，已复跑 40 项 CLI 测试（含新增单二进制监督器闭环与重启历史持久化）。独立 Node Oracle 发现 `send` 缺少原版 SDK 自动生成的 `messageId`：Provider 可以完成任务，但 Node 不记录/广播该次用户消息。修复要求每次逻辑发送创建 UUID v4 消息 ID，交给 Daemon 的正式投递回执和 timeline 去重机制；不能把 requestId 当消息 ID，也不能遇到超时重放写请求。新增原始 wire 请求与两轮连续 user follow 回归，确认输入完整记录。`logs --follow` 必须在输出就绪标记之前注册退出信号，避免监督器就绪后立即停止时被默认信号终止。

完成这次修复后保存独立 Oracle 和三轮串行 2×2 CLI/Daemon 请求耗时/RSS 实测证据。仍按本分支实际接口能力记录 import、hosts、worktree、原子 initialPrompt、env/mode/图片等 Rust Daemon 缺口；不跨 owner 修改 Daemon 实现，不将只在 Node 成功的功能声明为完整单二进制交付。

## 第 8 轮验收增量

复核并提交第 7 轮超时前的实现与 39 项通过测试，随后扩大真实 Node Oracle：状态 JSON、send 完成状态、空历史/持续多轮 follow、quiet 与格式组合必须通过实际 CLI 子进程验证。三轮串行 2×2 CLI/Daemon 测量使用临时 home、空闲监听与 Linux wait4 峰值 RSS，不以离线 help/version 代替请求性能。`status` 的字段缺省、RPC 错误以及 follow 的历史/实时边界必须按真实原版协议处理，未知结果不重放写请求。

前置交接虽为 done，当前已合入版本 `6830aa2` 仍明确不支持 `import_agent_request`、`hosts.*`、worktree workspace、原子 initialPrompt 创建、每 agent env/mode/图片与 daemon status RPC。CLI 仅能对支持这些接口的 Node 后端验证对应路径；Rust 后端保持明确报错。以上是完整单二进制交付的实际阻塞，不得因依赖状态为 done 就把失败分支记作功能通过；本轮只在 CLI 范围完成可独立推进的实现与证据。

## 第 7 轮验收增量

在前轮未提交的正式接入代码上继续开发。先将旧占位错误验收切换为真实的 `DAEMON_NOT_RUNNING`，纠正实际 Daemon 的不支持错误码 `UNSUPPORTED_REQUEST`，再增加使用正式 Daemon 库、离线 Provider 子进程和真实 CLI 子进程的集成测试。验证 Unix/WS 两条通路、请求关联、鉴权、监督器 run/send/inspect/ls/logs/stop/archive、目录/项目，以及单二进制启动、停止、重启与外来 PID 拒停。Node 专有功能通过协议对照和隔离 Oracle 单独核验，不能把模拟响应记作 Rust 后端实现。

输入必须在写请求或创建 workspace 前校验：provider/model 内联冲突、空值、超时及图片文件错误不能留下可避免的资源。Daemon 发现文件 `paseo.pid` 必须包含原版 `pid/startedAt/hostname/uid/listen` 合法字段（时间为 RFC3339），在此基础上附带 Rust 所有权字段，确保原版 CLI 也可发现隔离 Rust 实例。等待输出需匹配原版完成状态；日志 follow 先订阅再读取历史，并使用最后游标消除重叠。保留真实后端尚不支持的 import/host/原子创建/env/mode/图片等限制；只有全部目标实际可用才报告完成。

## 第 6 轮接口差异与实现范围

先记录已完成前置的实际能力差异，再接实现：`SessionDispatcher::create_agent` 拒绝 `initialPrompt/git/worktree`，workspace 只支持 directory；Provider send 拒绝图片附件且未读取每 agent 的 env；`daemon.get_status.request` 与 `host.*` 尚无路由。上述功能即使解析正确仍不能承诺 Rust Daemon 端到端成功，不得伪造结果或静默丢参数。待确认：由 Daemon owner 补齐这些正式接口后完成全量验收。

本轮实现 Unix/WS 正式客户端、hello/auth 与有界请求等待；读取本地 daemon 发布的 endpoint（`paseo.pid`，缺省时读取 CLI 专用所有权记录），支持显式 Unix/WS endpoint。单二进制通过本 crate 内的生命周期适配器调用 `paseo-daemon` 库，使用专属 `rust-cli-daemon.json` 所有权凭证防止误停其他 Daemon。默认回环端口 0，Unix socket 放显式 home；本地路径无目标时不隐式连接生产 6767。`run` 优先发送原版原子创建请求；当 Rust 后端明确在副作用前拒绝该能力时，允许基本文本任务降级为 create 后 send，并在创建/发送失败时返回错误及已创建 ID。env/image/output-schema 等不能等价降级的选项明确失败。降级边界与未达成的原子性必须在交付中说明。

验证增加临时 home、随机端口上的真实 CLI 子进程测试，保留旧 30 项离线合同测试；只有完整命令闭环及三轮串行请求/RSS 对照通过后才标 done。

## 范围与文件台账

| 路径 | 职责 |
| --- | --- |
| `docs/prd/rp-3c-rust-cli.md` | 本子项目命令、输出、隔离测试及前置接入合同 |
| `crates/paseo-cli/src/{main,lib,args,target}.rs` | 单二进制入口、参数校验、目标选择、结构化错误 |
| `crates/paseo-cli/src/{model,output,timeline}.rs` | 原版 JSON 投影、输出格式、分页尾读算法 |
| `crates/paseo-cli/src/{client,execute,lifecycle}.rs` | 正式 Unix/WS 客户端、命令执行与单二进制生命周期适配 |
| `crates/paseo-cli/src/structured.rs` | schema 解析、纯 Rust draft-07 校验、JSON 提取及同 Agent 有界修正提示 |
| `crates/paseo-cli/tests/` | 监督器参数组合、真实子进程隔离 E2E、离线分页与 golden fixtures |
| `crates/paseo-cli/tests/support/pr_checkout.rs` | 第 17 轮 CLI→Rust Daemon 的本地 PR/MR 合成 ref、真实 HEAD/内容、持久化重开和失败无资源残留验收 |
| `crates/paseo-cli/examples/{cli_contract,oracle_projection}.rs` | 仅供测试的原型驱动器，不给正式 CLI 增加 fixture 后门 |
| `scripts/cli_offline_oracle.mjs` | 在 VM 中执行只读原版源码的纯转换函数及带内存客户端的 handler，与 Rust 使用同一组离线语料对拍；校验原版源码 SHA-256 |
| `scripts/cli_timeline_oracle.mjs` | 原版时间线分页与 JSON follow writer 对拍：5 组历史、30 组 filter/tail/follow 组合 |
| `scripts/cli_structured_oracle.mjs`、`crates/paseo-cli/examples/structured_contract.rs` | 原版结构化响应与 workspace-source 独立纯函数 Oracle，13+12 组向量 |
| `scripts/cli_live_oracle.mjs` | 隔离真实 Node Daemon 与原版/Rust CLI 子进程 JSON 对拍（含结构化成功与有界失败）；使用上游确定性测试 Provider，关闭 relay/MCP/插件 |
| `scripts/bench_cli_requests.py` | 三轮串行 2×2 CLI/Daemon 请求耗时、wait4 CLI 峰值 RSS 与 Daemon VmRSS 对照 |
| `docs/validation/rp-3c-cli-{live-oracle,requests}.json` | 第 7 轮独立 Oracle、请求性能与 RSS 脱敏证据 |
| `docs/validation/rp-3c-cli-round17-*.json` | 第 17 轮最终固定源码门禁、四类独立 Oracle 与三轮串行请求/RSS 脱敏证据 |
| `scripts/bench_cli_startup.py` | 预研阶段隔离进程离线启动基准 |
| `docs/validation/rp-3c-cli-pre-research.json` | 本轮测试、原版对拍及 release 启动基准的脱敏结果 |

依用户边界，不修改 `AGENTS.md` 或 `docs/ROADMAP.md`；本表作为新增独立范围的路径台账。

## CLI 输入合同

正式二进制名 `rust-paseo`。支持顶层 `run`、`ls`、`logs`、`inspect`、`send`、`stop`、`archive`、`workspace ls/archive`、`project ls/delete`、`daemon start/stop/status`、`status`、`host ls/add/update/inspect/enable/disable/rm`、`import`。兼容原版 `agent <command>` 分组入口。`--help`、`--version` 完全离线。

全局 `--home`、`--host`、`--json`、`--format table|json|yaml`、`--quiet` 可出现在子命令前后；`--json` 优先于 `--format`，普通命令 quiet 输出 schema 的 ID。`run/send --no-wait` 不等待任务完成；`run` 兼容原版隐藏别名 `--detach`、`-d/--background`、`--name`。支持监督器的 `run --provider pi --model xc/gpt-6.1-sol --thinking max --title ... --cwd ... --no-wait --json <prompt>`、`send <id> <prompt> --no-wait --json`、`ls --all --global --json`、`inspect <id> --json`、`logs <id> --json --tail N`、`stop <id>`、`archive <id>`。

`run` 还保留 mode、workspace、worktree、image、env、label、wait-timeout、output-schema 等常用参数；`send` 接受位置 prompt、`--prompt`、`--prompt-file` 中恰好一个来源。文件内容以 UTF-8 在执行层读取，保留原始换行与空白。`logs --tail` 为非负整数；`--filter`、`--since`、`--follow` 先冻结输入，跟随输出另行接入。`stop` 要求 id、`--all`、`--cwd` 至少一项。`daemon start --timeout` 默认 600 秒，`stop --timeout` 默认 15 秒、`--kill-timeout` 默认 3 秒；`start --listen/--foreground` 是预留 Rust 扩展，非原版选项。

目标选择与原版保持一致：显式 home/host 互斥，显式选择覆盖环境；否则 `PASEO_HOME`、`PASEO_HOST` 同时设置为歧义；默认 `$HOME/.paseo`。本地操作 `daemon start` 拒绝显式 host，并忽略环境 host。不同值的重复选择器须拒绝，不能悄悄选最后一个。Clap 的跨层全局参数传播会丢弃前值，因此在正常解析后从原始 argv 恢复所有选择器；显式 `--` 后的 prompt 不参加选择器提取。目标合同先表达本地实例或显式 endpoint；不臆造 Unix socket 文件名或 WS 帧。

## 输出数据合同

JSON 输出为单个合法 JSON 值加换行，错误为 `{ "error": { "code": "...", "message": "..." } }`；错误进程非零退出，输出留在 stderr，stdout 不混入提示。原版对非法 tail 文本用 JS parseInt 处理较宽松；Rust 要求完整非负整数，合法监督器参数不受影响。表格按字段语义兼容，不冻结终端宽度与颜色的字节布局。保留原版 null、大小写、字段缺省规则，尤其：

- inspect：`Id, Name, Provider, Model, Thinking, Status, Archived, ArchivedAt, Mode, Cwd, CreatedAt, UpdatedAt, LastUsage, Capabilities, AvailableModes, PendingPermissions, Worktree, ParentAgentId`。Model 优先 runtimeInfo.model，空串和 default 回落；Thinking 默认 auto，Mode 默认 default。Usage 子字段 `InputTokens/OutputTokens/CachedTokens/CostUsd`，capabilities 子字段 `Streaming/Persistence/DynamicModes/McpServers`。
- run/import：`agentId, status, provider, cwd`，原始 title 缺省时不补 null。run 无等待时 running 保留，其余映射 created；完成等待的状态由后续执行层决定。
- send 无等待：`agentId, status, message`，仅响应包含 activeTurnBehavior 时增加该字段；queued 保留 guidance。
- logs 一次读取：`{agentId, items: [...]}`，保留 timeline item 原结构与扩展字段；过滤后再取尾部，N=0 输出空数组。
- ls：数组项为 `id, shortId, name, provider, thinking, status, cwd, created, background, labels, workspaceId`；shortId 是 ASCII UUID 的前 7 个字符，provider 拼接有效模型，created 按秒/分钟/小时/天相对显示。测试显式注入时间和用户 home。
- project ls：`projectId, name, kind, path`；workspace ls：`workspaceId, project, name, isolation, cwd, background`。
- stop：`stoppedCount, agentIds`；archive：`agentId, status: archived, archivedAt`；workspace archive：`workspaceId, status: archived, archivedAt`；project delete：`projectId, removedWorkspaceIds`。

原版源码函数生成的 fixtures 与 Rust 转换共享 JSON 语料；不把 wire DTO 冻结成私有版本。正式 wire 类型接入前先核对前置 schema，未知 timeline 字段不得丢弃。

## 离线分页原型合同

Timeline 页使用 `epoch/entries/startCursor/hasOlder/reset/staleCursor/gap` 语义；entry 为 `timestamp/seqStart/seqEnd/item`（旧离线 fixture 缺少 `seqEnd` 时视为单源 anchor）。请求 `limit` 最大 200，读取最末页后按 before 游标向前。v0.21.0 projected tail 会为保证交错事件的源覆盖完整，扩展到包含名义起点的完整 span，因此返回 entry 数可以超过请求 limit；CLI 依据递增的 `seqStart` 与 `seqEnd` 验证扩展范围，拒绝无关前缀、缺少覆盖证明及 before 页的真实超量。`--tail N` 始终按过滤后的 projected 日志 item 数裁剪，不按文本行/源事件/turn 计数。具体故障、计数单位、防御规则与验收见 [核心 PRD §5.4](rust-paseo-core.md#54-日志-tail-与-projected-时间线条数契约bug-20261216-a3a006)。按时间过滤但保持最终原始时间线顺序。N=0 不请求；有条件过滤时必须继续向前直到收齐匹配项。遇到 reset、stale cursor、gap、epoch 变化、无效或不前进的游标立即报错，禁止死循环或返回混合世代历史。仅明确的 frame-too-large 错误才把 page size 减半，limit=1 仍超限时报错。分页适配器只在 CLI crate 内，前置完成后映射正式协议类型。

## 预研与正式交付的界线

本轮交付参数解析、目标选择、输出投影/渲染、分页算法、离线集成/差分测试与启动基准脚本。二进制对于需要 Daemon 的有效命令明确报 `TRANSPORT_UNAVAILABLE`；不得伪造执行成功、启动子 agent、创建 daemon、读写生产 home。只在测试驱动器注入 fixture。解析器自身报错目前遵循 clap 的 stderr/退出码；正式执行层需继续完善与原版错误码、quiet 和 logs 独立输出语义的一致性。

正式阶段待办：接入共享协议 hello/auth/request correlation，优先正式发布的本地 Unix socket，其次 WS；实现生命周期、文件输入、wait/follow、provider/workspace 请求组织与所有命令真实闭环；与隔离 Node/Rust Daemon 进行完整差分，验证监督器行为，release 冷启动+请求 <20ms（上位冷启动目标 <15ms）。当前启动测量仅代表参数启动路径，不宣称请求延迟或内存收益。

## 预研交接与唤醒条件

第 5 轮在本 worktree 复跑监督器指定的 `cargo test -p paseo-cli` 命令（`CARGO_INCREMENTAL=0`、隔离 `CARGO_TARGET_DIR=/dev/shm/rust-paseo-wt-rp-3c-rust-cli`），30 项测试全部通过。现有参数合同、离线原型、Oracle 脚本和 release 启动基准已分别在 `d319867`、`f8ac55e` 提交；未新增真实 Daemon 执行能力，也未重新测量请求延迟或内存。55% 仅表示本轮约定的预研上限，不能作为完成真实命令闭环的证据。

前置未完成期间不再重复启动预研轮次。监督器在 `rp-3a-daemon-ws-core` 完成并合入公共接口后唤醒本任务；恢复时先核对共享协议、鉴权与请求路由，再用临时 home 和随机端口完成 `status/ls/inspect` 最小闭环，随后扩展其他监督器命令与 wait/follow。交接文件保留 `blocked: true` 及前置原因，供未识别 `pre_research_done` 的调度路径暂停空转。

## 验证

```
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3c-rust-cli cargo test -p paseo-cli
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3c-rust-cli cargo run -p paseo-cli --example oracle_projection > target/rp-3c/rust-cli-oracle.json
node scripts/cli_offline_oracle.mjs --rust-json target/rp-3c/rust-cli-oracle.json
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3c-rust-cli cargo build -p paseo-cli --example cli_contract
node scripts/cli_timeline_oracle.mjs --rust-driver /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3c-rust-cli/debug/examples/cli_contract
CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3c-rust-cli cargo build -p paseo-cli --example structured_contract
node scripts/cli_structured_oracle.mjs /home/ubuntu/ws/project/rust-paseo/target/wt-rp-3c-rust-cli/debug/examples/structured_contract docs/validation/rp-3c-cli-round16-structured-oracle.json
python3 scripts/bench_cli_startup.py --binary /path/to/rust-paseo --iterations 50
```

所有二进制测试使用临时 home，所有后续网络测试使用随机空闲端口；不连接 6767，不运行 `paseo run` / `paseo agent`。

本轮验证（第 17 轮）：`cargo test -p paseo-cli` 为 49 项通过；fmt、严格 CLI Clippy 与 release 构建通过；投影 Oracle 27 组、时间线 5 组历史/30 组 logs、结构化/workspace-source 25 组、真实 Node Daemon 子进程 Oracle 30 项，以及三轮串行 2×2 请求/RSS 矩阵均通过。PR checkout 正向 E2E 与持久化/无副作用回归已完成，`done: true`、`blocked: false`；源码与脱敏证据详见本 PRD 第 17 轮记录及 `docs/validation/rp-3c-cli-round17-gate.json`。历史第 16 轮记录保留供回溯。
