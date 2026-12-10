# rp-3f：按请求获取 PR 并创建 worktree

## 1. 基线与范围差异

起点为 `pi-dev/merge-integration-main` 的 `2bc7c147157d89c8b7235b339f9fc75cf74e98b7`，不合入未 done 的 CLI 或其他来源。核心 PRD `rust-paseo-core.md` §5.3 现有实现明确拒绝 PR checkout；§6.1 原 Git 范围不执行网络 fetch。这与 rp-3c 第 16 轮已有 `checkout-pr` 请求目标冲突。本独立 PRD 授权**仅在显式 workspace 创建请求中**执行有界 PR-ref fetch/检出，不改变 probe、branches、status、diff、列表和订阅为自动网络访问。

仅修改 Git 公共能力、Daemon workspace provisioning、专属测试/离线 Oracle、本 PRD、`docs/LEDGER.md` 与版本化任务配置。不修改 CLI、Provider、lifecycle、AGENTS、ROADMAP、私有配置或历史验收证据。

## 2. 只读 Node v0.18.2 合同与明确差异

基线目录：`@getpaseo/cli/node_modules/@getpaseo/{protocol,server}/dist`。可复现 Oracle 使用真实协议 schema 与 `resolve-worktree-creation-intent.js`，注入本地 fixture forge 依赖，绝不调用 forge API 或凭据。

- `source.kind=worktree`，`checkoutSource={kind:change_request,number,forge?,projectPath?}`。number 为正的 JS 安全整数；`checkoutSource` 优先于 legacy `githubPrNumber`（legacy 字段实际不强制 forge 为 GitHub）。
- 官方 action 为 `branch-off` / `checkout`。PR 来源省略 action 等同 checkout；显式 branch-off 从 PR head 新建分支；非 PR 保留现有 branch-off/checkout 与已有下划线别名。`checkout_pr` 不是官方 workspace action，显式拒绝。
- Node 从本地 remote 解析 forge，无可识别 remote 时 wire 默认 GitHub；显式 forge 不得和已识别 forge 冲突。注册的适配器为 github、gitlab、gitea、forgejo、codeberg。GitHub/Gitea 家族实际使用 `refs/pull/<n>/head`；GitLab 使用 `refs/merge-requests/<n>/head`。
- **有界 Git-ref profile**：本实现只从已配置的 `origin` 获取对应合成 ref，不通过 gh/glab/tea/API 查询 metadata，不猜测 fork remote，也不回退到可能属于另一个仓库的 upstream 同号 PR。显式支持以上五个已核对的 forge；缺省从已知 cloud host 本地识别，否则 GitHub。自托管 host 需显式 forge，不进行网络探测。没有 origin 或缺少合成 ref 则失败，不回退到陈旧本地 ref 或普通 head 分支。
- Node 借 API 获得 head/base/fork owner 并配置 push/tracking remote；本范围不提供这些 API 能力。有 `refName` 时用其作为 checkout 本地分支候选；否则使用明确的 `pr-<n>` 本地分支名（GitLab 同样使用本地名称，不冒充服务端 source branch）。重复 checkout 在最多 100 个本地候选中分配数字后缀；耗尽或指定 slug 冲突返回 `CONFLICT`。branch-off 使用现有 branchName/slug 规则，不覆盖已有分支。`baseBranch` 仅保留调用者显式值，未查询时为 null。非空 projectPath 的跨项目路由暂不支持并显式拒绝。此 profile 解阻既有 CLI 的请求，不宣称 Node metadata、全 CLI 或官方 UI 完整验收。

## 3. 安全与事务

复用 GitService 异步执行器、默认四并发信号量、每命令 30s 截止、每管道 4MiB 上限、common-dir 写锁和 mutation 前后缓存失效。fetch 只接受固定 remote 名及由已校验整数生成的完整 ref，无 shell 拼接；不自动获取 tags/submodules、不写 FETCH_HEAD、不执行自动 maintenance。关闭终端、askpass 和 SSH 交互；向上返回固定脱敏错误，绝不回传 remote URL/stderr。

所有输入在创建项目/目录/fetch 前验证。拒绝非法数字、字段类型、forge、slug、分支和越界目标；worktree 父目录逐层检查，禁止符号链接逃逸出临时 Paseo home 的 owned 根。使用 repo 写锁串行 fetch+add，先获取并核验 PR head commit，再用预期 ref 不存在的原子更新占位本地分支、原子创建新目录。临时获取 ref 在成功/失败均移除。失败不发布 workspace；Git add 或 storage 写入失败时清理本次 worktree/分支，不删除既有目录/分支。断开请求不能跳过已开始事务的回收/持久化。回收自身失败时明确报告需要 reconciliation，不伪报成功。

错误码沿用现有 RPC：坏编号/action/分支/slug/路径或已知 forge 不匹配为 `INVALID_REQUEST`；未知 forge 与跨项目路由为 `UNSUPPORTED_REQUEST`；重复 workspace ID、指定路径或 branch-off 分支为 `CONFLICT`；fetch、执行限额、Git 或 storage 故障为脱敏 `INTERNAL_ERROR`。复用既有 creation receipt 成功重放与并发 lease；已落盘 inFlight 的未知结局仍按原有基础设施要求 reconciliation，不在本任务修改 creation lifecycle 或自动重发失败/崩溃请求。

## 4. 验证与交付门槛

- 专属 Git 测试：临时普通仓库与本地 bare remote 合成 PR/MR refs，真实 fetch/head/content、五 forge/ref 选择、重复/并发、不覆盖现有 branch/path、缺 ref/remote、失败回收、缓存失效、超时/输出限额与错误脱敏。
- 专属 Daemon 测试：临时 home 的 dispatcher 与真实隔离 Daemon 二进制（loopback 随机端口）正向 RPC，缺省/显式 forge、legacy 优先级、省略/显式 action、branch-off/普通 checkout 回归、错误码/无副作用、同 ID/幂等/并发、持久化重开和磁盘失败回收。无 Provider/模型派生、真实 API、生产 home/6767/relay。
- `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3f-pr-worktree-checkout RUST_TEST_THREADS=1 cargo test --locked -p paseo-git -p paseo-daemon -j 1`；相关两包严格 Clippy、fmt、diff 空白检查。
- 保留专属脱敏证据、固定提交 SHA、handoff。版本化 `scripts/pi_parallel_rust_paseo.json` 仅新增本 ID；集成者先审阅包含本 ID 的显式配置并执行 integration_gate plan，不能绕过 done/独立验收或重现核心 PRD §6 第 10 轮的动态配置遗漏问题。只有后端独立验收并合入后，rp-3c 才恢复 CLI 命令 E2E。

## 5. 文件台账

以 `docs/LEDGER.md` 本任务条目为准；实现与测试完成后在此追加实际验证结果及限制，不改写其他任务历史记录。

## 6. 第 2 轮兼容回归与验收记录

- 对照 Node 的正安全整数合同，修正 JSON `42.0` / `4.2e1` 被 `as_u64` 拒绝的差异；现代 `checkoutSource.number` 与 legacy `githubPrNumber` 均通过真实本地 PR-ref checkout 验证。非法数字仍在分配资源前拒绝。
- 两包专属测试共 18 项通过（Git 9、Daemon 9），含更新 PR head 后再次 fetch、客户端取消后完整持久化和二进制 WebSocket RPC 正向 E2E。离线 Node Oracle 的 15 组 forge/action 场景及数字表示断言通过。
- 上轮首次整包运行在既有 `checkout_subscriptions::pipelined_legacy_controls_replace_one_slot_and_preserve_peer_delivery` 读空 WebSocket 帧时失败；未改该测试或订阅实现，单独复测 3/3 通过。最终两包门禁将以 `crates/paseo-daemon/tests/evidence/rp-3f-validation.json` 所记录的固定源码提交、退出码与日志摘要为准，不能将这次单独复测视为整包通过。
- `scripts/rp-3f-verify.py` 在每个门禁前后核对已提交源码，防止运行中改动导致证据与 SHA 不符；失败运行的统计也包含 failed 测试数。原始日志仅存放本 worktree 忽略的 `target/rp-3f-verification/`，版本化证据不含凭据或原始网络错误。

## 7. 固定源码验证与合入交接

固定源码提交 **`075b413b6d911d2542f703f3820518c1a124fbad`**，源码树 `1a67156a725b0ee6dd2d3b2a36539df1b2666844`。其后交付提交只补本专属 PRD 与脱敏门禁证据，不再修改源码、测试或配置。

`crates/paseo-daemon/tests/evidence/rp-3f-validation.json` 记录可复现入口 `python3 -B scripts/rp-3f-verify.py` 的完整通过结果：

| 门禁 | 实际结果 |
| --- | --- |
| `cargo fmt --all -- --check` | 退出 0 |
| `cargo test --locked -p paseo-git -p paseo-daemon -j 1` | 245 passed / 0 failed / 0 ignored，含 18 项本任务专属测试；360.517s 含构建 |
| `cargo clippy --locked -p paseo-git -p paseo-daemon --all-targets -j 1 -- -D warnings` | 退出 0，52.633s |
| Node v0.18.2 离线 Oracle | 15 组 forge/action 场景及兼容/错误输入断言通过；0 外部 API、未读取凭据 |
| `git diff --check` / 其他任务配置保持校验 | 通过；仅新增本 ID 条目 |

所有 Cargo 命令均为 `CARGO_INCREMENTAL=0` 与本任务磁盘 target，测试为 `RUST_TEST_THREADS=1`。耗时是门禁执行时间，未测 PR checkout 性能提升或 RSS。此前既有订阅测试的偶发失败在本次完整运行中通过；保留 §6 的失败说明，未修改订阅实现或其测试以放宽门槛。

合入者需先审阅包含 **`rp-3f-pr-worktree-checkout`** 的显式配置，再执行 `python3 -B scripts/integration_gate.py plan --config <已审阅配置快照> --state <监督器状态快照>`；本分支 `scripts/pi_parallel_rust_paseo.json` 已包含本条目。若监督器还含其他动态任务，先在授权范围内整理完整显式配置，不能自动忽略未知任务或绕过 `done`、依赖与外层独立验收。按最终交付 SHA 审阅干净源 worktree 后合入，再跑集成主干自己的门禁。

**只有本后端通过外层独立验收并合入后，rp-3c 才恢复 `checkout-pr` CLI 命令 E2E。** 本交付通过的是临时 home、本地 bare remote 合成 PR refs、真实隔离 Daemon RPC 的后端验收；不宣称全 CLI、真实 forge API metadata、生产中继或官方 UI 验收完成。PR 请求只访问配置好的 origin，缺少合成 ref 即明确失败；未支持的跨项目路由与未知 forge 继续拒绝。
