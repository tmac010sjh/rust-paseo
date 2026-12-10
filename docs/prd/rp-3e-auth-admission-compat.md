# 公共鉴权准入策略与 Node 配对兼容 PRD

- 子项目：`rp-3e-auth-admission-compat`，第 1 轮。
- 状态：实现中；该模块是可复用准入策略，尚不接入本地 WebSocket 或 Relay。
- 基线：只读 `@getpaseo/server` v0.18.2 的 `server/session-admission-auth.js` 与 `server/local-credential.js`；路径位于本机 `@getpaseo/cli/node_modules/@getpaseo/server/dist/server/server/`。
- 上位需求：`rust-paseo-core.md` §3/§4；Relay 接入约束：rp-3b §11/§13/§16。

## 1. 目标和边界

实现独立 Rust 公共准入策略，按 Node `resolveSessionAdmission` 对 passwordHash、password 和 localCredential 的决定语义兼容；bcrypt 比对异步执行、有界并发，不能占用 Tokio worker。策略须供本地与 relay 后续共用，且错误类型及 Debug 输出不得暴露凭据、密码或 hash。公共策略必须通过显式构造后由调用者显式调用；不修改现有 `auth.rs`、listener、relay、server 或既有调用，因此当前 daemon 默认鉴权行为完全不变。

本任务不完成官方 UI / pairing 闭环，不修改 rp-3b 或其他任务文件，不操作真实凭据、生产 home、生产 Daemon 或 6767 端口。rp-3b §11/§13 明确远端 hello 必须走公共授权，不得 relay 私有绕过；完成本模块不等于 rp-3b 接线与验收完成。

## 2. Node v0.18.2 实测语义与兼容差异

读取 `session-admission-auth.js` 并用隔离的合成值执行真实导出函数；bcrypt hash 由本机只读 Node `bcryptjs` 为合成密码以低成本参数生成。实测如下：

| 场景 | Node 结果 |
| --- | --- |
| passwordHash 未配置或空字符串，无 auth | admitted |
| passwordHash 已配置，无 auth / 空值 auth | `password_required`（空字符串是直接调用 resolver 的 falsy 值；非对象 auth 在实际 wire schema 应被更早拒绝） |
| localCredential 对且配置了相同 localCredential | admitted |
| localCredential 错或服务端未提供该 credential | `incorrect_password` |
| password 正确 / 错误 / 空字符串 | admitted / `incorrect_password` / `incorrect_password` |
| 坏 bcrypt hash + password auth | `incorrect_password`（compare 返回 false，不泄露 hash 错误）|
| 未配置/空 passwordHash + password 或未知 auth kind | admitted（Node 先按 falsy hash 短路；未知 kind 仅在直接调用未校验函数时走 password 分支，wire schema 不应产生未知 kind）|

Node `localCredential` 比较使用 UTF-8 字节长度和 `timingSafeEqual`，并要求双方等长；现有 Rust `LocalCredential::matches` 已用固定长度 `subtle` 比较，模块应复用，不能另造不恒定时间比较。Node 密码比较使用 bcryptjs `compare`。Node 配置 schema 还校验 bcrypt hash 格式；此模块对直接注入的坏 hash 必须 fail-closed 为 `incorrect_password`，不允许错误输出中出现 hash 内容。Rust 版本采用类型化 auth enum，因此无效 wire JSON 不进入策略 API；unknown kind 的差异只存在于绕过 schema 直接调用 Node resolver 时，不纳入可接受 wire 输入。

对照约束：core §3 的高并发、错误脱敏及真实 Node 差分要求；core §4 的临时数据和独立 Oracle 要求。rp-3b §11/§13/§16 当前记录 Node 无 passwordHash 时无凭据通过、Rust 旧公共 gate 要求 localCredential；本模块须提供通用公共策略以便后续统一本地/relay接线，而不是 bridge 单独分支或绕行。具体调用点仍由后续集成承担。

## 3. API 与安全合同

- 新增 `paseo_daemon::auth_admission`：公开 `AdmissionPolicy`、输入凭据 enum、准入 / 拒绝结果及固定 rejection reason。
- `AdmissionPolicy` 仅由显式构造参数创建，参数包括可选 bcrypt hash、可选已有 `auth::LocalCredential`、以及非零最大并发 bcrypt 检查数；没有全局单例、默认策略自动替换或 listener 副作用。
- `authenticate(&self, Option<AdmissionCredential>)` 为 async；hash 缺省或空值时立即通过（对齐 Node falsy passwordHash）；有 hash 而无凭据时 `password_required`；localCredential 只与存在的服务端 credential 恒时匹配，否则 `incorrect_password`；password 使用 bcrypt verify，所有无效 hash / 验证错误均转为 `incorrect_password`。
- bcrypt 使用 `spawn_blocking`，在提交前等待有界 semaphore。任务取消后阻塞计算可能继续至结束，但持有的 permit 直到后台计算结束才释放；因此活动及排队 bcrypt 工作总数不超过配置上限。等待 permit 可取消，不会遗留未受限任务。Tokio blocking pool 的线程执行实际 CPU 密码工作，不占 async worker。
- `Debug` 全面脱敏；错误只含固定类别，不带用户输入、密码、token、hash 或底层 bcrypt 错误。超长密码/hash 是否需限制由上层配置 schema 定义；不得用不经 Node 验证的规则改变对拍语义。
- 后续接线：本地与 relay `authenticate_hello` 都调用同一策略对象；relay E2EE 握手、Noise 身份或 pairing key 不替代应用准入；拒绝只拒绝当前连接。接线时须另行更新相应 PRD、调用方和端到端测试，当前任务不碰这些文件。

## 4. 文件台账

| 路径 | 作用 |
| --- | --- |
| `docs/prd/rp-3e-auth-admission-compat.md` | 需求、差异、接口、后续接线边界和验收记录 |
| `crates/paseo-daemon/src/auth_admission.rs` | 可复用公共准入策略模块 |
| `crates/paseo-daemon/src/lib.rs` | 仅添加模块公开导出 |
| `crates/paseo-daemon/Cargo.toml`、`Cargo.lock` | 仅在 bcrypt 实现确有需要时最小增加依赖/锁文件 |
| `crates/paseo-daemon/tests/auth_admission_node_compat.rs` | Node 场景兼容、并发、取消、脱敏、失败关闭测试 |
| `crates/paseo-daemon/scripts/auth_admission_oracle.mjs` | 独立调用 Node v0.18.2 实际 resolver 的合成凭据 Oracle；不连接网络或 daemon |
| `crates/paseo-daemon/tests/evidence/auth-admission-node-compat.json` | 脱敏 Node/Rust 差分结果与复现口径，不含凭据/hash |

严禁修改 `auth.rs`、`transport.rs`、`server.rs`、`relay_bridge`、CLI、lifecycle、既有测试或其他任务 PRD。

## 5. 验收

- Node oracle 覆盖 hash 缺省/空值、无 auth、localCredential 正/反/未配置、password 正/反/空值、坏 hash，输出结构化脱敏结果；本机 Node 包只读，不读取任何真实配置。
- Rust 测试使用固定合成 token、合成 bcrypt hash 和临时数据，无监听端口/home/真实凭据；验证两种准入路径、错误等价、Debug 脱敏、并发上限、等待取消、计算中取消后 permit 生命周期、坏 hash 不泄漏。
- 全量 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3e-auth-admission-compat cargo test --locked -p paseo-daemon` 通过。格式与定向静态检查不修改范围外文件。
- 留下固定提交 SHA 和 handoff。模块可编译、可复用后仍明确尚未接线；不宣称官方 UI 已验收，也不报未经测量的性能或内存提升。

## 6. 第 1 轮实现与验证记录

- 已实现 `auth_admission::AdmissionPolicy`、脱敏凭据 Debug、Node owner 权限列表及 `password_required` / `incorrect_password` 固定拒绝。调用方必须显式构造策略；`lib.rs` 只导出模块，没有更改 `auth.rs` 或 transport/relay/server 接线，原有 LocalCredential 严格路径仍是默认运行路径。
- bcrypt 采用 `bcrypt` crate，先等待独立 `Semaphore` 许可，再 `spawn_blocking`；permit 被移入计算闭包，调用方取消后 CPU 任务结束前不会提前归还准入容量。损坏 hash 和后台任务错误均收敛为固定 `incorrect_password`，不输出底层细节。
- Node 只读 Oracle 真实运行 12 种合成输入（hash 缺省、空/空值、无凭据、空 credential、local 凭据正反与未配置、密码正反/空值、坏 hash）；全部结果记录在 `crates/paseo-daemon/tests/evidence/auth-admission-node-compat.json`。Rust 差分集成测试 3/3 通过；另有取消中 bcrypt 任务 permit 生命周期单测通过。没有读取真实 home 或凭据。
- 验证通过：`cargo fmt --all -- --check`；验收命令 `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3e-auth-admission-compat cargo test --locked -p paseo-daemon` 全部测试通过（57 个 library 单测、107 个集成测试、0 doc test）；定向 `cargo clippy --locked -p paseo-daemon --all-targets --no-deps -- -D warnings` 返回成功。编译输出仍有既存 workspace `paseo-relay` unused dependency 警告，本任务未改其 manifest。
- 本轮完成可复用模块和差分证据，但没有接入 daemon 公共 `authenticate_hello`，不代表 Node 官方 pairing/UI 已验收；下一阶段由 rp-3b 在公共入口显式创建并共用策略，再按其 PRD 做 loopback/官方客户端复测。
