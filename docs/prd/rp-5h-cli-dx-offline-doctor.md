# `rp-5h-cli-dx-offline-doctor` - Paseo CLI 诊断合同

## 目标与边界

为 `paseo-cli` 增加只读 `paseo doctor` 子命令，帮助开发者定位本机 home、daemon、relay、Provider CLI 与磁盘问题。此子项目不改 daemon/relay 实现、不启动/停止服务、不修复或改写配置，不访问或更改生产数据。默认选择遵循 CLI 既有 `--home` / `--host` / `PASEO_HOME` / `PASEO_HOST` 规则；测试只使用临时 home 和临时端口。

## 输出与退出合同

- `paseo doctor` 输出面向人类的检查列表；`--json` 输出稳定 JSON，含 `ok`、`checks`，每个检查含唯一 `name`、`status`（`ok|warning|error|skipped`）与脱敏说明。
- 默认执行本地静态检查并尝试在线 daemon/relay 检查；`--offline` 明确跳过所有网络/RPC 检查。Provider 探测、权限、PID 元数据与磁盘检查均可离线。
- 至少一个 `error` 时退出码为 1；只有 warning / skipped 时退出码为 0。网络检查设短超时，不因 daemon 未运行将 doctor 当作执行失败。
- 不输出凭据、配对 URL、daemon endpoint 中可能的 token、home 文件内容或子进程环境变量。

## 检查合同

- `home`: 目标本地目录是否存在、为目录且对当前用户可读/可写；检查关键权限时给出 warning/error，不要求空 home 必须已有可选配置文件。
- `daemon`: 在线模式下通过当前受支持的握手与 `daemon.get_status.request` 验证可连接性、协议能力/daemon 版本；无 daemon、鉴权拒绝和不支持 status RPC 分开说明。
- `relay`: 在 daemon status RPC 可用时读取其公开 relay 状态；没有 daemon/状态接口时标记 skipped/unknown，不把“没有配置”伪装成网络故障。
- `providers`: 只用 PATH 定位 `pi`、`claude`、`codex` 可执行文件，不启动它们、不调用模型；未找到项为 warning。
- `processes`: 只检查此目标 home 的 Paseo instance/PID 身份元数据；报告有效 live daemon 或无效/过期记录，不枚举/杀死任意进程。
- `disk`: 报告目标 home 所在文件系统可用空间；阈值低于 1 GiB 或容量低于 5% 时 warning。平台不支持时 skipped。

## 诊断优先级决议

`home` 检查必须先验证存在的 `config.json` 和 `daemon-keypair.json` 是不超过 1 MiB 的普通文件且为 JSON 对象，再返回目录权限 warning。损坏、非对象或不可读的核心配置始终返回 `error`，不能被 group/other 可写目录的 warning 覆盖；错误消息和 details 仍不得包含文件内容或凭据。

## 目标路径台账

| 职责 | 路径 |
| --- | --- |
| 本合同与范围台账 | `docs/prd/rp-5h-cli-dx-offline-doctor.md` |
| 命令参数与退出码接线 | `crates/paseo-cli/src/{args,main,execute}.rs` |
| 诊断实现与格式化 | `crates/paseo-cli/src/doctor.rs` |
| 模块登记与 CLI 测试 | `crates/paseo-cli/src/lib.rs`、`crates/paseo-cli/src/doctor_tests.rs`、`crates/paseo-cli/tests/` |

## 验收

- `CARGO_INCREMENTAL=1 cargo test --offline --locked -p paseo-cli`
- 回归覆盖 JSON/文本报告、offline 跳过网络、缺失 daemon、Provider 检测、home 权限/完整性（无效配置不得回显内容）、磁盘边界与 doctor 退出状态；所有测试仅使用 tempfile 与隔离端口。
- daemon 握手核对 `server_info.protocolVersion` 与 `features.daemonStatusRpc`；只展示 daemon 版本及 relay 的 `enabled`/`connected` 布尔状态，不回显 endpoint、路径或其他 relay 配置值。

- `pi`、`claude`、`codex` 探测仅检查 PATH 下文件存在且可执行，不会启动 Provider；检查逻辑接收路径列表，单测可在临时目录内完整覆盖。
- 集成回归使用 tempfile home；在线缺失 daemon 为 warning，offline 明确跳过 daemon/relay，home error 才使报告 `ok=false` 和进程退出码 1；人类输出与 JSON 均有覆盖。

## 当前实现差异

实现已接入 CLI 并覆盖合同中的 home、进程记录、磁盘、Provider、daemon/status RPC 与 relay 检查。PID 记录要求 UID、boot ID 和进程启动 ticks 后才判断存活；远端错误只输出固定分类；Daemon 版本只接受纯数字 `major.minor.patch`；Relay 结果只输出两个布尔字段。daemon 未运行或无 status RPC 时是 warning/skipped 而非命令自身失败；Provider 不存在是 warning。

本轮修复了核心配置校验被权限 warning 提前返回遮蔽的回归，并以 `doctor_tests.rs` 中损坏 JSON 和非对象 JSON 用例覆盖。集成测试的临时 home 显式设为 `0700`，避免宿主 `umask=0002` 让测试 fixture 自身触发真实权限 warning。生产 home、6767、真实 Provider 和网络服务均不参与测试。
