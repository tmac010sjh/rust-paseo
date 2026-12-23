# RP-10H：接通只读目录浏览 RPC

## 基线、差异与路径

承接[核心 PRD](rust-paseo-core.md)及本任务指定的最新版口径（本工作树 §5.2 标题仍为 Antigravity），只读核对 `target/upstream-ref/latest/node_modules/@getpaseo/` 下 **0.21.0** 的 client、protocol、server，不采用历史安装。

- `client/dist/daemon-client-core.js` 的 `listDirectory(cwd, path, requestId)` 发送 `file_explorer_request`，`mode: "list"`，按 `requestId` 等待 `file_explorer_response`，取 `payload.directory` 或抛出 `payload.error`。不是目录搜索或工作区订阅。`protocol/dist/messages.js` 要求 `directory`、`file`、`error` 都在响应中，即便为 null。
- `server/dist/server/server/session/files/workspace-files-session.js`：路径缺省为 `.`，成功回传规范化相对路径，失败回传请求路径，cwd 去空白（全空时保留原值）。`daemon-state-guard.js` 区分 owner、秘密及可读子树；本次不开放读取 daemon home 的权限，保守拒绝整个当前状态目录及其后代，包括别名，不根据请求中的声明放行。系统错误沿用 Rust 脱敏文案，不附绝对路径。
- 起点 `cc1a3c38` 已有 `crates/paseo-protocol/src/file.rs` 独立编解码与 `crates/paseo-daemon/src/folder_list.rs` 单层枚举，但通用会话枚举不包含文件消息。均只复用不修改。仅在 `crates/paseo-daemon/src/dispatch.rs` 注册独立 `src/folder_routes.rs`，测试 `crates/paseo-daemon/tests/folder_rpc.rs`，需求及验证记在本文。不动 Git 路由、通用协议、存储或能力声明。

## 接口与边界

- 仍走会话准入和撤销检查，仅允许活跃、已凭本地凭据或密码鉴权且有 `workspace.read` 的会话。只分派精确的 explorer 标签，使用现有文件协议检查输入和构造输出。无权限、畸形请求及未接通的 `file` 模式按关联的 `rpc_error` 拒绝，不开放文件读取、二进制传输、订阅或写操作。
- 与 SDK 一样以 `cwd` 为本次枚举工作区根，无须先登记项目。复用 `folder_list::list_directory` 的词法和真实路径边界、资源上限、顺序及实时元数据，传入当前显式 daemon home 的规范路径保护策略；目标拒绝、不可见子项过滤，不能把失败伪装成空目录。合法 list 请求的枚举错误仍为 `file_explorer_response`，`file` 恒为 null。

## 验收

先写夹具，再用 `scripts/cargo-queued test --offline --locked -p paseo-daemon --test folder_rpc -- --test-threads=1`。只用临时 home、合成目录及 `127.0.0.1:0` 上的真实 WS，覆盖鉴权、同连接请求关联、空目录、中文和点项、改名删除重建、失败与恢复、越界链接和状态目录过滤。可另用现有 `scripts/sdk_folder/verify.mjs` 对本次构建复核官方 SDK。禁止生产目录、生产端口及模型调用。
