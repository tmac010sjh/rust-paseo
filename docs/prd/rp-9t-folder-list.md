# RP-9T：只读目录枚举

## 范围与路径台账

- 本文 `docs/prd/rp-9t-folder-list.md`：需求、离线对照与验证记录。
- 实现和模块内测试位于 `crates/paseo-daemon/src/folder_list.rs`；`crates/paseo-daemon/src/lib.rs` 仅声明模块。
- 只处理 v0.21.0 `DaemonClient.listDirectory` -> `file_explorer_request` 的 `mode: "list"` 所需目录值或错误。不接路由、消息封装、协议、订阅、文件内容或写操作。
- 只读对照为 `target/upstream-ref/latest/node_modules/@getpaseo/` 下 v0.21.0 client、protocol、server 源码。真实对拍只使用临时目录和合成文件。

## 行为和边界

1. `cwd` 非空，缺省路径为 `.`。先做词法范围检查，再检查解析符号链接后的真实范围；返回工作区相对路径（根为 `.`），保留工作区内链接的可见名字。目标非目录报 `Requested path is not a directory`，越界报 `Access outside of workspace is not allowed`。子项消失、链接断裂/循环、权限不足或越界只跳过该项，其他错误不能伪装成成功空目录。
2. 复用 `discovery_query::trim`、`PersistentDirectory::canonical_directory` 和 `dispatch::DispatchError`，模块内统一目标与子项的范围检查；调用方须提供守护进程状态路径拒绝策略，作用于目标和每一子项，不在这里另建鉴权/路由。系统错误遵循脱敏映射，不回显宿主路径。
3. 逐次异步读取当前层，不递归、不缓存、不读取文件内容。返回 `path`、`entries`，每项为 `name/path/kind/size/modifiedAt`，包含文件、目录和隐藏项；跟随允许的链接取目标元数据。`modifiedAt` 必须匹配 v0.21.0 Node 行为：按 `Math.round(stats.mtimeMs)` 的整数毫秒生成 UTC ISO 字符串，再按该值降序；同毫秒按上游默认 `localeCompare`（本机 en-US，沿用 ICU）升序。
4. 不照搬上游无界 `Promise.all`：单次最多同时处理 8 个子项，最多扫描 4096 项（含被过滤项），返回子项的 `name` 和 `path` 累计不超过 1 MiB UTF-8；恰好达到上限允许成功，超限整次失败。大目录排序移出 Tokio 异步工作线程。

## 离线期望

在空临时 home 内 `git init -q --template= repo`，用 Node v26.13.1 直接导入 v0.21.0 `file-explorer/service.js` 的 `listDirectoryEntries`。固定常规时间为 `2025-01-02T03:04:05.125Z`，同一时间按 ICU 排序。固定小目录、隐藏项、中文、删除重建、非目录、链接和越界行为均按实际 Node 返回值固化；目录大小断言使用实测 stat 值。

原同树目录夹具的离线期望：

| 请求/动作 | 实际结果，按原顺序（文件名:字节） |
| --- | --- |
| ` ./left/not-here/../same// ` | `left/same` → `new:5, .hidden:1, a:1, A:2, 一.txt:3, 中.txt:6, 目录:directory, 阿.txt:2` |
| `right/same`，`empty` | 分别为 `only:5` 和 `[]` |
| 删除 `right/same`、同路径重建、写新文件 | `ENOENT` → `[]` → `rebuilt:2`，无 `only` |
| `left/same/a`，`left/same/a/child` | `Requested path is not a directory`，`ENOTDIR` |
| `links`（另含断链、自环及外链） | `alias:directory, file:6`；列 `links/alias` 与 `left/same` 顺序和元数据相同，路径前缀保留 `links/alias` |
| `links/outside`，`../repo-other` | 均为 `Access outside of workspace is not allowed` |

## 验收

## 验收

默认模块测试只使用固化期望和临时文件系统，可选设置 `PASEO_FOLDER_LIST_ORACLE` 同树逐次对拍真实 Node v0.21.0。成功值按完整字段与顺序比对；错误对比固定文案或系统错误名，不比较宿主路径。构建经全局 Cargo 队列，临时 home，不访问生产服务或真实模型。

```sh
CARGO_TARGET_DIR=target/shared-dev CARGO_INCREMENTAL=1 scripts/cargo-queued test --offline --locked -p paseo-daemon --lib folder_list:: -- --test-threads=1
```

模块回归覆盖同名目录、隐藏项、中文、大小写同时间排序、空目录、删除重建、非目录、范围/资源边界以及 mtime 亚毫秒舍入、负时间和跨秒进位。

### 验收结果（实现 `db6a313f`）

- 显式设置 `RUST_PASEO_ISOLATE_HEAVY_WORKTREES=0`，避免队列自动把 `shared-dev` 重定向至分支缓存。上述离线命令实际运行 `folder_list::` 5 项，5 通过、0 失败。包括恰好 4096 项完整返回、4097 项即使被过滤也拒绝、超出累计字节预算拒绝，以及目标和子项共用状态目录拒绝策略。
- 用同一次排队编译的测试二进制、临时 `HOME`/`PASEO_HOME`、上述 `PASEO_FOLDER_LIST_ORACLE` 和 `folder_list:: --test-threads=1 --nocapture` 重跑，5 项通过。3 个独立临时 Git 仓共对拍 16 次，全部一致：空目录、删除重建与非目录 7 次；链接与越界 6 次；同名目录、隐藏项、中文排序与绝对路径 3 次。
- 未启动 Daemon 或连接 SDK，未验证路由、协议、订阅、实际会话鉴权或端到端性能。

## 本轮差异与修复记录

旧实现用 `SecondsFormat::Millis` 截断原始修改时间，再按该字符串排序。RP-10H 的同树官方对拍确认 SDK 与 WS 转发一致，但五组固定 mtime 中只有整毫秒组与官方一致：`.25/.75 ms`、`.75/1.25 ms`、`499877/499878 ns`、`999250000/999750000 ns` 均出现时间或排序差异。独立对照确认 Node `Date.parse(modifiedAt) == Math.round(stats.mtimeMs)`；在 epoch 秒 1700000000 附近，二进制浮点精度会影响临界舍入，不能用整数纳秒直接加 500000 后截断代替。

该差异位于枚举层，不能由 folder RPC 路由恢复：路由接收的毫秒字符串已丢失原始精度，重复 stat 会形成不一致快照。修复必须在 `Scope::child` 根据同一次 `Metadata` 计算 Node 等价的浮点毫秒舍入值，排序继续使用输出毫秒时间；不得在路由中二次读取文件或另行排序。

验收须用 `File::set_modified` 在同一临时目录实测五组 `a` / `b` 文件时间，并逐项比较 `modifiedAt` 与排序：`0/125 ms`、`250000/750000 ns`、`750000/1250000 ns`、`499877/499878 ns`、`999250000/999750000 ns`，epoch seconds 固定为 `1700000000`。另覆盖 epoch 前的负半毫秒，确保采用 JS `Math.round`（ties toward positive infinity）口径。默认离线测试必须通过；可选真实 Node oracle 对五组均须通过。

### 修复验收（2026-12-24）

- `folder_list::tests::modified_at_matches_node_float_rounding_and_sort_order` 在真实 Rust 文件系统上通过，覆盖上述五组和 epoch 前负半毫秒。
- 同一用例启用只读 v0.21.0 `PASEO_FOLDER_LIST_ORACLE`，五个时间目录及负半毫秒共 6 次 same-tree 比较全部通过。
- `CARGO_TARGET_DIR=target/shared-dev CARGO_INCREMENTAL=1 scripts/cargo-queued test --offline --locked -p paseo-daemon --lib folder_list:: -- --test-threads=1`：6/6 通过。
- `scripts/cargo-queued clippy --offline --locked -p paseo-daemon --lib -- -D warnings`、`cargo fmt --all -- --check` 和 `git diff --check` 通过。
