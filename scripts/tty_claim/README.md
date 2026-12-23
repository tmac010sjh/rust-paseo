# 双客户端尺寸交接验证

对应 [RP-7R PRD](../../docs/prd/rp-7r-tty-claim.md)。在工作树根目录运行：

```sh
node scripts/tty_claim/verify.mjs /home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo
```

`verify.mjs` 使用本机 Node 26 的只读权限模式，临时 HOME、独立 `--home`、`127.0.0.1:0`，校验发现文件中的 PID 和地址后才启动 SDK 进程。该进程限时 30 秒。无需安装依赖、提供凭据或调用模型。`completed` 表示流程跑完，**不是**契约通过；仅 `passed: true` 返回 0。失败时先看 `firstDeviation`（或 `failure`）与 `cleanup`。

`exercise.mjs` 从只读 v0.21.0 的 `server/dist/server/terminal/terminal-size-ownership.js` 运行 `applyTerminalSize` 推进期望状态。`expectedAccepted` 是上游判定，不是 Rust 回执。用 SDK 的二进制流或 JSON `terminal_input` 发送 resize，随后从同一连接、同一通道发送标记；每个在线端依次输入，每次等所有在线观察者都看到该标记再继续。`peer.py` 关闭行规程回显，报告前台 PTY 的 `SIGWINCH`、`stty size`（行 × 列）和程序回显。各端另开短时只读观察拿 `replay.begin` 的行列，不把历史字节当成实时事件。断开屏障检查活跃 socket 数，不把仍在宽限期的会话当作在线连接。

## rp-7x 修复版复验（v0.21.0）

按 rp-7x 交接指纹 `e82d291ad5558160a4e9b767e06070b441f1ac888939245699f702f2000a9b56` 复验。联验副本与以下五次运行的 `daemonSha256` 均匹配。原验收、`--suite`、`--control=release` 三条命令均退出 0；各次 `firstDeviation: null`、`cleanup: true`。

| 运行 | 屏障匹配 | 标记输入 | 各观察端收到的 `STTY` / `ECHO` | 回放尺寸匹配 |
| --- | ---: | ---: | ---: | ---: |
| 原验收 | 15/15 | 26 | 48 / 48 | 26/26 |
| 联验 main | 15/15 | 26 | 48 / 48 | 26/26 |
| 联验 binary | 13/13 | 23 | 43 / 43 | 23/23 |
| 联验 json | 13/13 | 23 | 43 / 43 | 23/23 |
| 退订 release | 8/8 | 14 | 30 / 30 | 16/16 |

原验收第 6 步，A 失去所有权后的 `update` 不再改变 36×118。第 8–11 步，B 断开、A 尝试更新、B 同 ID 重连观察及未 claim 就尝试更新，均保持 38×120，无新 WINCH，输入仍能回显。随后 A、B 主动 claim 分别变为 33×123、42×124。退订对照中，释放 A 原订阅前后连接数均为 `[1,1]`，已释放回调保持安静；A2 无需重新 claim 即可更新到 32×102，之后 B claim 到 36×118。

## 固定同一个 CLI 联验（不替代原验收）

收到 rp-7x 给出的 **64 位小写 SHA-256** 后，将其设为 `RP7X_SHA256`，再运行：

```sh
bin=/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo
node scripts/tty_claim/verify.mjs "$bin" --suite="${RP7X_SHA256:?需要修复产物的指纹}"
```

不从共享路径临时推算期望值。先复制到工作树内独立的 `0500` 文件，`snapshotSha256` 不符就不启动 daemon。再依次从副本运行 `runs.main`（原 15 步）、`runs.binary`、`runs.json`（各 13 步），每组独立 home、随机回环端口和 PTY。每次启动后都从 `/proc/<pid>/exe` 核对 `daemonSha256`，不符就回收，不进入 SDK。复制和每次计算指纹分别限时 10 秒。尺寸偏差不跳过对照；执行出错、中断或回收失败则停止。各组保留完整报告，三组都通过并清理成功才返回 0。

在下述 `cc27d934…` 旧版上实测：首个 daemon 启动后将**测试用的临时源路径**替换为不可执行文件，三次运行指纹仍与副本一致；主流程匹配 11/15、两组对照各 12/13，首个偏差分别是 `A-stale-update`、`B-new-source-update`、`B-new-source-update`，整体退出 1。另测错误期望指纹、启动器 `exec` 后运行文件指纹不符、复制中及 PTY 启动后收到 SIGTERM，均退出 1、`cleanup: true`，无残留。以上只验证联验入口，不能作为修复通过的证据。

## 同连接退订对照（独立运行，不计入三组联验）

```sh
bin=/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo
node scripts/tty_claim/verify.mjs "$bin" --control=release
```

共 8 个屏障。A 观察并 claim、B 观察后，在 A 的同一 SDK 连接上再开一路 live 订阅 A2，要求两个 slot 和订阅 ID 各不相同。第 4、5 步，A、A2 和 B 分别核对事件、`stty`、回显和短时回放。输入标记按连接发送，A2 不模拟第三个客户端。

第 6 步等待原订阅的 `release()` 完成，不能关闭连接或重新订阅 A2。`release.socketsBefore` 和 `socketsAfter` 应均为 `[1,1]`，即两端各一条活跃连接；此时保持 31×101，无新 WINCH。第 7 步直接从 A2 的二进制 slot `update` 到 32×102，不再 claim。第 8 步 B 通过 JSON claim 到 36×118，A2 仍应与 B 同步看到变化。`callbackQuiet` 仅证明 SDK 不再向已释放的回调投递事件，不推断服务端内部状态。沿用同一 SDK 总限时和回收检查，核对 `daemonSha256` 后再记录结果。

## 重连对照（不替代原验收）

```sh
bin=/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo
node scripts/tty_claim/verify.mjs "$bin" --control=binary
node scripts/tty_claim/verify.mjs "$bin" --control=json
```

分别运行，两条命令各自创建临时 home、daemon 和 PTY。`control` 指定所有 resize 和输入标记的发送通道，观察、回放仍用同一套 SDK 接口。两组都去掉主流程的 `A-stale-update` 和 `A-survivor-update`，让 `B-new-source-update` 成为首个应拒绝的请求。其余 13 个屏障仍逐项判定，偏差返回 1。无参数时保持原 15 个屏障和混合通道。`daemonSha256` 从本次已启动 daemon 的 `/proc/<pid>/exe` 计算，避免共享路径被并发构建替换而误记版本。

实测 `cc27d93450f1be7d1268aa666dd7a25edbcfdbf1bf9364ed49164b6739cb2a75`：二进制与 JSON 各完成一次，均为 12/13 个屏障匹配、23 次输入、43/43 次观察端回显匹配，`cleanup: true`，退出码 1。两组第 7 步断开及第 8 步同 ID 重连观察均保持 38×120、无新 WINCH。**唯一偏差在第 9 步**：新连接尚未 claim，`expectedAccepted: false`，两端却都收到 `WINCH 40 122`，两次 `stty` 与两端回放都为 40×122。因此该偏差不依赖留守端先错误改尺寸。另一次二进制测试在创建工作区时超时并回收，未进入屏障，不计入上述结果；工作区准备上限已由 4 秒调为 12 秒，不改变 SDK 总限时 30 秒。

## 原 15 屏障复现记录

实测二进制 SHA-256：`9becd600b7dc37faf9df49ece9ddf966d94556e40e4991263055c9b3ddbeb963`。连续四次均执行完 15 个屏障，每次 26 次输入、48 次观察端回显均匹配，4 个屏障尺寸不符，退出码 1，临时资源已回收。另在真实 PTY 启动后发送 SIGTERM 给验证器，确认两进程退出且临时目录删除。

| 屏障 | v0.21 期望 | 实测 |
| --- | --- | --- |
| **6 `A-stale-update`（首次偏差）** | B 已 claim，A 的二进制 update 无效，保持 36×118 | 两端收到 `WINCH 27 119`，两次 `stty` 和两端回放均为 27×119 |
| 9 `A-survivor-update` | B 断开时为 38×120，A 未重新 claim，JSON update 无效 | 28×121 |
| 10 `B-reconnect-observe` | 同 ID 新连接只观察，仍应为 38×120 | 无新 WINCH，沿用上一步错误尺寸 28×121 |
| 11 `B-new-source-update` | 新连接未 claim，保持 38×120 | 40×122 |

第 8 步只断开 B 时尺寸未变，不能据此认定所有权自动转移。第 12 至 15 步主动重新 claim、同尺寸 claim 和当前所有者 update 均匹配。以上是观测结果，不是放行列表；修复后应以原命令零偏差为准。
