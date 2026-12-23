# paseo-client（本地 Tokio SDK）

独立的 Rust 2024 包，路径依赖仓库内的 `paseo-protocol` v0.21.0 契约。设计与验收见 [rp-5o PRD](../../docs/prd/rp-5o-rust-client-sdk-e2e.md)。根 workspace 的构建和测试不包含本包。

## 运行

在仓库根执行 `python3 -B sdk/rust/verify.py`。需要本机编译队列和已缓存的锁定依赖。脚本只编译 debug SDK、用例、示例与 `paseo-daemon`；无网络下载。队列入口优先取当前树 `scripts/cargo-queued`，旧分支使用宿主项目同名入口。不要重新生成锁文件：本包沿用根锁定版本（含本机离线索引中已撤回、但现有锁文件可复用的 serde 1.0.229）。

验收从 Cargo JSON 获取本次产物，在私有临时目录运行；启动真实 Rust daemon、检查 PID、执行示例和完整回归，最后终止并等待子进程退出，删除临时目录。缺队列、构建失败、缺二进制、跳过真实测试或未回收均非零退出。最后一行 JSON 为脱敏报告。`tests/daemon.rs` 只应经此入口运行，直接运行而没有显式测试环境会失败。`tests/support/gate.rs` 只延迟、对调或者截断真实帧，不模拟业务数据；`tests/contract.rs` 另用本地 WS 对端覆盖真实 daemon 没有打开的 `directorySync` 等分支。

### 如何判断验收结果

只认脚本退出码为 0 **且**末行 JSON 为 `ok: true`。队列和编译诊断在标准错误流，保存脱敏结果时只重定向标准输出。阶段与证据如下：

| 报告字段 | 取证方式 |
| --- | --- |
| `unit_tests`、`peer_tests` | 检查 Rust 测试进程的退出码、指定用例名和执行结果。协议对端覆盖目录增量、过期、降级、提前推送、身份变更、关闭与取消，不是 daemon 实测。 |
| `status_example`、`real_daemon_tests` | 先直连临时 daemon 运行示例，再通过转发器测试同一实例，核对临时 PID 文件与状态 RPC 的进程和服务身份。 |
| `concurrent_reads`、`late_reply`、`cancel` | 核对 16 个不同请求 ID 和目标工作区；强制不同工作区的响应乱序，在超时和主动取消后分别放行被扣住的真实响应。 |
| `real_reconnect`、`write_replays`、`clean_shutdown` | 丢弃已执行写入的确认，核对恢复快照、后续更新、转发器实际收到的写请求次数及两次订阅；检查关闭、进程退出和 PID 文件清理。 |

脚本串行排队两次：先构建 SDK，释放编译槽运行单测和协议用例，再排队构建本分支 daemon。第一条 `Finished` 不是验收完成。若仍在等待第二次构建，不要重复启动；若进程被中断、只有单测或示例通过，则重新执行完整命令。不要把 `peer_reconnect` 当成当前 Rust daemon 已支持增量恢复的证据。

在仓库根保存并校验单次脱敏结果（队列日志不写入报告，命令任一步失败都不算通过）：

```sh
mkdir -p target &&
python3 -B sdk/rust/verify.py > target/sdk-result.json &&
python3 -B - <<'PY'
import json
from pathlib import Path
report = json.loads(Path('target/sdk-result.json').read_text())
if not (report['ok'] is True and report['real_daemon_tests'] > 0 and report['clean_shutdown'] is True):
    raise SystemExit('incomplete daemon verification')
print(json.dumps(report, sort_keys=True))
PY
```

### 单独运行示例

如已单独启动**隔离测试** daemon，使用 [status 示例](examples/status.rs)（`QUEUE` 指向上述队列脚本，`TEST_ADDR` 为测试实例公布的数字回环 IP:port）：

```sh
export CARGO_INCREMENTAL=1 CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/shared-dev
"$QUEUE" build --offline --locked --target-dir "$CARGO_TARGET_DIR" \
  --manifest-path sdk/rust/Cargo.toml --example status
"$CARGO_TARGET_DIR/debug/examples/status" "$TEST_ADDR" "$TEST_HOME/local-credential"
```

凭据值不作命令行参数。SDK 不发现地址、不读取默认目录或环境凭据，不自动跟随重定向；调用者必须保证地址与凭据匹配、信任该本地进程。仅明文数字回环地址 `/ws`，支持 `with_local_credential` / `with_password` 或无认证。重连仍使用显式传入的地址和认证材料，`serverId` 改变会终止（检查在 hello 之后，不能用作发送凭据前的身份认证）。无 Unix socket、TLS、Relay/Noise、压缩协商、二进制 PTY、跨进程持久游标或模型功能。

## 接口和断线语义

```rust
use paseo_client::{Client, Config, Directory, Event};
use serde_json::json;
use std::{net::SocketAddr, time::Duration};

async fn inspect(addr: SocketAddr, token: &str) -> paseo_client::Result<()> {
    let config = Config::new(addr).with_local_credential(token);
    let (client, mut events) = Client::connect_watching(config, Directory::Workspaces).await?;
    if let Some(Event::Snapshot(page)) = events.recv().await {
        println!("当前页工作区数: {}", page["entries"].as_array().unwrap().len());
    }
    let projects = client.rpc(json!({"type":"project.list.request"}), Duration::from_secs(5)).await?;
    println!("项目数: {}", projects["projects"].as_array().unwrap().len());
    client.close().await;
    Ok(())
}
```

- `Client::connect` 只做握手；`server_info()` 返回最近一次连接的握手载荷。`Client` 克隆共享单个后台任务；`rpc` 接收 session 内的请求对象，生成唯一 `requestId`，复用协议校验并返回响应的 `payload`。面向 `.request` → `.response` / `_request` → `_response` 且 `payload.requestId` 回显的单次调用，不适用于无 ACK、分段流、非标准响应名或任意 RPC 自动恢复。`rpc_error`、`accepted:false` 和常规错误载荷返回 `Error::Remote { code }`，不带原始诊断文本；`wait_for_finish_response` 的字符串结果错误是业务数据。协议类型也可从 `paseo_client::protocol` 使用。
- 默认提交队列和等待响应表各最多 128 项，满时 `Busy`；超时包含排队。取消 future（如 `select!` 或 `abort`）只撤销本地等待，迟到响应不会当作事件。中途写失败会断开连接；超时、取消和断线都不保证远端没有执行，**用户 RPC 一律不重放**。请先查询状态确认写入结果。
- `connect_watching` 额外托管一个无过滤的工作区或活动 Agent 目录，要求 `ownedSubscriptions`。`Directory::Agents` 在首次读取、重连和降级时都显式传 `scope:"active"`，不包含归档 Agent；首个接收器可读到首次 `Snapshot`。如果推送早于订阅确认，SDK 最多暂存 `event_capacity` 条，超额返回 `Busy`；先交付订阅基线，再按新订阅 ID 分发暂存推送。首次握手的基线与暂存推送仅供初始接收器顺序读取，不占用实时广播环；重连结果通过实时环分发。`subscribe()` 新建的接收器只看未来事件，不保活连接，也不触发远端订阅。默认广播环 128 项，慢读者会单独收到 `Gap::Lagged(n)`；这是丢失的广播项数，不是状态变更数。此时请重新读取目录或重新建立托管连接。托管订阅跟随连接，丢弃单个事件接收器不会取消服务端订阅。
- 连接建立阶段默认超时 10 秒，首次失败直接返回；断线后 `Disconnected` 即普通消息的不可回放边界，SDK 拒绝新 RPC 并按 100 ms 到 5 s 退避重连。握手、身份检查和托管重新订阅完成后通知 `Reconnected`。当前 Rust daemon 没有目录增量能力，继而发出 `Gap::NoDirectorySync` 和新 `Snapshot`，注意按 `pageInfo` 补页。致命协议或重连认证错误通过 `Stopped` 结束。
- 支持 `directorySync` 的对端才发送 `sync`；同代连续更新推进内存游标，重复序号忽略，跳号、缺号或换代保守报告 `Gap::Sequence`，需重新取状态。恢复成功的 `Changes` 是最新状态增量，处理 `entries` **和** `sync.removals`，不是逐事件日志。过期、服务端快照回退时先发 `Gap` 再发 `Snapshot`；不可信的增量不会被当成全量。主动 `close().await` 可并发/重复调用，释放所有克隆的连接；最后一个客户端丢弃也会触发停止，事件排空后 `recv()` 返回 `None`。
