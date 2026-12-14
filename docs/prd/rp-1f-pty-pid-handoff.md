# rp-1f-pty-pid-handoff · PTY 取消创建测试的 PID 交接

依据 `docs/prd/rust-paseo-core.md` §3.2，管理器关闭时必须回收已创建和创建中的会话。`cancelled_create_remains_owned_until_manager_shutdown` 只等 `child.pid` 出现就取消创建。shell 重定向会先创建文件，关闭会话可能打断随后的 PID 写入，导致测试读到空文件。

## 范围和要求

- 仅修改 `crates/paseo-pty/tests/terminal.rs` 中的上述用例。保留真实 PTY、独立临时目录和管理器关闭路径，不改生产实现或其他用例。
- shell 成功写完 `$$` 后才创建 `child.ready`，然后等待输入。测试在现有 `within` 的 15 秒上限内等待发布，读取并校验非零 PID 后执行 `abort`。不得依赖固定睡眠或忽略读取、解析、创建和任务异常。
- 创建可能先完成。无论取消还是完成，都要等待任务结束，调用有界 `manager.shutdown()`，返回时立即断言 `/proc/<pid>` 已消失。

## 验收

使用临时 HOME、`CARGO_TARGET_DIR=/home/ubuntu/ws/project/rust-paseo/target/wt-rp-1f-pty-pid-handoff`、`CARGO_INCREMENTAL=0`、`RUST_TEST_THREADS=1` 和单编译任务，无需 daemon 或网络端口。

1. 临时在重定向与写入间阻塞子进程，验证空文件不会触发取消，放行后能正常关停和回收。移除故障注入后重复运行原名用例。
2. 运行 `cargo test --locked -p paseo-pty -j 1`、`cargo clippy --locked -p paseo-pty --all-targets -j 1 -- -D warnings` 和 `cargo fmt -p paseo-pty -- --check`。
3. 核对 `docs/LEDGER.md` 与 `scripts/pi_parallel_rust_paseo.json` 仅新增本任务，交接验证结果。
