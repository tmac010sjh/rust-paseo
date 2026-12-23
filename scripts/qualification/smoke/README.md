# rp-13d · 安装包原生冒烟

契约与文件台账：[rp-13d PRD](../../../docs/prd/rp-13d-package-smoke.md)。从仓库根目录运行。两种模式都不查找 PATH 里的 `rust-paseo`，只用私有目录中通过审计的解包程序做正常旅程。

## 正式候选：每个架构在自己的原生 runner 上执行

| Linux runner | `--target` | `--archive` 示例 |
| --- | --- | --- |
| `ubuntu-24.04-arm` | `aarch64-unknown-linux-gnu` | `dist/rust-paseo-linux-aarch64.tar.gz` |
| `ubuntu-24.04` | `x86_64-unknown-linux-gnu` | `dist/rust-paseo-linux-x86_64.tar.gz` |

```sh
python3 -B scripts/qualification/smoke/run.py \
  --archive dist/rust-paseo-linux-aarch64.tar.gz \
  --sha "$GITHUB_SHA" --target aarch64-unknown-linux-gnu \
  --out "$RUNNER_TEMP/smoke-aarch64.json"
```

- `--sha` 是 `BUILD.txt` 的 40 位小写源提交，不是归档摘要。请检出对应提交，以便逐字节核对 `LICENSE`、`NOTICE`。接受两行 BUILD 和带第三行 `Ref: ...` 的正式包。ELF 必须为本机架构，四个成员均为普通文件，程序权限 `0755`，其余 `0644`。
- 有独立可信的制品摘要时，加 `--archive-sha256 "$EXPECTED_SHA256"` 在启动前校验。无此参数时仍会对私有快照和发布审计读取的完整流复算 SHA-256，但复算不能证明来源。汇总任务须把 `archive_sha256` 与对应上游制品摘要比对。仅运行可信构建，临时目录和环境隔离不是执行不可信代码的安全沙箱。
- 需要带 `/proc` 的原生 Linux、可执行的临时文件系统、Python 3.11+、`/usr/bin/python3`、`/usr/bin/git` 和 Node.js（本机验证用 v26）。公共入口无需 Cargo、宿主 Paseo、私有凭据或特定主机路径。默认用 npm 在独立临时目录安装 `@getpaseo/client@0.21.0`（禁用安装脚本）。离线运行请预装该版本及依赖，并将 `PASEO_QUALIFICATION_NODE_MODULES` 指向包含 `@getpaseo/client` 的 `node_modules`。显式指定的依赖缺失或版本错误会失败，不会静默换源。
- 每个架构产生独立 JSON。Actions 从环境读取 `GITHUB_RUN_ID`、`GITHUB_RUN_ATTEMPT`，不要把 `local-` 报告作为发布证据。另一架构必须在自己的 runner 上实跑，不跨架构模拟、不计为本次通过。

## 本机自动验收

```sh
python3 -B scripts/qualification/smoke/verify.py
python3 -B -m unittest discover -s scripts/qualification/smoke -p 'test_*.py' -v
node --check scripts/qualification/smoke/driver.mjs
```

无参数验收额外需要 Git、已缓存依赖的 Rust 工具链和仓库全局 `scripts/cargo-queued` 或队列 shim。对干净的 Rust 源码离线构建 `-p paseo-cli --bin rust-paseo`，复用 `target/shared-dev`，核对 Cargo JSON 的来源和输出后复制、打包。仅本机模式可只读复用 `target/upstream-ref/latest/node_modules`。这是**当前提交的原生 debug 候选**，不是两个正式包的签收记录。

本机模式还实际拒绝缺包、错摘要、缺 BUILD/程序、重复/额外成员、错提交/triple、异架构或非 ELF 程序、链接和错误权限；用封装的原生 `/bin/false` 验证启动即退出，在启动边界用休眠进程验证 ready 超时，并用另一个空 home 验证回读不能串库。独立回归另测模式和公共资源、快照、报告计数、超时与脱离进程组的后代清理等，不能代替正常旅程。

## 如何看结果

正常旅程用随机回环端口和全新 HOME、`--home`、工作目录：CLI status 和官方 SDK 认证连接 → 添加项目和 workspace → 离线 Pi agent → 首段流式回复到达才放行第二段 → 核对终态、历史、inspect/logs → 停止运行中的第二轮 → 退出后同 home 重启 → 逐项回读 → 归档并交叉核对 SDK 与 CLI 默认及含归档列表 → 再次退出。Pi 是本次生成的受控 RPC 对端，不调用真实模型或外部中继。执行和清理都有截止时间；检查 PID、子孙进程、文件描述符及临时目录，不按端口或名称清理其他服务。

stdout 输出一份脱敏 JSON；`--out` 原子写入同一内容。仅接受退出码 0 且 `ok=true`、`total=passed>0`、`failed=skipped=0` 和 `sandbox_removed=true` 的报告。失败先看 `error` 和 `checks` 中首个 `failed`，后续未执行项为 `skipped`；失败不会通过删减计划变绿。报告只记录身份、摘要、检查名、计数和稳定错误标识，不附凭据、提示词、临时路径或子进程日志。
