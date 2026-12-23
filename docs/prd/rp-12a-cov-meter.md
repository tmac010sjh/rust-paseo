# rp-12a-cov-meter：生产代码 C0 / C1 插桩基线

## 范围与路径台账

并行任务 §33 的执行合同以本轮任务书为准（本分支的 `rust-paseo-parallel-web.md` 尚无该节）。只维护本文件与 `scripts/coverage95/`（入口 `verify.py`、探针、采集与核算模块、测试及脱敏样本）；不改根台账、其他脚本、宿主默认工具链或生产数据。运行产物隔离到项目 `target/wt-rp-12a-cov-meter/`，各 worktree 共享同一把磁盘锁，先非阻塞取锁再进 Cargo 队列，永不占编译槽等锁。

## 契约

- `python3 -B scripts/coverage95/verify.py baseline` 在一个干净、固定的源码 SHA 采集根工作区八包和独立 `sdk/rust` 的 `paseo-client`，分别列账；低覆盖不判失败。`check [--crate NAME ...] [--min-c0 95] [--min-c1 95]` 实测所选包（不选即全部），各包两项均按未舍入的分数判定。
- 固定 rustc 和配套 LLVM。先用同一行的 `if/else` 只走一侧再走双侧，必须恰为 1/2 → 2/2。单列实测无分支记录的构造和其他盲区。C0 用 LLVM Lines 行代理，C1 只用真实 branch outcomes，绝不用区域、函数或人工分支清单填数。
- 利用两个 manifest 的 Cargo 元数据、构建清单、源码清单和覆盖导出互校。覆盖生产库与二进制，收录单测、集成测试命中和启动的实际生产程序；测试代码（含内嵌测试）、夹具（含 relay interop）和第三方不进分母。同一包的重复对象/命中不能重算。导出 SHA、版本、命令、范围、分子分母、逐文件漏测行和分支及排除依据。使用新鲜隔离数据，按包合并、回收 profile，预检磁盘，避免复用旧插桩对象。只跑离线测试，使用临时 home 和动态回环端口，绝不连接生产服务或真实模型。
- 不敏感探针、工具失配、不可用/零分母、空或旧数据、源码漂移、漏包/文件/目标、构建或测试失败、超时均非零退出；保留脱敏失败证据，不能用部分结果冒充通过。

## 连续采集与中断诊断

- `1525843f` 全量运行在 `paseo-storage` 的文件大小限制测试中出现截断的 raw profile，必须拒绝损坏输入，不得丢弃失败文件重算。`81c486d1` 改用 LLVM 连续 counters（`-runtime-counter-relocation` + `%c`）后 storage 分片通过。分支探针也要在相同模式下验证；清空环境的子进程也要使用本次独有的连续 profile 路径。
- 全量运行可能跨越多轮队列等待。按构建、测试目标、导出记录可定位的进度并定时报告当前阶段，禁止打印任意测试输出；中断仍为 `ok: false`，不从残缺结果续算。保留真实 SDK 守护进程测试及生产 bin 入口命中证据。
- `023d26bc` 双包分片暴露 SDK 夹具目录差异：`sdk/rust/tests/daemon.rs` 从 `$HOME/daemon` 查验临时 PID 和凭据，通用 runner 却设为 `$HOME/paseo`。按 SDK 自有 `verify.py` 的约定仅将该夹具的 `PASEO_HOME` 对齐到 `$HOME/daemon`，不得跳过此套件。探针同时比对正式解析器和 LLVM 导出，避免只验证编译器而遗漏计数器解析失效。
- `3ed4d670` 实测 PTY 与 SDK 两包检查通过。考虑到长基线中多个包的集成测试可执行文件和增量目录会累积，占用下一包所需磁盘空间，每包导出与校验完成后仅回收本次私有 target 内的已测 harness 和增量中间产物，保留依赖库供本轮复用；不得触碰共享缓存。记录该包已回收的 harness 文件大小。
- `8bf77d6f` 全量通过前五包，在 providers 导出时拒绝了意外的范围外文件。独立 Rust/LLVM 复现表明 `#[path = "../../../tests/fixtures/…"]` 会先按未规范化的 `src/` 前缀被选中，再以仓库夹具的真实路径展示。providers 与 daemon 都以此方式引用 `provider_nofile.rs`。仅在合并测试视图中允许由测试 dep-info 确认、位于仓库 `tests/fixtures/` 且不属于生产输入的文件，报告单列排除清单，不计入任一分母。生产视图、其他范围外路径及重复文件仍须拒绝。
- `c889a478` 完成前六包与 providers 夹具核对，在 daemon 的 bin 单测壳因没有 raw profile 退出。真实 rustc 复现：无 `#[test]` 的 `main.rs` 在 `--test` 下被 libtest 替换入口，ELF 有 `__llvm_covmap` 但没有计数器或 profile 数据段。仅当已构建同名生产 bin、该壳实际执行成功且 0 passed / 0 ignored、`readelf` 证实有映射而无计数器及数据段时，单列 `counterless_bin_harness`，不为它伪造 profile。其他目标仍必须有新鲜数据，包内必须有真实测试，且独立生产 bin 的 `main.rs` 必须有实际命中。优先采集 daemon 和 CLI 以尽早验证这两条链路，范围和门槛不变。
- `4dbbe08b` 已跑完 daemon 58 个目标，在导出时遇到未支持的分支格式。用真实 LLVM 对 `true || x` 和 `false && x` 复现：分别显示 `[True: n, Folded]` 与 `[Folded, False: n]`。原生 `export` 的 branches 汇总对每个位置只计仍有计数器的一侧；因此按方向排除折叠侧、保留另一侧（含未命中 0），分母不强制为偶数。单列仅折叠一侧的坐标和方向；两侧全部折叠、重复实例和未知格式沿用原约束。以实际 LLVM 零命中和运行后汇总作回归对照。

## 验收

先跑探针和负测（至少 94.999%、漏包、零分母），再按包实测 `check`，最终在同一 SHA 执行完整 `baseline`。保留可复现命令、实测样本、盲区及分片说明；未通过全量验收不得宣称完成。
