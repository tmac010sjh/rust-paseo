# rp-audit-lowmodel-core 抽审报告

**第 17 轮结论。** LMC-01、02、04 三项 P1 已随 `b05054e20` 合入。以 `pi-dev/merge-integration-main` 实际指向的 `27a361fac` 复验，四项检查全部通过，父版四项均按预期失败。见[合入后复验](#round-17)。第 1 至 4 节保留原抽样和首次复现时的结论。

## 第 4 轮初始结论

**本轮新增一项 P1。** 在隔离 Rust 守护进程上，采样器写出的第一行 RSS 数据就会被同仓分析器拒绝。去掉五个持久追加计数可以读回，逐个加回都能单独触发失败。原有 42 项 RSS 测试全部通过。另两项混沌测试 P1 和一项 P2 已再次复现。建议巡逻员优先在启动长测前校验采样读回，再复核计数和检查点。三项 P1 均属测试工具，未据此推断生产服务泄漏、数据丢失或 P0 事故。没有直接建单。

| 编号 | 级别 | 本轮观察 | 影响边界 |
| --- | --- | --- | --- |
| LMC-04 | P1 新增 | 实际 RSS 行读回失败，删去五项的同源对照可读 | Rust 采样及汇总，影响启用了持久追加指标的序列 |
| LMC-01 | P1 | 真实子进程存活，工作线程样本计数增量为 0，主线程对照为 1 | 创建与取消阶段的直接子进程回归检测 |
| LMC-02 | P1 | 两轮计划在首轮已可验收，500 毫秒计划在截止前也可验收 | 原版 v1 中间检查点与最终报告的区分 |
| LMC-03 | P2 | 坏行只补换行、文件清空两例均满足修复谓词 | 单条场景断言，另有较严格的恢复测试 |

本轮分级依据是对验收结论的影响。可重复漏掉整类工作线程样本、把中断的计划作为完整结果交付，或阻断真实采样结果汇总，列为 P1 供巡逻员复核。只证明一个局部判据偏弱且另有独立验证，列为 P2。分级是本轮建议，和生产事故等级分开。发现测试能力有限不等于作者故意作弊。

抽审限于功能契约、测试有效性、普通运行与恢复语义以及交付证据。鉴权和权限部分只核对既有用例的输入、决定及结果断言。本轮没有进行安全漏洞挖掘、权限绕过尝试或利用验证，也不能据此出具安全通过结论。没有开展全仓崩溃点或锁顺序的穷举证明。本文将阅读源码、重新计算、执行真实本地程序和使用格式夹具分别标明。

## 1. 固定样本和归属

检出分支为 `pi-dev/rp-audit-lowmodel-core`，未另行标注的项目源文件行号固定在提交 `c0942d978263b19a1ebac9f44313443216cfbc46`。所列源码路径均从此工作树根目录起算。证据文件在 `docs/verification/rp-audit-lowmodel-core/`。初筛使用 `../../status.json` 的 `2026-12-27T01:18:48+00:00` 快照，路径相对于工作树。动态文件没有复制进仓库。`cohort.json:1-13` 记录筛选表达式、快照时间、基础提交和排序后全部已完成 ID 的摘要，`cohort.json:14-293` 保存入选记录的必要字段。没有保留会话正文、工具原始输出或访问凭据。

第 2 轮的 347 个子项目中有 327 个状态为 `done`。200 个同时有会话和活动模型信息，28 个只有活动模型，99 个两项都空。先按 `status == "done"` 过滤，取 `paseo_session_model` 和 `active_model` 最后一段，精确匹配 `gpt-6.1-sol`、`deepseek-v4.1-flash` 或 Flash 的数字日期后缀版。这里选取用户点名的两个系列，没有凭名称给别的模型划档。未设置人为的早期截止日，强匹配样本自然集中在 2026 年 12 月 20 至 22 日。

| 记录条件 | Sol | Flash | 如何使用 |
| --- | ---: | ---: | --- |
| 会话及活动模型相同且有完成时间，末轮记录为 done | 27 | 3 | 30 项主样本 |
| 仅活动模型匹配，有完成时间且末轮为 done | 4 | 3 | 7 项低置信样本，单列 |
| 仅活动模型匹配，缺完成时间且末轮为 blocked | 2 | 0 | 2 项元数据冲突，排除作者归因 |

后两条异常记录为 `bug-20261221-4e2015`、`bug-20261221-7841c6`。初筛时所有已完成任务合计 1,765 条 `round_history`，没有逐轮模型字段。即使两种模型字段相同，也只能说明任务记录匹配。合并提交、后续重构、多人协作和模型切换都可能改变代码归属。没有把当前文件的每一行归给某个模型。未进入主样本的早期条目不据此判定由其他模型完成。

### 第 4 轮复算

在工作树根目录运行 `python3 -B docs/verification/rp-audit-lowmodel-core/check_cohort.py`。`check_cohort.py:12-49` 按相同规则直接读取状态文件。对排序后的完成 ID 逐项补换行并计算摘要，再按 ID 核对 39 个入选项目的模型、完成时间和末轮结果。对原来有验收命令的条目也逐个比较命令。随时间变化的计数以 `cohort-round4.json:2-22` 为准。快照时间为 2026-12-28 05:19:34 UTC。347 项中完成 330 项，202 项两种模型字段齐全，29 项仅有活动模型，99 项均为空。合计 1,825 条轮次记录，顶层没有模型字段。原 327 项的 ID 摘要相同，新增的 `rp-12g-cov-state`、`rp-12h-cov-tools` 和 `rp-14a-host-operator-rpc` 均未入选。30、7、2 三组的 ID 和归属记录未变。这里保留两次摘要，便于区分状态更新与抽样变化。

### 主样本清单与取样理由

以下 15 项工程任务与 15 项 bug 记录合计 30 项。累计抽查 13 项，其中原 8 项，本轮增加 3 项工程任务和 2 项错误恢复记录。其余可用于追溯，不把任务总数当作实际逐项审查数。

| 抽样项目 | 可追溯的提交 | 本轮选点 |
| --- | --- | --- |
| `rp-5a-protocol-fuzz-proptest` | `a5ee35c1` | 固定语料成功分支与黄金样本互补关系 |
| `rp-3m-onboard-cli-compat` | `7788bf30` | 引导 CLI 实际输出、配对结果断言和独立参照 |
| `rp-5j-multi-host-federation-spec` | `034cc0f6` | 联邦读模型黄金样本及既有凭据契约测试 |
| `rp-5d-git-worktree-scale-engine` | `8f9b928f` | 并发去重、取消和不同工作树数据隔离 |
| `rp-5e-pty-vt100-emulator-suite` | `bcb9453e` | 终端重放、UTF-8、进程回收 |
| `rp-5f-provider-resilience-matrix` | `4d28d110` | 重试状态、进程复用、超时与恢复 |
| `rp-5g-daemon-backpressure-qos` | `9dcead3b` | 队列配额回收、背压集成目标与自动命令 |
| `rp-5k-chaos-soak-harness` | `221785fb` | 子进程、持久化恢复与报告完成条件 |
| `rp-4f-daemon-rss` | `fb8342e9`、`02ee90da` | 真实采样、计数单位和分析器读回 |
| `rp-5h-cli-dx-offline-doctor` | `9c250732`、`37822813` | 诊断结果、崩溃重启和本地文件副作用 |
| `feat-terminal-full-compat` | `c6327ded`、`705d53dd` | 历史分支与当前协议的终端创建条件 |
| `bug-20261216-18657c` | `c3bc47c6`、`7faa1826` | 启动失败分类、持久化和重复请求 |
| `bug-20261222-1c3151` | `3672ca32`、`dfb68e69` | 工具调用中断、恢复记录和写入次数 |

`7788bf30` 是集成提交，正文有 onboard 检查点。`bcb9453e` 的标题混入 CLI 内容，实际变更路径包含 PTY 测试。采用 `git show --name-only` 和文件历史交叉确认。`scripts/chaos/harness.py` 在本基线上的最后一次提交仍为 `221785fb`。后期的 `e7e09d6e`、`19133dae`、`2ba40b32` 和 `ebbcb529` 分别作为背压、Provider、PTY 和存储的补充对照，不归入早期工作的原始贡献。

其余 4 项工程任务为 `cov-90-paseo-cli`、`cov-90-paseo-git-pty`、`cov-90-paseo-providers` 和 `cov-90-paseo-daemon-core`。没有重新测量历史覆盖率或性能。

主样本 bug 记录按共同前缀列出，逐项完整 ID 见 `cohort.json`。

| 前缀 | 后缀 |
| --- | --- |
| `bug-20261216-` | 18657c |
| `bug-20261219-` | 2ca274、77674e |
| `bug-20261220-` | ce6a7f、061132 |
| `bug-20261221-` | aeded5、afda06、b3b54f、96a3c4、d866fd、ee4732、686a41、e9619b、08e96c |
| `bug-20261222-` | 1c3151 |

## 2. 可重现的问题

下文命令均在工作树根目录执行，`D` 取值如下。普通观察模式打印实测值，严格检查模式用于修复前后的对比。严格检查在未修复基线上返回 1 是本轮捕获的反例，不应把这个退出码登记成修复已经通过。

```sh
D=docs/verification/rp-audit-lowmodel-core
python3 -B "$D/recheck.py" all
```

### LMC-01 · 工作线程子进程被漏计 · P1

`scripts/chaos/harness.py:90-96` 的 `child_process_count` 只读线程组首线程的 `children`。同文件 `475-485` 在创建取消前后各采样一次，采不到或第二次值更大才会标记泄漏。工作线程单独新增一个子进程时，两个样本都可能是零。`crates/paseo-cli/src/main.rs:70-83` 为守护进程构造四个工作线程的 Tokio 运行时，因此这个计数口径直接关系到测试对象。`scripts/chaos/harness.py:506-514` 检查的是测试程序自身的描述符与 CLI 子进程，无法替代 daemon 这一项采样。

**最小复现。** 执行 `python3 -B "$D/recheck.py" child --require-worker-count`。`recheck.py:24-57` 在同一 Python 进程内分别由主线程、存活的单个工作线程启动一个只等待读取标准输入的真实子进程，关闭输入前采样。读取创建线程的 `children`、检查子进程 PPid 并确认仍存活。两组均在 finally 关闭管道并 wait，退出后计数回到原基线。没有读取无关进程的命令行或环境。

五次独立重复均为主线程增量 1、工作线程增量 0，内核明确记录工作线程有一个子进程。每次都回收了两个子进程。主线程对照排除了本机根本无法读取 procfs 的解释。这个实验直接调用仓库的计数函数，没有模拟进程表。它证明检测能力缺口，不能用来推算既往有多少次真实泄漏。

**复审条件。** 仅在已确认的目标进程下遍历各线程，按直接子进程去重，采样不完整时保留未知状态。可参考 `scripts/benchlib/cpu.py:195-209` 的线程枚举与不完整标记，以及 `crates/paseo-pty/tests/compat_cancel_matrix/audit.rs:90-101` 对采样期间线程退出的处理。无需把孙进程加入直接子进程口径。修复后两次增量均应为 1，回收后均归零增量。

### LMC-02 · 未完成计划的检查点可被当作最终结果 · P1

`scripts/chaos/harness.py:555-568` 接收计划轮数 `iterations`，只把当前 `len(reports)` 写进输出。可验收字段由已记录阶段的成功和跳过情况计算。`571-584` 每轮回调和结束返回共享同一汇总逻辑。`599-606` 把两者写向同一个报告路径。原子替换可以保证写出的 JSON 完整，不能证明整个计划已经跑完。若两轮之间中断，只看首轮文件无法知道原计划还有一轮。

**最小复现。** 执行 `python3 -B "$D/recheck.py" checkpoint --require-complete`。`recheck.py:87-114` 用实际打开和关闭临时文件产生 FD 观测，调用原版 `run_campaign` 两轮，每次回调立即用 `write_report` 写盘并读回。即时读取避免回调后共享列表继续增长影响结果。第一轮保存了 `[1, true, true]`，第二轮保存了 `[2, true, true]`，三列分别为已执行轮数、通过、可验收。首轮与同一份数据按一轮计划汇总的结果逐字段相等。

为排除仅运行一个阶段对比较的影响，`recheck.py:115-140` 另用 `scripts/soak_audit/verify.py:21-35` 自带的六阶段格式夹具，经真实写入器和真实离线 CLI 复核。仅写一轮，计划两轮。默认读取返回成功，追加 `--expect-rounds 2` 返回失败，缺一轮。`scripts/soak_audit/audit.py:162-178,181-208` 依赖外部传入期望轮数。这是序列化和报告消费测试，没有把夹具当成实际跑过的六阶段长稳数据。

**本轮补充两个对照。** 完整的两轮六阶段格式样本在默认和指定期望轮数两种读法下均成功。另执行 `python3 -B "$D/duration_check.py" --require-complete`，将轮数降至 1，同时要求至少 500 毫秒。`duration_check.py:19-51` 实测文件打开前后的描述符数并使用真实单调时钟和原循环，逐次持久化。开始计时早于进入循环，检查时间晚于写盘，故在外部计时尚未到期时，内部设定的最短时长也一定未到。三次重复各有两份已可验收的提前检查点，最终写盘均在期限后且可验收。不依赖固定回调次数。`scripts/soak_audit/audit.py:48-54,66-82` 核对当前列表长度及各阶段状态，无法恢复上游未写入的计划轮数。两种提前验收归入同一项。

**复审条件。** 计划轮数、已完成轮数和最终完成标记应能区分。轮数或所要求的时长尚未达到时可以保存进度，但不得宣告可验收。成功终轮、失败、跳过、提前停止以及旧格式读取需分别验证。`scripts/chaos_resume/checkpoint.py:111-125,151-159` 已在另一个入口同时核对轮数和时长，并在不完整时拒绝发布。此次发现限于原版 `harness.py` 汇总路径。旧的成功摘要无法单独证明原始计划规模，复核时应同时保存或提供预期轮数。

### LMC-03 · 单靠固定后缀消失无法证明时间线修复 · P2

`scripts/chaos/harness.py:209-228` 写入一个不完整的行尾，运行日志读取和停止操作，随后在第 224 行仅判断文件是否还以原字节串结尾。`recheck.py:60-84` 先按 Python AST 核对该表达式和残尾标记，再在临时文件上逐例运行相同谓词。执行 `python3 -B "$D/recheck.py" tail` 可得到以下结果。

| 文件最终状态 | 第 224 行判作已修复 | 保留前缀且逐行可读，序号为 1、2 |
| --- | --- | --- |
| 完整首行加原残尾，未变动 | 否 | 否 |
| 原残尾后仅增加换行 | 是 | 否 |
| 文件变空 | 是 | 否 |
| 保留首行并追加完整第二行 | 是 | 是 |

该反例检验的是文件判据，没有通过模拟 CLI 成功来推断存储表现。`crates/paseo-storage/src/timeline.rs:240-293` 对完整行和递增序号做检查，隔离损坏后缀并同步后截断。`crates/paseo-storage/tests/timeline_tail_cuts.rs:81-115` 还比较完整文件、隔离副本、再次追加和范围读取。`scripts/chaos_resume/run.py:37-65` 明确等待真实追加和逐行 JSON 解析。原版脚本可复用这些判据，加入旧前缀不变的检查。没有证据表明 Rust 存储会产生表内错误状态，故此项只留档。

### LMC-04 · 采样器输出无法被同仓 RSS 分析器读回 · P1

**最小复现。** 执行 `python3 -B "$D/rss_contract.py" --require-compatible`。只需一条真实空闲记录。`local_daemon.py:20-55` 清空继承环境，指定临时 `--home` 和 `127.0.0.1:0`，关闭中继，核对前台进程、PID 文件及监听地址。`rss_contract.py:21-32` 走采样器原有工作线程，读取该进程的 procfs 和本地诊断结果，将一条样本同步落盘，检查采样数、进程身份和五个非负整数。子进程正常回收并移除 PID 文件后再交给读端。没有替换采样函数或 HTTP 返回值。

| 检查 | 原始样本 | 只删五个字段 | 单独加回任一项 |
| --- | --- | --- | --- |
| `analyze_series` | `invalid_rss_sample` | 可读，`complete=false` | 5/5 均为 `invalid_rss_sample` |
| 默认 `analyze` CLI | `rss_analysis_failed`，退出 1 | 退出 0，仍无验收资格 | 单项只测库函数 |

`rss_contract.py:35-85` 的原始行和删字段对照共享时间、PID、采样值和阶段。独立读端 `scripts/rss_evidence/series.py:17-25,74-108` 能读取未修改的同一行。额外未知字段仍被原分析器拒绝。三次独立运行的结果相同。默认 CLI 没有开启 `--require-complete`，可排除单行时长不足导致非零退出。独立读端只调用 `read_phases`，没有把一行空闲数据当作长测通过。

1. `crates/paseo-daemon/src/lifecycle/timeline_metrics.rs:26-45,307-320` 定义并检查五个持久追加字段，即使值为零也会序列化。`crates/paseo-daemon/src/transport_http.rs:121-124` 输出此快照。`scripts/benchlib/rss_live.py:66-85,121-135` 生成 `timeline_durable_append_` 前缀并分别带有 `inflight`、`committed`、`failures`、`wait_ms_total`、`wait_ms_max` 后缀的键。
2. `scripts/benchlib/rss.py:15-18,71-81,192-195` 在阶段计算前拒绝列表之外的字段。`scripts/bench_daemon_rss.py:143-150` 把失败转换为固定错误。`scripts/benchlib/load.py:334-342,550-563` 在指定采样文件时启动采样并写入结果索引，`scripts/bench_high_concurrency.py:185-202` 随后用同一个分析器回读。带任一上述字段的序列会进入 `benchmark_failed` 路径。后一判断来自源码，未执行高并发压测。
3. `scripts/tests/test_bench_daemon_rss.py:43-87` 核对模拟 HTTP 响应到字典的映射，`285-297` 另测广播指标。两者都没有把包含五项的新行送入正式分析器。本轮这个测试文件中的 42 项均通过。`git show --stat fb8342e9` 可见原分支加入了五个映射和相应测试。`git diff 02ee90da c0942d97 -- scripts/benchlib/rss.py scripts/benchlib/rss_live.py scripts/tests/test_bench_daemon_rss.py` 显示读端相同，写端和测试仅将目标从 `/health` 切到 `/diagnostics/timeline`。无法从本轮结果推断旧二进制曾经返回过哪些字段。

**复审条件。** 逐项加入已知字段，保留字段校验及 `scripts/benchlib/rss.py:226-231` 的观测输出。保留旧行兼容和未知字段拒绝。验证非零计数差、单项、五项齐备及无效值。严格命令应退出 0，原始记录和删字段对照均可读，短样本仍不可验收。不要靠删去持久追加字段或调整 RSS 阈值让检查通过。

## 3. 核心模块交叉核对

下面各项是断言强度和样本边界说明。除标明的本地重算与真实命令外，均为当前基线源码阅读。未复跑的 Rust 测试不计入本轮通过数。

### 协议编解码与黄金样本

`crates/paseo-protocol/src/lib.rs:26-52` 的客户端和守护进程入口从字节反序列化，编码经检查后返回。`crates/paseo-protocol/tests/fuzz_regressions.rs:35-70` 的两个辅助函数对所有样本检查是否发生 panic，只有首次解码成功才做编码、预算和二次解码相等断言。解码返回错误本身不触发往返检查，故需要单独统计可进入成功路径的样本。

按 `fuzz_regressions.rs:9-32,73-84` 的种子、位移、64 位截断和取模顺序，`recheck.py:161-191` 在本机重新生成 4,096 组共 8,425,659 字节。可作为 UTF-8 读取的有 3 组，Python JSON 解析成功 0 组，对象 0 个。这是固定输入集的独立统计，未在 Rust 进程内测量分支。此项对任意字节处理有价值，但不能将其记为 4,096 次成功往返。`fuzz_regressions.rs:87-125,166-172` 另有结构化种子变体和明确要求成功的扩展字段测试。

`crates/paseo-protocol/src/tests.rs:229-275` 对每个会话标签同时索取最小和填充后的样本，逐项核对方向、会话类型、重新编码后的相等性和黄金输出。`python3 -B "$D/recheck.py" golden` 读取实际 `golden.json`，核实客户端 160 个不同标签对应 320 个唯一键，守护进程 174 个标签对应 348 个唯一键，总计 668 个组合无缺项、无重复。这些组合属于全文件的 6,764 个正例，文件另有 10,117 个负例。集合完整不代表序列化测试已在本轮执行。`crates/paseo-protocol/tests/frame_roundtrip.rs:110-159` 还会校验实际分片长度、交付位置、帧内容和分片数，能区分只收到任意一帧和完整还原消息。

### 引导、鉴权数据格式和权限决定的既有测试

`crates/paseo-cli/tests/onboard.rs:58-75` 用真实程序的标准输出比对 `paseo_cli::onboard::HELP`。`crates/paseo-cli/src/main.rs:17-25` 正好直接打印 `crates/paseo-cli/src/onboard.rs:14-41` 的同一个常量。该测试能发现输出串扰、退出失败及目录副作用。一旦只改常量，实际输出和测试期望会同时变化，所以不能只靠这个测试确认与上游文案一致。

本轮执行 `python3 -B "$D/recheck.py" onboard`。在独立 HOME、PASEO_HOME、临时目录和清空继承环境的条件下，只读取上游 0.18.2 包的版本并执行其帮助命令，再执行现有共享调试二进制的同一命令。两者标准错误为空，上游 1,394 字节，SHA-256 为 `680e4e5e36af067c49eb67654f8b6d43a390bd91e65a7f491969cf9874c98579`。上游、当前源码字面量和本次共享构建输出完全一致。共享构建可能随主线更新，未把它认作本提交的构建产物。未启动配对或登录流程。

`crates/paseo-cli/tests/onboard.rs:78-105,132-174,198-206,273-287` 分别核实重复执行保留 PID 和监听地址、返回的配对对象可解码且有版本与中继字段、RPC 失败的稳定错误以及无可用结果和超时不输出成功内容。`crates/paseo-protocol/src/tests.rs:278-297` 覆盖既有 hello 认证字段的序列化契约。`crates/paseo-protocol/tests/federation_golden.rs:26-45` 比较选择结果、完整视图和既有正反例的预期错误，当前黄金文件有三条否定记录。`crates/paseo-providers/tests/w22_claude.rs:7-33` 配合 `tests/support/mod.rs:140-170,184-186` 检查请求所属回合、答复请求 ID、同意或拒绝决定，以及工具与权限事件次数。这里可确认已有断言检查了哪些行为，不能从消息可反序列化推出权限策略已经完整验证。

### Doctor 在崩溃前后的状态与错误传递

`crates/paseo-cli/src/doctor.rs:60-66,103-122,171-200` 把错误项汇总为非健康报告，离线时显式跳过网络项。`crates/paseo-cli/tests/doctor.rs:28-84,97-116` 检查有效目录、坏配置和缺失目录。第 4 轮运行 `python3 -B "$D/doctor_cycle_check.py"`，调用后续集成的 `scripts/doctor_cycle/verify.py:166-200,203-251`，用独立目录中的本地前台 daemon 做交叉验证。原入口在第 265 行指定了外部临时位置，本轮直接调用场景函数，将所有临时文件限制在本报告目录内。

10 个场景各生成一份在线报告和一份离线报告，20 份都通过既有断言。场景包括未启动、存活、受控退出留下过期记录、重启、进程身份与监听状态不同、核心文件损坏、正常关闭、PID 文件损坏、PID 文件不完整和配置损坏。`scripts/doctor_cycle/verify.py:114-159,192-199` 逐项核对退出状态、诊断状态、在线 RPC、跳过项和执行前后的文件快照。进程身份不一致场景只检查本地诊断结果。第 219 行的强制退出只作用于本轮亲自启动并核过 PID 的第一个前台进程，第二个进程正常退出。未调用外部 Provider。

### 并发通道、等待范围和取消

`crates/paseo-daemon/src/transport.rs:376-415` 在同步发送前为字节和实时帧槽分配额度，区分满队列和已关闭。`425-443` 显式先等实时信号量，再等队列槽。这里跨等待保留的是实时许可。`1226-1276` 的测试先把发送或预留轮询到 Pending，再销毁等待对象，核对已排队字节、许可及接收端退出后的状态。`1177-1223` 另对立即发送、异步发送、已预留许可三个路径核对响应帧和剩余额度。单看一个 await 附近有资源对象，不足以认定互斥死锁。

`crates/paseo-daemon/tests/transport_backpressure.rs:27-34,93-104,138-165` 将 56 个正常客户端和 4 个慢客户端交错安排，实际检查首次拒绝类型和所有慢客户端的拒绝轮次。`179-216,237-245,257-295` 区分慢客户端的连续前缀及明确关闭、正常客户端逐条收齐，以及最后哪些队列仍存活。`301-370` 另测写超时和正常连接继续交付。此处存在一项命令覆盖限制。`cohort.json:180-185` 的原自动验收命令只选择 `--lib`，上述两个用例位于集成测试目标 `transport_backpressure`。历史任务另报单独执行过，故不据此认定漏跑。复审应分别留存库目标及该集成目标的结果。

`crates/paseo-git/src/cache.rs:83-118` 中，扫描槽锁在第 101 行结束其词法作用域，第 107 行等待其他扫描、第 118 行等待阻塞工作完成时都已退出该范围。`369-415` 的准入判断是同步函数，已存在的工作向等待者返回接收端。`crates/paseo-git/tests/process_limits.rs:30-65` 取消发起者后核对 50 个等待者、一条 Git 命令及活动命令归零。`crates/paseo-git/tests/concurrency.rs:207-242` 在 100 个工作树写入互不相同的行数，逐项核对增加数并重排比较全集。所有工作树返回同一缓存值无法满足这些断言。这里只确认取样路径的锁作用域和测试约束，没有进行并发压测。

### PTY 重放和进程回收

`crates/paseo-pty/src/session.rs:333-367` 在同步区间内完成订阅与重放快照，等待退出位于 `375-389` 的独立函数。`replay.rs:41-77` 给出缓存裁剪和偏移边界。默认快照以最早保留位置为起点，显式请求超前偏移会返回错误，`replay.rs:86-101` 对两种情况都有断言。`session.rs:334,343` 确有对锁和快照结果的 unwrap。在这条正常路径中没有找到可以实证的锁中毒前提或越界默认偏移，未按字符串出现次数计缺陷。测试中的 expect 和 panic 主要承担失败断言，例如 `tests/terminal.rs:18-22` 为操作设置限时。

`crates/paseo-pty/tests/terminal.rs:448-474,590-669` 通过握手拆开发送多字节字符，检查精确字节、连续偏移、屏幕颜色、光标以及重连后的重放内容。`673-693` 每次 resize 后都等对应尺寸回显再执行下一次，能证明 40 次逐次交互，无法据此声称测过连续突发信号合并。`696-719` 核对 64 MiB 输出后只保留 64 KiB、起止偏移、逐字节模式和慢读者落后状态。它没有测 RSS 或证明整个进程的内存上限。

进程回收另有独立证据。`crates/paseo-pty/src/native.rs:705-741` 循环收集退出状态并检查是否仍有后代。`session.rs:527-548` 等到可读后回收监督进程并读取状态。`tests/terminal.rs:56-63,558-586` 对自然退出、主动关闭两种情况分别等待后代、会话及监督进程消失。后续矩阵还有多线程子进程枚举。它和 LMC-01 所用的 Python 计数器不同，不应将前者的断言能力归给后者。

### Terminal 的历史分支与当前协议

`c6327ded:crates/paseo-cli/tests/terminal.rs:130-168` 直接调用 dispatcher，省去 `cwd`，传入 `workspaceId` 和四个显式空值。该测试检查终端 ID、目录和错误，但没有断言末尾关闭请求的结果。`705d53dd:crates/paseo-daemon/src/dispatch.rs:915-925` 及同提交 `terminal_service.rs:21-50` 有工作区目录解析和空值归一化。当前基线中没有那个 CLI 测试文件。`crates/paseo-protocol/src/generated.rs:4036-4057` 要求 `cwd`，`crates/paseo-daemon/src/dispatch.rs:905-926` 先取目录，`terminal_service.rs:199-208,215-241` 也区分属性存在和省略。未将旧分支的通过记录当成此基线上的覆盖。

本轮执行 `python3 -B "$D/terminal_contract.py"`。第 12-67 行用同一个临时工作区和单独的本地连接逐例发起请求。显式目录的两个对照都创建了真实 `/bin/cat` 终端。逐项核对目录、工作区、列表中的唯一 ID、关闭成功和列表清空。创建前后检查服务仍在运行。第 68-98 行对相同字段组合调用两版官方 `CreateTerminalRequestSchema.safeParse`。两个版本均只接受前后对照。

| 请求 | Rust 共享调试版 | 上游 0.18.2 | 上游 0.21.0 |
| --- | --- | --- | --- |
| 显式目录，其他可选字段省略，前后各一次 | 创建和关闭均成功 | 接受 | 接受 |
| 仅省略目录 | RPC 错误 | 拒绝 | 拒绝 |
| 带目录，四个空值 | RPC 错误 | 拒绝 | 拒绝 |
| 省略目录并传四个空值 | RPC 错误 | 拒绝 | 拒绝 |

上游行号为 0.18.2 的 `cli/node_modules/@getpaseo/protocol/dist/messages.js:2837-2855` 和 0.21.0 的 `@getpaseo/protocol/dist/messages.js:3062-3080`。四个字段是 `agentId`、`args`、`defaultColors` 和 `size`。两版官方解析器均要求目录，现有证据只说明旧分支的扩展行为没有体现在这次运行中。没有据此判定官方协议回归。`scripts/benchlib/real.py:122-133` 把服务端 RPC 错误和带错误的应答合并成同一类别，表中不再细分。列表为空不能单独证明内核层已回收子进程，进程回收的独立断言见上节。

### Provider 错误恢复与离线夹具

`crates/paseo-providers/src/translate.rs:143-153,220-233` 在开始新尝试时清除上一尝试的待处理错误，最终重试失败保留错误，结算时先处理取消及错误。`tests/fixtures/fake_pi.py:76-88` 生成重试和终态事件。`tests/provider_resilience.rs:87-105,159-235` 要求恰好一个回合终止事件、最后状态一致、错误向量相等，并核对实际提示次数、进程启动数以及恢复回合 PID。429、502、503 各有成功和失败分支。结合 `src/pi_upstream_error_tests.rs:72-126` 可区分中间重试与最终失败，不宜把清除旧错误直接判作静默丢失最终错误。

`crates/paseo-providers/src/session.rs:544-562` 使用活跃回合及待发送队列状态决定空闲期限。`tests/provider_resilience.rs:286-328` 分别核对空闲连接仍在、活跃静默回合超时、旧进程退出以及新会话恢复。`src/runtime.rs:1114-1150` 先处理组长，再对同组后代做有界回收。`crates/paseo-daemon/src/provider_runs.rs:345` 保持默认上限 64，`crates/paseo-daemon/src/async_lifetime_tests.rs:22` 有对应常量断言。本轮没有更改并发上限或调用真实模型。

### 两个早期错误恢复项目的断言

- 启动失败记录 `bug-20261216-18657c`。历史提交 `7faa1826` 涉及原始 OS 错误码。当前 `crates/paseo-providers/src/startup.rs:203-235` 保留错误类型和数字，`crates/paseo-cli/tests/startup_diagnostics.rs:119-139,274-320` 分别检查 CLI 非零退出、错误结构、关联 ID、持久状态、日志类别以及启动阶段的具体原因。`crates/paseo-daemon/tests/provider_dispatch.rs:723-740,761-809` 检查消息和错误记录的顺序，并在恢复可执行文件后分别核对同一请求不重复拉起和新请求只产生一次提示。只查到用户消息或只查到报错都不足以通过整套断言。
- 工具调用中断记录 `bug-20261222-1c3151`。历史实现和测试见 `3672ca32`。当前 `crates/paseo-providers/src/translate.rs:172-207` 对已有终态的回合不重复结算，保留未完成阶段和流结束原因。`crates/paseo-providers/tests/translate.rs:71-121,251-261` 对比参数未完成与已经执行的区别，并检查失败终态的次数。`crates/paseo-daemon/src/durable_runs.rs:268-289` 持久化恢复信息。`crates/paseo-daemon/src/provider_output_tests.rs:200-248` 重开存储比对恢复字段，核对同一会话继续使用、后续空闲状态、未归档和实际写入标记的行数。第 239 行读取失败时默认空串，独立看这一句无法区分不可读与零次写入，但执行结果阶段要求恰好一次。没有构造出当前整组测试在真实错误写入下错误通过的反例，故不计为发现。

以上两项都只做源码追溯，未调用模型，未重跑 Rust 单测。历史分支的提交名用于定位功能来源，不能证明所有当前行都来自相同作者。

## 4. 夹具特判核对与交接

从测试输入选取可辨识的固定文字，分别检索测试目录和生产源码。`property-cli` 来自协议种子，`ANSI_READY`、`UTF8_READY`、`STORM_READY` 来自终端子进程握手，`offline upstream detail` 来自离线 Provider 报错，`relay.test.invalid` 来自引导测试的中继配置。七个 crate 的 Rust 源码目录对下列精确模式检索为 0 行。对应测试文件命中 18 行。这个结果仅覆盖所列文字，不能排除其他形式的硬编码，更不足以对模型或作者作动机判断。

```bash
pattern='offline upstream detail|property-cli|ANSI_READY|STORM_READY|UTF8_READY|relay[.]test[.]invalid|bench-stream:|fuzz-1|fuzz-2'
rg -n "$pattern" crates/paseo-{protocol,cli,daemon,pty,providers,storage,git}/src -g '*.rs'
rg -n "$pattern" crates/paseo-{protocol,cli,daemon,pty,providers}/tests -g '*.rs' -g '*.py'
```

**执行记录。** 本机为 Linux aarch64，使用 Python 3.12.3。`scripts/tests/test_chaos_harness.py` 的 10 项原有测试通过，包括真实自有子进程和临时文件操作。另在报告目录下的隔离临时目录调用 `scripts/soak_audit/verify.py` 的五组离线检查，复用了原写入器和实际离线 CLI，共 24 次写入、12 次 CLI 调用。千轮样本属于格式测试，不能据此声称跑过千轮实际负载。为保持写入范围，直接调用五个检查函数，未使用会在脚本目录创建临时文件的主入口。下面是隔离复核方式。

```bash
set -eu
D=docs/verification/rp-audit-lowmodel-core
T=$(realpath "$(mktemp -d "$D/.isolated-XXXXXXXX")")
trap 'rmdir "$T"' EXIT
isolated_python() {
  env -i HOME="$T" TMPDIR="$T" PATH=/usr/bin:/bin PASEO_HOME="$T/paseo" LC_ALL=C.UTF-8 python3 -B "$@"
}
isolated_python -m unittest discover -s scripts/tests -p 'test_chaos*.py' -v
isolated_python -m unittest discover -s scripts/tests -p 'test_bench_daemon_rss.py'
isolated_python "$D/check_cohort.py"
isolated_python "$D/recheck.py" all
isolated_python "$D/duration_check.py"
isolated_python "$D/rss_contract.py"
isolated_python "$D/terminal_contract.py"
isolated_python "$D/doctor_cycle_check.py"
isolated_python - <<'PY'
import pathlib, sys, tempfile
sys.path.insert(0, 'scripts')
from soak_audit import verify
with tempfile.TemporaryDirectory() as folder:
    files = verify.Files(pathlib.Path(folder))
    for check in (verify.checkpoints, verify.coverage, verify.partial, verify.resources, verify.thousand):
        check(files)
    print(files.writes, files.calls)
PY
```

### 复审和交接

第 4 轮复现脚本固定在 `51e35d5a`。`scripts/` 和 `crates/` 相对 `c0942d97` 无差异。共享调试程序来自 `target/shared-dev/debug/`，其构建版本可能随主线变化。为识别复跑时的版本差异，本轮记录了文件 SHA-256。`rust-paseo` 为 `638ef658d1d6129393a51e9b10f3e46aee502df2714f6e08e687cecb416b328f`，`paseo-daemon` 为 `0c79c327a1f02bf8be8982b55c38e8b886a85545916f68f533973bed483c6a32`。涉及二进制的观察限于本机这两份程序。单项严格检查命令如下。

| 发现 | 工作树根目录运行的命令 | 当前基线 | 修复后期望 |
| --- | --- | --- | --- |
| LMC-01 | `python3 -B "$D/recheck.py" child --require-worker-count` | 1，工作线程漏计 | 0，两组各加一并回收 |
| LMC-02 | `python3 -B "$D/recheck.py" checkpoint --require-complete` | 1，首轮可验收 | 0，拒绝未完成前缀，接受完整计划 |
| LMC-02 | `python3 -B "$D/duration_check.py" --require-complete` | 1，时长未达标 | 0，截止前均不可验收 |
| LMC-04 | `python3 -B "$D/rss_contract.py" --require-compatible` | 1，新行无法分析 | 0，字段保留，仍需足够样本才能验收 |

复审要同时核对输出字段和退出码。上表的 1 均已核对具体失败原因。原有混沌及 RSS 测试合计 52 项通过，不能代替上表的严格检查。工作树 `fix-proposals.json` 保存 4 条发现和 3 项 P1 修复建议。巡逻员移交文件只包含 LMC-01、LMC-02、LMC-04 和对应任务。原两项任务 ID 保持不变，定时反例并入 LMC-02。LMC-03 作为 P2 留档。`verify_cmd` 针对修复者应补入的回归测试，不计入本轮已执行命令。建议 `ops-dispatch-guardian` 先去重，再协调两项涉及 `harness.py` 的修复，并在修复版本上重跑严格检查。

本轮没有调用 Cargo、子会话、生产服务、外部模型或真实中继。仅在独立临时目录启动了测试用 Rust 进程。一次采样只用于格式验证，未测吞吐、P99、长稳 RSS 或内存收益。未修改 crate、构建清单、上游基线、共享构建或任务池。

## 5. 第 8 轮第一阶段最小修复（LMC-04）

本轮按收敛要求只处理 LMC-04，未修改 LMC-01、LMC-02，也未运行 Cargo 全量构建。修复位于当前工作树，尚未由 `ops-dispatch-guardian` 合入或组织独立复审。

- `scripts/benchlib/rss.py:15-23` 将采样器已经写出的五个 `timeline_durable_append_*` 字段加入 `OBSERVATIONS`。它们因此经过既有的非负有限数校验、未知字段拒绝和阶段汇总路径，未放宽未知键或短样本验收条件。
- `scripts/tests/test_bench_daemon_rss.py:298-317` 新增 `RssEvidenceTests.test_durable_append_counters_roundtrip`。测试给五个字段写入非零递增值，调用真实 `analyze_series`，逐项断言 load 阶段 first、last 和 delta，保留未知字段的既有负例。

定向实测结果如下。

```text
python3 -B scripts/tests/test_bench_daemon_rss.py RssEvidenceTests.test_durable_append_counters_roundtrip -v
Ran 1 test in 0.003s
OK

python3 -B -m unittest discover -s scripts/tests -p 'test_bench_daemon_rss.py' -v
Ran 43 tests in 2.591s
OK

python3 -B docs/verification/rp-audit-lowmodel-core/rss_contract.py --require-compatible
{"actual": "readable", "cli_exit": 0, "control_exit": 0,
 "independent_reader": true, "reaped": true,
 "rejected_individually": [], "samples": 1, "unknown_rejected": true}
```

`git diff --check` 通过。该修复只证明 RSS 采样行现在可被同仓分析器读回，单行仍由 `complete=false` 保持不可作为长稳验收。LMC-01 的工作线程子进程漏计和 LMC-02 的未完成检查点仍保留原始严格反例，下一阶段再处理。

## 6. 第 9 轮复审结果

本轮先读取 `ops-dispatch-guardian` 回执。回执仍为第 1294 轮，`ops_actions` 为空，未出现针对 `fix-rss-durable-append-schema` 的去重、合入或独立复审工作树。因此下面结果是当前审计工作树提交 `4acdc64f5e3179376e613ddb11d7b0fe00c5ba0a` 的复核，不能替代巡逻员复审结论。

状态快照重算保持冻结匹配。`check_cohort.py` 返回 347 个子项目、330 个 done、30 个主样本、7 个仅活动模型匹配、2 个冲突样本，`frozen_matches=true`，done ID 摘要为 `dde23edcb0d91270c33a2dc741dbc23f64accd1fcf14c2c27501f351130ff121`。

LMC-04 严格复核结果如下。

```text
python3 -B docs/verification/rp-audit-lowmodel-core/rss_contract.py --require-compatible
{"actual": "readable", "cli_exit": 0, "control_exit": 0,
 "independent_reader": true, "reaped": true,
 "rejected_individually": [], "samples": 1, "unknown_rejected": true}

python3 -B scripts/tests/test_bench_daemon_rss.py RssEvidenceTests.test_durable_append_counters_roundtrip -v
Ran 1 test in 0.002s
OK
```

补充反例确认了已知字段被接受、短样本的 `acceptance.eligible` 仍为 `false`、未知字段仍返回 `invalid_rss_sample`。本轮没有运行 Cargo，没有修改 crates 或 Cargo.toml，也没有处理 LMC-01、LMC-02。LMC-04 在本工作树可复核通过，仍需巡逻员合入并组织独立复审后才可关闭。

## 7. 第 11 轮第一阶段最小修复（LMC-01）

按本轮收敛要求，第一阶段只落地工作线程直接子进程计数修复，不处理 LMC-02，也不扩展到其他模块。这里的代码变更限于混沌测试脚本及其 Python 回归测试，未改动 `crates/` 或 `Cargo.toml`。

- `scripts/chaos/harness.py:90-111` 的 `child_process_count` 现在枚举目标进程 `/proc/<pid>/task/` 下的所有存活线程，读取各线程的 `children` 文件，并用集合按子进程 PID 去重。任一线程目录或 `children` 文件在采样期间不可读时返回 `None`，保留未知状态，避免把线程退出竞态静默记成零。
- `scripts/tests/test_chaos_harness.py:101-151` 新增 `IsolationTests.test_child_process_count_tracks_worker_children`。测试在真实 Python 进程中由主线程和存活工作线程分别创建阻塞标准输入的子进程，核对工作线程的内核 `children` 文件、总计数增量和 finally 回收。

定向验证结果如下。

```text
python3 -B scripts/tests/test_chaos_harness.py IsolationTests.test_child_process_count_tracks_worker_children -v
Ran 1 test in 0.060s
OK

python3 -B -m unittest discover -s scripts/tests -p 'test_chaos*.py' -v
Ran 11 tests in 0.128s
OK

python3 -B docs/verification/rp-audit-lowmodel-core/recheck.py child --require-worker-count
child {"kernel_worker_child": true, "leader_delta": 1, "reaped": 2, "worker_delta": 1}
```

修复前严格反例中的工作线程增量为 `0`，本轮修复后为 `1`，主线程对照仍为 `1`，两个子进程均已回收。LMC-01 仍需巡逻员将本提交合入修复工作树并按独立复审流程重跑。LMC-02 的未完成检查点问题仍未修复，LMC-04 在本审计分支已通过但仍等待巡逻员合入和独立复审。

## 8. 第 12 轮复审状态

本轮重新读取 `live/status.json` 和 `handoff/ops-dispatch-guardian.json`。状态快照仍为 347 个子项目、330 个 `done`、30 个主样本、7 个仅活动模型匹配、2 个冲突样本，`check_cohort.py` 保持 `frozen_matches=true`。巡逻员回执仍停在第 1295 轮，`ops_actions` 为空，没有 `fix-chaos-worker-child-count`、`fix-chaos-checkpoint-completion` 或 `fix-rss-durable-append-schema` 的合入及独立复审工作树。`pi-dev/merge-integration-main` 当前也不包含本审计分支提交 `081faeac0f8b3c76f74914280927a867c4da7cdc`。

当前审计工作树的严格检查结果如下。

```text
python3 -B docs/verification/rp-audit-lowmodel-core/recheck.py child --require-worker-count
child {"kernel_worker_child": true, "leader_delta": 1, "reaped": 2, "worker_delta": 1}
exit=0

python3 -B docs/verification/rp-audit-lowmodel-core/recheck.py checkpoint --require-complete
checkpoint {"complete_fixture_ok": true, "first_equals_one_round": true,
"format_fixture": {"default_ok": true, "eligible": true, "expected_two_ok": false},
"persisted": [[1, true, true], [2, true, true]], "requested": 2}
exit=1  # LMC-02 未完成计划仍被标记为可验收

python3 -B docs/verification/rp-audit-lowmodel-core/duration_check.py --require-complete
{"before_deadline": 2, "callbacks": 2, "eligible_before_deadline": 2,
"final_eligible": true, "minimum_ms": 500, "requested": 1}
exit=1  # LMC-02 时长未满足时检查点仍可验收

python3 -B docs/verification/rp-audit-lowmodel-core/rss_contract.py --require-compatible
{"actual": "readable", "cli_exit": 0, "control_exit": 0,
"independent_reader": true, "reaped": true,
"rejected_individually": [], "samples": 1, "unknown_rejected": true}
exit=0  # LMC-04 仅在本审计工作树复核通过
```

另外，`test_chaos*.py` 的 11 项和 RSS 持久追加计数回归均通过。LMC-01 的本地修复保持有效，但尚未形成巡逻员独立复审结论。LMC-02 仍是未修复的 P1。LMC-04 仍需巡逻员合入并在修复工作树复审后关闭。本轮没有运行 Cargo，没有改动 `crates/` 或 `Cargo.toml`，也没有增加新的缺陷提案。

## 9. 第 13 轮复审状态

巡逻员第 1296 轮回执显示普通池仍无空位，`ops_actions` 为空。没有发现三项修复的派单、合入或独立复审工作树。当前 `pi-dev/merge-integration-main` 仍停在 `19d86637`，不包含本审计分支的 `081faeac`。

本轮定向复测保持上一轮结论。

```text
LMC-01  recheck.py child --require-worker-count  -> exit 0
        leader_delta=1, worker_delta=1, reaped=2
LMC-02  recheck.py checkpoint --require-complete -> exit 1
        首轮 persisted=[1,true,true]，仍被标记可验收
LMC-02  duration_check.py --require-complete      -> exit 1
        2 个截止前检查点仍显示 eligible
LMC-04  rss_contract.py --require-compatible      -> exit 0
        readable=true, unknown_rejected=true, reaped=true
```

`test_chaos*.py` 的 11 项、RSS 持久追加计数回归和 `check_cohort.py` 均通过。没有新的源码实证缺陷，因此不增加 finding 或 fix task。LMC-01 仅证明本审计工作树的修复有效，尚不能替代巡逻员复审。LMC-02 仍是待修复 P1，LMC-04 仍等待合入及独立复审。本轮未运行 Cargo，未修改 `crates/` 或 `Cargo.toml`。

## 10. 第 14 轮复审状态

第 1296 轮巡逻员回执仍显示 `ops_actions=[]`，没有三项修复的派单、合入或独立复审工作树。`pi-dev/merge-integration-main` 仍未包含 `081faeac`。本轮没有新的源码实证，因此维持既有三项 P1 和一项 P2 记录，不增加提案。

轻量复核结果保持一致。LMC-01 的 `child --require-worker-count` 返回 `leader_delta=1`、`worker_delta=1`、`reaped=2` 并退出 0。LMC-02 的 `checkpoint --require-complete` 与 `duration_check.py --require-complete` 继续退出 1，分别复现未完成轮次和未满足时长时提前可验收。LMC-04 的 `rss_contract.py --require-compatible` 继续退出 0，并保留未知字段拒绝和短样本不可验收规则。Chaos 测试 11 项、RSS 定向回归、`check_cohort.py` 与仓库验收命令均通过。

本轮未运行 Cargo，未修改 `crates/` 或 `Cargo.toml`，未触碰生产服务或上游只读基线。

<a id="round-16"></a>

## 11. 第 16 轮 · 独立复审巡逻员修复

**复审对象。** 巡逻员第 1298 轮在 `patrol/ops-dispatch-guardian-1298` 提交了 `74550811b51ae252f20759bd48806eb68a8de0dc`。第 1299 轮回执确认尚未合入。2026-12-28 12:33 UTC 直接核对 Git，`pi-dev/merge-integration-main` 指向其父提交 `19d86637ef2c5d5743443f2bd986451895bac469`。父提交的混沌生成器、检查点读取器、RSS 采样器和分析器与原抽审基线 `c0942d97` 对应文件一致。此前本审计分支已有两处局部调整，故本轮从 Git 对象分别取出两版脚本，避免混入审计分支的实现。

`check_cohort.py` 读取 12:27:26 UTC 状态快照，348 项中完成 330 项。入选仍为 39 项，其中主样本 30、仅活动模型且完成 7、元数据冲突 2。冻结 ID 与模型归属核对通过。任务的模型记录不能用于判断个人动机。

### 同一组检查的前后对照

本节被审源码行号对应 `74550811`，`verify_patrol.py` 行号对应审计提交 `08b746a02`，原始反例和修复前行号见第 2 节。两版运行同一套审计脚本，与 `51e35d5a` 的四个文件逐字节一致。每个父版失败都核对了退出码 1 和对应检查的错误消息，修复版全部退出 0。

| 检查 | 父提交 19d86637 | 候选 74550811 | 候选实现与回归行号 |
| --- | --- | --- | --- |
| LMC-01 真实子进程 | 主线程 +1，工作线程 +0 | 分别 +1、+1，两个子进程成功回收 | `scripts/chaos/harness.py:90-106,486-496`，`scripts/tests/test_chaos_harness.py:21-47` |
| LMC-04 实采单行 | 五个计数分别加入均失败，完整行 CLI 退出 1，旧格式退出 0 | 五项逐个及合并均可读，CLI 退出 0，未知字段仍拒绝，短样本仍不可验收 | `scripts/benchlib/rss_live.py:72-76,104-135`，`scripts/benchlib/rss.py:15-23,76-103,234-240`，`scripts/tests/test_bench_daemon_rss.py:147-171` |
| LMC-02 请求两轮 | 首轮与单轮摘要相同，默认离线审查放行一轮夹具 | 首轮阶段成功但不可验收，终轮可验收。默认及显式要求两轮均拒绝首轮，完整两轮均通过 | `scripts/chaos/harness.py:567-583`，`scripts/soak_audit/audit.py:55-61,73-90,157-163,176-196`，`scripts/tests/test_chaos_harness.py:49-73` |
| LMC-02 最低时长 500 ms | 两份截止前检查点均可验收 | 截止前可验收 0/2，最终可验收 | `scripts/chaos/harness.py:586-602,618-622`，`scripts/tests/test_chaos_harness.py:74-79`，`duration_check.py:29-51` |

**旧格式单独核验。** `scripts/soak_audit/verify.py:38-44` 构造历史格式时去掉了三个新字段。为确认它能代表旧数据，`verify_patrol.py:36-63` 用父提交原始写入器落盘一轮，再用候选读取器直接读取旧文件。新旧夹具解析后的 JSON 相等。默认读取退出 0，指定 `--expect-rounds 2` 退出 1 并报告缺 1 轮。两次 `campaign_complete` 均为 `null`。旧记录缺少计划轮数和实测总耗时，单靠默认读回成功无法证明原计划已经执行完毕。

**验证边界。** `verify_patrol.py:66-101` 在审计目录的临时子目录中按提交提取必要文件，隔离 HOME 和临时文件，运行后清理。子进程计数检查使用实际内核记录。轮数和计时检查使用真实文件描述符读数、单调时钟及落盘回调，六阶段审查使用格式夹具。RSS 通过既有共享调试版 `paseo-daemon`、临时 `--home`、关闭中继和随机回环端口实采，退出后检查进程回收。未重新编译 Rust，未连接真实模型。额外通过混沌 12 项、RSS 43 项及离线审查的 24 次写入和 12 次 CLI 调用。1,000 轮属于离线格式回归。对照候选版 `docs/prd/rp-5x-soak-audit.md:20,30`、`docs/prd/rp-4f-daemon-rss.md:32,478-480`，本轮没有执行 `docs/prd/rust-paseo-core.md:291` 的并发压测，不能据此判断内存、延迟或生产安全性。

### 复跑与移交

在审计工作树根目录运行。第一条重新验证原父版的四个失败和修复版的四个通过，并检查跨版本兼容性。第二条供巡逻员合入后使用，直接对当时的集成提交执行同一套检查。

```sh
python3 -B docs/verification/rp-audit-lowmodel-core/verify_patrol.py --compare
python3 -B docs/verification/rp-audit-lowmodel-core/verify_patrol.py --compare --ref pi-dev/merge-integration-main
```

本地保留 4 条发现和 3 项建议。已逐项核对 `live/audit-proposals/rp-audit-lowmodel-core.json`，三条 P1 和对应任务与本地一致，无需重发或另建单。LMC-03 作为 P2 留档，本次提交未改动其判据。第 16 轮独立复审结束时，三项 P1 等待 `ops-dispatch-guardian` 协调合入和复验。

### 集成复验

在集成提交 `b05054e20` 与原基线 `19d86637e` 上运行 verify_patrol.py 的 compare 模式。基线四个探针均按预期失败，集成后四项通过。工作线程生成的子进程增量恢复为 1，五个 RSS 计数可读，请求两轮时首轮不可验收，达到时长前的两个检查点均不可验收。旧版 v1 夹具保持可读，指定两轮仍拒收单轮结果。混沌 12 项、RSS 43 项及离线审查均通过。LMC-01、02、04 的集成阻塞已解除，不扩展到其他发布资格。

<a id="round-17"></a>

## 12. 第 17 轮 · 合入后复验

`check_cohort.py` 只读核对了 2026-12-31 04:02:09 UTC 的 `live/status.json`。348 项中完成 332 项，入选的 39 项与冻结记录一致，其中主样本 30 项、仅活动模型匹配且已完成 7 项、归属冲突 2 项。

| Git 对象 | 本次核对的完整提交 |
| --- | --- |
| 失败对照，巡逻员修复的父提交 | `19d86637ef2c5d5743443f2bd986451895bac469` |
| 巡逻员修复 | `74550811b51ae252f20759bd48806eb68a8de0dc` |
| 合入提交，第二父提交为上述修复 | `b05054e20a54166b7257d6f199a7ae35929242e7` |
| 本轮 `pi-dev/merge-integration-main` 解析结果，包含上述合入提交 | `27a361fac87914c548e10b51f168fc610e9c4c63` |

**复验脚本修正。** 用审计提交 `04db7ab82` 的 `verify_patrol.py --compare --ref 27a361fac` 可复现首项在导入阶段退出 1。`verify_patrol.py:15-21` 的提取清单缺了两个模块。集成版 `scripts/chaos/harness.py:28-29` 导入 `benchlib.integrity`，后者在 `scripts/benchlib/integrity.py:10` 导入 `benchlib.model`。在隔离快照中执行 `from chaos import harness`，原清单报缺少前者，只补前者报缺少后者，两者均从同一提交提取后导入成功。新增两项单测核对 Git 父子关系及快照中实际调用 `atomic_epoch` 写回的值。四个探针和通过条件均未改动。

```sh
python3 -B docs/verification/rp-audit-lowmodel-core/check_cohort.py
python3 -B -m unittest discover -s docs/verification/rp-audit-lowmodel-core -p test_verify_patrol.py -v
python3 -B docs/verification/rp-audit-lowmodel-core/verify_patrol.py --compare --ref pi-dev/merge-integration-main
```

复验命令退出 0。分支继续前移时，可将 `--ref` 的值换成上表最后一行的完整提交复跑。下表及 `fix-proposals.json` 中 `current_fix.results` 的行号均对应此提交。原始缺陷行号和最小反例见第 2 节。

| 检查 | 父版，均退出 1 | 集成版，均退出 0 | 集成版源码 |
| --- | --- | --- | --- |
| LMC-01 直接子进程 | 主线程 +1，工作线程 +0 | 主线程 +1，工作线程 +1，回收 2 个 | `scripts/chaos/harness.py:93-109,508-518` |
| LMC-02 两轮计划 | 首轮可验收，默认读取放行一轮夹具 | 首轮不可验收，默认读取和指定两轮均拒收，完整两轮通过 | `scripts/chaos/harness.py:589-605`，`scripts/soak_audit/audit.py:176-196` |
| LMC-02 最低 500 ms | 截止前 2/2 可验收 | 截止前 0/2 可验收，最终可验收 | `scripts/chaos/harness.py:608-624` |
| LMC-04 RSS 实采单行 | 五项分别被拒，完整行分析失败 | 五项单独和合并均可读，未知字段仍拒绝，单行仍不可验收 | `scripts/benchlib/rss.py:15-23,76-103,234-240` |

父版写出的 v1 单轮文件在集成版默认读取退出 0，指定 `--expect-rounds 2` 退出 1 并报告缺 1 轮，两次 `campaign_complete` 均为 `null`。混沌 12 项、RSS 43 项、离线审查 24 次写入及 12 次 CLI 调用全部通过。RSS 复用了隔离运行的共享调试版守护进程，未编译 Rust 或执行长稳压测。LMC-03 的旧判据在集成版 `scripts/chaos/harness.py:222-260` 已变化，本轮四项检查未覆盖该恢复场景，保留 P2 历史记录。未新增提案。
