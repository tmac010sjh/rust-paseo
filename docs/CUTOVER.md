# rust-paseo 隔离迁移与灰度回滚演练

本包当前为 W4.3 的 **25% 预研交付**，需求及合同见 [W4.3 PRD](prd/rp-4c-cutover-readiness-pack.md)，上位验收见 [核心 PRD](prd/rust-paseo-core.md)。它能复现离线快照检查与原子文件路由回滚；真实 Rust 加载、官方客户端/Relay 与高负载门禁仍待前置项目交付。本包没有生产执行模式。

## 本轮可复现的命令

在本 worktree 根目录运行：

```bash
python3 -B scripts/cutover_verify.py --dry-run
python3 -B -m unittest discover -s tests -p 'test_cutover_*.py' -v
python3 -B scripts/cutover_oracle.py
```

第一条只需要 Linux 和 Python 3.10+ 标准库。Oracle 另需 Node 与本机只读 `@getpaseo/server`、`@getpaseo/relay` v0.18.2；默认模块根目录是 `/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo`，可通过 `--node-baseline` 指定只读模块根目录。Oracle 不运行 Daemon、Provider 或 CLI，不消耗模型 API。

若要保留 dry-run 报告：

```bash
python3 -B scripts/cutover_verify.py --dry-run --report /tmp/cutover-rehearsal-new.json
```

报告必须是不存在的新 `.json` 文件，权限 0600；已有文件、符号链接或任何 `.paseo` 路径会被拒绝。正常结果退出 0；检查失败退出 2，只输出固定错误码。报告不包含 credential、私钥、Cookie、文件正文、相对文件列表或临时目录路径。`--help` 输出 CLI 用法。

## 快照检查实际做了什么

输入固定为 [合成语料](../tests/fixtures/cutover/synthetic_home.json)，没有读取任何真实 `~/.paseo/`。其中的目录名、对话文本、身份和 credential 都是公开测试值；密钥来自 RFC 7748 的公开测试向量，绝不能用于远端验证。语料里的 Linux/Windows 工作目录字符串只作为元数据保留，不会访问或创建这些目录。

脚本每次创建一个私有临时目录，生成 `source-home`，将源目录/文件设为只读，再复制到 `snapshot-home` 和 `load-home`。它核对：

- 文件及空目录集合完全一致，所有文件的字节数和 SHA-256 一致；包括不透明二进制文件、未知顶层字段和嵌套扩展元数据。
- 源及快照读取前后的 inode、设备号、权限、mtime/ctime 和内容清单一致。读取可能影响 atime，atime 不属于当前保证。
- 副本使用独立 inode；拒绝软链接、硬链接和特殊文件，拒绝路径逃逸及重叠源/目标。读取期间发现源变化时失败，不生成成功报告。
- 最小离线投影保留活动/归档 Agent、Project/Workspace 关联及默认字段，并显式兼容 `allowedHosts → hostnames` 和 `featureValues → providerOptions`（当前值优先）。

`load-home` 的加载者目前是 Python 原型，**不是 Rust 存储模块**。它只验证约定投影与合成输入的网络/启动安全配置，不是完整 Node Schema 校验器。配置固定为 `127.0.0.1:0`、Relay 关闭、恢复 Agent 关闭、插件关闭。默认命令不启动服务，也不发出任何网络请求。

“零丢失”当前只指**已脱敏合成输入至两个副本**的完整性。没有原始生产数据与脱敏后快照之间的等价性证明，也没有 Rust 读取及写回的兼容性证明。正式阶段必须将数据脱敏的有意变化单独列账，不能把这些变化隐去。

## 独立 Node Oracle 与已发现的静默丢失

`cutover_oracle.py` 在另一个私有临时目录生成相同的只读合成 home，使用真实 v0.18.2 的 `AgentStorage`、`FileBackedProjectRegistry`、`FileBackedWorkspaceRegistry` 与 `PersistedConfigSchema` 加载数据。身份文件只调用纯 import，不调用会 chmod 或再生身份的 `loadOrCreate*` API。

Oracle 子进程清除继承的认证、代理及 Node 注入变量，并指定临时 HOME/PASEO_HOME。结果只公布投影摘要和计数；原始投影不输出。Python 负责检查调用前后源和副本完全未改写。

当前语料基线为 **2 Agent、1 Project、1 Workspace、10 文件、7 目录**。对照覆盖字段默认值、旧配置折叠、中文路径、Windows cwd、归档记录与扩展元数据。

| 注入故障 | Node v0.18.2 真实加载结果 | 本包检查 |
| --- | --- | --- |
| 无故障 | 2 Agent / 1 Project / 1 Workspace | 投影摘要一致，文件不变 |
| 一个 Agent JSON 损坏 | 报错后跳过该记录，仅 1 Agent | Python 拒绝损坏；记录数检查能发现丢失 |
| Workspace 索引 JSON 损坏 | 报错后工作区列表为 0 | Python 拒绝损坏；记录数检查能发现丢失 |

不能只用“加载器没有抛出异常”或“进程退出 0”判断完整性。Rust 接入后必须同时比对全部 ID/关联、记录数、关键字段投影及允许的写回差异。Node 会忽略部分未知顶层字段；本轮只证明原始快照字节没有丢，尚不证明加载后再写回会保留这些字段。

## 原子切换与十秒回滚原型

离线模型在脚本临时目录的 `routing/` 中运行。它向内核申请并持有两个 `127.0.0.1:0` 端口，以 `node` 和 `rust` 命名两个模型目标；这两个 socket 不 listen、不 connect。真实 6767 端口不会被使用。

`route.json` 保存唯一活动目标及 generation。切换流程为：

1. 在有一秒获取期限的文件锁下确认当前路由等于原始状态。
2. 将原始路由、候选路由及其摘要写入 `rollback.json`，文件 fsync，原子 rename，再 fsync 父目录。
3. 同样原子更新 `route.json` 为候选路由，并读回复核。
4. 从日志读取原始状态；仅当当前路由等于原始或候选状态时执行回滚，其他状态视为过期操作并拒绝覆盖。
5. 更新 route 为原始状态，fsync 并读回复核；重复回滚保持幂等。

回滚计时包含获取锁、读取日志、替换、fsync 及读回复核，预算为 `< 10,000 ms`。超时会明确失败，即使原始状态已经恢复也不能返回通过。锁被占用时有界失败，不无限等待。回滚日志保留到整个临时目录清理，用于故障注入后的重试。

这测量的是**同主机文件路由模型**。没有代理或 Daemon 消费此路由，没有连接排空、Relay 重新注册、进程重启或写入回灌操作，也没有暴露跨进程的恢复 CLI。不能将几毫秒/几十毫秒的 rename 结果宣传为真实服务恢复耗时。正式适配器与进程中断恢复入口需在依赖就绪后补齐。

故障测试包含切换日志写入失败、活动路由替换失败、日志损坏、过期路由、争锁、并发切换/读取、超出回滚预算，以及复制期源变化。失败后原始数据仍留在独立源目录，禁止用回滚脚本覆盖生产数据。

## 前置完成后的隔离验证流程（当前未执行）

下面是正式阶段的门禁清单，当前报告对应项保持 pending。启动参数和验证入口必须从前置项目的最终 CLI/报告合同读取，本轮不假设未实现的参数已存在。

| 阶段 | 操作与隔离条件 | 必留证据 / 通过条件 |
| --- | --- | --- |
| 输入确认 | 用已批准的只读、已脱敏快照；明确一致性时间点、脱敏字段与 ID 映射；拒绝活动生产目录 | 脱敏差异台账、完整路径/字节清单的私有证据及公开聚合摘要 |
| Rust 实际加载 | 独立临时 `--home`、内核随机 loopback 端口、关闭恢复 Agent/插件/生产 Relay；使用最终 Rust 启动接口 | 所有 ID/关联/字段投影一致，无静默跳过；读写后只出现白名单变化 |
| W4.1 互通 | 调用依赖交付的 Node 客户端及 CLI 隔离验收，不连接 6767 | status/project/workspace/create/send/timeline/stop/archive 等真实报告全部通过 |
| W4.2 负载 | 使用其最终 release 同口径负载入口，全部 fake Provider 与临时 home | P99 < 50ms、空闲 RSS < 35 MiB、0 崩溃/超时/孤儿；记录真实样本与测量窗口 |
| 官方客户端 | 用隔离新身份配对 `https://app.paseo.sh`；不得导入快照里的身份或公开测试密钥 | Hello/Auth、列项目、创建隔离 Agent、消息与流式输出、终端输入/resize、停止/归档、重连的端到端证据 |
| Relay | 优先本地 mock relay；若验证真实中继，只使用专用测试注册/身份与获准目标，绝不抢占生产 server-id | Noise 加解密、protected security、断线心跳/重连、无生产入口影响的实测记录 |
| 灰度模型接线 | 说明真实入口的路由消费者；仅向独立 Rust home 写入，旧 Node home 保持独立；小批测试会话后逐步增加 | 新旧连接排空、鉴权、错误率、关联数据及数据差异有可复核证据 |
| 回滚实测 | 对隔离真实入口注入故障，切回隔离 Node；从触发起计时，到客户端重新鉴权并完成请求止 | 完整服务恢复 <10秒；新写入的保全/回灌策略通过，不丢会话；多次重试及进程中断恢复通过 |

任何官方页面流程的自动化都应使用 Playwright 从页面驱动，先用隔离测试数据，保留可重放脚本；截图转换为 WebP，证据中去掉配对链接、身份密钥、credential、Cookie 与 Token。当前没有新增本地网页或门户入口。

生产入口 `yalerx.culab.top` / `pd-*.culab.top` 与生产 Node 均不属于本轮操作对象。以上隔离门禁全通过后仍需单独授权生产切换窗口，届时先更新本 PRD 的入口及写入保全合同。当前版本没有可绕过这些条件的 `--execute` 开关，也不包含 systemctl/kill/iptables/Cloudflare 修改命令。

## 报告解释与本轮证据

- `status: passed`：实际执行的离线检查全部通过。
- `scope: offline_rehearsal`：只证明合成快照与文件路由算法。
- `ready_for_production: false`：固定为 false；不能用于自动批准生产割接。
- `pending_gates`：Rust 实际加载/写回、W4.1、W4.2、官方页面/Relay、真实入口回滚与写入保全。
- `rollback.measurement: local_file_route_model_only`：限定耗时口径。

本轮固定脱敏结果见 [预研验证证据](validation/rp-4c-pre-research.json)。性能提升和内存降低均未测量；不引用文件路由时间作为 Daemon 性能数据。依赖未完成前任务进度保持 25%，`done=false`。
