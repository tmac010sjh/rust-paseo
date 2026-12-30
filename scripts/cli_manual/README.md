# rust-paseo 离线手册

[浏览命令索引](manual/index.md) · [根命令与全局选项](manual/rust-paseo.md) · [RP-7S 需求与路径台账](../../docs/prd/rp-7s-cli-manual.md)

只阅读时复制整个 `manual/` 即可，所有链接都是同目录 Markdown 文件。根命令、顶层命令及多级命令各有一页，例如 [`send`](manual/rust-paseo.send.md) 和 [`agent send`](manual/rust-paseo.agent.send.md)。位置参数的顺序及互斥组请看 Usage；`—` 表示帮助没有列出该信息，不等于运行时没有默认值。

## 检查与验收

在仓库根目录使用 Python 3.10+ 标准库和一份可信、可执行的 Linux CLI 普通文件（非软链接）：

```sh
cli=/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo
python3 -B scripts/cli_manual/generate.py "$cli" --check
python3 -B scripts/cli_manual/verify.py "$cli"
```

- `--check [目录]` 默认只读核对已提交的 `manual/`、真实帮助和 [补全清单](../completions/coverage.json)。退出码 0 表示一致。缺页、多余页、索引遗漏、死链接会列出文件名；手册内容变化会显示逐页差异；补全漂移会标明命令和字段路径。
- `verify.py` 用[固定工具](../artifact_pin/pin.py)复制一次输入，输出字节指纹（不证明来源分支）。在不同临时 HOME 下各自遍历真实帮助、写入独立目录，再比较全部文件名和字节、核对提交的手册与补全。仅在临时副本中删页、改链接、改默认值及篡改补全字段，验证会拒绝并指出问题。
- 每次采集只调用 `rust-paseo --home <临时目录> [逐级命令名] --help`，工作目录、HOME 和 PASEO_HOME 均隔离，不访问 daemon。前置 `--home` 让 `onboard` 显示完整 Clap 帮助。Clap 合成的 `help` 仅列在父页，隐藏命令不在范围内。路径只来自 CLI 本身，不从手册或补全清单读取执行。
- 复用[补全解析器](../completions/generate.py)的帮助语法和路径类型映射，逐页验证全局选项与根页一致，再核对各级子命令、Usage、位置参数、局部选项、短名、占位符和枚举。补全没有记录的说明和默认值由手册逐字节比对。未知帮助布局应先复核解析规则。

## 预览与更新

```sh
preview=$(mktemp -d)
python3 -B scripts/cli_manual/generate.py "$cli" --output "$preview"
git diff --no-index -- scripts/cli_manual/manual "$preview"
```

`--output` 只写新目录或空目录，随后执行同样的检查；即使补全有漂移也保留预览并返回非零。`git diff --no-index` 遇到差异也会返回 1。先核实共享构建是否属于目标版本（例如旧构建可能缺少 `doctor`），再评审真实的 CLI 变更。确认后用整套预览替换 `manual/`，复核新增、删除的文件并重跑验收；不要靠手改页面、跳过命令或在验收中刷新补全来消除差异。工具不会编译 CLI 或修改补全基线。

采集时设置 `RUST_PASEO_HELP_STYLE=clap`，让 `terminal` 和 `script` 显示包含继承选项的完整帮助。日常使用这两组命令时，指定 `--home` 不会改变帮助格式。
