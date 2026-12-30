# rust-paseo 离线补全

对应 [rp-5p CLI 补全 PRD](../../docs/prd/rp-5p-cli-shell-completions.md)。**只需安装一个生成文件**。按 Tab 不会启动 `rust-paseo`、Python 或网络请求，不查询 daemon、项目、用户配置、模型或会话。路径候选来自本地目录。补全只负责提示，不能代替 CLI 参数校验。

## 使用（从仓库根目录操作）

- **Bash 4+**：当前会话 `source scripts/completions/rust-paseo.bash`。要持久使用，可在自己的 `.bashrc` 中 `source` 这个文件的绝对路径。无需 bash-completion。
- **Zsh 5**：将 `scripts/completions/_rust-paseo` 放到 `fpath` 中的目录，或在 `compinit` **之前** 加 `fpath=("$PWD/scripts/completions" $fpath)`（写入 `.zshrc` 时换成绝对路径）。首次手动启用：`autoload -Uz compinit; compinit -D`。这是自动加载的补全函数，不要直接 `source`。
- **Fish 3.6+**：当前会话 `source scripts/completions/rust-paseo.fish`。持久使用时把这个文件复制到 `$XDG_CONFIG_HOME/fish/completions/`（默认 `~/.config/fish/completions/`）。

例如在 `rust-paseo agent send id --behavior st`、`rust-paseo --format=j` 或 `rust-paseo project create folder\ o` 后按 Tab。支持多级子命令（含 `help` 主题）、全局选项前置或后置、当前命令的局部选项、短选项、枚举值、`--key=value` 和带空格路径。`--home`、`--cwd` 和 `project create` 只找目录；`--prompt-file`、`--image`、`--output-schema` 也找文件。遇独立 `--` 后、未知命令或未知选项后停止提示；不补全未公开的别名、组合短开关或动态业务值。路径用字面前缀，不求值命令替换；文件名含换行不在支持范围。

## 验收与更新

```sh
python3 -B scripts/completions/verify.py
```

在本项目的 Linux 开发环境（Python 3.10+、Git、Bash、可用的伪终端）运行。验收根据 Cargo 依赖记录核对工作树路径及输入文件时间，依次检查本地副本和共享调试二进制；缺失或过期时从本 worktree 通过主仓库的 `scripts/cargo-queued` 做锁定依赖的离线增量构建，复用 `target/shared-dev`。测试不持编译槽。为防其他分支替换共享产物，`scripts/completions/.cache/` 只保留一个本分支 CLI 副本和 `.d` 文件（可删除，不提交）。每次都实际调用该 CLI 读取全部公开帮助，按字节比对 `coverage.json` 和三种脚本，不改基线。

Shell 回归使用独立的临时 HOME、`C.UTF-8` 语言环境和空 PATH，不提供 CLI。覆盖带中文、空格和连续空格的路径。检查 Bash 和可用的 Fish 每页的完整候选集。除固定用例外，按帮助树自动挑选各页去掉末字符仍无歧义的命令、长选项和枚举，通过伪终端实际按 Tab 读取 Bash Readline 和 Zsh ZLE 编辑缓冲区（不按 Enter 执行命令）；Fish 使用 `complete -C`。Zsh、Fish 不在 PATH 中时分别报告 `SKIP`，不是通过。

**更新基线**：先确认 CLI 变更符合预期。生成器仅依赖 Python 标准库，接受可信的本分支 CLI 路径；可用 `--output <目录>` 预览，不指定时更新本目录。下例适用于本项目的并行 worktree：

```sh
shared=$(dirname "$(git rev-parse --path-format=absolute --git-common-dir)")
CARGO_INCREMENTAL=1 RUST_PASEO_ISOLATE_HEAVY_WORKTREES=0 \
  CARGO_TARGET_DIR="$shared/target/shared-dev" \
  "$shared/scripts/cargo-queued" build --locked --offline -p paseo-cli --bin rust-paseo
python3 -B scripts/completions/generate.py "$shared/target/shared-dev/debug/rust-paseo"
git diff -- scripts/completions/
python3 -B scripts/completions/verify.py
```

数据源是 `rust-paseo --home <临时目录> [命令路径] --help`，不执行任何业务操作；`--home` 前置使 `onboard` 使用包含枚举的 Clap 帮助而不是手写摘要。`help` 是 Clap 自动提供的主题导航，不再向它传 `--help`。`coverage.json` 的 `global_options` 是每页都核对过的共同选项，各页只另列局部选项、子命令和位置参数。路径语义来自 `generate.py` 的 `PATHS` 映射，新增路径类参数须复核它；帮助布局无法识别时应先更新解析和回归。Shell 行为修改放在 `templates/`，不要手改生成文件。

采集时设置 `RUST_PASEO_HELP_STYLE=clap`，让 `terminal` 和 `script` 显示包含继承选项的完整帮助。日常使用这两组命令时，指定 `--home` 不会改变帮助格式。
