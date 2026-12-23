# 多层补全的真实 Shell 对照

对应 [rp-8q PRD](../../docs/prd/rp-8q-shell-context.md)。从仓库根目录运行（Linux、Python 3.10+、Bash 4+、可用的 PTY）：

```sh
python3 scripts/shell_context/verify.py /home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo
```

只接受已有的可信 CLI。验证器在临时 HOME 内调用 `rust-paseo --home <临时目录> [命令路径] --help`，递归读取公开子命令（`help` 仅作候选）、每页的长短选项和枚举。不读取生成器、模板或 `coverage.json`，不编译、联网或写用户配置。路径参数的文件/目录语义由用例指定，候选来自临时目录中的真实文件。

- **Bash**：`capture.bash` 在 `--noprofile --norc` 会话中加载现有补全，在 Readline 调用时记录真实 `COMP_LINE`、`COMP_POINT` 和 `COMPREPLY`。逐项对照完整候选集，包括多选和无候选；再核对按一次 Tab 后的整行和光标，保留转义、空格、`=`、目录斜线和右侧参数。
- **Zsh**：`capture.zsh` 在 `-f` 会话中经 `compinit -D` 加载现有补全，核对 ZLE 的实际 Tab 编辑和光标。
- **Fish**：`--no-config` 加载现有脚本，通过 `complete -C` 对照光标前的整词候选（包含 `--key=`）；此接口不返回编辑后的右侧文本。

缺少 Bash 或发生差异时非零退出，缺少 Zsh/Fish 时分别报告 `SKIP`。交互用例只输入缓冲区、移动光标、按 Tab 并读取清空结果，不提交命令。错误中的 `|` 标明原光标位置，例如 `agent se| id --behavior steer` 只能从 `agent` 的子命令中匹配，不能由右侧选项改变归属。
