# `rust-paseo agent run`

[命令索引](index.md) · 上级：[`rust-paseo agent`](rust-paseo.agent.md)

```text
Usage: rust-paseo agent run [OPTIONS] <PROMPT>
```

## 位置参数

- `<PROMPT>`（必填）

## 本命令选项

| 选项 | 默认值 | 可选值 | 说明 |
| --- | --- | --- | --- |
| `--base <BASE>` | — | — | — |
| `--branch <BRANCH>` | — | — | — |
| `--cwd <CWD>` | — | — | — |
| `--env <ENV>` | — | — | — |
| `--forge <FORGE>` | — | — | — |
| `--image <IMAGE>` | — | — | — |
| `--label <LABEL>` | — | — | — |
| `--mode <MODE>` | — | — | — |
| `--model <MODEL>` | — | — | — |
| `--new-branch <NEW_BRANCH>` | — | — | — |
| `--new-workspace <NEW_WORKSPACE>` | — | `local`, `worktree` | — |
| `-d, --no-wait` | — | — | — |
| `--output-schema <OUTPUT_SCHEMA>` | — | — | — |
| `--pr-number <PR_NUMBER>` | — | — | — |
| `--provider <PROVIDER>` | — | — | — |
| `--thinking <THINKING>` | — | — | — |
| `--title <TITLE>` | — | — | — |
| `--wait-timeout <WAIT_TIMEOUT>` | — | — | — |
| `--workspace <WORKSPACE>` | — | — | — |
| `--worktree <WORKTREE>` | — | — | — |
| `--worktree-mode <WORKTREE_MODE>` | — | `branch-off`, `checkout-branch`, `checkout-pr` | — |
| `--worktree-slug <WORKTREE_SLUG>` | — | — | — |

## 全局选项（继承自 [`rust-paseo`](rust-paseo.md)）

| 选项 | 默认值 | 可选值 | 说明 |
| --- | --- | --- | --- |
| `-o, --format <FORMAT>` | `table` | `table`, `json`, `yaml` | — |
| `-h, --help` | — | — | Print help |
| `--home <HOME>` | `~/.paseo` | — | Select a local daemon home |
| `--host <HOST>` | — | — | Explicit daemon endpoint (Unix socket, WS, TCP, SSH or pairing URL) |
| `--json` | — | — | — |
| `--no-color` | — | — | — |
| `--no-headers` | — | — | — |
| `-q, --quiet` | — | — | Output IDs only |
| `-v, --version` | — | — | — |
