# `rust-paseo agent send`

[命令索引](index.md) · 上级：[`rust-paseo agent`](rust-paseo.agent.md)

```text
Usage: rust-paseo agent send [OPTIONS] <PROMPT_ARGUMENT|--prompt <PROMPT>|--prompt-file <PROMPT_FILE>> <ID>
```

## 位置参数

- `<ID>`（必填）
- `[PROMPT_ARGUMENT]`（可选）

## 本命令选项

| 选项 | 默认值 | 可选值 | 说明 |
| --- | --- | --- | --- |
| `--behavior <BEHAVIOR>` | — | `queue`, `steer`, `interrupt` | — |
| `--image <IMAGE>` | — | — | — |
| `--no-wait` | — | — | — |
| `--prompt <PROMPT>` | — | — | — |
| `--prompt-file <PROMPT_FILE>` | — | — | — |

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
