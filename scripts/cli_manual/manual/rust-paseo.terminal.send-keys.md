# `rust-paseo terminal send-keys`

[命令索引](index.md) · 上级：[`rust-paseo terminal`](rust-paseo.terminal.md)

Send keys to a terminal

```text
Usage: rust-paseo terminal send-keys [OPTIONS] <TERMINAL_ID> <KEYS>...
```

## 位置参数

- `<TERMINAL_ID>`（必填） — Terminal ID, ID prefix, or name
- `<KEYS>...`（必填） — Keys to send, such as text followed by Enter

## 本命令选项

| 选项 | 默认值 | 可选值 | 说明 |
| --- | --- | --- | --- |
| `-l, --literal` | — | — | Send raw keys without interpreting special tokens |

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
