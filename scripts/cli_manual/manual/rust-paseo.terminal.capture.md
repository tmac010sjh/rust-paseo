# `rust-paseo terminal capture`

[命令索引](index.md) · 上级：[`rust-paseo terminal`](rust-paseo.terminal.md)

Capture terminal output

```text
Usage: rust-paseo terminal capture [OPTIONS] <TERMINAL_ID>
```

## 位置参数

- `<TERMINAL_ID>`（必填） — Terminal ID, ID prefix, or name

## 本命令选项

| 选项 | 默认值 | 可选值 | 说明 |
| --- | --- | --- | --- |
| `--ansi` | — | — | Preserve ANSI escape codes |
| `--end <END>` | — | — | Capture end line |
| `-S, --scrollback` | — | — | Capture from the beginning of scrollback |
| `--start <START>` | — | — | Capture start line |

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
