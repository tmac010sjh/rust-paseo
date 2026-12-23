# `rust-paseo daemon restart`

[命令索引](index.md) · 上级：[`rust-paseo daemon`](rust-paseo.daemon.md)

```text
Usage: rust-paseo daemon restart [OPTIONS]
```

## 本命令选项

| 选项 | 默认值 | 可选值 | 说明 |
| --- | --- | --- | --- |
| `--force` | — | — | — |
| `--kill-timeout <KILL_TIMEOUT>` | `3` | — | — |
| `--listen <LISTEN>` | — | — | — |
| `--timeout <TIMEOUT>` | `15` | — | — |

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
