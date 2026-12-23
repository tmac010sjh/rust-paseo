# `rust-paseo daemon`

[命令索引](index.md) · 上级：[`rust-paseo`](rust-paseo.md)

```text
Usage: rust-paseo daemon [OPTIONS] <COMMAND>
```

## 子命令

- `help` — Print this message or the help of the given subcommand(s)
- [`rust-paseo daemon restart`](rust-paseo.daemon.restart.md)
- [`rust-paseo daemon set-password`](rust-paseo.daemon.set-password.md)
- [`rust-paseo daemon start`](rust-paseo.daemon.start.md)
- [`rust-paseo daemon status`](rust-paseo.daemon.status.md)
- [`rust-paseo daemon stop`](rust-paseo.daemon.stop.md)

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
