# `rust-paseo terminal`

[命令索引](index.md) · 上级：[`rust-paseo`](rust-paseo.md)

Manage workspace terminals

```text
Usage: rust-paseo terminal [OPTIONS] <COMMAND>
```

## 子命令

- [`rust-paseo terminal capture`](rust-paseo.terminal.capture.md) — Capture terminal output
- [`rust-paseo terminal create`](rust-paseo.terminal.create.md) — Create a terminal
- `help` — Print this message or the help of the given subcommand(s)
- [`rust-paseo terminal kill`](rust-paseo.terminal.kill.md) — Kill a terminal
- [`rust-paseo terminal ls`](rust-paseo.terminal.ls.md) — List terminals
- [`rust-paseo terminal send-keys`](rust-paseo.terminal.send-keys.md) — Send keys to a terminal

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
