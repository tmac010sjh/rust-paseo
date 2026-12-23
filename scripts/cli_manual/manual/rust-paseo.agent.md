# `rust-paseo agent`

[命令索引](index.md) · 上级：[`rust-paseo`](rust-paseo.md)

Compatibility namespace for agent commands

```text
Usage: rust-paseo agent [OPTIONS] <COMMAND>
```

## 子命令

- [`rust-paseo agent archive`](rust-paseo.agent.archive.md)
- `help` — Print this message or the help of the given subcommand(s)
- [`rust-paseo agent import`](rust-paseo.agent.import.md)
- [`rust-paseo agent inspect`](rust-paseo.agent.inspect.md)
- [`rust-paseo agent logs`](rust-paseo.agent.logs.md)
- [`rust-paseo agent ls`](rust-paseo.agent.ls.md)
- [`rust-paseo agent run`](rust-paseo.agent.run.md)
- [`rust-paseo agent send`](rust-paseo.agent.send.md)
- [`rust-paseo agent stop`](rust-paseo.agent.stop.md)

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
