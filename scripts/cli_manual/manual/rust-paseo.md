# `rust-paseo`

[命令索引](index.md)

Control Paseo coding agents

```text
Usage: rust-paseo [OPTIONS] <COMMAND>
```

## 子命令

- [`rust-paseo agent`](rust-paseo.agent.md) — Compatibility namespace for agent commands
- [`rust-paseo archive`](rust-paseo.archive.md)
- [`rust-paseo daemon`](rust-paseo.daemon.md)
- [`rust-paseo doctor`](rust-paseo.doctor.md) — Run local and daemon diagnostics without modifying state
- `help` — Print this message or the help of the given subcommand(s)
- [`rust-paseo host`](rust-paseo.host.md)
- [`rust-paseo import`](rust-paseo.import.md)
- [`rust-paseo inspect`](rust-paseo.inspect.md)
- [`rust-paseo logs`](rust-paseo.logs.md) — Read agent timeline
- [`rust-paseo ls`](rust-paseo.ls.md) — List agents
- [`rust-paseo onboard`](rust-paseo.onboard.md) — Configure a local daemon and pair a Paseo client
- [`rust-paseo project`](rust-paseo.project.md)
- [`rust-paseo run`](rust-paseo.run.md) — Start an agent
- [`rust-paseo script`](rust-paseo.script.md) — Manage configured workspace scripts
- [`rust-paseo send`](rust-paseo.send.md)
- [`rust-paseo status`](rust-paseo.status.md)
- [`rust-paseo stop`](rust-paseo.stop.md)
- [`rust-paseo terminal`](rust-paseo.terminal.md) — Manage workspace terminals
- [`rust-paseo workspace`](rust-paseo.workspace.md)

## 全局选项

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
