# `rust-paseo onboard`

[命令索引](index.md) · 上级：[`rust-paseo`](rust-paseo.md)

Configure a local daemon and pair a Paseo client

```text
Usage: rust-paseo onboard [OPTIONS]
```

## 本命令选项

| 选项 | 默认值 | 可选值 | 说明 |
| --- | --- | --- | --- |
| `--hostnames <HOSTNAMES>` | — | — | Additional allowed application hostnames |
| `--listen <LISTEN>` | — | — | Daemon listen address (must be loopback) |
| `--no-mcp` | — | — | Disable the daemon MCP endpoint |
| `--no-relay` | — | — | Disable relay pairing |
| `--port <PORT>` | — | — | Daemon listen port (0 selects an available port) |
| `--relay` | — | — | Enable relay pairing |
| `--timeout <TIMEOUT>` | `600` | — | Daemon startup and ready timeout in seconds |
| `--voice <VOICE>` | `ask` | `ask`, `enable`, `disable` | Dictation and voice mode preference |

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
