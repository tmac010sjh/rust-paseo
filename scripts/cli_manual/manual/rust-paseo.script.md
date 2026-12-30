# `rust-paseo script`

[命令索引](index.md) · 上级：[`rust-paseo`](rust-paseo.md)

Manage configured workspace scripts

```text
Usage: rust-paseo script [OPTIONS] <COMMAND>
```

## 子命令

- `help` — Print this message or the help of the given subcommand(s)
- [`rust-paseo script ls`](rust-paseo.script.ls.md) — List configured workspace scripts
- [`rust-paseo script start`](rust-paseo.script.start.md) — Start an approved workspace script
- [`rust-paseo script stop`](rust-paseo.script.stop.md) — Stop a running workspace script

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
