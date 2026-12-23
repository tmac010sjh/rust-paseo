# `rust-paseo project`

[命令索引](index.md) · 上级：[`rust-paseo`](rust-paseo.md)

```text
Usage: rust-paseo project [OPTIONS] <COMMAND>
```

## 子命令

- [`rust-paseo project create`](rust-paseo.project.create.md) — Register a directory as a project
- [`rust-paseo project delete`](rust-paseo.project.delete.md)
- `help` — Print this message or the help of the given subcommand(s)
- [`rust-paseo project ls`](rust-paseo.project.ls.md)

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
