# `rust-paseo host`

[命令索引](index.md) · 上级：[`rust-paseo`](rust-paseo.md)

```text
Usage: rust-paseo host [OPTIONS] <COMMAND>
```

## 子命令

- [`rust-paseo host add`](rust-paseo.host.add.md)
- [`rust-paseo host disable`](rust-paseo.host.disable.md)
- [`rust-paseo host enable`](rust-paseo.host.enable.md)
- `help` — Print this message or the help of the given subcommand(s)
- [`rust-paseo host inspect`](rust-paseo.host.inspect.md)
- [`rust-paseo host ls`](rust-paseo.host.ls.md)
- [`rust-paseo host rm`](rust-paseo.host.rm.md)
- [`rust-paseo host update`](rust-paseo.host.update.md)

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
