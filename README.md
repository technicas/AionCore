# AionCore

> ### ⚠️ Unofficial fork / 非官方分支
>
> This repository is a community-maintained fork of **[iOfficeAI/AionCore](https://github.com/iOfficeAI/AionCore)**, maintained at **[technicas/AionCore](https://github.com/technicas/AionCore)**.
> It is **not** affiliated with, sponsored by, or endorsed by the original authors.
>
> 本仓库是 [iOfficeAI/AionCore](https://github.com/iOfficeAI/AionCore) 的非官方维护分支，与原作者无隶属或背书关系。
>
> License: Apache-2.0 (unchanged). Modifications and the release history are documented in the companion UI fork: [technicas/AionUi docs/fork](https://github.com/technicas/AionUi/tree/maintain/v2.2.x/docs/fork).
> 许可仍为 Apache-2.0；修改记录见配套 UI 仓库的 `docs/fork/`。

## What this is

AionCore is the Rust backend used by [AionUi](https://github.com/technicas/AionUi):
an Axum + Tokio service that manages agent runtimes, conversations, channels,
and the local data store.

This fork tracks the upstream `maintain/v2.2.x` line and carries the fixes we
actually needed in day-to-day use. It is built and shipped together with the
AionUi fork; neither is published or endorsed by the upstream project.

## Build

```bash
cargo build --release
cargo test -p aionui-shell
```

See `AGENTS.md` and `ARCHITECTURE.md` for conventions and layout.
