# Plan: 2026-12-25-keep-agent-config-in-ctrl-across-restarts

Decision: [docs/decisions/2026-12-25-keep-agent-config-in-ctrl-across-restarts.md](docs/decisions/2026-12-25-keep-agent-config-in-ctrl-across-restarts.md)

## Steps

- [ ] Add `Serialize`/`Deserialize` (`camelCase`, `#[serde(default)]`) to `AgentConfig`, define `AgentConfigCheckpointEntry`, and add `export_checkpoint` / `restore_checkpoint` to `AgentStore` (`crates/hiveplane-ctrl/src/agent_store.rs`)
- [ ] Add `CheckpointBackend` trait (`KubernetesCheckpointStore` + `MemoryCheckpointBackend`), `CheckpointManager` with serialized flush lock, and unified `CtrlCheckpointDocument` (`entries` + `configs`) in `crates/hiveplane-ctrl/src/checkpoint.rs`
- [ ] Wire write-through `checkpoint.flush()` on `put_agent_config` in `crates/hiveplane-ctrl/src/http_handler.rs` and `serve_with_checkpoint` in `crates/hiveplane-ctrl/src/lib.rs` and `main.rs` (restoring store + ledger before serving)
- [ ] Add unit and ctrl-restart integration tests (`crates/hiveplane-ctrl/tests/integration.rs`) and chart RBAC/checkpoint assertions (`deploy/helm/hiveplane/test-rendering.sh`)
- [ ] Update `docs/decisions/2026-12-24-make-agent-budgets-hold.md`, `DESIGN.md`, `CHANGELOG.md`, `CHARTER.md`, `ROADMAP.md`, and remove `docs/backlog/keep-agent-config-in-ctrl-across-restarts.md`

## Verification

- `rustfmt --edition 2024 --check` on touched `.rs` files
- Diff-scoped `cargo clippy -p hiveplane-ctrl --all-targets -- -D warnings`
- `just test`
- `just chart-test`

## Status

Starting implementation in worktree `/Users/phatblat/.worktrees/dev-_GITHUB-phatblat-hiveplane/feat/keep-agent-config-in-ctrl-across-restarts`.
