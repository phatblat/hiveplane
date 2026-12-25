# Plan: 2026-12-25-key-ctrl-budgets-by-namespace-and-agent

Decision: [docs/decisions/2026-12-25-key-ctrl-budgets-by-namespace-and-agent.md](docs/decisions/2026-12-25-key-ctrl-budgets-by-namespace-and-agent.md)

## Steps

- [ ] Add typed `AgentKey { namespace, agent_id }` in `crates/hiveplane-ctrl/src/agent_store.rs` (re-exported in `lib.rs`) and key `AgentStore` by `AgentKey`
- [ ] Key `BudgetLedger` and `BudgetCheckpointEntry` (`#[serde(default)] namespace`) by `AgentKey` in `crates/hiveplane-ctrl/src/budget.rs` and update `checkpoint.rs` tests
- [ ] Key `ActiveAgentStreamRegistry` by `(AgentKey, pod_name)` and validate non-blank `Handshake.namespace`/`agent_id` in `crates/hiveplane-ctrl/src/stream_service.rs`
- [ ] Switch `ctrl` HTTP routes to `/internal/agents/{namespace}/{agent_id}/{config,usage}` in `crates/hiveplane-ctrl/src/http_handler.rs` and update `crates/hiveplane-ctrl/tests/integration.rs`
- [ ] Update `CtrlClient` (`crates/hiveplane-operator/src/ctrl_client.rs`) and `reconcile_inner` (`crates/hiveplane-operator/src/controllers/agent.rs`) to pass `(namespace, agent_id)`
- [ ] Update `docs/decisions/2026-12-24-make-agent-budgets-hold.md`, `DESIGN.md`, `CHANGELOG.md`, `CHARTER.md`, `ROADMAP.md`, and remove `docs/backlog/key-ctrl-budgets-by-namespace-and-agent.md`

## Verification

- `rustfmt --edition 2024 --check` on touched `.rs` files
- Diff-scoped `cargo clippy -p hiveplane-ctrl -p hiveplane-operator --all-targets -- -D warnings`
- `just test`
- `just chart-test`

## Status

Starting implementation in worktree `/Users/phatblat/.worktrees/dev-_GITHUB-phatblat-hiveplane/fix/key-ctrl-budgets-by-namespace-and-agent`.
