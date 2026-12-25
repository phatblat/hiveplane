# Plan: 2026-12-25-implement-the-throttle-budget-action

Decision: [docs/decisions/2026-12-25-implement-the-throttle-budget-action.md](docs/decisions/2026-12-25-implement-the-throttle-budget-action.md)

## Steps

- [ ] Add `throttle_requests_per_minute: Option<u32>` to `BudgetConfig` and document `BudgetAction` in `crates/hiveplane-core/src/types/agent.rs` (+ tests)
- [ ] Add `uint32 throttle_requests_per_minute = 8;` to `EnforcementState` in `crates/hiveplane-grpc/proto/agent_stream.v1.proto` (+ update `crates/hiveplane-grpc/src/lib.rs`)
- [ ] Replace `AgentConfig::budget_blocks` with `CtrlBudgetAction` + `throttle_requests_per_minute` in `crates/hiveplane-ctrl/src/{agent_store,http_handler,stream_service}.rs` (+ tests)
- [ ] Validate `throttleRequestsPerMinute >= 1`, keep replicas on `BudgetAction::Throttle` in `apply_budget_action`, and forward `throttle_requests_per_minute` in `crates/hiveplane-operator` (+ tests + update `tests/live_operator_kind.rs`)
- [ ] Propagate `throttle_requests_per_minute` in `crates/hiveplane-proxy/src/ctrl_stream_client.rs`, add `ThrottleLimiter` on `AppState` in `enforcement.rs`/`router.rs`/`forward.rs`/`main.rs`, and add unit + integration tests
- [ ] Update `docs/decisions/2026-12-24-make-agent-budgets-hold.md`, `DESIGN.md`, `CHANGELOG.md`, `CHARTER.md`, `ROADMAP.md`, and remove `docs/backlog/implement-the-throttle-budget-action.md`

## Verification

- `rustfmt --edition 2024 --check` on touched `.rs` files
- Diff-scoped `cargo clippy -p hiveplane-core -p hiveplane-grpc -p hiveplane-ctrl -p hiveplane-proxy -p hiveplane-operator --all-targets -- -D warnings`
- `just test`
- `cargo test -p hiveplane-grpc`
- `cargo test -p hiveplane-operator --test live_operator_kind --no-run`
- `just chart-test`

## Status

Starting implementation in worktree `/Users/phatblat/.worktrees/dev-_GITHUB-phatblat-hiveplane/feat/implement-the-throttle-budget-action`.
