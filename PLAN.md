# Plan: 2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl

Decision: [docs/decisions/2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl.md](docs/decisions/2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl.md)

## Steps

- [ ] Add `oldest_token_timestamp_ms` and `oldest_cost_timestamp_ms` fields to `UsageSnapshot` in `crates/hiveplane-grpc/proto/agent_stream.v1.proto`.
- [ ] Partition `AgentBudget` by `pod_name` plus `checkpoint_baseline` in `crates/hiveplane-ctrl/src/budget.rs` with age-preserving `raise_to_with_age`.
- [ ] Pass `pod_name` and snapshot ages from `crates/hiveplane-ctrl/src/stream_service.rs` into `BudgetLedger`.
- [ ] Populate oldest timestamps in `UsageAccumulator::snapshot` and prefer `HIVEPLANE_POD_NAME` over `HOSTNAME` in `hiveplane-proxy`.
- [ ] Inject `HIVEPLANE_POD_NAME` via Downward API (`metadata.name`) in `crates/hiveplane-operator/src/controllers/agent.rs`.
- [ ] Add unit tests across grpc, ctrl, proxy, and operator, update docs, and delete the backlog item.

## Verification

- `just test`, `just chart-test`, `rustfmt --edition 2024 --check`, and diff-scoped `cargo clippy`.

## Status

Decision accepted; starting implementation.
