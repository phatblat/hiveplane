# Fix multi-replica snapshot accounting in ctrl

## Problem

Three edge cases remain in how multi-replica proxies register streams and reconcile usage snapshots with `hiveplane-ctrl`:

1. `BudgetLedger::ingest_snapshot` (`crates/hiveplane-ctrl/src/budget.rs`) raises the agent's aggregate window total to `max(current, snapshot)`. Each replica's `UsageSnapshot` holds only that pod's own usage, so after a ctrl restart with two replicas that each spent 100 tokens, the ledger restores `max(100, 100) = 100` instead of `200`.
2. Near the 1-hour or 24-hour window boundary, if ctrl prunes an old event slightly before a reconnecting proxy prunes its local accumulator, `raise_to` appends `amount - current` stamped with `Instant::now()`, granting expired usage a fresh full window.
3. The proxy identifies its pod in `Handshake.pod_name` from `HOSTNAME`, falling back to `""` (`crates/hiveplane-proxy/src/main.rs`). Outside Kubernetes or if `spec.hostname` is set, two pods can share the same `pod_name` and collide on ctrl's `(agent_id, pod_name)` active-stream lease.

## Outcome

- Reconnecting replicas after a ctrl restart restore the sum of each pod's usage rather than the maximum across pods, without letting a restarted pod zero out usage from other pods.
- Re-ingesting a snapshot from a reconnecting proxy cannot extend the lifetime of usage that is about to expire past its original window.
- The operator injects the pod name explicitly into the proxy environment via the Downward API (`metadata.name`), with `HOSTNAME` only as a fallback.
- Unit tests in `hiveplane-ctrl` cover multi-replica snapshot recovery and window expiry across reconnects, and an operator test verifies the Downward API env var.

## Notes

- Found during code review of the `fix/budgets/enforce-model-allowlists-and-budgets-on-agents` WIP branch.
- Related: `docs/backlog/keep-agent-config-in-ctrl-across-restarts.md` (which tracks persisting `AgentStore` across ctrl restarts; note also that a ctrl restart currently pushes `AgentConfig::default()` to reconnecting `fail_mode: closed` proxies, clearing cached restrictions until the operator reconciles).
- Relevant files: `crates/hiveplane-ctrl/src/budget.rs`, `crates/hiveplane-ctrl/src/stream_service.rs`, `crates/hiveplane-proxy/src/main.rs`, `crates/hiveplane-operator/src/controllers/agent.rs`.
