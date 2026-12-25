# Fix multi-replica snapshot accounting in ctrl

## Issue

This decision extends [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md).

Three edge cases remain in how multi-replica proxies identify themselves and reconcile usage snapshots with `hiveplane-ctrl`:

1. `BudgetLedger::ingest_snapshot` (`crates/hiveplane-ctrl/src/budget.rs`) raises the agent's single aggregate window total to `max(current, snapshot)`. Because each replica's `UsageSnapshot` holds only that pod's own usage, two replicas that each spent 100 tokens restore `max(100, 100) = 100` instead of `200` after a ctrl restart.
2. Near the 1-hour or 24-hour window boundary, if ctrl prunes an old event slightly before a reconnecting proxy prunes its local accumulator, `raise_to` appends `amount - current` stamped with `Instant::now()`, extending expired usage for a fresh full window.
3. The proxy reads `Handshake.pod_name` from `HOSTNAME`, falling back to `""` (`crates/hiveplane-proxy/src/main.rs`). Outside Kubernetes or when `spec.hostname` is customized, two pods can share the same `pod_name` and collide on ctrl's `(agent_id, pod_name)` active-stream lease.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- Existing `BudgetLedger` checkpoint export/restore (`export_checkpoint` / `restore_checkpoint`) persists aggregate agent totals without per-pod breakdown and must keep working.
- `UsageSnapshot` uses proto3, so adding optional timestamp fields is wire-compatible with older proxies (defaulting to `0` when omitted).
- The operator sets pod environment variables in `build_proxy_env` (`crates/hiveplane-operator/src/controllers/agent.rs`), where Kubernetes Downward API `fieldRef` (`metadata.name`) is always available on every Pod.

## Argument

Partitioning each Agent's rolling windows by `pod_name` inside `AgentBudget` (plus an unattributed baseline for restored checkpoints) lets each replica's snapshot raise only that replica's own window: two replicas reconnecting after a ctrl restart restore their sum, while a freshly restarted replica sending zero never lowers another replica's totals. Carrying each window's oldest active event timestamp in `UsageSnapshot` lets ctrl backdate any snapshot delta to `now - age` (skipping deltas whose age already meets or exceeds the window), so reconnects cannot stretch expiring usage past its original window. Injecting `HIVEPLANE_POD_NAME` from the Kubernetes Downward API (`metadata.name`) with `HOSTNAME` only as a fallback prevents `pod_name` collisions.

## Architectural Decision

1. **Per-pod rolling windows in `BudgetLedger`.** `AgentBudget` stores a `HashMap<String, PodBudget>` keyed by `pod_name` alongside a `checkpoint_baseline` `PodBudget` used by `restore_checkpoint`. An Agent's hourly token total and daily cost total are the sums across `checkpoint_baseline` and every entry in `pod_windows`.
2. **Pod-scoped recording and snapshot ingestion.** `BudgetLedger::record_for_pod(agent_id, pod_name, tokens, cost)` records into that pod's window, and `BudgetLedger::ingest_snapshot_for_pod(agent_id, pod_name, tokens, cost, token_age, cost_age)` raises only that pod's window so reconnecting replicas restore their sum without letting any pod lower another pod's totals. (Existing `record` and `ingest_snapshot` helpers delegate with `pod_name = ""` for legacy callers.)
3. **Window-age preservation on snapshot ingest.** `UsageSnapshot` in `agent_stream.v1.proto` adds `int64 oldest_token_timestamp_ms = 4;` and `int64 oldest_cost_timestamp_ms = 5;`, populated from the proxy's `UsageAccumulator` oldest retained sample in each window (`0` when empty). When ingesting a snapshot, ctrl computes `age = (snapshot_timestamp_ms - oldest_timestamp_ms).max(0)` when both timestamps are positive, and stamps the raised delta at `now - age` (discarding the delta if `age >= window` and pruning expired events).
4. **Explicit pod name via Downward API.** `build_proxy_env` in `hiveplane-operator` injects `HIVEPLANE_POD_NAME` via `fieldRef: { fieldPath: metadata.name }`. `hiveplane-proxy` reads `HIVEPLANE_POD_NAME` (ignoring blank values) and falls back to `HOSTNAME`.

## Consequences

- Multi-replica agents survive ctrl restarts without undercounting concurrent replicas' spend.
- Reconnecting proxies cannot keep expiring usage alive past its original 1-hour or 24-hour window.
- Every operator-managed proxy pod carries its unique Kubernetes `metadata.name` in `Handshake.pod_name`.

## Positions

- **Sum snapshots directly into one aggregate window on every reconnect. Rejected.** A single replica reconnecting twice would double-count its own usage.
- **Replay individual `MeteringEvent`s instead of `UsageSnapshot`. Not chosen.** Requires unbounded or capped event buffering and protocol redesign; per-pod windows with oldest-event age solve both multi-replica summing and boundary extension with a minimal proto addition.

## References

- [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md) — parent decision introducing snapshot raising and per-pod streams.

## Errata

- 2026-12-24: To prevent double-counting when `ctrl` restores a checkpoint aggregate before surviving pods reconnect, `AgentBudget::ingest_snapshot_for_pod` deducts each pod's newly ingested snapshot delta from `checkpoint_baseline` (saturating at zero). Rolling windows store expiration instants (`now + (window - age)`) rather than creation instants so age preservation works regardless of node uptime, and `UsageAccumulator` records only positive token/cost samples into each respective deque. The decision is unchanged.
