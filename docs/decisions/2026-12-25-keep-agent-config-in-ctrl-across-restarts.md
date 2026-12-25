# Keep agent config in ctrl across restarts

## Issue

This decision extends [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md).

`hiveplane-ctrl` stores each Agent's allowlist, budget limits, budget action, throttle rate, safety mode, and fail mode only in an in-memory `AgentStore`. After a `ctrl` restart `AgentStore` starts empty, so proxies reconnecting over gRPC receive `AgentConfig::default()` (empty allowlist, no budget limits) and serve traffic unrestricted until the operator next pushes each Agent's config.

**Gaps found and revised:**

- The motivating backlog item claimed that `ctrl`'s usage ledger is also in-memory only and forgotten on a mid-hour restart. In code, `crates/hiveplane-ctrl/src/checkpoint.rs` and `crates/hiveplane-ctrl/src/main.rs` already persist and restore `BudgetLedger` usage in the `hiveplane-ctrl-budget-checkpoint` ConfigMap (`ctrl.checkpoint.enabled: true` by default and mandatory in `profile=production`). Only `AgentStore` configs are lost across restarts.
- The operator already requeues every Agent every `30s` (`AGENT_RECONCILE_INTERVAL`) and pushes config on each reconcile, so the unprotected window after a `ctrl` restart is up to 30 seconds (or indefinite if the operator is simultaneously unavailable), while proxies reconnect with a 2-second initial backoff and immediately receive empty defaults.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- `hiveplane-ctrl` already holds least-privilege RBAC (`hiveplane-ctrl-checkpoint` Role) granting `get` and `patch` on the single named ConfigMap `hiveplane-ctrl-budget-checkpoint` in `.Release.Namespace`, and has zero RBAC on tenant namespaces or `Agent` CRDs.
- `AgentStore` holds non-secret policy only (allowlists, numeric budget limits, action, throttle RPM, safety mode, fail mode); provider API keys and shared tokens never enter `AgentStore`.
- Existing `hiveplane-ctrl-budget-checkpoint` ConfigMaps contain `{"entries":[...]}` without a `configs` field and must deserialize cleanly on upgrade.
- `deploy/helm/hiveplane/templates/ctrl-checkpoint-configmap.yaml` preserves the `budget-checkpoint.json` key across `helm upgrade` via Helm's `lookup`.

## Argument

Persisting `AgentStore` configs inside the existing `budget-checkpoint.json` document of `hiveplane-ctrl-budget-checkpoint` (with write-through flush on config upsert and restore before listening on gRPC/HTTP) eliminates the post-restart enforcement gap completely, survives simultaneous `ctrl` and operator restarts, requires zero new Kubernetes RBAC, and preserves the Helm chart's strict tenant-isolation invariants. The operator's existing 30-second reconcile push remains in place as self-healing reconciliation.

## Architectural Decision

1. **Unified checkpoint document.** Extend the JSON document stored in `budget-checkpoint.json` (`CtrlCheckpointDocument`) with `#[serde(default)] configs: Vec<AgentConfigCheckpointEntry>`, where each entry stores `{ namespace, agentId, ...AgentConfig }` in `camelCase`. Existing ConfigMaps containing only `{"entries":[...]}` deserialize cleanly with `configs: []`. `AgentStore` gains `export_checkpoint()` (sorted deterministically by `AgentKey`) and `restore_checkpoint(entries)` (inserting configs and notifying any subscribers).
2. **Backend abstraction and serialized flushing (`CheckpointManager`).** Define an async `CheckpointBackend` trait (`load` / `save`) implemented by `KubernetesCheckpointStore` and an in-memory `MemoryCheckpointBackend` for tests. Wrap the backend, `Arc<AgentStore>`, and `Arc<BudgetLedger>` in `CheckpointManager` with a `tokio::sync::Mutex<()>` write lock so concurrent HTTP config upserts and the 30-second periodic usage flush never overwrite newer state with older snapshots.
3. **Startup restore before serving.** `hiveplane-ctrl` calls `checkpoint.restore_all().await?` (restoring both `BudgetLedger` and `AgentStore`) before binding/serving gRPC and HTTP listeners, so the very first reconnecting proxy receives its persisted allowlist, budget limits, and budget action immediately.
4. **Write-through flush on config upsert.** `POST /internal/agents/{namespace}/{agent_id}/config` upserts into `AgentStore` and immediately awaits `checkpoint.flush()` when checkpointing is configured. If the checkpoint backend returns a transient error, `ctrl` logs a warning and still returns `200 OK` (preserving immediate in-memory enforcement while the 30-second periodic flush retries).
5. **Zero new RBAC.** Reuses `hiveplane-ctrl-checkpoint` (`get`, `patch` on `hiveplane-ctrl-budget-checkpoint`) without adding any `Agent` CRD or tenant-namespace permissions to `ctrl`.

## Consequences

- Reconnecting proxies immediately enforce allowlists, token/cost budgets, and `pause`/`throttle`/`alert` actions after a `ctrl` restart even if the operator has not reconciled yet or is temporarily down.
- When `ctrl.checkpoint.enabled` is disabled in local development, `ctrl` still operates cleanly in memory and falls back to the operator's 30-second reconcile push.
- Integration tests can exercise a real `ctrl` stop-and-restart lifecycle against `MemoryCheckpointBackend` without needing a Kubernetes cluster.

## Positions

- **Have `ctrl` list/watch `Agent` CRDs from the Kubernetes API on startup. Rejected.** Breaks the Helm chart's least-privilege boundary (`ctrl` currently has zero tenant-namespace RBAC and zero `agents` CR access) and duplicates operator config resolution (such as `defaultFailMode`).
- **Keep `ctrl` purely in-memory and have the operator poll for `ctrl` restarts or push more frequently. Rejected.** Still leaves an unprotected window between `ctrl` boot and the operator's next push, and fails entirely if the operator is unavailable during a `ctrl` restart.

## References

- [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md) — parent decision noting in-memory `AgentStore` loss across restarts.
- [2026-12-25-key-ctrl-budgets-by-namespace-and-agent](./2026-12-25-key-ctrl-budgets-by-namespace-and-agent.md) — namespaced `AgentKey` persisted in checkpoint config entries.
- [2026-12-25-implement-the-throttle-budget-action](./2026-12-25-implement-the-throttle-budget-action.md) — `CtrlBudgetAction` and `throttle_requests_per_minute` fields persisted in `AgentConfig`.
