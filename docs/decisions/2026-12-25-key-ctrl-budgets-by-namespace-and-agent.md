# Key ctrl budgets by namespace and agent

## Issue

This decision extends [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md).

`hiveplane-ctrl` keys its usage ledger (`BudgetLedger`), its Agent configs (`AgentStore`), its active stream leases (`ActiveAgentStreamRegistry`), its durable checkpoint entries (`BudgetCheckpointEntry`), and its internal HTTP endpoints by the Agent's bare name alone. Two Agents with the same name in different Kubernetes namespaces therefore share one budget, one allowlist, and one rolling usage total: the second Agent's configuration overwrites the first, their usage sums together, and pods with identical names in different namespaces collide on the active-stream lease. A proxy's gRPC `Handshake` already carries `namespace`, and `WorkloadIdentityVerifier` already validates `(namespace, agent_id)`, but `ctrl` discards `namespace` afterward.

**Gaps found and revised:**

- The motivating backlog notes cited `/v1/agents/{id}/config` and `/usage`; actual `ctrl` routes are `/internal/agents/{agent_id}/config` and `/internal/agents/{agent_id}/usage` (`crates/hiveplane-ctrl/src/http_handler.rs` and `crates/hiveplane-operator/src/ctrl_client.rs`).
- `BudgetCheckpointEntry` (`crates/hiveplane-ctrl/src/budget.rs`) and `KubernetesCheckpointStore` (`crates/hiveplane-ctrl/src/checkpoint.rs`) also key persisted usage by bare `agent_id` and must include `namespace`.
- `AgentStatus.tokenUsage` lives on the namespaced `Agent` resource itself; the operator defect is `reconcile_inner` (`crates/hiveplane-operator/src/controllers/agent.rs`) calling `ctrl_client.get_agent_usage(&name)` and `ctrl_client.push_agent_config(&name, ...)` without `&namespace`.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- `hiveplane-operator` and `hiveplane-ctrl` are deployed together from the same Helm chart version and are the only callers of `/internal/agents/...`.
- Every `Agent` is namespaced in Kubernetes, and `hiveplane-proxy` already requires both `HIVEPLANE_AGENT_NAME` and `HIVEPLANE_NAMESPACE` before spawning the `ctrl` stream client.
- Existing `hiveplane-ctrl-budget-checkpoint` ConfigMaps may contain legacy JSON entries without a `namespace` field and must still deserialize cleanly on upgrade.

## Argument

Using a typed `AgentKey { namespace, agent_id }` across `AgentStore`, `BudgetLedger`, `ActiveAgentStreamRegistry`, and `BudgetCheckpointEntry` eliminates delimiter collisions and makes missing-namespace bugs impossible at compile time. Mirroring `hiveplane-api`'s `/v1/agents/{namespace}/{name}/...` path shape with `/internal/agents/{namespace}/{agent_id}/config` and `/internal/agents/{namespace}/{agent_id}/usage` keeps the internal HTTP surface consistent and self-describing. Validating non-blank `namespace` and `agent_id` at both HTTP and gRPC boundaries prevents unnamespaced entries from silently polluting shared state.

## Architectural Decision

1. **Typed namespaced key (`AgentKey`).** Introduce `AgentKey { pub namespace: String, pub agent_id: String }` in `hiveplane-ctrl`, implementing `Eq`, `Hash`, `Ord`, `Clone`, `Debug`, `Display` (`{namespace}/{agent_id}`), `Serialize`, and `Deserialize`. `AgentStore` and `BudgetLedger` key all maps by `AgentKey`.
2. **Namespaced stream leases and handshake validation.** `ActiveAgentStreamRegistry` keys active leases by `(AgentKey, pod_name)`. `AgentStreamServiceImpl` validates that `Handshake.namespace` and `Handshake.agent_id` are non-empty (after trimming) and rejects blank values with `Status::invalid_argument`, then looks up configs and records metering/snapshots under `AgentKey`.
3. **Namespaced `ctrl` HTTP routes.** Replace `/internal/agents/{agent_id}/config` and `/internal/agents/{agent_id}/usage` with:
   - `POST /internal/agents/{namespace}/{agent_id}/config`
   - `GET /internal/agents/{namespace}/{agent_id}/usage`
   Reject blank `namespace` or `agent_id` path segments with `400 Bad Request`.
4. **Operator `CtrlClient` and controller wiring.** `CtrlClient::push_agent_config` and `CtrlClient::get_agent_usage` take `(namespace: &str, agent_id: &str)`, validate that neither is blank or contains `/`, and call the namespaced routes. `reconcile_inner` passes `(&namespace, &name)` for both usage reads and config pushes.
5. **Namespaced checkpoint entries.** Add `#[serde(default)] pub namespace: String` to `BudgetCheckpointEntry`, sort exported entries by `(namespace, agent_id)`, and deserialize legacy entries missing `namespace` as `namespace = ""` so upgrades do not fail on pre-existing ConfigMaps.

## Consequences

- Two Agents with the same name in different namespaces maintain isolated configs, allowlists, budgets, active stream leases, and usage ledgers.
- Operator and `ctrl` must be upgraded together because the internal HTTP route shape gains `{namespace}`.
- Legacy unnamespaced checkpoint entries left by an earlier `ctrl` version are safely deserialized under `namespace = ""` and naturally age out without interfering with namespaced agents.

## Positions

- **Concatenated `"<namespace>/<agent_id>"` string keys everywhere. Rejected.** Easy to pass a bare `agent_id` by mistake and vulnerable to delimiter ambiguity; a typed `AgentKey` catches mismatches at compile time.
- **Keep legacy bare-name HTTP routes as aliases alongside namespaced routes. Rejected.** Only the co-deployed operator calls `/internal/agents/...`, and keeping unnamespaced aliases would preserve the exact collision hazard this change removes.

## References

- [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md) — parent decision noting bare-name keying as a temporary constraint.
