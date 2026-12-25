# Make agent budgets hold

## Issue

This decision extends [2026-12-24-connect-agent-proxies-to-ctrl](./2026-12-24-connect-agent-proxies-to-ctrl.md).

With the proxy connected to ctrl, an Agent's `budget` still does not hold, for these reasons found by reading the code at that point:

- ctrl blocks traffic whatever the Agent's `action` is, so `action: alert` blocks.
- A refused proxy never gets new state: a refusal sends no metering event, and ctrl checks the Agent's config only before its blocking read, so a spent budget latches until the proxy reconnects.
- A connecting proxy's usage snapshot replaces the agent's totals, so a restarted proxy resets the agent to zero.
- ctrl admits one stream per Agent name, so a second replica is rejected and its usage is never counted.
- The proxy cannot tell that a cost budget is set, and its price table is a 13-entry 2024 list in which an unknown model costs 0, so `maxCostPerDay` does not count current models or omp's `provider/id` names. The table is also re-parsed on every response.

The remaining part of the backlog item [Enforce model allowlists and budgets on agents](../backlog/enforce-model-allowlists-and-budgets-on-agents.md) is this decision.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- omp computes `usage.cost.total` for every model it routes and reports it in its terminal event.
- Prices change more often than the fork is rebuilt, and Agents of one operator share a price list.
- ctrl keeps its ledger in memory, keyed by Agent name; keying it by namespace is separate work.
- Open mode must keep serving when ctrl is unreachable.

## Argument

Enforcement has to be re-evaluated whenever either input changes, which is why ctrl pushes state on a timer and on config changes instead of only after a metering event. Totals are only ever raised by a snapshot so that no proxy restart can reset them. Prices come from the one place that knows them best for each route, and a missing price under a cost budget is refused rather than counted as free.

## Architectural Decision

1. ctrl recomputes each stream's enforcement state and pushes it every 10 s, and at once when the Agent's config changes.
2. A usage snapshot raises the agent's hourly and daily totals to at least the snapshot. It never lowers them.
3. `Handshake` carries the pod name. ctrl admits one stream per (agent, pod), and every stream records into the agent's ledger.
4. `action: alert` never blocks traffic. `pause` and `throttle` block once a budget is spent.
5. Prices:
   - omp route: the cost omp reports in `usage.cost.total`, falling back to the table when that is absent.
   - Other routes: the embedded table, overlaid with `HIVEPLANE_PRICING_JSON`. The chart sets that from `proxy.pricing`, and the operator passes it to every proxy.
   - The table is parsed once at proxy startup, and an invalid override fails startup.
6. With `maxCostPerDay` set, a request on a non-omp route for a model the table cannot price gets 429 `{"error":"model has no price: <model>"}`.

## Consequences

- Changing `proxy.pricing` rolls the operator, which rolls every Agent's Deployment so proxies read the new table.
- Usage is counted per Agent name across namespaces until ctrl keys its ledger by namespace.
- After a ctrl restart enforcement is off until the operator's next push, because the Agent store is in memory.
- The price table is refreshed once in this change and is stale again later; `proxy.pricing` is the remedy between rebuilds.

## Positions

- **A per-Agent `spec.budget.modelPrices`. Rejected.** The same prices would be repeated on every Agent.
- **Count an unpriced model at a default price. Rejected.** It miscounts silently in either direction.
- **ctrl pushes the price table over the stream. Not chosen.** It needs a proto change and a ctrl restart for each price edit.
- **Defer multi-replica budgets. Rejected.** An Agent scaled past one replica would stay unmetered beyond the first pod.

## References

- [2026-12-24-close-model-parsing-and-pricing-gate-bypasses](./2026-12-24-close-model-parsing-and-pricing-gate-bypasses.md) — closes provider-field shadowing, malformed/duplicate JSON bypasses, and non-GET empty-body `/omp` exemptions.
- [2026-12-24-harden-omp-cost-fallback-and-pricing-validation](./2026-12-24-harden-omp-cost-fallback-and-pricing-validation.md) — hardens `PiCost.total`, zero-cost `omp` fallback with prefix stripping, startup validation of `HIVEPLANE_PROXY_PRICING_JSON`, and microdollar rounding.
- [2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl](./2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl.md) — tracks per-pod rolling windows, preserves event age across reconnect snapshots, and injects `HIVEPLANE_POD_NAME` via the Downward API.
- [2026-12-25-key-ctrl-budgets-by-namespace-and-agent](./2026-12-25-key-ctrl-budgets-by-namespace-and-agent.md) — keys `ctrl` configs, budgets, active stream leases, checkpoints, and internal HTTP routes by `(namespace, agent_id)`.
- [2026-12-25-implement-the-throttle-budget-action](./2026-12-25-implement-the-throttle-budget-action.md) — implements `action: throttle` as proxy-side sliding-window request rate limiting (`throttleRequestsPerMinute`, default `1`) while keeping replicas running.
- [2026-12-25-keep-agent-config-in-ctrl-across-restarts](./2026-12-25-keep-agent-config-in-ctrl-across-restarts.md) — persists `AgentStore` configs alongside `BudgetLedger` totals in the `ctrl` checkpoint ConfigMap with write-through flush and startup restore.

## Errata

- 2026-12-24: Extended by [2026-12-24-close-model-parsing-and-pricing-gate-bypasses](./2026-12-24-close-model-parsing-and-pricing-gate-bypasses.md).
- 2026-12-24: Extended by [2026-12-24-harden-omp-cost-fallback-and-pricing-validation](./2026-12-24-harden-omp-cost-fallback-and-pricing-validation.md).
- 2026-12-24: Extended by [2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl](./2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl.md).
- 2026-12-25: Extended by [2026-12-25-key-ctrl-budgets-by-namespace-and-agent](./2026-12-25-key-ctrl-budgets-by-namespace-and-agent.md).
- 2026-12-25: Clause 4 treatment of `action: throttle` superseded by [2026-12-25-implement-the-throttle-budget-action](./2026-12-25-implement-the-throttle-budget-action.md).
- 2026-12-25: Extended by [2026-12-25-keep-agent-config-in-ctrl-across-restarts](./2026-12-25-keep-agent-config-in-ctrl-across-restarts.md).
