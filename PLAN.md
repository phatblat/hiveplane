# Plan: 2026-12-24-make-agent-budgets-hold

Decision: [docs/decisions/2026-12-24-make-agent-budgets-hold.md](docs/decisions/2026-12-24-make-agent-budgets-hold.md)

## Steps

- [ ] Proto: `Handshake.pod_name`, `EnforcementState.cost_limited`.
- [ ] ctrl: snapshots only raise totals; `budget_blocks` from `action`; one stream per (agent, pod); state refresh on a timer and on config change.
- [ ] Operator: `action` in the ctrl payload; `ProxySettings.pricing_json` and `HIVEPLANE_PRICING_JSON`; chart `proxy.pricing`.
- [ ] Proxy stream: pod name in the handshake; `cost_limited` in cached state.
- [ ] Proxy prices: `PriceTable` parsed once, overrides, refreshed `pricing/models.json`; omp reports its own cost; unpriced model refused under a cost budget.
- [ ] Tests, docs, follow-up backlog items, delete the backlog item.

## Verification

- `just test`, `just chart-test`, `just omp-format-check`, clippy and `fmt --check` clean on added lines.
- The live kind suite passes every scenario, including `budget-alert-no-block`.

## Status

Decision accepted; no code written yet.
