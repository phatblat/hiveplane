# Harden omp cost fallback and pricing validation

## Problem

Four gaps remain in cost extraction and price-table configuration:

1. In `crates/hiveplane-proxy/src/metering/extract.rs`, `PiCost.total` has `#[serde(default)]` as a plain `f64`, so a response with `"cost": {}` yields `reported_cost_usd = Some(0.0)` instead of `None`, suppressing fallback to `PriceTable`.
2. When `omp` does not know a model's price, it emits `"cost": {"total": 0}` alongside non-zero tokens (as seen in `crates/hiveplane-proxy/tests/fixtures/pi-native-stream.sse`). Because `/omp` is exempt from `refuse_unpriced`, an unpriced model under `maxCostPerDay` bills `$0.00`. In addition, `pricing/models.json` keys are bare model names (`claude-sonnet-5`) whereas `omp` `modelId` values carry a `provider/` prefix (`anthropic/claude-sonnet-5`), so any price-table fallback on `/omp` misses unless the prefix is stripped.
3. The operator (`crates/hiveplane-operator/src/main.rs`) forwards `HIVEPLANE_PROXY_PRICING_JSON` to every Agent Deployment without validating it. A syntax error or invalid schema in `values.yaml` lets the operator start, rolls all Agent Deployments, and crash-loops every proxy sidecar. `PriceTable::with_overrides` also accepts negative or non-finite prices.
4. Prometheus `cost_microdollars_total` in `crates/hiveplane-proxy/src/forward.rs` truncates `(usage.cost_usd * 1_000_000.0) as u64`, whereas `usd_to_microdollars` rounds `.round() as i64` for ctrl.

## Outcome

- `PiCost.total` is `Option<f64>` so a missing `total` falls back to `PriceTable`.
- Decide and implement how `/omp` handles zero reported cost with non-zero tokens (for example, fall back to `PriceTable` after stripping the `provider/` prefix, and/or log and count unpriced omp responses).
- The operator validates `HIVEPLANE_PROXY_PRICING_JSON` at startup and refuses to boot on invalid input, and `PriceTable::with_overrides` rejects negative or non-finite prices.
- Proxy metrics and ctrl metering use the same rounding helper for microdollars.
- Unit tests cover missing `cost.total`, prefixed omp model fallback, negative/NaN price overrides, and operator startup rejection of malformed pricing JSON.

## Notes

- Found during code review of the `fix/budgets/enforce-model-allowlists-and-budgets-on-agents` WIP branch.
- Relevant files: `crates/hiveplane-proxy/src/metering/extract.rs`, `crates/hiveplane-proxy/src/metering/pricing.rs`, `crates/hiveplane-proxy/src/forward.rs`, `crates/hiveplane-operator/src/main.rs`.
