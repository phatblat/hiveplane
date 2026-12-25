# Harden omp cost fallback and pricing validation

## Issue

This decision extends [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md).

Four gaps remain in cost extraction and price-table validation:

1. `PiCost.total` in `crates/hiveplane-proxy/src/metering/extract.rs` is `#[serde(default)] total: f64`, so a response with `"cost": {}` produces `reported_cost_usd = Some(0.0)` instead of `None`, suppressing fallback to `PriceTable`.
2. When `omp` does not know a model's price, it emits `"cost": {"total": 0}` alongside non-zero tokens (for example in `crates/hiveplane-proxy/tests/fixtures/pi-native-stream.sse`). Additionally, `pricing/models.json` keys are bare model names while `omp` `modelId` carries a `provider/` prefix (`anthropic/claude-sonnet-4-6`), so falling back to `PriceTable` misses unless the `provider/` prefix is stripped.
3. The operator (`crates/hiveplane-operator/src/main.rs`) forwards `HIVEPLANE_PROXY_PRICING_JSON` to every Agent Deployment without validating it, so a syntax or schema error in `values.yaml` lets the operator boot, rolls every Agent Deployment, and crash-loops every proxy. `PriceTable::with_overrides` also accepts negative or non-finite (`NaN`/`Infinity`) prices.
4. Prometheus `cost_microdollars_total` in `crates/hiveplane-proxy/src/forward.rs` truncates `(usage.cost_usd * 1_000_000.0) as u64`, whereas `usd_to_microdollars` rounds `.round() as i64` for ctrl.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- `hiveplane-operator` and `hiveplane-proxy` both depend on `hiveplane-core` (which already depends on `serde` and `serde_json`); `hiveplane-operator` does not depend on `hiveplane-proxy`.
- Exact-name lookup must remain strict on non-`omp` routes so a provider-prefixed model name cannot unexpectedly match a bare key under `refuse_unpriced`.
- `omp` may emit `cost.total == 0` either for a genuinely zero-token call or for an unpriced model with non-zero tokens.

## Argument

Placing `ModelPrice` and `parse_price_map` in `hiveplane-core::pricing` gives both the operator and the proxy one exact schema and non-negative/finite validation rule so malformed `proxy.pricing` fails operator startup before rolling any Agent Deployment. Treating missing, negative, non-finite, or zero-with-nonzero-tokens `omp` reported costs as absent and falling back to `PriceTable` (checking exact `modelId` first, then stripping the leading `provider/` prefix) ensures unpriced `omp` models still meter against the price table when known and log a warning when unknown. Unifying microdollar conversion on a single rounding helper keeps Prometheus metrics and ctrl accounting consistent.

## Architectural Decision

1. `PiCost.total` is `Option<f64>`. Any `reported_cost_usd` that is `None`, non-finite, negative, or `0.0` alongside `input_tokens + output_tokens > 0` falls back to `PriceTable`.
2. On `Provider::OmpGateway`, `PriceTable` fallback looks up the exact `modelId` first and, if absent and the name contains `/`, retries with the suffix after the first `/` (bare model name). Non-`omp` routes keep exact-key lookup only. When neither matches, `PriceTable` logs its missing-model warning and returns `0.0`.
3. `hiveplane-core::pricing` defines `ModelPrice` and `parse_price_map(&str)`, rejecting invalid JSON, blank model keys, and negative or non-finite (`NaN`/`Infinity`) `input_per_million` or `output_per_million`. Both `PriceTable::with_overrides` and `hiveplane-operator` startup (`HIVEPLANE_PROXY_PRICING_JSON`) validate via `parse_price_map` and fail startup on error (including non-UTF-8 env vars).
4. `crates/hiveplane-proxy/src/forward.rs` uses a single rounding helper (`usd_to_microdollars`, returning `0` for non-finite or `<= 0.0` values and rounding with `.round()`) for both Prometheus `cost_microdollars_total` and ctrl `MeteringEvent.cost_microdollars`.

## Consequences

- Invalid `proxy.pricing` values in Helm fail the operator pod immediately instead of rolling and crash-looping every Agent Deployment.
- `omp` calls for models whose prices are known in `pricing/models.json` or `proxy.pricing` are metered accurately even if `omp` reports `"cost": {}` or `"cost": {"total": 0}`.
- Prometheus `cost_microdollars_total` and ctrl's `BudgetLedger` record identical microdollar figures for every metered call.

## Positions

- **Duplicate JSON validation logic inside `hiveplane-operator` instead of `hiveplane-core`. Rejected.** Risk of schema drift between operator startup validation and proxy parsing.
- **Strip `provider/` prefixes on all routes in `PriceTable::has_model`. Rejected.** Could loosen exact-name `refuse_unpriced` enforcement on non-`omp` routes.
