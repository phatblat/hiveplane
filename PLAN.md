# Plan: 2026-12-24-harden-omp-cost-fallback-and-pricing-validation

Decision: [docs/decisions/2026-12-24-harden-omp-cost-fallback-and-pricing-validation.md](docs/decisions/2026-12-24-harden-omp-cost-fallback-and-pricing-validation.md)

## Steps

- [ ] Add shared `ModelPrice` and `parse_price_map` validator in `crates/hiveplane-core/src/pricing.rs`.
- [ ] Update `PriceTable::with_overrides` to use `parse_price_map` and add `Provider::OmpGateway` prefix-stripping cost lookup.
- [ ] Change `PiCost.total` to `Option<f64>` and fall back to `PriceTable` when reported cost is missing, negative, non-finite, or `0.0` with non-zero tokens.
- [ ] Unify microdollar rounding in `crates/hiveplane-proxy/src/forward.rs`.
- [ ] Validate `HIVEPLANE_PROXY_PRICING_JSON` at startup in `crates/hiveplane-operator/src/main.rs` (via a testable helper in `hiveplane-operator`).
- [ ] Add unit tests, update docs, and delete the backlog item.

## Verification

- `just test`, `just chart-test`, `just omp-format-check`, `rustfmt --edition 2024 --check`, and diff-scoped `cargo clippy`.

## Status

Decision accepted; starting implementation.
