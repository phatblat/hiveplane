# Plan: 2026-12-24-close-model-parsing-and-pricing-gate-bypasses

Decision: [docs/decisions/2026-12-24-close-model-parsing-and-pricing-gate-bypasses.md](docs/decisions/2026-12-24-close-model-parsing-and-pricing-gate-bypasses.md)

## Steps

- [ ] Dispatch `parse_model_name` by provider (`Provider::OmpGateway` reads `modelId`, others read `model`).
- [ ] Reject non-empty body JSON parse errors (including duplicate top-level keys) with `400 InvalidRequest`.
- [ ] Gate `/omp` empty-body allowlist exemption on `method == GET && body_bytes.is_empty()`.
- [ ] Update `refuse_unpriced` so non-empty requests with `model == "unknown"` cannot bypass `cost_limited`.
- [ ] Add unit and proxy integration tests, update docs, and delete the backlog item.

## Verification

- `just test`, `just omp-format-check`, `rustfmt --edition 2024 --check`, and `cargo clippy -p hiveplane-proxy --all-targets -- -D warnings`.

## Status

Decision accepted; starting implementation.
