# Plan: 2026-12-24-accept-any-model-name-in-allowedmodels

Decision: [docs/decisions/2026-12-24-accept-any-model-name-in-allowedmodels.md](docs/decisions/2026-12-24-accept-any-model-name-in-allowedmodels.md)

## Steps

- [ ] Remove `Provider::known_models` from `crates/hiveplane-core/src/types/agent.rs`.
- [ ] Remove the hardcoded catalog check from `validate_agent` in `crates/hiveplane-operator/src/webhook/validate.rs` and add control-character rejection.
- [ ] Update and add unit tests covering current model names for every provider plus empty/whitespace/control-char rejection.
- [ ] Update docs and delete the backlog item.

## Verification

- `just test`, `rustfmt --edition 2024 --check`, and `cargo clippy -p hiveplane-core --all-targets -- -D warnings`.

## Status

Decision accepted; starting implementation.
