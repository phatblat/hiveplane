# Plan: 2026-12-24-validate-and-trim-model-baseurl

Decision: [docs/decisions/2026-12-24-validate-and-trim-model-baseurl.md](docs/decisions/2026-12-24-validate-and-trim-model-baseurl.md)

## Steps

- [ ] Validate `spec.template.model.baseUrl` in `crates/hiveplane-operator/src/webhook/validate.rs` (unsupported providers, blank/whitespace, `http`/`https` scheme + host via `reqwest::Url::parse`).
- [ ] Defensively trim `model.base_url` in `build_proxy_env` in `crates/hiveplane-operator/src/controllers/agent.rs`.
- [ ] Add unit tests in `validate.rs` and `agent_test.rs`.
- [ ] Update docs and delete the backlog item.

## Verification

- `just test`, `rustfmt --edition 2024 --check`, and diff-scoped `cargo clippy`.

## Status

Decision accepted; starting implementation.
