# Validate and trim model baseUrl

## Problem

`spec.template.model.baseUrl` has inconsistent handling between admission validation and deployment generation:

1. `validate_agent` (`crates/hiveplane-operator/src/webhook/validate.rs`) trims `baseUrl` when checking that it is non-empty for `provider: omp`, while `build_proxy_env` (`crates/hiveplane-operator/src/controllers/agent.rs`) injects `model.base_url` untrimmed into `<PREFIX>_BASE_URL`. Leading or trailing whitespace passes admission and breaks upstream URL construction in the proxy.
2. `validate_agent` does not check that `baseUrl` is a valid `http://` or `https://` URL for any provider.
3. Setting `baseUrl` on `provider: ollama` or `provider: custom` passes admission and is silently ignored by `provider_env_prefix`.

## Outcome

- Admission validates `spec.template.model.baseUrl` when present: it rejects blank values, invalid schemes (anything other than `http://` or `https://`), and unparseable URLs, and rejects (or explicitly documents) `baseUrl` on providers that ignore it (`ollama`, `custom`).
- `build_proxy_env` trims `baseUrl` before setting `<PREFIX>_BASE_URL` (or admission rejects leading/trailing whitespace, matching `allowedModels`).
- Unit tests in `validate.rs` and `agent_test.rs` cover whitespace, invalid schemes, and ignored providers.

## Notes

- Found during code review of `706c601` and `7c173c2`.
- Relevant files: `crates/hiveplane-operator/src/webhook/validate.rs` and `crates/hiveplane-operator/src/controllers/agent.rs`.
