# Validate and trim model baseUrl

## Issue

`spec.template.model.baseUrl` is handled inconsistently between admission (`crates/hiveplane-operator/src/webhook/validate.rs`) and Deployment generation (`crates/hiveplane-operator/src/controllers/agent.rs`):

1. `validate_agent` trims `baseUrl` when checking that it is non-empty for `provider: omp`, while `build_proxy_env` injects `model.base_url` untrimmed into `<PREFIX>_BASE_URL`. Leading or trailing whitespace passes admission and breaks upstream URL construction in the proxy.
2. `validate_agent` does not check that `baseUrl` is a valid `http://` or `https://` URL for any provider.
3. Setting `baseUrl` on `provider: ollama` or `provider: custom` passes admission and is silently ignored because `provider_env_prefix` returns `None` for those providers.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- `hiveplane-operator` already depends on `reqwest`, which re-exports `reqwest::Url` for strict URL parsing with zero new crate dependencies.
- `provider_env_prefix` maps `openai`, `anthropic`, `google`, and `omp` to `<PREFIX>_BASE_URL` env vars and returns `None` for `ollama` and `custom`.
- Rejecting leading/trailing/embedded whitespace at admission matches the existing `spec.budget.allowedModels` convention.

## Argument

Validating `spec.template.model.baseUrl` at admission for supported providers, scheme (`http` or `https`), non-empty host, and absence of whitespace catches broken manifests immediately rather than letting pods fail at runtime. Also trimming `baseUrl` defensively in `build_proxy_env` protects existing or webhook-bypassed Agent resources.

## Architectural Decision

1. When `spec.template.model.baseUrl` is set, `validate_agent` rejects:
   - `provider: ollama` and `provider: custom` (providers whose `baseUrl` is not forwarded to the proxy);
   - empty or blank values, or values containing leading, trailing, or embedded whitespace;
   - strings that fail `reqwest::Url::parse`, use any scheme other than `http` or `https`, or lack a host.
2. `build_proxy_env` defensively trims `model.base_url` and emits `<PREFIX>_BASE_URL` only when the trimmed value is non-empty.

## Consequences

- Invalid or unsupported `baseUrl` configurations fail admission with a clear field-level message instead of silently doing nothing or breaking upstream URL construction in the proxy.
- Existing resources that somehow carry padded whitespace still produce a trimmed `<PREFIX>_BASE_URL` env var.

## Positions

- **Silently trim whitespace at admission instead of rejecting it. Rejected.** Admission is a validating webhook (not mutating), so silently accepting whitespace would disagree with the stored manifest; rejecting whitespace matches `allowedModels`.
- **Accept `baseUrl` on `ollama` and `custom` and document it as ignored. Rejected.** Silently ignoring user-supplied routing configuration violates fail-loud configuration discipline.

## References

- [2026-12-24-accept-any-model-name-in-allowedmodels](./2026-12-24-accept-any-model-name-in-allowedmodels.md) — sibling admission validation decision.

## Errata

- 2026-12-24: `build_deployment` invokes `validate_agent` before calling `build_proxy_env`, so pre-existing padded Agents fail reconciliation until fixed; `build_proxy_env` trimming acts as helper-level defense-in-depth. Validation also rejects URLs carrying query strings or fragments, which would otherwise corrupt proxy `upstream_url` concatenation. The decision is unchanged.
