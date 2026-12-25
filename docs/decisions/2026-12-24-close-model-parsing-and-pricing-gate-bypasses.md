# Close model parsing and pricing gate bypasses

## Issue

This decision extends [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md).

Pre-flight model identification and pricing enforcement in `crates/hiveplane-proxy/src/forward.rs` and `crates/hiveplane-proxy/src/enforcement.rs` can be bypassed in three ways:

1. `parse_model_name` inspects `model` before `modelId` regardless of provider. A `POST /omp/v1/pi/stream` carrying both fields (`{"model":"allowed","modelId":"anthropic/claude-opus-5","context":{...}}`) is checked and metered as `"allowed"`, while `omp auth-gateway` executes `modelId`.
2. `RequestModelFields` derives `serde::Deserialize`, so duplicate top-level JSON keys (for example `{"model":"gpt-4o","model":"unpriced-model","messages":[]}`) or malformed JSON return a `serde_json` error. `parse_model_name` maps every `serde_json` error to `Ok("unknown")`, and `refuse_unpriced` skips `model == "unknown"`. Under `maxCostPerDay` with no `allowedModels`, such a request reaches upstream and bills `$0.00`. Non-empty JSON bodies omitting `messages`, `prompt`, `input`, `contents`, and `context` fall through to `"unknown"` the same way.
3. On the `omp` route, `forward_request` clears `enforcement.allowed_models` whenever `body_bytes.is_empty()` without checking that the HTTP method is `GET`.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- `omp auth-gateway` reads `modelId` from pi-native POST requests and serves model listing on bodyless `GET` requests.
- OpenAI, Anthropic, and Ollama read `model` from the JSON request body; Gemini reads the model from the URL path.
- Bodyless `GET` requests (such as `GET /omp/v1/models` or `GET /openai/v1/models`) carry no model name and must keep working under both allowlists and cost budgets.

## Argument

Dispatching field selection by provider prevents cross-field shadowing between `model` and `modelId`. Rejecting unparseable non-empty JSON bodies with `400` and refusing `"unknown"` models on non-empty requests under a cost budget closes the silent `$0.00` bypass without breaking bodyless `GET` discovery calls. Restricting the `/omp` empty-body allowlist exemption to `GET` ensures non-`GET` calls cannot bypass allowlist checks.

## Architectural Decision

1. `parse_model_name` dispatches by provider: `Provider::OmpGateway` reads only `modelId` (never falling back to or being shadowed by `model`), while the other body-based providers read only `model`.
2. For any non-empty request body on a body-parsed route, a `serde_json` deserialization failure (including duplicate top-level JSON keys) returns `400 InvalidRequest` instead of `Ok("unknown")`.
3. Under `cost_limited`, `refuse_unpriced` rejects non-empty non-`OmpGateway` requests whose resolved model is `"unknown"`, while still permitting bodyless requests (such as `GET /v1/models`).
4. The `/omp` empty-body allowlist exemption applies only when `method == GET && body_bytes.is_empty()`.

## Consequences

- Clients sending invalid JSON or duplicate top-level keys on non-empty requests now receive `400` from the proxy before reaching upstream.
- Under `maxCostPerDay`, non-empty non-omp requests that omit `model` (even on endpoints without `messages`/`prompt`/`input`/`contents`/`context`) are refused with `429` rather than billed at `$0.00`.

## Positions

- **Keep falling back from `model` to `modelId` on all providers. Rejected.** Allows a crafted `/omp` payload to shadow `modelId` with an allowed `model` value.
- **Reject all `"unknown"` requests under `cost_limited`, including empty `GET` requests. Rejected.** Would break bodyless model-listing endpoints.

## References

- [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md) — parent budget enforcement decision.

## Errata

- 2026-12-24: The third Assumptions bullet overstated allowlist handling for non-`/omp` routes; only `/omp` bodyless `GET` requests bypass `allowedModels` (clause 4), while non-`/omp` bodyless requests are exempted from `cost_limited` (clause 3). The decision is unchanged.
