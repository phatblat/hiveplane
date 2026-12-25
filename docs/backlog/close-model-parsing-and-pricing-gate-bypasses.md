# Close model parsing and pricing gate bypasses

## Problem

Model identification and pre-flight enforcement in `crates/hiveplane-proxy/src/forward.rs` and `crates/hiveplane-proxy/src/enforcement.rs` can be bypassed in three ways:

1. `parse_model_name` inspects `request.model` before `request.model_id` regardless of provider. A `POST /omp/v1/pi/stream` carrying both fields — `{"model":"allowed","modelId":"anthropic/claude-opus-5","context":{...}}` — is checked against `allowed_models` and metered as `"allowed"`, while `omp auth-gateway` executes `modelId`.
2. `RequestModelFields` derives `serde::Deserialize`, so duplicate top-level JSON keys (such as `{"model":"gpt-4o","model":"unpriced-model","messages":[]}`) return a deserialization error. `parse_model_name` maps every `serde_json` error to `Ok("unknown")`, and `refuse_unpriced` skips `model == "unknown"`. When `allowed_models` is empty and `maxCostPerDay` is set, the request passes through, the upstream parses the duplicate key, and the proxy meters its cost as `$0.00`. Generation endpoints whose JSON body omits `messages`, `prompt`, `input`, `contents`, and `context` fall through to `"unknown"` the same way.
3. On the `omp` route, `forward_request` clears `enforcement.allowed_models` whenever `body_bytes.is_empty()` without checking that the request is a `GET` (or targets the model-listing endpoint).

## Outcome

- `parse_model_name` dispatches by provider: `Provider::OmpGateway` reads `modelId` (never letting `model` shadow it), and the other body-based providers read `model`.
- A non-empty request body that fails JSON parsing (including duplicate top-level keys) is rejected with `400` rather than silently treated as `"unknown"`.
- Under `cost_limited`, `refuse_unpriced` does not allow non-empty requests with model `"unknown"` to bypass the pricing gate.
- The bodyless `/omp` allowlist exemption applies only to `GET` requests (or model-listing paths).
- Unit and proxy integration tests cover `model` + `modelId` shadowing on `/omp`, duplicate `model` keys under a cost budget, and non-`GET` empty requests to `/omp`.

## Notes

- Found during code review of `7c173c2` and the `fix/budgets/enforce-model-allowlists-and-budgets-on-agents` WIP branch.
- Relevant files: `crates/hiveplane-proxy/src/forward.rs` (`forward_request`, `parse_model_name`, `RequestModelFields`) and `crates/hiveplane-proxy/src/enforcement.rs` (`refuse_unpriced`).
