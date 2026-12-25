# Tighten Gemini path model extraction

## Issue

This decision extends [2026-12-24-connect-agent-proxies-to-ctrl](./2026-12-24-connect-agent-proxies-to-ctrl.md).

On the `gemini` route, `parse_model_name` and `gemini_model_from_path` (`crates/hiveplane-proxy/src/forward.rs`) have two path-parsing edge cases:

1. `path.rsplit_once("models/")` does not require a `/` segment boundary before `models/` (so `v1beta/foo_models/allowed:generateContent` matches), and when a path contains multiple `models/` segments it checks only the last one.
2. Axum's `Path<String>` extractor percent-decodes the path once before `forward_gemini` runs. A double-encoded sequence such as `%252e%252e` or `%252f` arrives in `path` as `%2e%2e` or `%2f`, passes the literal `.` / `..` segment check, and is concatenated directly into `upstream_url`.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- Valid Gemini API paths use ASCII URL path segments (`v1beta/models/<model>:<method>` or `v1/models/<model>:<method>`) and do not require percent-encoded characters or repeated `models` segments.
- `forward_request` concatenates the extracted path directly onto `gemini_base_url` to build `upstream_url`.

## Argument

Matching only an exact `"models"` path segment, rejecting paths with multiple `"models"` segments or an empty model segment after `"models"`, and rejecting `%` in Gemini paths closes both segment-confusion and double-encoding traversal before `upstream_url` is constructed.

## Architectural Decision

1. On the `gemini` route, reject any path containing `%` (in addition to `#`, `?`, `\`, and literal `.` / `..` segments) with `400 InvalidRequest` before building `upstream_url` or extracting the model name.
2. `gemini_model_from_path` splits the path on `/` and matches only an exact `"models"` segment. If more than one `"models"` segment appears, or if the segment immediately after `"models"` is missing or yields an empty model name before `:`, return `400 InvalidRequest`.
3. A path with no `"models"` segment (for example a non-model endpoint) continues to return `Ok(None)` so body fallback / `"unknown"` handling still works.

## Consequences

- Any Gemini request containing percent-encoding (`%`) or repeated `models/` segments is refused with `400` before hitting upstream.
- `foo_models/<x>` is no longer misread as naming model `<x>`.

## Positions

- **Decode percent-escapes iteratively and re-validate. Rejected.** Upstream proxies or servers may differ in how many times they decode; rejecting `%` outright on Gemini paths is simpler and removes ambiguity.
- **Keep `rsplit_once` and only check for a leading `/`. Rejected.** Still leaves repeated `models/` segments ambiguous between proxy allowlist checking and upstream routing.

## References

- [2026-12-24-connect-agent-proxies-to-ctrl](./2026-12-24-connect-agent-proxies-to-ctrl.md) — parent decision introducing Gemini path model extraction.

## Errata

- 2026-12-24: Clause 1 checks `%` on both the raw request URI path (`req.uri().path()`) and the decoded path and also rejects ASCII control characters (`\t`, `\n`, `\r`, etc.) before building `upstream_url` or reading the request body, so single-encoded sequences like `.%09.` cannot bypass dot-segment checks. Clause 2 preserves a trailing `models` segment with no following slash (such as `GET /v1beta/models`) as `Ok(None)` so model listing continues to work, rejecting empty segments after `models/` (`models/`, `models/:generateContent`). The decision is unchanged.
