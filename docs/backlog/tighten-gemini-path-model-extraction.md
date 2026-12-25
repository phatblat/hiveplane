# Tighten Gemini path model extraction

## Problem

On the `gemini` route, `parse_model_name` and `gemini_model_from_path` (`crates/hiveplane-proxy/src/forward.rs`) extract the model name from the request path with two edge cases:

1. `path.rsplit_once("models/")` does not require a `/` segment boundary before `models/` (so a path like `v1beta/foo_models/allowed:generateContent` matches), and when a path contains multiple `models/` segments it checks only the last one.
2. Axum's `Path<String>` extractor percent-decodes the path once before `forward_gemini` runs. A double-encoded sequence such as `%252e%252e` or `%252f` arrives in `path` as `%2e%2e` or `%2f`, passes the literal `.` / `..` segment check, and is concatenated directly into `upstream_url`.

## Outcome

- `gemini_model_from_path` matches only an exact `models` path segment and rejects paths with ambiguous or repeated `models/` segments.
- Gemini path validation rejects percent-encoded traversal and delimiter sequences (or rejects `%` in the model path altogether) before building `upstream_url`.
- Unit tests in `forward.rs` cover `foo_models/...`, repeated `models/` segments, and double-encoded dot/slash sequences (`%252e%252e`, `%252f`).

## Notes

- Found during code review of `7583c2f` (`origin/main`).
- Relevant code: `crates/hiveplane-proxy/src/forward.rs` (`parse_model_name`, `gemini_model_from_path`, and `upstream_url` construction in `forward_request`).
