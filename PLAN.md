# Plan: 2026-12-24-tighten-gemini-path-model-extraction

Decision: [docs/decisions/2026-12-24-tighten-gemini-path-model-extraction.md](docs/decisions/2026-12-24-tighten-gemini-path-model-extraction.md)

## Steps

- [ ] Reject `%` in Gemini paths in `crates/hiveplane-proxy/src/forward.rs`.
- [ ] Rewrite `gemini_model_from_path` to match only a single exact `"models"` segment and reject repeated/empty model segments.
- [ ] Add unit and integration tests covering `foo_models/...`, repeated `models/`, and double-encoded `%252e%252e` / `%252f` paths.
- [ ] Update docs and delete the backlog item.

## Verification

- `just test`, `just omp-format-check`, `rustfmt --edition 2024 --check`, and `cargo clippy -p hiveplane-proxy --all-targets -- -D warnings`.

## Status

Decision accepted; starting implementation.
