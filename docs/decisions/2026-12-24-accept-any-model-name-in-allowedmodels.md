# Accept any model name in allowedModels

## Issue

Admission (`validate_agent` in `crates/hiveplane-operator/src/webhook/validate.rs`) compares every `spec.budget.allowedModels` entry against `Provider::known_models` (`crates/hiveplane-core/src/types/agent.rs`), a static list written in 2024 covering four OpenAI models, three Claude 3 models, three Gemini models, and two Llama models. Any model released since is rejected at admission, forcing a code edit and operator rebuild for every new model. Only `omp` and `custom` skip the check.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- The proxy compares `allowedModels` entries as exact whole strings against whatever model name the request carries; admission is the only component rejecting current model names.
- Model providers release new models and dated snapshots far more frequently than this operator is rebuilt.
- `allowedModels` is a deny-by-default allowlist: a misspelled entry blocks requests to the intended model rather than silently opening access.

## Argument

Maintaining a hardcoded catalog of provider model names in the operator binary guarantees continuous breakage as providers release new models, duplicates model-name knowledge alongside `pricing/models.json`, and is unnecessary for safety because a typo in an allowlist fails closed. Structural validation (rejecting empty entries, whitespace, and control characters) catches malformed manifests without blocking current or future models.

## Architectural Decision

1. Admission (`validate_agent`) no longer checks `spec.budget.allowedModels` entries against a hardcoded per-provider catalog, and `Provider::known_models` is removed from `hiveplane-core`.
2. Admission retains structural validation on every `spec.budget.allowedModels` entry: each entry must be non-empty, must not contain leading, trailing, or embedded whitespace, and must not contain control characters (`char::is_control`).

## Consequences

- Any current or future model name for `openai`, `anthropic`, `google`, `ollama`, `omp`, or `custom` is accepted in `spec.budget.allowedModels` without rebuilding the operator.
- A typo in `allowedModels` is no longer rejected at admission; it fails closed at the proxy (429 `model not allowed`) or at the upstream provider.

## Positions

- **Refresh `Provider::known_models` with 2025/2026 model names. Rejected.** Goes stale on the next provider release and requires rebuilding the operator for every new snapshot or fine-tuned model.
- **Validate against `pricing/models.json` or a prefix list. Rejected.** `pricing/models.json` is optional (and overridable at runtime), Ollama/custom endpoints serve arbitrary model tags, and prefix heuristics break whenever providers rename families (e.g., `o3`, `gpt-5`).
