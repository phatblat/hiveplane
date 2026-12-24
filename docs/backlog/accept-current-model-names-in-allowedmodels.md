# Accept current model names in allowedModels

## Problem

Admission compares `spec.budget.allowedModels` with `Provider::known_models` (`crates/hiveplane-core/src/types/agent.rs`), a list written in 2024: `gpt-4o`, `gpt-4o-mini`, `gpt-4-turbo` and `gpt-3.5-turbo` for `openai`, three `claude-3` models for `anthropic`, three Gemini models for `google`, and two Llama models for `ollama`. A model outside the list is rejected, so an Agent cannot allow a model released since, and the list has to be edited and the operator rebuilt for each new one. Only `omp` and `custom` providers skip the check.

## Outcome

- An Agent can put any model name its provider serves in `allowedModels` without a code change.
- A misspelled name is still caught where that is possible, or the item records why admission no longer checks names.
- A test covers a current model name for each provider.

## Notes

- Found while connecting proxies to ctrl; the proxy compares whole strings against whatever the Agent lists, so admission is the only place a current name is refused.
- The same list gives the price table's keys a second source of truth; the table is `crates/hiveplane-proxy/pricing/models.json`.
