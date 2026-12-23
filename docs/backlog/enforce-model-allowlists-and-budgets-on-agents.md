# Enforce model allowlists and budgets on agents

## Problem

An Agent's `budget` governs nothing. `allowedModels`, `maxTokensPerHour` and `maxCostPerDay` are accepted and validated at admission, and the proxy has the checks (`EnforcementState::check_allowed` in `crates/hiveplane-proxy/src/ctrl_stream_client.rs` refuses a model outside the list and refuses traffic once a budget is spent), but the proxy never learns the Agent's settings, so an agent can call any model, without limit.

- The operator reads one ctrl address, `http://hiveplane-ctrl.<namespace>.svc.cluster.local:8080` (`crates/hiveplane-operator/src/main.rs`), uses it for its own HTTP calls to ctrl, and passes the same value to the proxy as `HIVEPLANE_CTRL_ADDRESS` (`controllers/agent.rs`). The proxy treats that variable as ctrl's gRPC address, and ctrl serves gRPC on 9090 (`crates/hiveplane-ctrl/src/config.rs`). The stream never connects.
- The operator hardcodes the fail mode to `open`, both in the Agent's ctrl registration and in the proxy's `HIVEPLANE_FAIL_MODE`. A proxy that has never heard from ctrl keeps its starting state, an empty allowlist, which allows every model.
- No usage reaches ctrl either, so `status.tokenUsage` stays 0 and nothing could trip a budget even if the checks ran.
- `cost_usd` (`crates/hiveplane-proxy/src/metering/pricing.rs`) prices a model missing from its built-in list at 0, and the list holds 2024 models keyed by bare id. The `omp` route names models as `provider/id`. So `maxCostPerDay` would not count a current model, or any omp model, once the stream works.

## Outcome

- A request for a model outside the Agent's `budget.allowedModels` is refused by the proxy with an error that names the model, on the `openai`, `anthropic`, `gemini` and `omp` routes. An Agent without the field can still call any model.
- An Agent that has used its `maxTokensPerHour` gets no further completions until the window moves, and `status.tokenUsage` shows what it has used.
- `maxCostPerDay` counts the models agents actually call, including the `provider/id` names of the `omp` route. A model with no known price is never silently free under a cost budget.
- What happens when the proxy cannot reach ctrl is a setting, and the choice is visible on the Agent or in the chart's values. With the closed mode, an agent whose proxy has no ctrl connection gets no completions.
- A test fails if the address the operator gives the proxy is not one ctrl serves gRPC on.

## Notes

- The smallest fix for the first three points is a second operator setting for ctrl's gRPC address, defaulting to port 9090 of the same Service, passed to the proxy in place of the HTTP one. The chart's ctrl Service already has a `grpc` port (`deploy/helm/hiveplane/templates/ctrl-service.yaml`).
- Order matters when rolling it out: closed mode before the address is right blocks every request.
- The allowlist compares whole strings. An omp agent's list holds what omp sends, for example `anthropic/claude-sonnet-5`, and the admission check that compares `allowedModels` with a provider's known models (`Provider` in `crates/hiveplane-core/src/types/agent.rs`) has to accept that form for `provider: omp`.
- For the `omp` route the proxy clears the allowlist for omp's bodyless model listing (`forward.rs`), because that request names no model. The budget gate still applies to it.
- Prices change more often than the fork is rebuilt. Whether they stay compiled in, come from the chart, or are set per Agent is this item's design question, along with what an unpriced model does under `maxCostPerDay` (refuse, or count at a configured default).
- None of this has been observed on a cluster; it comes from reading the code at `742bd3b`. The item starts by reproducing it: an Agent with `allowedModels` set, and a request for another model that succeeds.
