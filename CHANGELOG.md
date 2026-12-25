# Changelog

All notable changes this fork makes to [selmant/hiveplane](https://github.com/selmant/hiveplane) will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/2.0.0/). The fork has no releases: consumers pin a commit.

## [Unreleased]

### Added

- `provider: omp` on an Agent's model. The proxy sidecar forwards omp's pi-native transport to an `omp auth-gateway` named by `baseUrl`, authenticating with the client token in `secretRef`.
- `spec.template.model.baseUrl`, an upstream base URL for the `openai`, `anthropic` and `google` providers.
- `hiveplane_proxy_usage_unreadable_total`, which counts successful omp gateway responses the proxy could not meter.
- `just omp-format-check`, which checks an omp version against the proxy's reading of the pi-native format.
- `spec.budget.failMode` on an Agent, the chart value `ctrl.defaultFailMode`, and the operator setting `HIVEPLANE_CTRL_GRPC_ADDRESS`.
- `just chart-test`, which checks the chart renders the invariants the fork relies on.
- The chart value `proxy.pricing`, which adds or overrides model prices in every proxy (`HIVEPLANE_PRICING_JSON`).
- `spec.budget.throttleRequestsPerMinute` on an Agent (optional, minimum `1`, default `1`), configuring the proxy-side request rate limit enforced while an Agent with `action: throttle` is over budget (`2026-12-25-implement-the-throttle-budget-action`).
- `OMP_PROXY_URL` (`http://localhost:9099/omp`) injected into agent containers, Helm value `sandbox.apiServerEndpoints` (`HIVEPLANE_APISERVER_EGRESS_TARGETS`) + `KUBERNETES_SERVICE_HOST:PORT` TCP egress rules in sandbox `NetworkPolicy` resources, and the reference long-running `omp` agent runner in `examples/omp-agent/` (`2026-12-24-run-shared-omp-auth-gateway-and-broker`).

### Changed

- The proxy accepts request bodies up to 128 MiB (was 10 MiB) and answers 413 above that.
- Model prices are refreshed and parsed once at proxy startup. `HIVEPLANE_PRICING_PATH` is replaced by `HIVEPLANE_PRICING_JSON`, and omp's cost comes from omp's own `usage.cost.total`. With `maxCostPerDay` set, a model without a price is refused with 429 instead of counted as free.
- The operator's tenant Role grants pods `delete`, and admission rejects a `spec.timeout` the operator cannot read (it was ignored).
- Admission no longer restricts `spec.budget.allowedModels` to a hardcoded 2024 provider catalog; any non-empty model name without whitespace or control characters is accepted (`2026-12-24-accept-any-model-name-in-allowedmodels`).
- Admission now validates `spec.template.model.baseUrl` (requiring a valid `http://` or `https://` URL with a host, rejecting whitespace, control characters, and unsupported providers `ollama`/`custom`), and Deployment generation trims `baseUrl` defensively (`2026-12-24-validate-and-trim-model-baseurl`).
- `spec.budget.action: throttle` now keeps Agent replicas running and enforces a proxy-side 60-second sliding-window request rate limit (`429 Too Many Requests` with `Retry-After`) instead of scaling to zero and blocking all traffic like `pause` (`2026-12-25-implement-the-throttle-budget-action`).

### Fixed

- An Agent's `secretRef` now reaches the proxy sidecar as the provider's API key. Before, no cloud provider route was registered in an operator-managed pod.
- A task that times out no longer leaves its pod busy. The operator deletes the pod and the Deployment replaces it, so the Agent takes the next task and the timed-out task's retry runs.
- The proxy sidecar now connects to ctrl. The operator gave it ctrl's HTTP URL where it needs the gRPC one, so an Agent's allowlist and budget never reached it.
- Closed mode refuses requests from a proxy that has never connected to ctrl, and after a 30 s grace once a connection drops. It did neither during the first minute of an outage.
- A proxy reconnecting to ctrl after an hour presents a fresh workload token (the file was read once at startup).
- The `gemini` route checks the model in the URL path against the allowlist. Requests without a `model` in the body failed with 400 before.
- ctrl's NetworkPolicy admits agent pods from every watched namespace, not only its own.
- `action: alert` no longer blocks traffic.
- A restarted proxy no longer resets an Agent's usage, and every replica of an Agent is metered, not only the first.
- An Agent refused for a spent budget resumes when the window moves, without the proxy reconnecting.
- Model parsing and the cost-budget pricing gate can no longer be bypassed via `model`/`modelId` cross-field shadowing on `/omp`, duplicate or malformed JSON keys on non-empty bodies, non-empty requests without a model under `maxCostPerDay`, or non-`GET` empty requests on `/omp` (`2026-12-24-close-model-parsing-and-pricing-gate-bypasses`).
- Gemini path model extraction now matches only a single exact `models` segment and rejects `%` (blocking double-encoded traversal/delimiter sequences), repeated `models` segments, and empty model segments with 400 (`2026-12-24-tighten-gemini-path-model-extraction`).
- `omp` cost extraction now falls back to `PriceTable` (stripping the `provider/` prefix) when `cost.total` is absent, negative, non-finite, or `0` with non-zero tokens; both the operator (`HIVEPLANE_PROXY_PRICING_JSON`) and proxy reject malformed, blank-key, negative, or non-finite pricing overrides at startup; and Prometheus `cost_microdollars_total` uses the same rounding helper as ctrl metering (`2026-12-24-harden-omp-cost-fallback-and-pricing-validation`).
- Multi-replica usage snapshots in `hiveplane-ctrl` now partition rolling windows per pod so reconnecting replicas restore their sum instead of their max, preserve oldest-event window age across reconnects, and identify pods explicitly via Downward API `HIVEPLANE_POD_NAME` (`2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl`).
- The Helm chart now renders `hiveplane-ctrl-shared-token` in every distinct watched tenant namespace in addition to the release namespace when `ctrl.sharedToken` is set, preventing `CreateContainerConfigError` on tenant agent pods (`2026-12-24-render-ctrl-shared-token-in-tenant-namespaces`).
- Timed-out task pod deletion now passes `uid` and `resourceVersion` preconditions (treating `409`/`412` as non-fatal), `parse_duration` rejects zero and overflowing durations for both `spec.timeout` and `spec.approval.timeout`, and `reconcile_running` honors `hiveplane.dev/task-result` before declaring a timeout (`2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation`).
- Sandbox `NetworkPolicy` resources (`sandboxLevel: basic` and `strict`) now include a narrow TCP egress rule targeting `hiveplane-ctrl` pods in the operator's namespace on ctrl's gRPC port, so proxy sidecars can reach ctrl without disabling sandboxing (`2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy`).
- `hiveplane-ctrl` now keys `AgentStore`, `BudgetLedger`, active stream leases, checkpoint entries, and `/internal/agents/{namespace}/{agent_id}/{config,usage}` HTTP routes by `(namespace, agent_id)` so same-named Agents in different namespaces maintain isolated configs, allowlists, and budgets (`2026-12-25-key-ctrl-budgets-by-namespace-and-agent`).
- `hiveplane-ctrl` now persists `AgentStore` configs alongside `BudgetLedger` usage in the `hiveplane-ctrl-budget-checkpoint` ConfigMap (write-through flush on config upsert and startup restore before serving), eliminating the post-restart enforcement gap without adding new Kubernetes RBAC (`2026-12-25-keep-agent-config-in-ctrl-across-restarts`).
- Sandbox `NetworkPolicy` endpoint resolution now emits `/128` for bare and DNS-resolved IPv6 addresses (instead of `/32`) in deterministic order, fixing Kubernetes 422 validation failures for dual-stack `allowedEndpoints` hostnames.
- `Dockerfile.operator`, `Dockerfile.proxy`, and `Dockerfile.api` now use `rust:1.95-bookworm` (was `rust:1.90-bookworm`) so `cargo install cargo-chef --locked` satisfies `cargo-chef`'s `rustc 1.91+` requirement.
