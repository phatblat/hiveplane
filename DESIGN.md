# Design

## What this is

Upstream Hiveplane plus the changes below. [README.md](README.md) describes upstream's architecture; this document describes only where the fork differs from upstream `87bc000`.

## How it works

### Provider credentials reach the proxy

An Agent's `spec.template.model.secretRef` names a Secret whose `api-key` value the operator sets in the proxy sidecar's environment as `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY` or `OMP_GATEWAY_API_KEY`, according to `provider`. Upstream mounted the Secret as files the proxy never read, so no cloud route was registered.

`spec.template.model.baseUrl` is new. It reaches the proxy as `<PROVIDER>_BASE_URL` and replaces the provider's public API as the upstream. Admission rejects `baseUrl` on providers that ignore it (`ollama`, `custom`), rejects blank values, whitespace, control characters, and non-`http`/`https` or hostless URLs, and `build_proxy_env` trims it defensively. See [2026-12-24-validate-and-trim-model-baseurl](docs/decisions/2026-12-24-validate-and-trim-model-baseurl.md).

### The `omp` provider

`provider: omp` sends an agent's model traffic to an [`omp auth-gateway`](https://github.com/can1357/oh-my-pi), which holds the real provider logins. `baseUrl` is the gateway's URL and is required; `secretRef` holds a gateway client token.

```text
omp in the agent container        proxy sidecar                  omp auth-gateway
transport: pi-native        -->   /omp/*                   -->   /v1/pi/stream
placeholder key                   swaps in the client token      real provider login
```

The proxy treats this route differently from the others in five ways:

- **Model name.** A pi-native request names its model in `modelId`, not `model`. The proxy dispatches field parsing by provider (`modelId` on `/omp`, `model` on the other body-based routes) with a typed parse that skips the rest of the body, rejecting malformed or duplicate-key JSON on non-empty bodies with 400. The empty-body `/omp` allowlist exemption applies only to `GET` requests.
- **Metering.** Usage comes from the terminal event's `message.usage`. omp reports cached prompt tokens apart from `input`; the proxy counts `input + cacheRead + cacheWrite` as input tokens.
- **Stream handling.** Every pi-native event repeats the whole message so far, so a response grows with the square of its length (90 KB of text measured 92 MB on the wire). The proxy scans that stream one line at a time and never buffers it.
- **Unreadable usage.** A successful gateway response whose usage cannot be read is logged and counted in `hiveplane_proxy_usage_unreadable_total`. A non-zero value means omp's format changed and requests went unmetered.
- **Delta tunnel.** omp first tries the gateway's WebSocket tunnel. The proxy cannot carry it and answers 404; omp then sends the same turn as a plain POST.

The request body limit is 128 MiB for every route (upstream: 10 MiB), and an oversized body is answered with 413.

### Checking omp's format

`just omp-format-check` runs [scripts/omp-format-check.py](scripts/omp-format-check.py): a real omp client, through a real `hiveplane-proxy`, to a real `omp auth-gateway` whose only credential is a dummy key pointed at a mock upstream. It fails when the proxy meters a different number of tokens than the upstream reported. `crates/hiveplane-proxy/tests/fixtures/pi-native-stream.sse` is a stream captured from omp 19.8.6, used by the unit tests.

### A timed-out task frees its pod

When a Running task exceeds `spec.timeout`, the operator checks `hiveplane.dev/task-result` on the assigned pod first (recording an already-finished result rather than discarding it on a timeout-boundary race) and otherwise deletes the pod with `Preconditions { uid, resource_version }` (treating `404`/`409`/`412` as non-fatal concurrent changes) before running the usual failure path, so the task is retried or marked `Failed` and the Deployment replaces the pod. The agent gets no cancellation signal, and a late `hiveplane.dev/task-result` from the timed-out attempt carries no task name, so a pod that is kept could report it as a later task's result. The operator deletes the pod only while it still carries that task's `hiveplane.dev/assigned-task`, so a stale `status.assignedPod` cannot kill another task's pod. A pod found in phase `Failed` or `Unknown` is deleted the same way, and a pod that is being deleted is never offered a task. A retry may run on any available pod. Admission rejects a `spec.timeout` or `spec.approval.timeout` that is not a positive whole number followed by `s`, `m`, `h` or `d`, or that overflows `u64` seconds; before, zero and unparseable values were accepted or ignored and huge values overflowed. The operator's tenant Role grants pods `delete` for this. See [the decision](docs/decisions/2026-12-24-delete-a-timed-out-agent-pod.md) and [2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation](docs/decisions/2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation.md).

### Proxies reach ctrl

The operator gives every proxy sidecar ctrl's gRPC URL, `HIVEPLANE_CTRL_GRPC_ADDRESS` (default port 9090 of the `hiveplane-ctrl` Service), as the proxy's `HIVEPLANE_CTRL_ADDRESS`. The operator's own HTTP calls use ctrl's HTTP port. Before, the proxy was given the HTTP URL and its stream never connected, so no Agent's allowlist or budget reached it.

What a proxy does without a ctrl connection is a setting: `spec.budget.failMode: open|closed` on an Agent, else the chart's `ctrl.defaultFailMode` (default `open`). In closed mode a proxy that has never received ctrl state refuses requests with 429, and after a connection drops it serves its cached state for 30 s and then refuses. The proxy re-reads its workload-identity token on every connection attempt, because the projected token expires after an hour. On the `gemini` route the model name is read from a single exact `models` URL path segment (`models/<model>[:<method>]`), and a path containing `%`, `#`, `?`, a backslash, a dot segment, repeated `models` segments, or an empty model segment is refused with 400, because the upstream URL is built from that path and could reach a model other than the one checked. ctrl's NetworkPolicy admits agent pods from every watched namespace, not only its own. Sandbox `NetworkPolicy` resources (`sandboxLevel: basic` and `strict`) also allow narrow TCP egress to `app.kubernetes.io/name: hiveplane-ctrl` pods in the operator's namespace on ctrl's gRPC port so the proxy sidecar can reach ctrl without disabling sandboxing or opening other in-cluster destinations. When `ctrl.sharedToken` is set, the chart renders `hiveplane-ctrl-shared-token` in the release namespace and every distinct watched tenant namespace so agent pods in tenant namespaces can mount the Secret without granting the operator tenant `secrets` RBAC. See [the decision](docs/decisions/2026-12-24-connect-agent-proxies-to-ctrl.md), [2026-12-24-tighten-gemini-path-model-extraction](docs/decisions/2026-12-24-tighten-gemini-path-model-extraction.md), [2026-12-24-render-ctrl-shared-token-in-tenant-namespaces](docs/decisions/2026-12-24-render-ctrl-shared-token-in-tenant-namespaces.md), and [2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy](docs/decisions/2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy.md).

### Budgets

ctrl recomputes each proxy's enforcement state every 10 s and whenever the Agent's config changes, so a spent budget lifts when the window moves without the proxy reconnecting. ctrl partitions each Agent's rolling windows by pod name (plus a checkpoint baseline): a proxy's usage snapshot only raises its own pod window, never lowers it or another pod's window, so multiple replicas reconnecting after a ctrl restart restore their sum and a restarted proxy does not reset the Agent's usage. Snapshots carry each window's oldest retained event timestamp so reconnecting near a window boundary cannot extend expiring usage past its original window. The operator injects `HIVEPLANE_POD_NAME` from Kubernetes `metadata.name` (with `HOSTNAME` as fallback), and ctrl accepts one stream per `(namespace, agent, pod)` and counts all of them into the Agent's ledger. `action: alert` never blocks; `pause` blocks all LLM traffic once a budget is spent and scales the Agent to zero; `throttle` keeps replicas running and enforces a proxy-side 60-second sliding-window request rate limit (`spec.budget.throttleRequestsPerMinute`, default `1`, returning `429 Too Many Requests` with `Retry-After` above the limit). See [2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl](docs/decisions/2026-12-24-fix-multi-replica-snapshot-accounting-in-ctrl.md) and [2026-12-25-implement-the-throttle-budget-action](docs/decisions/2026-12-25-implement-the-throttle-budget-action.md).

Cost is the cost omp reports in `usage.cost.total` on the omp route when positive (falling back to the price table — retrying the bare model id after `provider/` — when `cost.total` is missing, invalid, or zero with non-zero tokens), and the price table everywhere else. The table is the embedded `pricing/models.json`, overlaid with the chart value `proxy.pricing`, which the operator validates at startup via `hiveplane_core::pricing::parse_price_map` and passes to every proxy as `HIVEPLANE_PRICING_JSON`; both reject negative or non-finite prices and fail startup on invalid overrides. Prometheus `cost_microdollars_total` and ctrl metering share the same rounding helper. With `maxCostPerDay` set, a non-empty request for a model the table cannot price (including requests with no model field) on a non-omp route is refused with 429 naming the model, rather than counted as free. ctrl keys its `AgentStore`, `BudgetLedger`, active stream leases `(namespace, agent, pod)`, checkpoint entries, and `/internal/agents/{namespace}/{agent_id}/{config,usage}` routes by `(namespace, agent_id)`, so same-named Agents in different namespaces never share configs, allowlists, or usage totals; see [2026-12-25-key-ctrl-budgets-by-namespace-and-agent](docs/decisions/2026-12-25-key-ctrl-budgets-by-namespace-and-agent.md). Admission validates `spec.budget.allowedModels` structurally (non-empty, no whitespace, no control characters) without checking a hardcoded provider catalog, so current and future model names work without rebuilding the operator. See [the decision](docs/decisions/2026-12-24-make-agent-budgets-hold.md), [2026-12-24-close-model-parsing-and-pricing-gate-bypasses](docs/decisions/2026-12-24-close-model-parsing-and-pricing-gate-bypasses.md), [2026-12-24-harden-omp-cost-fallback-and-pricing-validation](docs/decisions/2026-12-24-harden-omp-cost-fallback-and-pricing-validation.md), and [2026-12-24-accept-any-model-name-in-allowedmodels](docs/decisions/2026-12-24-accept-any-model-name-in-allowedmodels.md).

### Known gaps inherited from upstream

- Nothing writes task history, so `historyConfig` and `recoveryMode` have no effect. See [the backlog item](docs/backlog/write-task-history-to-object-storage.md).
- `safety.redactionMode` and `safety.injectionMode` are accepted and carried to the proxy, which has no detection code.
