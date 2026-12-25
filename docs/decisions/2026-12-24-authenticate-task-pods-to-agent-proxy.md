# Authenticate and attribute ephemeral task Pods to the Agent proxy

## Issue

This decision extends [2026-12-24-persistent-proxy-with-ephemeral-task-pods](./2026-12-24-persistent-proxy-with-ephemeral-task-pods.md).

When `hiveplane-proxy` runs as a sidecar inside the agent Pod, `localhost:9099` is private to that Pod's network namespace and 1 Pod corresponds to 1 active `AgentTask`. Moving `hiveplane-proxy` into a persistent per-Agent `Deployment` behind a ClusterIP `Service` (`proxy-<agent>:9099`) breaks both properties:

- Any Pod in the cluster that can reach `proxy-<agent>:9099` could spend the Agent's provider credentials and budget.
- Up to `maxReplicas` (for example 8) ephemeral task Pods send LLM requests to the same proxy concurrently, so `TaskRuntime`'s single `active_session` and per-request `pods.get` annotation lookup (`crates/hiveplane-proxy/src/task_runtime.rs`) cannot attribute requests to the right `AgentTask` or apply the right recovery context.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- Every supported client (`openai`, `anthropic`, `gemini`, `omp`) already sends a placeholder credential to `hiveplane-proxy` (`Authorization: Bearer`, `x-api-key`, or Gemini `?key=`), which the proxy strips before injecting the real upstream key.
- Not every cluster (for example default `kind` or `k3s` without a policy CNI) enforces Kubernetes `NetworkPolicy`, so access control must not depend on `NetworkPolicy` alone.
- Task Pods have no Kubernetes API access (`automountServiceAccountToken: false`), and `hiveplane-proxy` should not make Kubernetes API calls on every LLM request.
- In-cluster pod-to-pod traffic is plaintext HTTP unless encrypted by the CNI (such as Cilium WireGuard) or a service mesh.

## Argument

Using a per-task signed token carried in the placeholder API-key slot solves authentication, concurrent task attribution, and timeout revocation in one mechanism with zero changes to LLM SDKs. Pairing that token with a per-Agent `NetworkPolicy` gives defense in depth on clusters that enforce network policies while still failing closed on clusters that do not.

## Architectural Decision

1. **Per-Agent signing secret.** The operator creates (or reconciles) a per-Agent signing Secret mounted only into `proxy-<agent>` (never into task Pods).
2. **Per-attempt task tokens.** When creating an ephemeral Pod for an `AgentTask` attempt, the operator mints a signed token carrying `(namespace, agent, task_name, attempt, exp)` (where `exp` bounds the task lifetime) and passes it to the task Pod as its placeholder API key environment variable (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `GEMINI_API_KEY`, `OMP_PROXY_TOKEN`).
3. **Proxy verification and attribution.** Before forwarding any request (and before checking allowlists or budgets), `hiveplane-proxy` extracts the incoming client credential from `Authorization: Bearer`, `x-api-key`, or Gemini `?key=`, verifies the signature and expiry, and rejects missing, invalid, expired, or revoked tokens with `401 Unauthorized`. The proxy then strips the client token and substitutes the real upstream key as today.
4. **Concurrent task context in `TaskRuntime`.** `TaskRuntime` replaces its single `active_session` and per-request `kube::Client` pod lookup with a map keyed by `(task_name, attempt)` derived from the verified token. Recovery context, per-task metrics, logs, and future task-history capture use this key without querying the Kubernetes API on each request.
5. **Revocation on timeout or completion.** The proxy exposes an internal revocation endpoint (authenticated to the operator) or honors a short token TTL + revocation list so that when the operator times out or terminates a task Pod, its token is rejected immediately even while the Pod is shutting down.
6. **NetworkPolicy defense in depth.** The proxy's `NetworkPolicy` allows TCP `9099` ingress only from Pods in the same namespace with label `hiveplane.dev/agent: <agent>`, and allows egress to `hiveplane-ctrl:9090`, DNS, and the configured upstream endpoints. Task Pods' `NetworkPolicy` (under `sandboxLevel: basic` or `strict`) allows egress only to `proxy-<agent>:9099`, DNS, and explicitly declared `allowedEndpoints`, with no Kubernetes API server egress.
7. **Concurrency memory sizing.** The proxy `Deployment` documents and sizes memory limits for concurrent buffered requests (`forward.rs` accepts up to 128 MiB per body), and a per-Agent or global concurrent-body limit prevents one burst of large requests from OOM-killing all tasks sharing the proxy.

## Consequences

- `hiveplane-proxy` no longer needs `pods: get` RBAC or a Kubernetes API round-trip on every LLM call.
- `ollama` requests (which previously required no client key) must either send a placeholder bearer token when calling `proxy-<agent>` or be scoped separately.
- Prompts and completions travel over the pod network between task Pods and `proxy-<agent>:9099`; clusters that require encryption in transit must enable CNI-level encryption (for example Cilium WireGuard) or add TLS between task Pods and the proxy later.
- Token revocation requires a small operator-to-proxy control path (or tolerating requests up to token expiry during pod termination).

## Positions

- **NetworkPolicy alone (no per-task token). Rejected.** Leaves `proxy-<agent>:9099` open to every pod in clusters without a policy-enforcing CNI, and provides no way to identify which of the concurrent task Pods sent a request.
- **Task-scoped URL path prefix (`/t/<task>/omp/...`) without a secret. Rejected.** Solves attribution but not authentication when `NetworkPolicy` is not enforced, and requires rewriting base URLs per task.
- **Per-task mTLS client certificates. Rejected.** Adds certificate issuance, rotation, and SDK TLS configuration complexity across Python/Node/Rust/`omp` clients when every client already sends an API key header or query parameter.
