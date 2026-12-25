# Run a shared omp auth-broker and auth-gateway for omp Agents

## Issue

The fork already routes `provider: omp` through `hiveplane-proxy`'s `/omp/*` endpoint to an `omp auth-gateway` (`DESIGN.md`), and `scripts/omp-format-check.py` exercises `omp auth-broker` + `omp auth-gateway` locally against a mock upstream. However, running an `omp` Agent inside Hiveplane's current long-running `Deployment` + `hiveplane-proxy` sidecar model still has three gaps:

1. The repository does not record the intended deployment topology for `omp auth-broker` and `omp auth-gateway`, nor provide a reference long-running `omp` agent container image that speaks Hiveplane's pod-annotation task protocol under `readOnlyRootFilesystem: true`.
2. `build_agent_env` (`crates/hiveplane-operator/src/controllers/agent.rs`) injects `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, `GEMINI_BASE_URL`, and `OLLAMA_BASE_URL`, but omits `OMP_PROXY_URL` (`http://localhost:9099/omp`).
3. Under `sandboxLevel: basic` (the default) or `strict`, the generated `NetworkPolicy` (`crates/hiveplane-operator/src/sandbox/network.rs`) allows egress only to cluster DNS, `hiveplane-ctrl`, and `allowedEndpoints`, blocking the Kubernetes apiserver egress that long-running agent containers and `hiveplane-proxy`'s `TaskRuntime` need to poll pod annotations and read task input ConfigMaps.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- `omp auth-broker` holds real upstream provider logins and API keys; `omp auth-gateway` serves `/v1/pi/stream` and `/v1/models` to clients authenticated by gateway client tokens.
- Tenant namespaces and Agent Pods must never hold real upstream provider credentials; an Agent's `hiveplane-proxy` sidecar holds only a scoped gateway client token (`secretRef`, key `api-key`).
- Agent Pods run with `readOnlyRootFilesystem: true`, `runAsNonRoot: true`, `drop: ["ALL"]`, writable `emptyDir` mounts at `/tmp`, `/var/cache`, and `/history`, and the per-Agent ServiceAccount `hiveplane-agent-<agent>` (`pods: [get, patch]`, `configmaps: [get]`, `agenttasks/status: [patch]`).
- `omp` configures its pi-native transport via `$HOME/.omp/agent/models.yml` pointing at `OMP_PROXY_URL` with a placeholder API key environment variable.
- On post-DNAT CNIs (such as Cilium and Calico), pod egress to `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT` is evaluated against the control-plane endpoint IP and port (typically `<node-ip>:6443`), not only the `10.96.0.1:443` Service ClusterIP.
- The Helm chart's zero-ClusterRole default invariant (`deploy/helm/hiveplane/test-rendering.sh`) must remain intact.

## Argument

Running a single shared `omp auth-broker` and `omp auth-gateway` outside tenant namespaces keeps real provider logins in one hardened place while letting every `provider: omp` Agent authenticate through its own `hiveplane-proxy` sidecar with a scoped client token. Fitting the reference `omp` agent runner into Hiveplane's existing long-running Deployment + sidecar + pod-annotation lifecycle lets `provider: omp` Agents run and be tested immediately without waiting for the separate ephemeral-task-pod redesign. Exposing `OMP_PROXY_URL` in the agent container and adding explicit, narrow Kubernetes apiserver TCP egress (`sandbox.apiServerEndpoints` plus the operator's `KUBERNETES_SERVICE_HOST:KUBERNETES_SERVICE_PORT`) lets `omp` Agents run under `sandboxLevel: basic` or `strict` across both pre-DNAT and post-DNAT CNIs with zero new Kubernetes RBAC.

## Architectural Decision

1. **Shared auth tier.** One `omp auth-broker` and one `omp auth-gateway` serve all `provider: omp` Agents across the cluster (hosted on the cluster host or in a dedicated non-tenant namespace, outside the Hiveplane Helm chart). Hiveplane treats the gateway as an external upstream named by `Agent.spec.template.model.baseUrl`.
2. **Per-Agent gateway client tokens.** Each `provider: omp` Agent references a Secret in its namespace (`spec.template.model.secretRef`, key `api-key`) containing an `omp auth-gateway` client token scoped to the models that Agent may call. Only the `hiveplane-proxy` sidecar receives `OMP_GATEWAY_API_KEY` and `OMP_GATEWAY_BASE_URL`.
3. **Operator `OMP_PROXY_URL` injection.** `build_agent_env` (`crates/hiveplane-operator/src/controllers/agent.rs`) injects `OMP_PROXY_URL=http://localhost:9099/omp` into every agent container alongside `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, `GEMINI_BASE_URL`, and `OLLAMA_BASE_URL`.
4. **Sandbox `NetworkPolicy` Kubernetes apiserver egress.** Add an explicit Helm chart value `sandbox.apiServerEndpoints` (list of `<ip-or-cidr>[:<port>]` strings, default `[]`, default port `6443`), passed to the operator as comma-separated `HIVEPLANE_APISERVER_EGRESS_TARGETS` and validated strictly at operator startup (failing startup on malformed IP/CIDR, out-of-range prefix, port `0`, or hostnames). `build_egress_rules` (`crates/hiveplane-operator/src/sandbox/network.rs`) emits narrow TCP egress rules (grouped deterministically by port) covering every configured `sandbox.apiServerEndpoints` entry plus the operator's own `KUBERNETES_SERVICE_HOST:KUBERNETES_SERVICE_PORT` (default port `443`) when present and parseable as an IP address. Zero new RBAC is added to the chart.
5. **Reference long-running `omp` agent runner (`examples/omp-agent/`).**
   - Builds as a non-root container image (`USER 1000:1000`) bundling Python 3 and a pinned official `omp` Linux release binary verified against `SHA256SUMS.txt`, compatible with `readOnlyRootFilesystem: true`.
   - Implements Hiveplane's pod-annotation task loop (`GET` own Pod for `hiveplane.dev/assigned-task`, dedupe by `<task>:<attempt>`, `GET` ConfigMap `hiveplane.dev/task-input-configmap` for `data.prompt`, `PATCH` Pod annotations with `hiveplane.dev/task-result` + bounded `hiveplane.dev/task-output` or `hiveplane.dev/task-error`).
   - Isolates each task attempt in a fresh temporary directory under `/tmp` (cleaned up on completion so `/tmp` does not leak across tasks), writes `$TASK_HOME/.omp/agent/models.yml` configuring `transport: pi-native`, `baseUrl: $OMP_PROXY_URL`, and `apiKey: OMP_PROXY_KEY` for the provider prefix of `HIVEPLANE_MODEL_NAME` (plus configurable `OMP_PROVIDERS`), and runs `omp -p --no-extensions --model "$HIVEPLANE_MODEL_NAME"` with a placeholder `OMP_PROXY_KEY` and sanitized environment.
   - Includes example manifests and documentation covering `provider: omp`, `baseUrl`, `secretRef`, `sandbox.apiServerEndpoints`, and `allowedEndpoints` egress to `omp auth-gateway`, plus automated unit and local end-to-end verification against a real `omp`, `hiveplane-proxy`, `omp auth-gateway`, and mock Kubernetes API.

## Consequences

- `provider: omp` Agents can be deployed and tested immediately on the existing long-running Deployment + sidecar architecture with `sandboxLevel: basic` enabled.
- Deploying and operating `omp auth-broker` and `omp auth-gateway` (and provisioning client token Secrets into tenant namespaces) remains outside the Hiveplane Helm chart.
- `omp` version upgrades on either the agent image or the shared `auth-gateway` continue to be validated beforehand with `just omp-format-check` (`OMP_CLIENT_BIN` / `OMP_GATEWAY_BIN`).
- On post-DNAT CNIs (Cilium, Calico), cluster admins configure `sandbox.apiServerEndpoints` in Helm values with their control-plane endpoint IP(s) and port (for example `["192.168.1.10:6443"]`), and list the `omp auth-gateway` endpoint in each Agent's `spec.template.securityContext.allowedEndpoints`.
- If [2026-12-24-persistent-proxy-with-ephemeral-task-pods](./2026-12-24-persistent-proxy-with-ephemeral-task-pods.md) is accepted later, `examples/omp-agent/` can add an ephemeral one-shot mode (reading `/task/prompt` and exiting) alongside or replacing the polling loop.

## Positions

- **Run one `omp auth-gateway` per Agent or per tenant namespace. Rejected.** Duplicates gateway instances and widens network access to `omp auth-broker` without improving isolation over scoped client tokens.
- **Let `omp` agent containers talk directly to `omp auth-gateway` without `hiveplane-proxy`. Rejected.** Bypasses `hiveplane-ctrl` model allowlists, token/cost budgets, and metering.
- **Block `omp` agent runner support on the ephemeral-task-pod architecture redesign. Rejected.** Delays testing real `omp` Agents behind an unrelated, unaccepted architectural departure from upstream.
- **Auto-discover apiserver endpoint IPs from `default/kubernetes` EndpointSlice via a new Role in namespace `default`. Not chosen.** Adds cross-namespace RBAC outside the release/watched namespaces and complicates namespace-scoped GitOps installs; explicit `sandbox.apiServerEndpoints` plus `KUBERNETES_SERVICE_HOST` keeps zero new RBAC and fails loudly on misconfiguration.

## References

- [2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy](./2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy.md) — sibling narrow sandbox egress rule for `hiveplane-ctrl`.
- [2026-12-24-persistent-proxy-with-ephemeral-task-pods](./2026-12-24-persistent-proxy-with-ephemeral-task-pods.md) — separate proposed redesign for ephemeral task Pods.
