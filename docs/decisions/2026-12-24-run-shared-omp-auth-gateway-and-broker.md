# Run a shared omp auth-broker and auth-gateway for omp Agents

## Issue

This decision extends [2026-12-24-persistent-proxy-with-ephemeral-task-pods](./2026-12-24-persistent-proxy-with-ephemeral-task-pods.md).

The fork already routes `provider: omp` through `hiveplane-proxy`'s `/omp/*` endpoint to an `omp auth-gateway` (`DESIGN.md`), and `scripts/omp-format-check.py` exercises `omp auth-broker` + `omp auth-gateway` locally against a mock upstream. However, the repository does not record the intended deployment topology for `omp auth-broker` and `omp auth-gateway`, nor the container contract for running `omp` inside an ephemeral Hiveplane task Pod under `readOnlyRootFilesystem: true`.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- `omp auth-broker` holds real upstream provider logins and API keys; `omp auth-gateway` serves `/v1/pi/stream` and `/v1/models` to clients authenticated by gateway client tokens.
- Tenant namespaces and Agent Pods must never hold real upstream provider credentials; an Agent's proxy holds only a scoped gateway client token (`secretRef`, key `api-key`).
- Task Pods run with `readOnlyRootFilesystem: true`, `runAsNonRoot: true`, no Kubernetes ServiceAccount token, and writable `emptyDir` mounts at `/tmp`, `/var/cache`, and `/history`.
- `omp` configures its pi-native transport via `~/.omp/agent/models.yml` pointing at `{proxy_url}/omp` with a placeholder API key environment variable.

## Argument

Running a single shared `omp auth-broker` and `omp auth-gateway` outside tenant namespaces keeps real provider logins in one hardened place while letting every `provider: omp` Agent authenticate through its own `hiveplane-proxy` with a scoped client token. Standardizing the `OMP_PROXY_URL` and `OMP_PROXY_TOKEN` environment contract lets a thin, reusable ephemeral `omp` container image run any `AgentTask` without Kubernetes API code.

## Architectural Decision

1. **Shared auth tier.** One `omp auth-broker` and one `omp auth-gateway` serve all `provider: omp` Agents across the cluster (hosted either on the cluster host or in a dedicated non-tenant namespace). Hiveplane treats the gateway as an external upstream named by `Agent.spec.template.model.baseUrl`.
2. **Per-Agent gateway client tokens.** Each `provider: omp` Agent references a Secret in its namespace (`spec.template.model.secretRef`, key `api-key`) containing an `omp auth-gateway` client token scoped to the models that Agent may call. Only the Agent's persistent `hiveplane-proxy` mounts or reads this Secret.
3. **Operator proxy URL injection for `omp`.** In addition to `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, `GEMINI_BASE_URL`, and `OLLAMA_BASE_URL`, the operator injects `OMP_PROXY_URL` (`http://proxy-<agent>:9099/omp`) and `OMP_PROXY_TOKEN` (the per-attempt task token from [2026-12-24-authenticate-task-pods-to-agent-proxy](./2026-12-24-authenticate-task-pods-to-agent-proxy.md)) into task Pods for `provider: omp` Agents.
4. **Ephemeral `omp` agent container contract.** A reference `omp` agent container:
   - Sets `HOME=/tmp` (writable `emptyDir`) so `omp` can write `~/.omp/agent/models.yml` and runtime state under `readOnlyRootFilesystem: true`.
   - Generates `~/.omp/agent/models.yml` at startup with `transport: pi-native`, `baseUrl: $OMP_PROXY_URL`, and `apiKey: OMP_PROXY_TOKEN`.
   - Reads the task prompt from `/task/prompt` (mounted from `agenttask-<name>-input`), runs `omp -p --no-extensions --model "$HIVEPLANE_MODEL_NAME"` with the prompt, and exits with `omp`'s exit code.
   - Makes no Kubernetes API calls.

## Consequences

- Deploying and operating `omp auth-broker` and `omp auth-gateway` (and provisioning client token Secrets into tenant namespaces) remains outside the Hiveplane Helm chart (for example in the `phatlab` infrastructure repo), keeping Hiveplane decoupled from `omp` login storage.
- `omp` version upgrades on either the agent image or the shared `auth-gateway` continue to be validated beforehand with `just omp-format-check` (`OMP_CLIENT_BIN` / `OMP_GATEWAY_BIN`).
- Under `sandboxLevel: basic`, the Agent proxy's `NetworkPolicy` must allow egress to the `omp auth-gateway` endpoint (via `allowedEndpoints` or an explicit in-cluster rule if the gateway runs in-cluster).

## Positions

- **Run one `omp auth-gateway` per Agent or per tenant namespace. Rejected.** Duplicates gateway instances and widens network access to `omp auth-broker` without improving isolation over scoped client tokens.
- **Let `omp` task Pods talk directly to `omp auth-gateway` without `hiveplane-proxy`. Rejected.** Bypasses `hiveplane-ctrl` model allowlists, token/cost budgets, and per-task metering.
- **Wrap `omp -p` in a Kubernetes pod-annotation polling script (matching `examples/echo-agent`). Rejected.** Forces Kubernetes RBAC and apiserver egress into every `omp` agent container and is unnecessary with ephemeral task Pods.
