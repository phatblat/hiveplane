# Run a persistent proxy per Agent with ephemeral task Pods

## Issue

Upstream Hiveplane runs each `Agent` as a long-lived `Deployment` whose Pods pair an agent container with a `hiveplane-proxy` sidecar. Idle agent containers sit running between tasks with no persistent PVC (only pod-local `emptyDir` scratch mounts), wasting memory and leaving `/tmp`, `/var/cache`, and process state across tasks. Dispatching work into a long-lived Pod also forces upstream's pod-annotation protocol: the operator patches `hiveplane.dev/assigned-task` onto a Pod, the agent polls the Kubernetes API every 2 seconds and patches `hiveplane.dev/task-result` back, and `hiveplane-proxy` queries the Kubernetes API on every LLM call. That requires every agent image to embed a Kubernetes REST client and grants every untrusted agent Pod namespace-wide `pods` (`get`, `patch`), `configmaps` (`get`), and `agenttasks/status` (`patch`) RBAC with `automountServiceAccountToken: true`.

Scaling upstream's `Deployment` down to zero (`minReplicas: 0`) does not solve this safely: the `Agent` controller does not watch `AgentTask`s (up to 30 s scale-up delay), and Kubernetes's `Deployment` controller does not know which replica is busy when scaling down, so it can terminate an active task mid-run.

This decision is extended by [2026-12-24-authenticate-task-pods-to-agent-proxy](./2026-12-24-authenticate-task-pods-to-agent-proxy.md) and [2026-12-24-run-shared-omp-auth-gateway-and-broker](./2026-12-24-run-shared-omp-auth-gateway-and-broker.md).

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- Agent containers carry no persistent disk state today; `/tmp`, `/var/cache`, and `/history` are ephemeral `emptyDir` volumes.
- Every model call must still pass through `hiveplane-proxy`, which holds the only provider or gateway credential and enforces `hiveplane-ctrl` allowlists and budgets.
- `hiveplane-proxy` is a small Rust binary whose idle footprint is low (~10–20 MiB RAM), whereas agent runtimes (`omp`, Python, Node, toolchains) are much heavier.
- An `Agent` must cap concurrent tasks (for example 8) and queue excess `AgentTask`s durably without dropping requests.
- `hiveplane-ctrl` enforcement, streaming SSE metering, and future S3 task-history writes must finish reliably even if an agent container exits immediately after its final LLM turn.

## Argument

Separating the lifecycle of `hiveplane-proxy` from the lifecycle of task execution lets each component match its natural lifetime. A persistent proxy per `Agent` stays warm, holds one long-lived gRPC stream to `hiveplane-ctrl`, avoids cold-start `fail_mode: closed` races, and outlives task exit so trailing metering events and history flushes never race container termination. Ephemeral single-container task Pods start on demand with clean `/tmp`, mount their input ConfigMap directly, exit when done, and need zero Kubernetes API code, RBAC, or apiserver egress.

## Architectural Decision

1. **One persistent proxy per `Agent`.** The `Agent` controller reconciles a 1-replica `hiveplane-proxy` `Deployment` and a ClusterIP `Service` (`proxy-<agent>:9099`) in the Agent's namespace, rather than a combined agent+proxy `Deployment`. Only this proxy holds provider or `omp auth-gateway` credentials and the projected workload-identity token for `hiveplane-ctrl`.
2. **One ephemeral single-container Pod per `AgentTask` attempt.** When an `AgentTask` is `Pending` and active task Pods for `spec.agentRef` are below the Agent's concurrency limit (`spec.scaling.maxReplicas`), the `AgentTask` controller creates a `restartPolicy: Never` Pod containing only the `agent` container, owned by the `AgentTask`.
3. **Zero Kubernetes API coupling in task Pods.** Task Pods set `automountServiceAccountToken: false` and receive no Kubernetes API RBAC. The operator mounts `agenttask-<name>-input` as a read-only ConfigMap volume (for example at `/task`) and injects task metadata and proxy Service URLs (`http://proxy-<agent>:9099/<provider>`) via environment variables.
4. **Exit-driven completion and purge.** A task Pod finishes when its container terminates: exit code `0` marks the `AgentTask` `Succeeded`, non-zero triggers the existing retry/failure path, and exceeding `spec.timeout` deletes the Pod. Completed or timed-out Pods are purged after status (and any termination message) is recorded.
5. **Durable FIFO queuing in etcd.** When an Agent is at its concurrency limit, additional `AgentTask`s remain `Pending` in Kubernetes etcd (never dropped, except when explicitly rejected by budget pause). Watching task Pod completion wakes the oldest `Pending` `AgentTask` for that Agent immediately rather than waiting on a 30 s reconcile timer. The operator serializes pod creation per Agent so concurrent reconciles cannot overshoot `maxReplicas`.
6. **Operator RBAC update.** The operator's tenant Role adds `pods: create` (alongside existing `get`, `list`, `watch`, `patch`, `delete`). Per-Agent Roles no longer grant `pods`, `configmaps`, or `agenttasks/status` to agent containers.

## Consequences

- **Charter departure from upstream.** This replaces upstream `selmant/hiveplane`'s `Deployment` + sidecar + annotation-dispatch architecture. Accepting this decision requires updating `CHARTER.md` to acknowledge the architectural divergence where the fork no longer stays rebase-minimal on upstream `87bc000`.
- **Network isolation and task attribution move to the proxy boundary.** Moving `hiveplane-proxy` off `localhost:9099` requires explicit authentication and per-task attribution between task Pods and `proxy-<agent>:9099`, specified in [2026-12-24-authenticate-task-pods-to-agent-proxy](./2026-12-24-authenticate-task-pods-to-agent-proxy.md).
- **Existing annotation-polling agent images break.** Images built for upstream's polling contract (such as `examples/echo-agent`) must be updated to read `/task` and exit once, unless a compatibility mode is retained.
- **Pod logs disappear on purge.** Operators that need post-mortem logs must ship container logs externally or add a short post-completion retention TTL before deleting finished Pods.
- **Shared proxy blast radius.** Rolling an Agent's proxy `Deployment` (for example after updating `proxy.pricing`) interrupts all in-flight LLM streams for that Agent, and the proxy's memory limit must accommodate up to `maxReplicas` concurrent requests.

## Positions

- **Keep upstream's `Deployment` with `minReplicas: 0` and `QueueDepth` scaling. Rejected.** Deployment scale-down cannot avoid killing busy pods without `pod-deletion-cost` coordination, scale-up lags up to 30 s, idle `/tmp` state leaks between tasks, and every agent container stays coupled to the Kubernetes API with broad namespace RBAC.
- **Ephemeral task Pod with `hiveplane-proxy` as a Kubernetes 1.29+ native sidecar (`initContainers` + `restartPolicy: Always`). Not chosen.** Preserves `localhost:9099` isolation and true zero idle footprint, but requires draining `metering_event_rx` cleanly on sidecar `SIGTERM`, gating `/readyz` on initial `ctrl` sync in `fail_mode: closed`, and churning a `ctrl` gRPC stream per task. Remains a viable fallback if strict per-task proxy memory isolation or loopback-only traffic becomes mandatory.
- **One shared cluster-wide `hiveplane-proxy` across all Agents. Rejected.** Turns `hiveplane-proxy` into a multi-tenant credential store with N `ctrl` streams and makes one proxy restart affect every Agent in the cluster.
