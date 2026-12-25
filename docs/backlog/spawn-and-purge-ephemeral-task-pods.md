# Spawn and purge ephemeral task Pods

## Problem

`AgentTask` reconciliation (`crates/hiveplane-operator/src/controllers/task.rs`) currently assigns tasks by patching annotations onto idle Pods of a long-lived `Deployment` and relies on the agent container polling the Kubernetes API and patching `hiveplane.dev/task-result` back. This keeps idle agent containers running, grants untrusted agent containers namespace-wide Kubernetes RBAC (`pods`, `configmaps`, `agenttasks/status`), leaks `/tmp` across tasks, and risks killing active tasks on Deployment scale-down.

## Outcome

- For each `Pending` `AgentTask`, when active task Pods for `spec.agentRef` are below `spec.scaling.maxReplicas`, the `AgentTask` controller creates a single-container `restartPolicy: Never` Pod owned by the `AgentTask`, with `automountServiceAccountToken: false`, the `agenttask-<name>-input` ConfigMap mounted read-only at `/task`, proxy Service URLs (`http://proxy-<agent>:9099/<provider>`), and the per-attempt task proxy token.
- Excess `AgentTask`s remain `Pending` in etcd (never dropped) and are dispatched in FIFO order (`creationTimestamp`) as soon as a task Pod terminates, with per-Agent serialization in the operator so concurrent reconciles cannot overshoot `maxReplicas`.
- Container exit code `0` transitions the `AgentTask` to `Succeeded`, non-zero runs the existing retry/failure path, and exceeding `spec.timeout` deletes the Pod (and revokes its proxy token). Finished Pods are purged once status is recorded.
- The operator's tenant Role (`deploy/helm/hiveplane/templates/tenant-role.yaml` and `rbac_preflight.rs`) adds `pods: create`, and per-Agent Roles (`crates/hiveplane-operator/src/sandbox/rbac.rs`) no longer grant `pods`, `configmaps`, or `agenttasks/status` to agent containers.
- Unit tests in `task_test.rs` and live kind tests verify concurrency capping, FIFO queuing without dropped tasks, timeout deletion, pod purge on completion, and zero ServiceAccount token mount in task Pods.

## Notes

- Implements [2026-12-24-persistent-proxy-with-ephemeral-task-pods](../decisions/2026-12-24-persistent-proxy-with-ephemeral-task-pods.md).
- Depends on `run-persistent-proxy-deployment-and-service-per-agent.md` and `authenticate-and-attribute-task-pods-in-proxy.md`.
- Note: `examples/echo-agent`, `examples/omp-agent`, and the live kind scenarios will need an ephemeral one-shot mode (reading `/task/prompt` and exiting) to validate this path end-to-end.
