# Authenticate and attribute task pods in proxy

## Problem

When `hiveplane-proxy` runs behind a ClusterIP `Service` (`proxy-<agent>:9099`) serving multiple concurrent ephemeral task Pods, it loses both `localhost` network isolation and the 1-pod-to-1-task assumption. Today `hiveplane-proxy` accepts any placeholder client credential, strips it, and queries `pods.get` on every LLM request into a single `TaskRuntime::active_session` (`crates/hiveplane-proxy/src/task_runtime.rs`), which fails for concurrent tasks and requires Kubernetes API RBAC.

## Outcome

- The operator reconciles a per-Agent signing Secret mounted only into `proxy-<agent>`, and mints a signed per-attempt token carrying `(namespace, agent, task_name, attempt, exp)` for each ephemeral task Pod.
- `hiveplane-proxy` validates the incoming token (`Authorization: Bearer`, `x-api-key`, or Gemini `?key=`) before forwarding, returning `401 Unauthorized` when missing, invalid, expired, or revoked, and then strips it before injecting the real upstream key.
- `TaskRuntime` tracks active task contexts concurrently keyed by `(task_name, attempt)` from the verified token and no longer calls `kube::Client` / `pods.get` per LLM request.
- A revocation mechanism cuts off a timed-out or terminated task's token immediately even while its Pod is terminating.
- Concurrent large-body handling is bounded so up to `maxReplicas` active tasks cannot OOM-kill the shared proxy.
- Unit and integration tests in `hiveplane-proxy` cover valid tokens, rejected/expired/revoked tokens (`401`), concurrent requests from two distinct tasks, and zero Kubernetes API calls during forwarding.

## Notes

- Implements [2026-12-24-authenticate-task-pods-to-agent-proxy](../decisions/2026-12-24-authenticate-task-pods-to-agent-proxy.md).
- Relevant files: `crates/hiveplane-proxy/src/forward.rs`, `crates/hiveplane-proxy/src/task_runtime.rs`, `crates/hiveplane-proxy/src/config.rs`, `crates/hiveplane-operator/src/controllers/agent.rs`, `crates/hiveplane-operator/src/controllers/task.rs`.
