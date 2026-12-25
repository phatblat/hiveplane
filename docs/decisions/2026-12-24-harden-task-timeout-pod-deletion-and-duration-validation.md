# Harden task timeout pod deletion and duration validation

## Issue

This decision extends [2026-12-24-delete-a-timed-out-agent-pod](./2026-12-24-delete-a-timed-out-agent-pod.md).

Three edge cases remain in task timeout handling (`crates/hiveplane-operator/src/controllers/task.rs` and `crates/hiveplane-operator/src/webhook/validate.rs`):

1. `delete_task_pod` fetches the pod with `pods.get`, verifies `hiveplane.dev/assigned-task == task_name`, and then calls `pods.delete` with `DeleteParams::default()`. Without `Preconditions { uid, resource_version }`, a pod reassigned between `get` and `delete` can still be deleted.
2. `parse_duration` computes `m * 60`, `h * 3600`, and `d * 86400` with unchecked multiplication, so an oversized timeout (for example `999999999999999999d`) panics on overflow in debug builds or wraps in release during admission validation (`validate_agent_task`). `parse_duration` also accepts zero durations (`0s`, `0m`, `0h`, `0d`), which pass admission and time out immediately.
3. `reconcile_running` checks the task timeout before reading `hiveplane.dev/task-result` from the pod. A task that completes right around the timeout boundary within the 5-second reconcile poll interval has its pod deleted and its completed result discarded.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- `kube::api::DeleteParams` supports `Preconditions { uid, resource_version }`, and Kubernetes returns HTTP `409 Conflict` or `412 Precondition Failed` when the pod's `uid` or `resourceVersion` changed concurrently.
- `parse_duration` is called by `validate_agent_task` (for `spec.timeout`), `reconcile_running`, and `reconcile_awaiting_approval` (for `spec.approval.timeout`). Making `parse_duration` overflow-safe and rejecting zero protects all callers.

## Argument

Passing the fetched pod's `uid` and `resourceVersion` as delete preconditions turns the check-then-delete race into an atomic Kubernetes API precondition check. Checking overflow with `checked_mul` and rejecting zero durations prevents admission panics and nonsensical zero timeouts. Inspecting the pod's `hiveplane.dev/task-result` annotation before declaring a timeout ensures completed work is recorded instead of discarded when completion and timeout fall inside the same 5-second poll interval.

## Architectural Decision

1. **Preconditioned pod deletion.** `delete_task_pod` passes `DeleteParams { preconditions: Some(Preconditions { uid, resource_version }), ..Default::default() }` populated from the fetched `Pod` and treats Kubernetes API `404`, `409`, and `412` errors as non-fatal (the pod was already deleted or concurrently modified).
2. **Overflow-safe positive duration parsing.** `parse_duration` uses `checked_mul` (returning `None` on overflow) and rejects zero (`value == 0`), so `0s`, `0m`, `0h`, `0d`, and overflowing values all return `None`. `validate_agent_task` rejects invalid `spec.timeout` (and invalid `spec.approval.timeout` when set) with an error naming a positive whole number.
3. **Result-before-timeout precedence.** `reconcile_running` fetches the assigned pod and handles `hiveplane.dev/task-result` (`succeeded` or `failed`) **before** evaluating the timeout. If no result annotation is present (or the pod is gone / unassigned), the timeout check runs as before and deletes the pod when exceeded.

## Consequences

- Concurrent pod reassignment between `pods.get` and `pods.delete` can no longer delete another task's pod.
- Oversized or zero `spec.timeout` (and `spec.approval.timeout`) values are rejected cleanly at admission instead of panicking or timing out immediately.
- A task that finishes before the operator observes the timeout records its completed result instead of being killed and retried.

## Positions

- **Validate zero durations only in `validate_agent_task` while keeping `parse_duration("0s") == Some(0)`. Rejected.** Leaves `reconcile_awaiting_approval` and any webhook-bypassed task accepting `0s` as an immediate timeout.
- **Check timeout before `pods.get` to save one API call on timed-out tasks. Rejected.** Directly causes the result-discarding race whenever a task finishes inside the 5-second poll window, and `delete_task_pod` already performs `pods.get` anyway.

## References

- [2026-12-24-delete-a-timed-out-agent-pod](./2026-12-24-delete-a-timed-out-agent-pod.md) — parent decision introducing timed-out pod deletion.

## Errata

- 2026-12-24: On `409`/`412` precondition conflicts, `delete_task_pod` returns `DeletePodOutcome::Conflict` and `reconcile_running` requeues (1s) instead of calling `handle_failure`, so benign kubelet status updates or concurrent `task-result` patches cannot leave a pod wedged with `hiveplane.dev/assigned-task` still set. The decision is unchanged.
