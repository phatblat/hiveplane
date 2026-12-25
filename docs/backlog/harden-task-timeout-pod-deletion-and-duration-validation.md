# Harden task timeout pod deletion and duration validation

## Problem

Three edge cases remain in task timeout handling (`crates/hiveplane-operator/src/controllers/task.rs` and `crates/hiveplane-operator/src/webhook/validate.rs`):

1. `delete_task_pod` checks that the pod still carries `hiveplane.dev/assigned-task == task_name` with `pods.get`, then calls `pods.delete` with `DeleteParams::default()`. Without `Preconditions { uid, resource_version }`, a pod reassigned between `get` and `delete` can still be deleted.
2. `parse_duration` computes `m * 60`, `h * 3600`, and `d * 86400` with unchecked multiplication. Because `validate_agent_task` calls `parse_duration` during admission, an oversized value such as `999999999999999999d` panics on overflow in debug builds (or wraps in release). `parse_duration` also accepts `"0s"`, which passes admission and times out immediately.
3. `reconcile_running` checks the task timeout before reading `hiveplane.dev/task-result` from the pod. A task that completes right around the timeout boundary within the 5-second reconcile poll interval has its pod deleted and its completed result discarded.

## Outcome

- `delete_task_pod` passes the fetched pod's `uid` and `resource_version` in `DeleteParams::preconditions` and treats `409`/`412` as a non-fatal concurrent change.
- `parse_duration` uses `checked_mul` (returning `None` on overflow) and rejects zero durations (`0s`, `0m`, `0h`, `0d`) in `validate_agent_task`.
- `reconcile_running` inspects `hiveplane.dev/task-result` before declaring a timeout so an already-finished task is recorded as succeeded/failed rather than killed.
- Unit tests cover overflow durations, zero durations, and result-before-timeout precedence.

## Notes

- Found during code review of `d8c0f9b` and `90745a4` (`origin/main`).
- Related decision: `docs/decisions/2026-12-24-delete-a-timed-out-agent-pod.md`.
