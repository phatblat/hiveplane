# Free the agent pod when a task times out

## Problem

A task that exceeds `spec.timeout` leaves its pod marked busy for good. When the operator assigns a task it sets `hiveplane.dev/assigned-task`, `hiveplane.dev/task-input-configmap` and `hiveplane.dev/task-attempt` on the pod, and a pod that carries `assigned-task` is never offered another task (`pod_is_available_for_task`). The operator removes those annotations only when the agent reports `hiveplane.dev/task-result` as `succeeded` or `failed`. The timeout branch of `reconcile_running` calls `handle_failure` without `cleanup_pod_annotations`, so the task is retried or marked `Failed` while the pod keeps the assignment.

The pod stays Ready, so the Deployment does not replace it and it still counts as a replica. An Agent with one replica stops taking tasks after its first timeout: every later task waits in `Pending`. With `QueueDepth` scaling each timeout uses up one pod of `maxReplicas` until the pod is deleted by hand. A result the agent reports after the timeout is never read, because the task is no longer `Running`, so the annotations are not removed then either.

This was found by reading the code at `742bd3b`; it has not been reproduced on a cluster.

## Outcome

- After a task times out, its Agent takes the next `Pending` task without anyone deleting a pod, for an Agent with a single replica and for one scaled by `QueueDepth`.
- A retry of the timed-out task is assigned and runs.
- Work the agent was still doing for the timed-out attempt cannot be reported as the result of a later task.
- A test in `task_test.rs` covers the timeout path, and a live test runs the echo agent's `SLOW_RESPONSE` prompt with a short `timeout` followed by a second task.

## Notes

- `crates/hiveplane-operator/src/controllers/task.rs`: the timeout check at the top of `reconcile_running`, `handle_failure`, `cleanup_pod_annotations` and `pod_is_available_for_task`.
- Removing the annotations is not enough by itself. The agent has no signal that its task was cancelled, so it may still be working; a new task assigned to that pod would then be completed by the old task's late `task-result`. Deleting the pod on timeout is the simple safe answer, since the Deployment replaces it. The alternative is a cancellation contract that the agent must honour, with the result annotation carrying the task name and attempt. Which to do is this item's design question.
- `pod_is_available_for_task` also skips the pod that ran the previous attempt, but `handle_failure` clears `status.assignedPod` before the retry, so that check never applies. Decide whether a retry should avoid the previous pod and make the code say so.
- The "Pod terminated" and "Pod was deleted" branches need no cleanup: the pod is gone.
