# Delete a timed-out agent pod

## Issue

A task that exceeds `spec.timeout` leaves its pod marked busy for good: the timeout branch of `reconcile_running` calls `handle_failure` without clearing the pod's `hiveplane.dev/assigned-task` annotation, and a pod that carries it is never offered another task. An Agent with one replica then stops taking tasks, and with `QueueDepth` scaling each timeout uses up one of `maxReplicas`. The backlog item [Free the agent pod when a task times out](../backlog/free-the-agent-pod-when-a-task-times-out.md) asks which of two designs to use, and whether a retry should avoid the previous pod.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- The agent has no signal that its task was cancelled, so it may still be working when the operator gives up on the task. A late `hiveplane.dev/task-result` annotation carries no task name or attempt.
- The Deployment recreates a deleted pod, so deleting a pod costs one pod start.
- The "Pod terminated" branch fires for pod phase `Failed` and also for `Unknown`. A pod in phase `Unknown` can come back Ready while it still carries `assigned-task`.
- `spec.timeout` is read by `parse_duration`, which accepts only `<int>s`, `m`, `h` or `d`. Any other value silently disables the timeout.
- The operator's tenant Role does not grant pods `delete`.

## Argument

The pod is the only place the timed-out work runs, and the operator cannot stop that work from outside. Deleting the pod is the one action that makes a late result impossible to misread, and it needs nothing from the agent.

## Architectural Decision

1. When a Running task exceeds `spec.timeout`, the operator deletes the assigned pod, then runs the existing failure path (retry or `Failed`). The Deployment replaces the pod.
2. The "Pod terminated" path (pod phase `Failed` or `Unknown`) deletes the pod the same way.
3. A pod being deleted is never offered a task. A retry may run on any available pod; the previous-pod check is removed, because `handle_failure` clears `status.assignedPod` before the retry, so it never applied.
4. The operator's tenant Role grants pods `delete`.
5. Admission rejects a `spec.timeout` that `parse_duration` cannot read.

## Consequences

- An operator upgrade needs the chart's new Role before a timeout can delete a pod. Without it the delete fails with 403, the reconcile errors and requeues, and the task stays `Running`.
- A timed-out task costs a pod start. The task's retry can start on another ready pod at once.

## Positions

- **A cancellation contract. Rejected.** The result annotation would carry the task name and attempt, and the agent must honour a cancel signal. The pod stays busy until the agent cooperates, so a hung agent is never freed, and every agent runtime has to implement the contract.
- **Clean the annotations and reuse the pod. Rejected.** A late result from the timed-out attempt could be read as the result of a later task.
- **Keep the previous-pod check. Rejected.** It cannot trigger today, and the pod that ran the attempt is deleted anyway.

## References

- [2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation](./2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation.md) — adds delete preconditions, overflow/zero duration rejection, and result-before-timeout precedence.

## Errata

- 2026-12-24: Extended by [2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation](./2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation.md). The decision is unchanged.
