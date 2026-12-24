# Plan: 2026-12-24-delete-a-timed-out-agent-pod

Decision: [docs/decisions/2026-12-24-delete-a-timed-out-agent-pod.md](docs/decisions/2026-12-24-delete-a-timed-out-agent-pod.md)

## Steps

- [ ] `controllers/task.rs`: add `delete_task_pod`, call it in the timeout branch and the "Pod terminated" branch before `handle_failure`, and drop the previous-pod check from `pod_is_available_for_task`, which also skips a pod with a `deletionTimestamp`.
- [ ] Grant pods `delete` in `tenant-role.yaml` and `rbac_preflight.rs`, and update the preflight test.
- [ ] Reject an unreadable `spec.timeout` in `webhook/validate.rs`.
- [ ] Unit tests for pod availability and timeout validation.
- [ ] Live scenarios `task-timeout-single-replica` and `task-timeout-queue-depth`.
- [ ] `DESIGN.md`, `CHANGELOG.md`, `CHARTER.md` Route; delete the backlog file and its `ROADMAP.md` line.

## Verification

- `just test`, `cargo clippy --workspace --all-targets -- -D warnings` and `cargo fmt --all -- --check` clean on added lines, and `bash deploy/helm/hiveplane/test-rendering.sh`.
- The live kind suite: `agent-template-and-task` and both timeout scenarios pass.

## Status

Decision accepted; no code written yet.
