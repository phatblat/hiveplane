# Plan: 2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation

Decision: [docs/decisions/2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation.md](docs/decisions/2026-12-24-harden-task-timeout-pod-deletion-and-duration-validation.md)

## Steps

- [ ] Pass `Preconditions { uid, resource_version }` in `delete_task_pod` and treat `404`/`409`/`412` as non-fatal in `crates/hiveplane-operator/src/controllers/task.rs`.
- [ ] Update `parse_duration` to use `checked_mul` and reject zero durations (`0s`, `0m`, `0h`, `0d`).
- [ ] Validate `spec.timeout` and `spec.approval.timeout` in `crates/hiveplane-operator/src/webhook/validate.rs`.
- [ ] Reorder `reconcile_running` to inspect `hiveplane.dev/task-result` before evaluating timeout.
- [ ] Add unit tests in `task_test.rs` and `validate.rs`, update docs, and delete the backlog item.

## Verification

- `just test`, `rustfmt --edition 2024 --check`, and diff-scoped `cargo clippy`.

## Status

Decision accepted; starting implementation.
