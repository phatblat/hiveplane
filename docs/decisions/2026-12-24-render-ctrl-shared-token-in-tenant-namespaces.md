# Render ctrl shared token Secret in watched tenant namespaces

## Issue

When `ctrl.sharedToken` is set in the Helm chart, `deploy/helm/hiveplane/templates/ctrl-shared-token-secret.yaml` creates `hiveplane-ctrl-shared-token` only in `.Release.Namespace`. However, `build_proxy_env` in `crates/hiveplane-operator/src/controllers/agent.rs` injects a required `secretKeyRef` (`optional: false`) to `hiveplane-ctrl-shared-token` into every Agent pod's proxy sidecar. Because a Kubernetes Pod can only reference Secrets in its own namespace, every Agent pod in a watched tenant namespace fails with `CreateContainerConfigError` as soon as `ctrl.sharedToken` is configured.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- The Helm chart already renders per-namespace resources across `.Values.watchNamespaces` (for example `tenant-role.yaml` and `tenant-rolebinding.yaml`).
- A headline RBAC invariant asserted by `deploy/helm/hiveplane/test-rendering.sh` is that the operator's tenant Role grants **zero** `secrets` permissions.
- `.Values.watchNamespaces` may be empty (defaulting to `.Release.Namespace`), may omit `.Release.Namespace`, or may explicitly include `.Release.Namespace` alongside tenant namespaces (or duplicate a namespace name).

## Argument

Rendering `hiveplane-ctrl-shared-token` in the Helm chart across `.Release.Namespace` and every unique namespace in `.Values.watchNamespaces` solves `CreateContainerConfigError` at deploy time without granting the operator `secrets` write RBAC in tenant namespaces and without manual Secret copying. Deduplicating the namespace list prevents duplicate Secret manifests when `.Release.Namespace` appears in `watchNamespaces`.

## Architectural Decision

1. When `.Values.ctrl.sharedToken` is non-empty, `deploy/helm/hiveplane/templates/ctrl-shared-token-secret.yaml` renders `hiveplane-ctrl-shared-token` in `.Release.Namespace` (for `hiveplane-ctrl` and `hiveplane-operator`) and in every unique namespace in `.Values.watchNamespaces`, deduplicating repeated entries so each namespace receives exactly one Secret.
2. The operator's tenant Role (`deploy/helm/hiveplane/templates/tenant-role.yaml`) remains unchanged with zero `secrets` rules.
3. `deploy/helm/hiveplane/test-rendering.sh` asserts that `ctrl.sharedToken` renders the Secret in `.Release.Namespace` and every watched tenant namespace, emits no duplicates when `.Release.Namespace` is also in `watchNamespaces`, and emits zero Secrets when `ctrl.sharedToken` is empty.

## Consequences

- Setting `ctrl.sharedToken` works out of the box for Agents in every watched tenant namespace with no manual Secret copying and no tenant `secrets` RBAC on the operator.
- Adding a new namespace to `watchNamespaces` requires a `helm upgrade` to create its tenant Role, RoleBinding, and shared-token Secret together, matching the existing tenant onboarding flow.

## Positions

- **Have the operator copy the Secret into each Agent's namespace at reconcile time. Rejected.** Requires granting `secrets` write permission in every tenant Role, violating the chart's no-tenant-secrets RBAC invariant.
- **Require operators to copy `hiveplane-ctrl-shared-token` manually into each tenant namespace. Rejected.** Error-prone and breaks every watched tenant namespace on first `ctrl.sharedToken` rollout.
