# Give tenant namespaces the ctrl shared token

## Problem

When `ctrl.sharedToken` is set, the chart creates the `hiveplane-ctrl-shared-token` Secret only in the release namespace (`ctrl-shared-token-secret.yaml`). The operator adds a `secretKeyRef` to it, with `optional: false`, to the proxy sidecar of every Agent (`build_proxy_env` in `controllers/agent.rs`). A pod can only reference a Secret in its own namespace, so every agent pod in a watched tenant namespace fails with `CreateContainerConfigError` as soon as a shared token is configured.

This was found by reading the code while connecting proxies to ctrl; it has not been run on a cluster, since the live suite does not set `ctrl.sharedToken`.

## Outcome

- With `ctrl.sharedToken` set, an Agent's pod starts in a watched tenant namespace and its proxy authenticates to ctrl with the token.
- The token is not copied by hand into each namespace.
- A test fails when an agent pod's Secret reference does not resolve in its own namespace.

## Notes

- The chart already renders per-namespace Roles from `watchNamespaces` (`tenant-role.yaml`); the Secret could be rendered the same way.
- The operator could instead create or copy the Secret into an Agent's namespace; that needs `secrets` write on tenant namespaces, which the tenant Role does not grant.
