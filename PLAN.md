# Plan: 2026-12-24-render-ctrl-shared-token-in-tenant-namespaces

Decision: [docs/decisions/2026-12-24-render-ctrl-shared-token-in-tenant-namespaces.md](docs/decisions/2026-12-24-render-ctrl-shared-token-in-tenant-namespaces.md)

## Steps

- [ ] Update `deploy/helm/hiveplane/templates/ctrl-shared-token-secret.yaml` to render `hiveplane-ctrl-shared-token` in `.Release.Namespace` and every unique namespace in `.Values.watchNamespaces`.
- [ ] Add Helm rendering assertions to `deploy/helm/hiveplane/test-rendering.sh` verifying per-namespace Secret rendering, deduplication when `.Release.Namespace` is in `watchNamespaces`, and absence when `ctrl.sharedToken` is empty.
- [ ] Update docs and delete the backlog item.

## Verification

- `just chart-test` and `just test`.

## Status

Decision accepted; starting implementation.
