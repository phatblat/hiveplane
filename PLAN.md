# Plan: 2026-12-24-run-shared-omp-auth-gateway-and-broker

Decision: [docs/decisions/2026-12-24-run-shared-omp-auth-gateway-and-broker.md](docs/decisions/2026-12-24-run-shared-omp-auth-gateway-and-broker.md)

## Steps

- [ ] Inject `OMP_PROXY_URL=http://localhost:9099/omp` in `build_agent_env` (`crates/hiveplane-operator/src/controllers/agent.rs`) + unit test
- [ ] Add `ApiServerEgressTarget` parsing (`HIVEPLANE_APISERVER_EGRESS_TARGETS` + `KUBERNETES_SERVICE_HOST:PORT`) in `crates/hiveplane-operator/src/context.rs` and `main.rs`, emit TCP egress rules in `crates/hiveplane-operator/src/sandbox/network.rs`, wire `sandbox.apiServerEndpoints` in `deploy/helm/hiveplane/{values.yaml,templates/deployment.yaml,test-rendering.sh}` + unit tests
- [ ] Build reference long-running `omp` agent runner in `examples/omp-agent/` (`agent.py`, `Dockerfile`, `agent.yaml`, `README.md`, `test_agent.py`) compatible with `readOnlyRootFilesystem: true` and verified locally against a real `omp`, `hiveplane-proxy`, `omp auth-gateway`, and mock Kubernetes API
- [ ] Update `DESIGN.md`, `CHANGELOG.md`, `CHARTER.md`, `ROADMAP.md`, `docs/backlog/spawn-and-purge-ephemeral-task-pods.md`, and remove `docs/backlog/build-reference-ephemeral-omp-agent-runner.md`

## Verification

- `rustfmt --edition 2024 --check` on touched `.rs` files
- Diff-scoped `cargo clippy -p hiveplane-operator --all-targets -- -D warnings`
- `just test`
- `just chart-test`
- `python3 -m unittest discover -s examples/omp-agent -v`
- End-to-end local `omp` runner smoke test against real `omp` + `hiveplane-proxy` + `omp auth-gateway` + mock Kubernetes API

## Status

Starting implementation in worktree `/Users/phatblat/.worktrees/dev-_GITHUB-phatblat-hiveplane/feat/shared-omp-runner-and-apiserver-egress`.
