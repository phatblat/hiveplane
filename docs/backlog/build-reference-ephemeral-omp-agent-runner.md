# Build reference ephemeral omp agent runner

## Problem

The fork supports `provider: omp` in `hiveplane-operator` and `hiveplane-proxy`, and `scripts/omp-format-check.py` exercises `omp -p` locally against a mock upstream, but there is no container image or reference runner in the repository showing how an `omp` agent runs inside a Hiveplane task Pod under `readOnlyRootFilesystem: true` with zero Kubernetes API access against a shared `omp auth-broker` and `omp auth-gateway`.

## Outcome

- A reference `omp` agent runner (for example under `examples/omp-agent/`) builds as a non-root container image compatible with `readOnlyRootFilesystem: true` (`HOME=/tmp`).
- At container startup, the entrypoint writes `$HOME/.omp/agent/models.yml` configuring `transport: pi-native`, `baseUrl: $OMP_PROXY_URL`, and `apiKey: OMP_PROXY_TOKEN`, reads `/task/prompt`, runs `omp -p --no-extensions --model "$HIVEPLANE_MODEL_NAME"`, and exits with `omp`'s exit code — making zero Kubernetes API calls.
- Documentation covers wiring `Agent.spec.template.model` (`provider: omp`, `baseUrl` pointing to the shared `omp auth-gateway`, `secretRef` holding a scoped client token) and required `NetworkPolicy` egress when `sandboxLevel: basic` is enabled.
- An end-to-end verification (extending `scripts/omp-format-check.py` or a live kind scenario) runs the container image against `hiveplane-proxy` and a shared `omp auth-broker` + `omp auth-gateway` backed by a mock upstream and verifies token/cost metering.

## Notes

- Implements [2026-12-24-run-shared-omp-auth-gateway-and-broker](../decisions/2026-12-24-run-shared-omp-auth-gateway-and-broker.md).
- Depends on `run-persistent-proxy-deployment-and-service-per-agent.md` and `spawn-and-purge-ephemeral-task-pods.md` (or can target `http://localhost:9099/omp` first if tested before the ephemeral-pod switch).
