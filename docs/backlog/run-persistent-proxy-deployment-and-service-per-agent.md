# Run persistent proxy Deployment and Service per Agent

## Problem

The `Agent` controller (`crates/hiveplane-operator/src/controllers/agent.rs`) currently reconciles a `Deployment` whose Pods bundle the `agent` container and the `hiveplane-proxy` sidecar together. To decouple proxy lifecycle from ephemeral task Pods, each `Agent` needs its own persistent 1-replica `hiveplane-proxy` `Deployment` and ClusterIP `Service` (`proxy-<agent>:9099`) that stays warm, holds the Agent's provider/gateway Secret and `ctrl` gRPC stream, and serves all concurrent task Pods for that Agent.

## Outcome

- Reconciling an `Agent` creates/updates a 1-replica `hiveplane-proxy` `Deployment` (`proxy-<agent>`) and ClusterIP `Service` (`proxy-<agent>:9099`) in the Agent's namespace, owned by the `Agent`.
- Only `proxy-<agent>` mounts the Agent's `secretRef`, `HIVEPLANE_CTRL_SHARED_TOKEN`, and projected workload-identity token; it keeps a single long-lived gRPC stream to `hiveplane-ctrl`.
- A per-Agent proxy `NetworkPolicy` restricts TCP `9099` ingress to Pods in the same namespace labeled `hiveplane.dev/agent: <agent>` and allows egress to `hiveplane-ctrl:9090`, DNS, and upstream provider/`omp auth-gateway` endpoints.
- The operator exposes `OMP_PROXY_URL` (`http://proxy-<agent>:9099/omp`) alongside `OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`, `GEMINI_BASE_URL`, and `OLLAMA_BASE_URL` pointing to `proxy-<agent>:9099`.
- `Agent` status reflects proxy readiness and active task Pod count rather than Deployment agent replicas.
- Unit tests in `agent_test.rs` and chart/live tests verify the proxy Deployment, Service, NetworkPolicy, and secret isolation.

## Notes

- Implements part of [2026-12-24-persistent-proxy-with-ephemeral-task-pods](../decisions/2026-12-24-persistent-proxy-with-ephemeral-task-pods.md) and [2026-12-24-run-shared-omp-auth-gateway-and-broker](../decisions/2026-12-24-run-shared-omp-auth-gateway-and-broker.md).
- Wait until those decisions are accepted before implementing; `CHARTER.md` will also need an update when the fork departs from upstream's sidecar Deployment model.
