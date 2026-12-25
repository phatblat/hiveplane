# Allow hiveplane-ctrl egress in sandbox NetworkPolicies

## Issue

This decision extends [2026-12-24-connect-agent-proxies-to-ctrl](./2026-12-24-connect-agent-proxies-to-ctrl.md).

`build_egress_rules` (`crates/hiveplane-operator/src/sandbox/network.rs`) allows egress only to cluster DNS and the Agent's resolved `allowedEndpoints` CIDRs. Because the `hiveplane-proxy` sidecar shares the agent pod's network namespace, enabling `sandboxLevel: basic` (the default) or `strict` on a cluster that enforces `NetworkPolicy` blocks the proxy sidecar from reaching `hiveplane-ctrl`, forcing clusters to disable sandboxing with `sandboxLevel: none`.

**Gap found and revised:** The backlog item also asked to add a `namespaceSelector` to `deploy/helm/hiveplane/templates/ctrl-networkpolicy.yaml` so ctrl admits agent pods from watched tenant namespaces. That ingress rule was already implemented in `7583c2f` ([2026-12-24-connect-agent-proxies-to-ctrl](./2026-12-24-connect-agent-proxies-to-ctrl.md), clause 6) and is asserted by `just chart-test`. Only the agent pod's egress NetworkPolicy in `crates/hiveplane-operator/src/sandbox/network.rs` remains.

## Status

This is a proposal that is **awaiting review**.

## Assumptions and Constraints

- The Helm chart labels `hiveplane-ctrl` pods with `app.kubernetes.io/name: hiveplane-ctrl` in the release namespace, which the operator receives via `HIVEPLANE_OPERATOR_NAMESPACE` (default `"hiveplane"`).
- The operator already knows ctrl's gRPC URL (`ProxySettings.ctrl_grpc_url`, default port `9090` from `hiveplane_core::ctrl::GRPC_PORT`).
- Kubernetes namespaces automatically carry the `kubernetes.io/metadata.name` label (already relied on by `dns_egress_rule` and `ctrl-networkpolicy.yaml`).
- Resolving Service hostnames to `/32` `IPBlock` entries breaks whenever `hiveplane-ctrl` pods roll; selector-based `NetworkPolicyPeer` rules track pod IPs dynamically.

## Argument

Emitting a narrow selector-based egress rule (`namespaceSelector` matching ctrl's namespace + `podSelector` matching `app.kubernetes.io/name: hiveplane-ctrl` on TCP ctrl gRPC port) lets the proxy sidecar reach `hiveplane-ctrl` in both `basic` and `strict` sandboxes without opening any other in-cluster destination and without relying on fragile `/32` IP resolution.

## Architectural Decision

1. `ProxySettings` carries `ctrl_namespace: String` (set from `HIVEPLANE_OPERATOR_NAMESPACE`, defaulting to `"hiveplane"` when blank or unset) and provides `ctrl_egress_target(&self) -> CtrlEgressTarget` with ctrl's namespace and TCP port parsed from `ctrl_grpc_url` (falling back to `hiveplane_core::ctrl::GRPC_PORT`, 9090).
2. `build_egress_rules` in `crates/hiveplane-operator/src/sandbox/network.rs` appends a single narrow TCP egress rule targeting `namespaceSelector: { kubernetes.io/metadata.name: <ctrl_namespace> }` and `podSelector: { app.kubernetes.io/name: hiveplane-ctrl }` on TCP `<ctrl_grpc_port>`.
3. This ctrl egress rule is emitted whenever `needs_network_policy(agent)` is true (`sandboxLevel: basic` and `strict`), because the proxy sidecar shares the agent pod in both modes while all other in-cluster destinations remain blocked.

## Consequences

- Agents running under `sandboxLevel: basic` (the default) or `strict` on NetworkPolicy-enforcing clusters can reach `hiveplane-ctrl` without falling back to `sandboxLevel: none`.
- No broad cluster CIDR is opened; every other in-cluster Service remains blocked unless explicitly listed in `allowedEndpoints`.
- If `hiveplane-ctrl` is deployed in a namespace other than `HIVEPLANE_OPERATOR_NAMESPACE`, the operator would need a dedicated `HIVEPLANE_CTRL_NAMESPACE` override (not needed for the chart's single-release topology).

## Positions

- **Resolve `hiveplane-ctrl`'s hostname to `/32` `IPBlock` CIDRs via `allowedEndpoints`. Rejected.** Stale across ctrl pod restarts and fails against Service ClusterIPs on many CNIs.
- **Allow egress to the entire release namespace or cluster CIDR. Rejected.** Exposes operator metrics/webhook ports and unrelated cluster Services to sandboxed agent containers.
- **Allow ctrl egress only in `basic` and block it in `strict`. Rejected.** In `strict` mode the proxy sidecar still lives in the agent pod and needs ctrl for allowlist and budget enforcement.
