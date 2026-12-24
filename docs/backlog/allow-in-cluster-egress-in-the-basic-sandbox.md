# Allow in-cluster egress in the basic sandbox

## Problem

The `basic` sandbox's NetworkPolicy allows DNS and the Agent's `allowedEndpoints` only (`build_egress_rules` in `crates/hiveplane-operator/src/sandbox/network.rs`). The proxy sidecar shares the agent pod, so the policy also cuts the proxy off from `hiveplane-ctrl`, which runs in another namespace and is not an `allowedEndpoints` entry an agent should have to declare. `allowedEndpoints` hostnames are resolved to `/32` IP blocks, which cannot name a Service's pods reliably. A deployment that wants ctrl reachable therefore has to run every agent with `sandboxLevel: none`, which isolates nothing.

This matters on a cluster that enforces NetworkPolicy. OrbStack 2.2.5 (Kubernetes `v1.36.5+orb1`) does: on 2026-12-23 a deny-all egress policy on an agent pod made its DNS lookups fail and refused its TCP connect to the API server's Service address. phatlab runs its agents with `sandboxLevel: none` for this reason.

## Outcome

- An agent with `sandboxLevel: basic` reaches `hiveplane-ctrl` and nothing else in the cluster, besides DNS and its `allowedEndpoints`.
- Ctrl's own ingress policy (`deploy/helm/hiveplane/templates/ctrl-networkpolicy.yaml`) admits the agent pod on TCP 9090 (gRPC), the port the sidecar needs, from the agent's namespace. With `ctrl.networkPolicy.enabled` it admits agents through a bare `podSelector`, which matches only ctrl's own namespace, so an agent in another namespace stays blocked until that policy gains a `namespaceSelector`. The alternative is to state that same-namespace is the supported topology.
- A unit test on `build_egress_rules` covers the ctrl rule, and a live check on a cluster that enforces NetworkPolicy shows an agent with `sandboxLevel: basic` reaching ctrl but not another in-cluster Service.

## Notes

- `crates/hiveplane-operator/src/sandbox/network.rs`: `build_egress_rules`, which emits DNS and the resolved `allowedEndpoints` only.
- The design question is how to name ctrl without a `/32`. One candidate is a `namespaceSelector` on the ctrl namespace plus a `podSelector` on `app.kubernetes.io/name: hiveplane-ctrl`, on the ctrl port.
- The operator already derives ctrl's namespace from `HIVEPLANE_OPERATOR_NAMESPACE` (`crates/hiveplane-operator/src/main.rs:143`); it does not yet know ctrl's pod labels or port, so the item must decide where those come from.
