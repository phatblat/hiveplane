# Allow in-cluster egress in the basic sandbox

## Problem

The `basic` sandbox's NetworkPolicy allows DNS and the Agent's `allowedEndpoints` only (`build_egress_rules` in `crates/hiveplane-operator/src/sandbox/network.rs`). The proxy sidecar shares the agent pod, so the policy also cuts the proxy off from `hiveplane-ctrl`, which runs in another namespace and is not an `allowedEndpoints` entry an agent should have to declare. `allowedEndpoints` hostnames are resolved to `/32` IP blocks, which cannot name a Service's pods reliably. A deployment that wants ctrl reachable therefore has to run every agent with `sandboxLevel: none`, which isolates nothing.

This matters on a cluster that enforces NetworkPolicy. OrbStack 2.2.5 (Kubernetes `v1.36.5+orb1`) does: on 2026-12-23 a deny-all egress policy on an agent pod made its DNS lookups fail and refused its TCP connect to the API server's Service address. phatlab runs its agents with `sandboxLevel: none` for this reason.

## Outcome

- An agent with `sandboxLevel: basic` reaches `hiveplane-ctrl` and nothing else in the cluster, besides DNS and its `allowedEndpoints`.
