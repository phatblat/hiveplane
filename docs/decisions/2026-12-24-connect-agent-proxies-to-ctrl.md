# Connect agent proxies to ctrl

## Issue

An Agent's `budget` governs nothing because the proxy sidecar never connects to hiveplane-ctrl. The operator gives the proxy ctrl's HTTP URL (`http://hiveplane-ctrl.<ns>.svc.cluster.local:8080`) as `HIVEPLANE_CTRL_ADDRESS`, which the proxy dials as gRPC; ctrl serves gRPC on 9090. Behind that sit four more defects: the fail mode is hardcoded to `open`, closed mode does not block before the first connection or during the first minute of an outage, the workload token is read once although it expires after an hour, and Gemini requests fail before the allowlist check because the model is named in the URL path. ctrl's NetworkPolicy also admits agents by `podSelector` only, so agents in tenant namespaces cannot reach it. This is part one of the backlog item [Enforce model allowlists and budgets on agents](../backlog/enforce-model-allowlists-and-budgets-on-agents.md); budget accounting is a separate decision.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- The proxy treats `HIVEPLANE_CTRL_ADDRESS` as ctrl's gRPC address. The operator uses the same variable name for its own HTTP calls to ctrl and must keep doing so.
- ctrl's Service already has a `grpc` port. The chart renders both ports.
- The projected workload token has a one hour TTL.
- Open mode must keep serving requests when ctrl is unreachable; closed mode is opt-in.
- The fork stays close to upstream, so fixes are small and local.

## Argument

Every later budget feature depends on the stream connecting, so the connection and the setting that decides what an unconnected proxy does come first. The address is made an explicit operator setting, because deriving a gRPC URL from the HTTP one would hide the second port.

## Architectural Decision

1. The operator reads ctrl's gRPC URL from `HIVEPLANE_CTRL_GRPC_ADDRESS` and gives it to every proxy as `HIVEPLANE_CTRL_ADDRESS`. The default is `http://hiveplane-ctrl.<operator-namespace>.svc.cluster.local:9090`. The operator's own HTTP calls keep `HIVEPLANE_CTRL_ADDRESS`. The chart renders the gRPC URL from the same port as ctrl's Service, and a test fails when they differ.
2. Fail mode is a setting: `spec.budget.failMode: open|closed` on an Agent, otherwise the operator's `HIVEPLANE_DEFAULT_FAIL_MODE`, which the chart sets from `ctrl.defaultFailMode` (default `open`). The resolved value goes both to ctrl's registration and to the proxy's `HIVEPLANE_FAIL_MODE`.
3. In closed mode a proxy that has never received ctrl state refuses requests with 429 `ctrl disconnected: fail-closed mode`. After a connection drops it serves its cached state for a 30 s grace period, then refuses. Open mode is unchanged.
4. The proxy re-reads its workload-identity token file on every connection attempt.
5. On the `gemini` route the model name comes from the URL path segment `models/<model>[:<method>]`.
6. ctrl's ingress NetworkPolicy admits `app.kubernetes.io/name: hiveplane-agent` pods from every watched namespace.

## Consequences

- Closed mode before the address is right blocks every request, which is why the address is fixed in the same change as the setting.
- The default stays `open`, so an upgrade changes enforcement only through the allowlist and budget values already set on Agents.
- Agents that already run `sandboxLevel: basic` still cannot reach ctrl; in-cluster egress for that sandbox is its own backlog item.

## Positions

- **Derive the gRPC URL from the HTTP URL. Rejected.** It hides which port is meant and breaks when either port changes.
- **A chart-only fail mode. Rejected.** One Agent may be safety-critical while the rest tolerate an outage.
- **A single pull request for the connection and the accounting. Rejected.** The connection is safe to land alone and the accounting is a large review.

## Errata

- 2026-12-24: Extended by [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md). The decision is unchanged.
- 2026-12-24: Extended by [2026-12-24-tighten-gemini-path-model-extraction](./2026-12-24-tighten-gemini-path-model-extraction.md). The decision is unchanged.
- 2026-12-24: Extended by [2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy](./2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy.md). The decision is unchanged.
