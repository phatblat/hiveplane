# Key ctrl budgets by namespace and agent

## Problem

ctrl keys its usage ledger, its Agent configs and its streams by the Agent's name alone (`BudgetLedger`, `AgentStore` and `ActiveAgentStreamRegistry` in `crates/hiveplane-ctrl`). Two Agents with the same name in different namespaces share one budget, one allowlist and one hourly total: the second one's configuration overwrites the first, and their usage adds up. A proxy's handshake does carry the namespace, but ctrl does not use it.

## Outcome

- Two Agents named alike in different namespaces each get their own allowlist and budget, and usage in one never counts against the other.
- The operator's calls to ctrl's HTTP API name the namespace as well as the Agent.
- A test registers two same-named Agents in two namespaces and shows their totals stay apart.

## Notes

- Found while making budgets hold across replicas; the per-pod stream key added there is `<agent>/<pod>` and has the same limit.
- The proxy streams, ctrl's `/v1/agents/{id}/config` and `/usage` routes, and `AgentStatus.tokenUsage` all carry the bare name today.
