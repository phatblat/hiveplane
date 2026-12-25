# Keep agent config in ctrl across restarts

## Problem

ctrl keeps each Agent's allowlist and budget in an in-memory `AgentStore` and its usage in an in-memory ledger. After a ctrl restart both are empty, so every proxy that reconnects receives an empty allowlist and no limits, and enforcement is off until the operator next pushes each Agent's config, which it does only when it reconciles that Agent. A restart in the middle of an hour also forgets what each Agent has used so far; proxies' snapshots only restore what their own pods have counted.

## Outcome

- After ctrl restarts, a reconnecting proxy gets the Agent's allowlist and budget without waiting for the operator, or the operator re-pushes every Agent's config when ctrl comes back.
- A test restarts ctrl between a config push and a proxy connection and shows the limits still apply.

## Notes

- Found while making budgets hold. Usage already survives a proxy restart, since snapshots only raise totals.
- The operator could push on a timer, or ctrl could ask for configs when it starts, or ctrl could persist them; the choice is this item's design question.
