# Implement the throttle budget action

## Problem

`spec.budget.action: throttle` is accepted, but nothing throttles. The operator's `apply_budget_action` (`controllers/agent.rs`) treats it like `pause`: once the budget is exceeded it scales the Agent to zero replicas, with a comment saying throttling is not implemented. ctrl treats it like `pause` as well, refusing traffic once a budget is spent. The live suite's `budget-throttle-enforcement` scenario therefore passes by asserting pause behaviour.

## Outcome

- The CRD and the docs say what `throttle` does, and an Agent with `action: throttle` does that rather than pausing.
- A test covers the throttled state, and the live scenario asserts it instead of a pause.

## Notes

- Candidates are a request rate limit once the budget is spent, or a reduced replica count. Which one is this item's design question.
- Until it is implemented, admission could reject `throttle` instead of accepting a value that behaves as `pause`.
