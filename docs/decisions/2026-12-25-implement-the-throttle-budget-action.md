# Implement the throttle budget action

## Issue

This decision extends [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md) and supersedes its clause 4 treatment of `action: throttle` as blocking all traffic.

`spec.budget.action: throttle` is accepted by the `Agent` CRD and admission webhook, but nothing throttles. In `crates/hiveplane-operator/src/controllers/agent.rs`, `apply_budget_action` treats `Throttle` identically to `Pause` (scaling the Agent Deployment to `0` replicas once exceeded). In `crates/hiveplane-ctrl`, `AgentConfig::budget_blocks` is a boolean (`action != "alert"`), so `throttle` sets `allow_traffic = false` once spent and blocks every request identically to `pause`.

**Gaps found and revised:**

- The live test scenario `budget-throttle-enforcement` (`crates/hiveplane-operator/tests/live_operator_kind.rs`) runs with `minReplicas: 1, maxReplicas: 1`, `maxTokensPerHour: 1`, `action: throttle`, and currently passes only because both the operator (scaling to `0`) and `ctrl` (`allow_traffic = false`) pause the Agent. Under proxy-side rate limiting, the scenario must verify that the Agent stays running (`desiredReplicas == 1`, not paused to `0`) while immediate follow-up requests exceed the throttled rate and receive `429 Too Many Requests` from the proxy.

## Status

This is a proposal that is **accepted**.

## Assumptions and Constraints

- `EnforcementState` uses proto3 (`crates/hiveplane-grpc/proto/agent_stream.v1.proto`), so adding a new `uint32` field (`throttle_requests_per_minute`) is wire-compatible (defaults to `0`, meaning not throttled).
- `BudgetConfig` in `hiveplane-core` is deserialized by `hiveplane-api` and `hiveplane-operator`; any new CRD field must be `Option` with `#[serde(default)]` for backward compatibility.
- Many Agents run with `minReplicas: 1, maxReplicas: 1` (and future ephemeral task Pods will decouple execution from Deployment replicas), so throttling must remain meaningful for a single-replica Agent.

## Argument

Enforcing a proxy-side sliding-window request rate limit (returning `429 Too Many Requests` with `Retry-After`) while keeping the Agent's replicas running gives `action: throttle` distinct, predictable semantics between `pause` (zero traffic, zero replicas) and `alert` (unlimited traffic). Recording forwarded LLM request timestamps in a 60-second sliding window (even prior to entering the throttled state) ensures that the request pushing an Agent over budget already occupies the initial slot, preventing an immediate post-exceed burst while still allowing up to `throttleRequestsPerMinute` requests per minute as the 60-second window slides. Returning `429` with an accurate `Retry-After` avoids tying up proxy tasks or triggering opaque HTTP client timeouts (unlike request sleeping/pacing), and works identically for 1-replica and multi-replica Agents (unlike replica reduction).

## Architectural Decision

1. **CRD field and documented semantics (`hiveplane-core`).** Add optional `spec.budget.throttleRequestsPerMinute: Option<u32>` (`#[serde(default)]`) to `BudgetConfig`, defaulting to `1` request per minute when `action: throttle` is active and the field is omitted. Document on `BudgetAction` and `BudgetConfig`:
   - `pause`: blocks all LLM traffic and scales replicas to `0` once exceeded.
   - `alert`: logs warnings and never blocks traffic or scales down.
   - `throttle`: keeps replicas running and rate-limits LLM requests in the proxy to `throttleRequestsPerMinute` per 60-second sliding window (`429 Too Many Requests` + `Retry-After` above the limit) while exceeded.
2. **Admission validation (`hiveplane-operator`).** `validate_agent` rejects `spec.budget.throttleRequestsPerMinute == Some(0)` with a field-level error (`spec.budget.throttleRequestsPerMinute: must be at least 1`).
3. **Operator replica behavior and config push.** `apply_budget_action` keeps `computed_replicas` when `action == BudgetAction::Throttle` (only `Pause` and unset scale to `0`). `BudgetPayload` and `build_ctrl_payload` forward `throttle_requests_per_minute` to `ctrl`.
4. **Proto and `ctrl` enforcement state.** Add `uint32 throttle_requests_per_minute = 8;` to `EnforcementState` (`0` = not throttled; `> 0` = throttled to N requests per 60 seconds). Replace `AgentConfig::budget_blocks: bool` with a structured `CtrlBudgetAction` (`Pause | Alert | Throttle`) and `throttle_requests_per_minute: Option<u32>` (`effective_throttle_rpm()` defaults `None` or `Some(0)` defensively to `1`). When a budget is spent (`remaining_tokens <= 0 || remaining_cost_microdollars <= 0`):
   - `Pause`: `allow_traffic = false`, `throttle_requests_per_minute = 0`.
   - `Throttle`: `allow_traffic = true`, `throttle_requests_per_minute = effective_throttle_rpm()`.
   - `Alert` (or when budget is not spent): `allow_traffic = true`, `throttle_requests_per_minute = 0`.
   `cost_limited` remains `true` for `Pause` and `Throttle` whenever `max_cost_per_day` is set, and `false` for `Alert`.
5. **Proxy sliding-window rate limiter (`hiveplane-proxy`).** Propagate `throttle_requests_per_minute` into `CachedEnforcementState` and add a `ThrottleLimiter` (60-second sliding window of forwarded request timestamps, bounded to 10,000 entries) on `AppState`. On each request that passes `check_and_respond`, `refuse_unpriced`, and `safety_allowed_paths`:
   - If `throttle_requests_per_minute > 0` and enforcement is active (connected, within `GRACE_SECS`, or `fail_mode == "closed"`), and the 60-second window already contains at least `throttle_requests_per_minute` timestamps, reject with `429 Too Many Requests`, `Retry-After: <ceil remaining secs, minimum 1>`, and `{"error":"budget throttled: rate limit exceeded"}` without recording the rejected request.
   - Otherwise record the request timestamp and forward upstream.
   Disallowed models, unpriced models, and forbidden paths are rejected before touching the limiter so rejected calls do not consume throttle slots.

## Consequences

- `action: throttle` is now genuinely distinct from `pause`: Agents remain running and can make slow progress up to `throttleRequestsPerMinute` per minute while over budget, lifting back to full rate as soon as the hourly/daily budget window recovers.
- Multi-replica Agents enforce `throttleRequestsPerMinute` per proxy instance (matching proxy-local enforcement architecture without adding a per-request round-trip to `ctrl`).
- `live_operator_kind.rs`'s `budget-throttle-enforcement` scenario now asserts `desiredReplicas == 1` (not paused) alongside proxy-side throttle rejection.

## Positions

- **Proxy-side request pacing (sleeping/delaying requests). Rejected.** Holds agent HTTP connections and proxy tasks open, risking opaque client/task timeouts rather than explicit `429` + `Retry-After` backpressure.
- **Operator-side reduced replica count (capping replicas to 1 or half). Rejected.** A complete no-op for 1-replica Agents (`minReplicas: 1, maxReplicas: 1`) and does not slow an individual pod's LLM request rate.
- **Reject `action: throttle` at admission. Rejected.** Breaks existing `hiveplane-api` tests, demo seed scripts, and live scenarios that already configure `action: throttle`.

## References

- [2026-12-24-make-agent-budgets-hold](./2026-12-24-make-agent-budgets-hold.md) — parent decision whose clause 4 previously grouped `throttle` with `pause`.

## Errata

- 2026-12-25: `spec.budget.throttleRequestsPerMinute` is capped at `MAX_THROTTLE_REQUESTS_PER_MINUTE = 10_000` (matching the 10,000-entry proxy window bound) in both admission and `ctrl` HTTP validation, `ctrl` rejects unknown `budget.action` strings with `400`, and bodyless `GET /omp/...` model-discovery requests skip the throttle limiter so 1-RPM throttling does not starve `omp` turns. The decision is unchanged.
