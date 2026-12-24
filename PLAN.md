# Plan: 2026-12-24-connect-agent-proxies-to-ctrl

Decision: [docs/decisions/2026-12-24-connect-agent-proxies-to-ctrl.md](docs/decisions/2026-12-24-connect-agent-proxies-to-ctrl.md)

## Steps

- [ ] Core: `hiveplane_core::ctrl` port constants, `FailMode`, `BudgetConfig.fail_mode`; ctrl port defaults use the constants.
- [ ] Operator: `ProxySettings`, `HIVEPLANE_CTRL_GRPC_ADDRESS`, `HIVEPLANE_DEFAULT_FAIL_MODE`, fail mode resolution in the ctrl payload and the proxy env.
- [ ] Chart: operator env, ctrl NetworkPolicy namespaceSelector, rendering assertions, `just chart-test`.
- [ ] Proxy: closed-mode timing, initial state from config, token re-read per attempt, Gemini model from the path.
- [ ] Tests: ctrl and proxy end to end over gRPC, Gemini and closed-mode integration tests.
- [ ] Live suite builds and loads the ctrl image.
- [ ] `DESIGN.md`, `CHANGELOG.md`, `CHARTER.md` Route; file the two follow-up backlog items.

## Verification

- `just test`, `just chart-test`, clippy and `fmt --check` clean on added lines.
- The live kind suite passes through `budget-throttle-enforcement`; the first failure is `budget-alert-no-block`, fixed by the next decision.

## Status

Decision accepted; no code written yet.
