# Plan: 2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy

Decision: [docs/decisions/2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy.md](docs/decisions/2026-12-24-allow-ctrl-egress-in-sandbox-networkpolicy.md)

## Steps

- [ ] Add `ctrl_namespace` and `ctrl_egress_target()` to `ProxySettings` in `crates/hiveplane-operator/src/context.rs` and populate it from `operator_namespace` in `crates/hiveplane-operator/src/main.rs`.
- [ ] Add `CtrlEgressTarget` and `ctrl_egress_rule` to `crates/hiveplane-operator/src/sandbox/network.rs` and wire it through `build_network_policy` and `build_egress_rules`.
- [ ] Pass `ctx.proxy_settings.ctrl_egress_target()` in `crates/hiveplane-operator/src/controllers/agent.rs`.
- [ ] Add unit tests in `sandbox/network.rs` and `context.rs`, update docs (including removing the basic-sandbox gap from `DESIGN.md`), and delete the backlog item.

## Verification

- `just test`, `just chart-test`, `rustfmt --edition 2024 --check`, and diff-scoped `cargo clippy`.

## Status

Decision accepted; starting implementation.
