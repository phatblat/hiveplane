# Repository Guidelines

This is a fork of [selmant/hiveplane](https://github.com/selmant/hiveplane). [CHARTER.md](CHARTER.md) says why it exists and [DESIGN.md](DESIGN.md) says where it differs from upstream.

## Commands

- `just test`: the tests of the crates the fork patches (core, proxy, operator).
- `just omp-format-check [omp-binary]`: runs a real omp client through the proxy to a real `omp auth-gateway` with a mock upstream. Run it before changing the omp version on either side of the proxy; `OMP_CLIENT_BIN` and `OMP_GATEWAY_BIN` test a pair of versions.
- `just backlog` (alias `just bl`): lists open backlog items; `just backlog new "<title>"` files one.

Building needs a Rust toolchain and `protoc`. Running the format check also needs `python3` and an `omp` binary.

## Conventions

- **Stay close to upstream.** One commit per patch, touching only what the patch needs. Do not reformat or lint-fix upstream code: `cargo fmt --all` and `cargo clippy` report differences in files the fork does not touch, and those stay as upstream wrote them.
- **Format and lint your own lines.** `cargo fmt --all -- --check` and `cargo clippy --workspace --all-targets -- -D warnings` must report nothing in the lines a patch adds or changes.
- **Test every behavior change**, and update [DESIGN.md](DESIGN.md) and [CHANGELOG.md](CHANGELOG.md) in the same commit when the difference from upstream changes.
- **Commits** follow Conventional Commits: `<type>: <imperative summary>`.

## Agent skills

- **Docs**: [Conventional Docs](https://github.com/phatblat/conventional-docs); the Artifacts table in `CHARTER.md` says where each document lives.
- **Changelog**: `CHANGELOG.md` is hand-curated under [Keep a Changelog 2.0.0](https://keepachangelog.com/en/2.0.0/); add entries under `## [Unreleased]`. The fork has no releases; consumers pin a commit.
