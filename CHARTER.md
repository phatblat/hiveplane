# Charter

## Why this exists

This is a fork of [selmant/hiveplane](https://github.com/selmant/hiveplane), a Kubernetes-native runtime control plane for AI agent workloads. Upstream's only commit is its initial open-source release, and at that commit an operator-managed agent cannot reach a model: the proxy sidecar never receives a provider key. The fork carries the patches that make Hiveplane usable in the phatlab homelab, where it runs as an experiment built from a pinned commit of this repository.

## Goals

- Keep an agent's container free of credentials: every model call goes through the proxy sidecar, which holds the only key.
- Let an agent's omp reach any model its `omp auth-gateway` client token allows, over omp's pi-native transport, with the proxy still metering and gating each request.
- Stay close to upstream. Each patch is one commit that changes only what it needs, so the fork can be rebased onto a new upstream release or offered upstream.
- Catch a change in omp's wire format before it reaches the cluster, with a check that an omp upgrade runs.

## Artifacts

| Artifact | Location |
| --- | --- |
| Charter | [CHARTER.md](CHARTER.md) |
| Design | [DESIGN.md](DESIGN.md) |
| Decisions | [docs/decisions/](docs/decisions/) |
| Roadmap | [ROADMAP.md](ROADMAP.md) |
| Backlog | [docs/backlog/](docs/backlog/) |
| Changelog | [CHANGELOG.md](CHANGELOG.md) |

Upstream's own documentation stays where upstream keeps it: [README.md](README.md) and `deploy/`.

## Route

The fork carries twenty-two patches on upstream `87bc000`. What comes next is in [ROADMAP.md](ROADMAP.md).
