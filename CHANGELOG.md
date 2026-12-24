# Changelog

All notable changes this fork makes to [selmant/hiveplane](https://github.com/selmant/hiveplane) will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/2.0.0/). The fork has no releases: consumers pin a commit.

## [Unreleased]

### Added

- `provider: omp` on an Agent's model. The proxy sidecar forwards omp's pi-native transport to an `omp auth-gateway` named by `baseUrl`, authenticating with the client token in `secretRef`.
- `spec.template.model.baseUrl`, an upstream base URL for the `openai`, `anthropic` and `google` providers.
- `hiveplane_proxy_usage_unreadable_total`, which counts successful omp gateway responses the proxy could not meter.
- `just omp-format-check`, which checks an omp version against the proxy's reading of the pi-native format.

### Changed

- The proxy accepts request bodies up to 128 MiB (was 10 MiB) and answers 413 above that.
- The operator's tenant Role grants pods `delete`, and admission rejects a `spec.timeout` the operator cannot read (it was ignored).

### Fixed

- An Agent's `secretRef` now reaches the proxy sidecar as the provider's API key. Before, no cloud provider route was registered in an operator-managed pod.
- A task that times out no longer leaves its pod busy. The operator deletes the pod and the Deployment replaces it, so the Agent takes the next task and the timed-out task's retry runs.
