# Reference `omp` Agent Runner

A minimal, stdlib-only Python runner that turns [`omp`](https://github.com/can1357/oh-my-pi) into a long-running Hiveplane `Agent` worker.

```text
Pod annotation dispatch -> agent.py -> omp -p (pi-native) -> hiveplane-proxy (/omp) -> shared omp auth-gateway
```

Each task attempt runs in an isolated per-attempt directory under `/tmp` with a generated `.omp/agent/models.yml` pointing at `OMP_PROXY_URL` (default `http://localhost:9099/omp`), a sanitized environment (no Kubernetes service tokens or host secrets), and bounded UTF-8 output annotations.

## 1. Build the Image

```bash
docker build \
  --build-arg OMP_VERSION=v19.8.14 \
  -t myorg/hiveplane-omp-agent:v19.8.14 \
  examples/omp-agent
```

For multi-arch builds (`linux/amd64`, `linux/arm64`):

```bash
docker buildx build \
  --platform linux/amd64,linux/arm64 \
  --build-arg OMP_VERSION=v19.8.14 \
  -t myorg/hiveplane-omp-agent:v19.8.14 \
  --push \
  examples/omp-agent
```

The Dockerfile downloads the matching `omp-linux-{x64,arm64}` release binary and verifies it against `SHA256SUMS.txt` before installing `/usr/local/bin/omp`.

## 2. Run a Shared `omp auth-broker` and `omp auth-gateway`

Keep real provider logins out of agent pods by running a shared `omp auth-broker` + `omp auth-gateway` service (outside agent namespaces or on a dedicated host):

```bash
# 1. Start the broker and import credentials
omp auth-broker serve --bind=127.0.0.1:8786
OMP_AUTH_BROKER_URL=http://127.0.0.1:8786 omp auth-broker migrate --from-local

# 2. Start the gateway backed by the broker
OMP_AUTH_BROKER_URL=http://127.0.0.1:8786 \
  omp auth-gateway serve --bind=0.0.0.0:8787
```

Issue a scoped gateway client token for each tenant/agent (or use the generated gateway token in development) and make sure the gateway URL is reachable from the cluster.

## 3. Create the Tenant Client-Token Secret

Hiveplane's operator reads the `api-key` key from `spec.template.model.secretRef` and injects it into the `hiveplane-proxy` sidecar as `OMP_GATEWAY_API_KEY`:

```bash
kubectl create secret generic omp-gateway-token \
  --namespace default \
  --from-literal=api-key="<scoped-gateway-client-token>"
```

The agent container itself never receives this token; `omp` sends a placeholder key that `hiveplane-proxy` replaces on the `/omp` route.

## 4. Enable API Server Egress in Helm Values

The long-running runner polls and patches its own Pod annotations and reads task input ConfigMaps through the Kubernetes API. When `sandboxLevel` is `basic` or `strict` on post-DNAT CNIs (Cilium, Calico) where egress to `kubernetes.default.svc` hits the backing control-plane endpoint, configure `sandbox.apiServerEndpoints` in your Hiveplane Helm values as `IP/CIDR[:port]` strings (default port `6443`):

```yaml
sandbox:
  apiServerEndpoints:
    - "10.96.0.1/32:443"
    - "192.168.65.254/32:6443"
```

## 5. Apply `agent.yaml`

Update `spec.template.image`, `spec.template.model.baseUrl`, and `spec.template.securityContext.allowedEndpoints` in `examples/omp-agent/agent.yaml`, then apply:

```bash
kubectl apply -f examples/omp-agent/agent.yaml
kubectl get agents,agenttasks -w
```

### Runtime Configuration

| Env var | Default | Purpose |
| --- | --- | --- |
| `HIVEPLANE_MODEL_NAME` | *(injected by operator)* | Model passed to `omp --model` (e.g. `anthropic/claude-sonnet-4-5`) |
| `OMP_PROXY_URL` | `http://localhost:9099/omp` | Proxy sidecar `/omp` base URL written to `models.yml` |
| `OMP_PROVIDERS` | *(none)* | Extra comma-separated provider names to include in `models.yml` |
| `OMP_POLL_INTERVAL_SECS` | `2` | Pod annotation polling interval |
| `OMP_TASK_TIMEOUT_SECS` | *(none)* | Fallback subprocess timeout when the task ConfigMap omits `timeout` |
| `OMP_BIN` | `omp` (`/usr/local/bin/omp` in image) | Path to the `omp` binary |

## 6. Run Tests Locally

Unit tests run with Python's standard library alone:

```bash
python3 -m unittest discover -s examples/omp-agent -v
```

To also run the real end-to-end integration test (`AgentRunner` -> real `omp` -> real `hiveplane-proxy` -> real `omp auth-gateway` + `omp auth-broker` -> mock Anthropic upstream + mock Kubernetes API), build `hiveplane-proxy` first and ensure `omp` is on `PATH` (or set `OMP_BIN` and `PROXY_BIN`):

```bash
cargo build -p hiveplane-proxy
python3 -m unittest discover -s examples/omp-agent -v
```
