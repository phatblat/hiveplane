#!/usr/bin/env bash
# Smoke tests for the namespace-scoped operator install model.
# Asserts the headline RBAC invariants from the design spec.
set -euo pipefail

cd "$(dirname "$0")"

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

echo "--- both gates off: zero ClusterRoles, zero ClusterRoleBindings"
GATES_OFF=$(helm template hp . \
  --set ctrl.workloadIdentity.enabled=false \
  --set webhook.caBundle.selfManaged=false)
CR_COUNT=$(echo "$GATES_OFF" | grep -cE '^kind: ClusterRole$' || true)
CRB_COUNT=$(echo "$GATES_OFF" | grep -cE '^kind: ClusterRoleBinding$' || true)
[ "$CR_COUNT" -eq 0 ] || fail "expected 0 ClusterRoles, got $CR_COUNT"
[ "$CRB_COUNT" -eq 0 ] || fail "expected 0 ClusterRoleBindings, got $CRB_COUNT"

echo "--- watchNamespaces=tenant-a,tenant-b,tenant-c renders >=3 tenant Roles + bindings"
THREE_NS=$(helm template hp . --set watchNamespaces='{tenant-a,tenant-b,tenant-c}')
TENANT_ROLES=$(echo "$THREE_NS" | grep -cE '^  name: hiveplane-operator-tenant$' || true)
# Expect 6 lines: 3 Roles + 3 RoleBindings, each emitting one matching name line.
[ "$TENANT_ROLES" -ge 6 ] || fail "expected >=6 hiveplane-operator-tenant name lines, got $TENANT_ROLES"

echo "--- system Role + RoleBinding rendered in release namespace"
SYS=$(helm template hp . | grep -cE '^  name: hiveplane-operator-system$' || true)
[ "$SYS" -ge 2 ] || fail "expected system Role + RoleBinding (>=2 name matches), got $SYS"

echo "--- webhook.caBundle.selfManaged=true adds exactly one ClusterRole resourceNames=[hiveplane-operator]"
SELF_MANAGED=$(helm template hp . \
  --set ctrl.workloadIdentity.enabled=false \
  --set webhook.caBundle.selfManaged=true)
SM_CR_COUNT=$(echo "$SELF_MANAGED" | grep -cE '^kind: ClusterRole$' || true)
[ "$SM_CR_COUNT" -eq 1 ] || fail "expected exactly 1 ClusterRole with selfManaged=true, got $SM_CR_COUNT"
echo "$SELF_MANAGED" | awk '/^kind: ClusterRole$/,/^---$/' | grep -q 'validatingwebhookconfigurations' \
  || fail "expected webhook ClusterRole to grant validatingwebhookconfigurations"
echo "$SELF_MANAGED" | awk '/^kind: ClusterRole$/,/^---$/' | grep -q '"hiveplane-operator"' \
  || fail "expected resourceNames=hiveplane-operator on the webhook ClusterRole"

echo "--- no secrets rule in any rendered tenant Role"
ALL=$(helm template hp . --set watchNamespaces='{a,b}')
# Extract just the tenant-role.yaml blocks
TENANT_BLOCKS=$(echo "$ALL" | awk '/Source: hiveplane\/templates\/tenant-role.yaml/{flag=1} /^---$/{flag=0} flag')
if echo "$TENANT_BLOCKS" | grep -qE '"secrets"'; then
  fail "tenant Role contains a secrets rule"
fi

echo "--- webhook namespaceSelector matches hiveplane.dev/watched=true"
helm template hp . --show-only templates/validatingwebhookconfiguration.yaml \
  | grep -q 'hiveplane.dev/watched: "true"' \
  || fail "expected webhook namespaceSelector matching hiveplane.dev/watched=true"

echo "--- WATCH_NAMESPACES env value comma-joins the chart-declared list"
helm template hp . --set watchNamespaces='{x,y}' --show-only templates/deployment.yaml \
  | grep -q 'value: "x,y"' \
  || fail "expected WATCH_NAMESPACES env value to be \"x,y\""

echo "--- operator hands proxies the ctrl gRPC port, matching ctrl's Service and listener"
GRPC_URL_PORT=$(helm template hp . --show-only templates/deployment.yaml \
  | grep -A1 "name: HIVEPLANE_CTRL_GRPC_ADDRESS" | grep -oE ':[0-9]+"' | tr -d ':"')
SERVICE_PORT=$(helm template hp . --show-only templates/ctrl-service.yaml \
  | grep -B1 -A3 "name: grpc" | grep -E '^\s+port:' | grep -oE '[0-9]+')
LISTEN_PORT=$(helm template hp . --show-only templates/ctrl-deployment.yaml \
  | grep -A1 "name: HIVEPLANE_CTRL_GRPC_ADDR$" | grep -oE ':[0-9]+"' | tr -d ':"')
[ -n "$GRPC_URL_PORT" ] || fail "could not read the port of HIVEPLANE_CTRL_GRPC_ADDRESS"
[ "$GRPC_URL_PORT" = "$SERVICE_PORT" ] \
  || fail "HIVEPLANE_CTRL_GRPC_ADDRESS port $GRPC_URL_PORT != ctrl Service grpc port $SERVICE_PORT"
[ "$GRPC_URL_PORT" = "$LISTEN_PORT" ] \
  || fail "HIVEPLANE_CTRL_GRPC_ADDRESS port $GRPC_URL_PORT != ctrl HIVEPLANE_CTRL_GRPC_ADDR port $LISTEN_PORT"

echo "--- ctrl NetworkPolicy admits agents from every watched namespace"
NP=$(helm template hp . --set watchNamespaces='{x,y}' --show-only templates/ctrl-networkpolicy.yaml)
echo "$NP" | grep -q 'kubernetes.io/metadata.name' || fail "ctrl NetworkPolicy has no namespaceSelector"
echo "$NP" | grep -q -- '- "x"' || fail "ctrl NetworkPolicy does not admit namespace x"
echo "$NP" | grep -q -- '- "y"' || fail "ctrl NetworkPolicy does not admit namespace y"
POLICY_AGENT_PORT=$(echo "$NP" | grep -E '^\s+port:' | tail -1 | grep -oE '[0-9]+')
[ "$POLICY_AGENT_PORT" = "$SERVICE_PORT" ] \
  || fail "ctrl NetworkPolicy admits agents on port $POLICY_AGENT_PORT != ctrl Service grpc port $SERVICE_PORT"

echo "--- proxy.pricing reaches the operator as HIVEPLANE_PROXY_PRICING_JSON"
helm template hp . \
  --set proxy.pricing.m1.input_per_million=1 --set proxy.pricing.m1.output_per_million=2 \
  --show-only templates/deployment.yaml \
  | grep -A1 "name: HIVEPLANE_PROXY_PRICING_JSON" | grep -q 'm1' \
  || fail "expected HIVEPLANE_PROXY_PRICING_JSON to carry the model m1"
DEFAULT_DEP=$(helm template hp . --show-only templates/deployment.yaml)
if echo "$DEFAULT_DEP" | grep -q HIVEPLANE_PROXY_PRICING_JSON; then
  fail "HIVEPLANE_PROXY_PRICING_JSON must be absent when proxy.pricing is empty"
fi

echo "--- ctrl.sharedToken renders hiveplane-ctrl-shared-token in release and every watched tenant namespace"
SHARED_SECRETS=$(helm template hp . \
  --set ctrl.sharedToken=test-token \
  --set watchNamespaces='{tenant-a,tenant-b}' \
  --namespace hiveplane \
  --show-only templates/ctrl-shared-token-secret.yaml)
SHARED_COUNT=$(echo "$SHARED_SECRETS" | grep -cE '^kind: Secret$' || true)
[ "$SHARED_COUNT" -eq 3 ] || fail "expected 3 hiveplane-ctrl-shared-token Secrets, got $SHARED_COUNT"
SHARED_NAME_COUNT=$(echo "$SHARED_SECRETS" | grep -cE '^  name: hiveplane-ctrl-shared-token$' || true)
[ "$SHARED_NAME_COUNT" -eq 3 ] || fail "expected 3 Secrets named hiveplane-ctrl-shared-token, got $SHARED_NAME_COUNT"
SHARED_VAL_COUNT=$(echo "$SHARED_SECRETS" | grep -cE '^  shared-token: "test-token"$' || true)
[ "$SHARED_VAL_COUNT" -eq 3 ] || fail "expected 3 Secrets carrying shared-token value, got $SHARED_VAL_COUNT"
for ns in hiveplane tenant-a tenant-b; do
  echo "$SHARED_SECRETS" | grep -qE "^  namespace: ${ns}$" \
    || fail "expected hiveplane-ctrl-shared-token Secret in namespace $ns"
done

echo "--- ctrl.sharedToken with default watchNamespaces renders 1 Secret in release namespace"
DEFAULT_NS_SECRET=$(helm template hp . \
  --set ctrl.sharedToken=test-token \
  --namespace hiveplane \
  --show-only templates/ctrl-shared-token-secret.yaml)
DEFAULT_NS_COUNT=$(echo "$DEFAULT_NS_SECRET" | grep -cE '^kind: Secret$' || true)
[ "$DEFAULT_NS_COUNT" -eq 1 ] || fail "expected 1 Secret with default watchNamespaces, got $DEFAULT_NS_COUNT"
echo "$DEFAULT_NS_SECRET" | grep -qE '^  namespace: hiveplane$' \
  || fail "expected default Secret in release namespace hiveplane"
echo "$DEFAULT_NS_SECRET" | grep -qE '^  shared-token: "test-token"$' \
  || fail "expected default Secret to carry shared-token value"

echo "--- ctrl.sharedToken deduplicates release and repeated watchNamespaces"
DEDUP_SECRETS=$(helm template hp . \
  --set ctrl.sharedToken=test-token \
  --set watchNamespaces='{hiveplane,tenant-a,tenant-a}' \
  --namespace hiveplane \
  --show-only templates/ctrl-shared-token-secret.yaml)
DEDUP_COUNT=$(echo "$DEDUP_SECRETS" | grep -cE '^kind: Secret$' || true)
[ "$DEDUP_COUNT" -eq 2 ] || fail "expected 2 deduplicated Secrets, got $DEDUP_COUNT"
for ns in hiveplane tenant-a; do
  NS_COUNT=$(echo "$DEDUP_SECRETS" | grep -cE "^  namespace: ${ns}$" || true)
  [ "$NS_COUNT" -eq 1 ] || fail "expected exactly 1 Secret in namespace $ns, got $NS_COUNT"
done

echo "--- ctrl.sharedToken unset renders zero hiveplane-ctrl-shared-token Secrets"
NO_TOKEN=$(helm template hp . \
  --set watchNamespaces='{tenant-a,tenant-b}' \
  --namespace hiveplane)
NO_TOKEN_COUNT=$(echo "$NO_TOKEN" | grep -cE '^  name: hiveplane-ctrl-shared-token$' || true)
[ "$NO_TOKEN_COUNT" -eq 0 ] || fail "expected 0 hiveplane-ctrl-shared-token Secrets when ctrl.sharedToken is empty, got $NO_TOKEN_COUNT"

echo "--- ctrl checkpoint ConfigMap renders budget-checkpoint.json and Role stays least-privilege"
CTRL_CM=$(helm template hp . --show-only templates/ctrl-checkpoint-configmap.yaml)
echo "$CTRL_CM" | grep -qE '^  budget-checkpoint\.json:' \
  || fail "expected ctrl checkpoint ConfigMap to render budget-checkpoint.json"
CTRL_ROLE=$(helm template hp . --show-only templates/ctrl-role.yaml)
CTRL_ROLE_RULES=$(echo "$CTRL_ROLE" | grep -cE '^\s+- apiGroups:' || true)
[ "$CTRL_ROLE_RULES" -eq 1 ] || fail "expected ctrl checkpoint Role to have exactly 1 rule, got $CTRL_ROLE_RULES"
echo "$CTRL_ROLE" | grep -qE 'resources: \["configmaps"\]' \
  || fail "expected ctrl checkpoint Role to grant configmaps"
echo "$CTRL_ROLE" | grep -qE 'resourceNames: \["hiveplane-ctrl-budget-checkpoint"\]' \
  || fail "expected ctrl checkpoint Role to restrict resourceNames to hiveplane-ctrl-budget-checkpoint"
echo "$CTRL_ROLE" | grep -qE 'verbs: \["get", "patch"\]' \
  || fail "expected ctrl checkpoint Role to grant only get and patch"
if echo "$CTRL_ROLE" | grep -q 'agents'; then
  fail "ctrl checkpoint Role must not grant access to agents CRs"
fi

echo "--- sandbox.apiServerEndpoints renders HIVEPLANE_APISERVER_EGRESS_TARGETS without adding cluster RBAC"
APISERVER_RENDERED=$(helm template hp . \
  --set ctrl.workloadIdentity.enabled=false \
  --set webhook.caBundle.selfManaged=false \
  --set sandbox.apiServerEndpoints='{192.168.1.10:6443,10.96.0.1/32:443}')
echo "$APISERVER_RENDERED" \
  | grep -A1 "name: HIVEPLANE_APISERVER_EGRESS_TARGETS" \
  | grep -q 'value: "192.168.1.10:6443,10.96.0.1/32:443"' \
  || fail "expected HIVEPLANE_APISERVER_EGRESS_TARGETS to equal \"192.168.1.10:6443,10.96.0.1/32:443\""
APISERVER_CR_COUNT=$(echo "$APISERVER_RENDERED" | grep -cE '^kind: ClusterRole$' || true)
APISERVER_CRB_COUNT=$(echo "$APISERVER_RENDERED" | grep -cE '^kind: ClusterRoleBinding$' || true)
[ "$APISERVER_CR_COUNT" -eq 0 ] || fail "expected 0 ClusterRoles with sandbox.apiServerEndpoints set, got $APISERVER_CR_COUNT"
[ "$APISERVER_CRB_COUNT" -eq 0 ] || fail "expected 0 ClusterRoleBindings with sandbox.apiServerEndpoints set, got $APISERVER_CRB_COUNT"
if echo "$DEFAULT_DEP" | grep -q HIVEPLANE_APISERVER_EGRESS_TARGETS; then
  fail "HIVEPLANE_APISERVER_EGRESS_TARGETS must be absent when sandbox.apiServerEndpoints is empty"
fi
if helm template hp . --set 'sandbox.apiServerEndpoints[0]=' >/dev/null 2>&1; then
  fail "blank sandbox.apiServerEndpoints entry must fail chart rendering"
fi
if helm template hp . --set 'sandbox.apiServerEndpoints[0]=192.168.1.10:6443\,10.0.0.1:443' >/dev/null 2>&1; then
  fail "comma-containing sandbox.apiServerEndpoints entry must fail chart rendering"
fi

echo "all chart assertions passed"
