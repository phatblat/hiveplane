# Clean up test omp-agent resources in lab-hiveplane-agents

## Problem

End-to-end validation of the shared `omp` runner and Kubernetes apiserver egress left temporary test resources in the local `orbstack` cluster's `lab-hiveplane-agents` namespace (`Agent/omp-agent`, `AgentTask/omp-hello-001`, `AgentTask/omp-hello-002`, `Secret/omp-gateway-token`, and operator-owned `Deployment/agent-omp-agent` / `NetworkPolicy/agent-omp-agent-netpol`) along with local test images (`phatlab.local/hiveplane-agents/omp:v19.8.14` and `phatlab.local/hiveplane/*:bc9c44e` / `23e7563`). They were intentionally left in place for manual experimentation.

## Outcome

- Remove the temporary test resources from `lab-hiveplane-agents` once manual testing is finished:
  ```bash
  kubectl delete -n lab-hiveplane-agents agenttask omp-hello-001 omp-hello-002
  kubectl delete -n lab-hiveplane-agents agent omp-agent
  kubectl delete -n lab-hiveplane-agents secret omp-gateway-token
  ```
- Confirm `agent-omp-agent` Deployment, Pod, RBAC, and `agent-omp-agent-netpol` NetworkPolicy are garbage-collected by Kubernetes owner references.
- Re-sync the `hiveplane` Helm release in `lab-hiveplane` through `phatlab` once `phatlab` pins the updated commit and image tags.
