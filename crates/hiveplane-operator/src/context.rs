use std::sync::Arc;

use hiveplane_core::types::agent::FailMode;
use kube::Client;

use crate::ctrl_client::CtrlClient;
use crate::metrics::Metrics;

/// What the operator tells every agent's proxy sidecar about hiveplane-ctrl.
#[derive(Debug, Clone, Default)]
pub struct ProxySettings {
    /// ctrl's gRPC URL; the proxy's `HIVEPLANE_CTRL_ADDRESS`.
    pub ctrl_grpc_url: String,
    /// Fail mode for Agents that set no `spec.budget.failMode`.
    pub default_fail_mode: FailMode,
    /// Chart `proxy.pricing` as a JSON price map; the proxy's `HIVEPLANE_PRICING_JSON`.
    pub pricing_json: Option<String>,
}

pub struct Context {
    pub client: Client,
    pub metrics: Arc<Metrics>,
    pub ctrl_client: Arc<CtrlClient>,
    pub proxy_settings: ProxySettings,
}
