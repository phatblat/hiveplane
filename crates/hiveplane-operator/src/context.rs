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

/// Env var through which Helm passes `proxy.pricing` to the operator.
pub const PROXY_PRICING_JSON_ENV: &str = "HIVEPLANE_PROXY_PRICING_JSON";

/// Validate optional `HIVEPLANE_PROXY_PRICING_JSON` before rolling it out to Agent pods.
/// Returns `Ok(None)` when absent or blank, and `Err` when the JSON or any entry is invalid.
pub fn parse_proxy_pricing_json(raw: Option<&str>) -> anyhow::Result<Option<String>> {
    let Some(raw) = raw.filter(|s| !s.trim().is_empty()) else {
        return Ok(None);
    };
    hiveplane_core::pricing::parse_price_map(raw).map_err(|err| {
        anyhow::anyhow!("{PROXY_PRICING_JSON_ENV} is not a valid price map: {err}")
    })?;
    Ok(Some(raw.to_string()))
}

pub struct Context {
    pub client: Client,
    pub metrics: Arc<Metrics>,
    pub ctrl_client: Arc<CtrlClient>,
    pub proxy_settings: ProxySettings,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_proxy_pricing_json_accepts_none_and_blank() {
        assert_eq!(parse_proxy_pricing_json(None).unwrap(), None);
        assert_eq!(parse_proxy_pricing_json(Some("")).unwrap(), None);
        assert_eq!(parse_proxy_pricing_json(Some("   \n\t  ")).unwrap(), None);
    }

    #[test]
    fn parse_proxy_pricing_json_accepts_valid_map() {
        let raw = r#"{"gpt-4o":{"input_per_million":2.5,"output_per_million":10.0}}"#;
        assert_eq!(
            parse_proxy_pricing_json(Some(raw)).unwrap(),
            Some(raw.to_string())
        );
    }

    #[test]
    fn parse_proxy_pricing_json_rejects_malformed_negative_and_blank_key() {
        for bad in [
            "not json",
            r#"{"m":{"input_per_million":1.0}}"#,
            r#"{"m":{"input_per_million":-1.0,"output_per_million":2.0}}"#,
            r#"{"m":{"input_per_million":1.0,"output_per_million":-2.0}}"#,
            r#"{"   ":{"input_per_million":1.0,"output_per_million":2.0}}"#,
        ] {
            let err = parse_proxy_pricing_json(Some(bad)).unwrap_err();
            assert!(
                err.to_string().contains(PROXY_PRICING_JSON_ENV),
                "error for {bad} should name {PROXY_PRICING_JSON_ENV}, got: {err}"
            );
        }
    }
}
