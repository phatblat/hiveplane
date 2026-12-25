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
    /// Namespace where `hiveplane-ctrl` runs (used for sandbox egress NetworkPolicies).
    pub ctrl_namespace: String,
    /// Fail mode for Agents that set no `spec.budget.failMode`.
    pub default_fail_mode: FailMode,
    /// Chart `proxy.pricing` as a JSON price map; the proxy's `HIVEPLANE_PRICING_JSON`.
    pub pricing_json: Option<String>,
}

impl ProxySettings {
    /// Target namespace and TCP port for sandbox egress to `hiveplane-ctrl`.
    pub fn ctrl_egress_target(&self) -> crate::sandbox::network::CtrlEgressTarget {
        let namespace = match self.ctrl_namespace.trim() {
            "" => "hiveplane".to_string(),
            ns => ns.to_string(),
        };
        let port = reqwest::Url::parse(&self.ctrl_grpc_url)
            .ok()
            .and_then(|url| url.port_or_known_default())
            .filter(|&port| port != 0)
            .unwrap_or(hiveplane_core::ctrl::GRPC_PORT);
        crate::sandbox::network::CtrlEgressTarget { namespace, port }
    }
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

    #[test]
    fn ctrl_egress_target_defaults_to_hiveplane_and_grpc_port() {
        let target = ProxySettings::default().ctrl_egress_target();
        assert_eq!(target.namespace, "hiveplane");
        assert_eq!(target.port, hiveplane_core::ctrl::GRPC_PORT);
    }

    #[test]
    fn ctrl_egress_target_uses_custom_namespace_and_port() {
        let settings = ProxySettings {
            ctrl_grpc_url: "http://hiveplane-ctrl.custom-ns.svc.cluster.local:19090".to_string(),
            ctrl_namespace: "custom-ns".to_string(),
            ..Default::default()
        };
        let target = settings.ctrl_egress_target();
        assert_eq!(target.namespace, "custom-ns");
        assert_eq!(target.port, 19090);
    }

    #[test]
    fn ctrl_egress_target_preserves_http_and_https_default_ports() {
        for (url, expected_port) in [
            ("http://hiveplane-ctrl.custom-ns.svc.cluster.local:80", 80),
            ("http://hiveplane-ctrl.custom-ns.svc.cluster.local", 80),
            (
                "https://hiveplane-ctrl.custom-ns.svc.cluster.local:443",
                443,
            ),
            ("https://hiveplane-ctrl.custom-ns.svc.cluster.local", 443),
        ] {
            let settings = ProxySettings {
                ctrl_grpc_url: url.to_string(),
                ctrl_namespace: "custom-ns".to_string(),
                ..Default::default()
            };
            let target = settings.ctrl_egress_target();
            assert_eq!(target.namespace, "custom-ns");
            assert_eq!(target.port, expected_port, "unexpected port for {url}");
        }
    }

    #[test]
    fn ctrl_egress_target_falls_back_on_blank_namespace_zero_port_and_unparseable_url() {
        for url in [
            "",
            "not-a-url",
            "grpc://hiveplane-ctrl.custom-ns.svc.cluster.local",
            "http://hiveplane-ctrl.custom-ns.svc.cluster.local:0",
        ] {
            let settings = ProxySettings {
                ctrl_grpc_url: url.to_string(),
                ctrl_namespace: "  \t ".to_string(),
                ..Default::default()
            };
            let target = settings.ctrl_egress_target();
            assert_eq!(target.namespace, "hiveplane");
            assert_eq!(
                target.port,
                hiveplane_core::ctrl::GRPC_PORT,
                "expected GRPC_PORT fallback for {url:?}"
            );
        }
    }
}
