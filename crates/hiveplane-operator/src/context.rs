use std::collections::BTreeSet;
use std::net::IpAddr;
use std::sync::Arc;

use hiveplane_core::types::agent::FailMode;
use kube::Client;
use tracing::warn;

use crate::ctrl_client::CtrlClient;
use crate::metrics::Metrics;
use crate::sandbox::network::{ApiServerEgressTarget, DEFAULT_APISERVER_EGRESS_PORT};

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
    /// Kubernetes apiserver IP/CIDR + TCP port targets allowed in Agent sandbox NetworkPolicies.
    pub apiserver_egress_targets: Vec<ApiServerEgressTarget>,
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

/// Env var through which Helm passes `sandbox.apiServerEndpoints` to the operator.
pub const APISERVER_EGRESS_TARGETS_ENV: &str = "HIVEPLANE_APISERVER_EGRESS_TARGETS";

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

/// Parse `HIVEPLANE_APISERVER_EGRESS_TARGETS` combined with optional in-cluster
/// `KUBERNETES_SERVICE_HOST` / `KUBERNETES_SERVICE_PORT` into deterministic, deduplicated
/// apiserver egress targets for Agent sandbox NetworkPolicies.
pub fn parse_apiserver_egress_targets(
    raw: Option<&str>,
    k8s_service_host: Option<&str>,
    k8s_service_port: Option<&str>,
) -> anyhow::Result<Vec<ApiServerEgressTarget>> {
    let mut targets = BTreeSet::new();

    if let Some(raw) = raw.filter(|s| !s.trim().is_empty()) {
        for segment in raw.split(',') {
            let entry = segment.trim();
            if entry.is_empty() {
                anyhow::bail!("{APISERVER_EGRESS_TARGETS_ENV} contains an empty entry in {raw:?}");
            }
            if entry.chars().any(|c| c.is_whitespace() || c.is_control()) {
                anyhow::bail!(
                    "{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} contains whitespace or control characters"
                );
            }
            targets.insert(parse_apiserver_egress_entry(entry)?);
        }
    }

    if let Some(host) = k8s_service_host.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(ip) = strip_optional_brackets(host).parse::<IpAddr>()
    {
        let cidr = match ip {
            IpAddr::V4(v4) => format!("{v4}/32"),
            IpAddr::V6(v6) => format!("{v6}/128"),
        };
        let port = match k8s_service_port.map(str::trim).filter(|s| !s.is_empty()) {
            Some(raw_port) => match parse_nonzero_port(raw_port) {
                Ok(port) => port,
                Err(_) => {
                    warn!(
                        port = %raw_port,
                        "invalid KUBERNETES_SERVICE_PORT; falling back to 443"
                    );
                    443
                }
            },
            None => 443,
        };
        targets.insert(ApiServerEgressTarget { cidr, port });
    }

    Ok(targets.into_iter().collect())
}

fn parse_apiserver_egress_entry(entry: &str) -> anyhow::Result<ApiServerEgressTarget> {
    if let Some(rest) = entry.strip_prefix('[') {
        let Some((addr_part, suffix)) = rest.split_once(']') else {
            anyhow::bail!("{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} is missing closing ']'");
        };
        let port = if suffix.is_empty() {
            DEFAULT_APISERVER_EGRESS_PORT
        } else if let Some(port_str) = suffix.strip_prefix(':') {
            parse_nonzero_port(port_str).map_err(|err| {
                anyhow::anyhow!(
                    "{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} has invalid port: {err}"
                )
            })?
        } else {
            anyhow::bail!(
                "{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} has unexpected trailing characters after ']'"
            );
        };
        let cidr = parse_ip_or_cidr(addr_part, true).map_err(|err| {
            anyhow::anyhow!("{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} is invalid: {err}")
        })?;
        return Ok(ApiServerEgressTarget { cidr, port });
    }

    if entry.contains(']') {
        anyhow::bail!("{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} has unexpected ']'");
    }

    let colon_count = entry.bytes().filter(|&b| b == b':').count();
    match colon_count {
        0 => {
            let cidr = parse_ip_or_cidr(entry, false).map_err(|err| {
                anyhow::anyhow!("{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} is invalid: {err}")
            })?;
            Ok(ApiServerEgressTarget {
                cidr,
                port: DEFAULT_APISERVER_EGRESS_PORT,
            })
        }
        1 => {
            let (addr_part, port_str) = entry
                .split_once(':')
                .expect("colon_count == 1 guarantees ':'");
            let port = parse_nonzero_port(port_str).map_err(|err| {
                anyhow::anyhow!(
                    "{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} has invalid port: {err}"
                )
            })?;
            let cidr = parse_ip_or_cidr(addr_part, false).map_err(|err| {
                anyhow::anyhow!("{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} is invalid: {err}")
            })?;
            Ok(ApiServerEgressTarget { cidr, port })
        }
        _ => {
            let cidr = parse_ip_or_cidr(entry, true).map_err(|err| {
                anyhow::anyhow!("{APISERVER_EGRESS_TARGETS_ENV} entry {entry:?} is invalid: {err}")
            })?;
            Ok(ApiServerEgressTarget {
                cidr,
                port: DEFAULT_APISERVER_EGRESS_PORT,
            })
        }
    }
}

fn parse_nonzero_port(raw: &str) -> anyhow::Result<u16> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        anyhow::bail!("port must be a decimal integer in 1..=65535");
    }
    let port: u16 = raw
        .parse()
        .map_err(|_| anyhow::anyhow!("port must be in 1..=65535"))?;
    if port == 0 {
        anyhow::bail!("port must be in 1..=65535");
    }
    Ok(port)
}

fn parse_ip_or_cidr(raw: &str, expect_ipv6: bool) -> anyhow::Result<String> {
    let (ip_str, prefix_opt) = match raw.split_once('/') {
        Some((ip, prefix)) => (ip, Some(prefix)),
        None => (raw, None),
    };
    let ip: IpAddr = ip_str
        .parse()
        .map_err(|_| anyhow::anyhow!("must be a valid IP address or CIDR, not a hostname"))?;
    match (expect_ipv6, ip) {
        (true, IpAddr::V6(v6)) => {
            let prefix = match prefix_opt {
                Some(p) => parse_prefix_len(p, 128)?,
                None => 128,
            };
            let masked = mask_ipv6(v6, prefix);
            Ok(format!("{masked}/{prefix}"))
        }
        (false, IpAddr::V4(v4)) => {
            let prefix = match prefix_opt {
                Some(p) => parse_prefix_len(p, 32)?,
                None => 32,
            };
            let masked = mask_ipv4(v4, prefix);
            Ok(format!("{masked}/{prefix}"))
        }
        (true, IpAddr::V4(_)) => anyhow::bail!("expected an IPv6 address or CIDR"),
        (false, IpAddr::V6(_)) => anyhow::bail!("expected an IPv4 address or CIDR"),
    }
}

fn strip_optional_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|rest| rest.strip_suffix(']'))
        .unwrap_or(host)
}

fn mask_ipv4(ip: std::net::Ipv4Addr, prefix: u8) -> std::net::Ipv4Addr {
    let mask = if prefix == 0 {
        0u32
    } else {
        !0u32 << (32 - u32::from(prefix))
    };
    std::net::Ipv4Addr::from(u32::from(ip) & mask)
}

fn mask_ipv6(ip: std::net::Ipv6Addr, prefix: u8) -> std::net::Ipv6Addr {
    let mask = if prefix == 0 {
        0u128
    } else {
        !0u128 << (128 - u32::from(prefix))
    };
    std::net::Ipv6Addr::from(u128::from(ip) & mask)
}

fn parse_prefix_len(raw: &str, max: u8) -> anyhow::Result<u8> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        anyhow::bail!("invalid CIDR prefix length {raw:?}");
    }
    let prefix: u8 = raw
        .parse()
        .map_err(|_| anyhow::anyhow!("CIDR prefix length {raw:?} exceeds /{max}"))?;
    if prefix > max {
        anyhow::bail!("CIDR prefix length /{prefix} exceeds /{max}");
    }
    Ok(prefix)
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

    #[test]
    fn parse_apiserver_egress_targets_empty_when_unset_or_blank() {
        assert_eq!(
            parse_apiserver_egress_targets(None, None, None).unwrap(),
            vec![]
        );
        assert_eq!(
            parse_apiserver_egress_targets(Some("   \t\n "), Some(""), None).unwrap(),
            vec![]
        );
        // Hostname KUBERNETES_SERVICE_HOST is skipped cleanly.
        assert_eq!(
            parse_apiserver_egress_targets(None, Some("kubernetes.default.svc"), Some("443"))
                .unwrap(),
            vec![]
        );
    }

    #[test]
    fn parse_apiserver_egress_targets_includes_k8s_service_host_and_port() {
        let targets = parse_apiserver_egress_targets(None, Some("10.96.0.1"), Some("443")).unwrap();
        assert_eq!(
            targets,
            vec![ApiServerEgressTarget {
                cidr: "10.96.0.1/32".to_string(),
                port: 443,
            }]
        );

        let default_port = parse_apiserver_egress_targets(None, Some("fd00::1"), None).unwrap();
        assert_eq!(
            default_port,
            vec![ApiServerEgressTarget {
                cidr: "fd00::1/128".to_string(),
                port: 443,
            }]
        );
    }

    #[test]
    fn parse_apiserver_egress_targets_parses_all_formats_and_deduplicates() {
        let raw = "192.168.1.10, 192.168.1.10:6443, 10.96.0.1:443, 10.0.0.0/24, \
                   10.0.1.0/24:8443, fd00::1, [fd00::2]:6443, fd00::/64, [fd00:1::/64]:7443";
        let targets =
            parse_apiserver_egress_targets(Some(raw), Some("10.96.0.1"), Some("443")).unwrap();
        assert_eq!(
            targets,
            vec![
                ApiServerEgressTarget {
                    cidr: "10.0.0.0/24".to_string(),
                    port: 6443,
                },
                ApiServerEgressTarget {
                    cidr: "10.0.1.0/24".to_string(),
                    port: 8443,
                },
                ApiServerEgressTarget {
                    cidr: "10.96.0.1/32".to_string(),
                    port: 443,
                },
                ApiServerEgressTarget {
                    cidr: "192.168.1.10/32".to_string(),
                    port: 6443,
                },
                ApiServerEgressTarget {
                    cidr: "fd00:1::/64".to_string(),
                    port: 7443,
                },
                ApiServerEgressTarget {
                    cidr: "fd00::/64".to_string(),
                    port: 6443,
                },
                ApiServerEgressTarget {
                    cidr: "fd00::1/128".to_string(),
                    port: 6443,
                },
                ApiServerEgressTarget {
                    cidr: "fd00::2/128".to_string(),
                    port: 6443,
                },
            ]
        );
    }

    #[test]
    fn parse_apiserver_egress_targets_rejects_invalid_entries() {
        for bad in [
            "kubernetes.default.svc",
            "kubernetes.default.svc:443",
            "10.0.0.1:0",
            "[fd00::1]:0",
            "10.0.0.1:99999",
            "10.0.0.1/33",
            "fd00::1/129",
            "[fd00::1/129]:6443",
            "10.0.0.1,",
            ",10.0.0.1",
            "10.0.0.1,,10.0.0.2",
            "10.0.0.1/abc",
            "[not-ip]:6443",
            "10.0.0.1 :6443",
            "10.0.0.1\x00:6443",
            "[10.0.0.1]:6443",
        ] {
            let err = parse_apiserver_egress_targets(Some(bad), None, None).unwrap_err();
            assert!(
                err.to_string().contains(APISERVER_EGRESS_TARGETS_ENV),
                "error for {bad:?} should name {APISERVER_EGRESS_TARGETS_ENV}, got: {err}"
            );
        }
    }

    #[test]
    fn parse_apiserver_egress_targets_canonicalizes_cidrs_and_bracketed_k8s_ipv6() {
        let targets = parse_apiserver_egress_targets(
            Some("10.0.0.5/24, 10.0.0.0/24:6443, 192.168.1.9/0, [fd00:1::abcd/64]:7443"),
            Some("[fd00::1]"),
            Some("443"),
        )
        .unwrap();
        assert_eq!(
            targets,
            vec![
                ApiServerEgressTarget {
                    cidr: "0.0.0.0/0".to_string(),
                    port: 6443,
                },
                ApiServerEgressTarget {
                    cidr: "10.0.0.0/24".to_string(),
                    port: 6443,
                },
                ApiServerEgressTarget {
                    cidr: "fd00:1::/64".to_string(),
                    port: 7443,
                },
                ApiServerEgressTarget {
                    cidr: "fd00::1/128".to_string(),
                    port: 443,
                },
            ]
        );
    }
}
