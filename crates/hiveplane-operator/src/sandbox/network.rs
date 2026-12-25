//! NetworkPolicy construction for agent sandboxing.
//!
//! # DNS refresh model
//!
//! Kubernetes `NetworkPolicy` IPBlock rules only accept CIDRs, not hostnames.
//! When an agent lists hostname `allowedEndpoints` (e.g. `api.openai.com`), this
//! module resolves them at reconcile time and writes the resulting `/32`s
//! into the policy.
//!
//! Freshness therefore depends on how often the agent controller reconciles:
//! every reconcile re-resolves and re-applies the policy via server-side
//! apply. The agent reconcile cadence is pinned at
//! [`AGENT_RECONCILE_INTERVAL`](crate::controllers::agent::AGENT_RECONCILE_INTERVAL)
//! (currently 30s), which bounds the worst-case staleness window for IP
//! churn on cloud endpoints.
//!
//! Known limits:
//! - Endpoints with sub-30s DNS TTLs may briefly point at stale IPs.
//! - Clusters running CNIs with native FQDN policy support (e.g. Cilium)
//!   could skip this dance entirely; that path is not implemented here.
//! - Each reconcile performs the DNS lookup even when IPs have not moved,
//!   so hostname-heavy agents pay that cost every cycle.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;

use hiveplane_core::types::agent::{Agent, AgentSecurityContext, SandboxLevel};
use k8s_openapi::api::networking::v1::{
    IPBlock, NetworkPolicy, NetworkPolicyEgressRule, NetworkPolicyPeer, NetworkPolicyPort,
    NetworkPolicySpec,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::{Resource, ResourceExt};
use tracing::{info, warn};

/// Target namespace and TCP port for egress to `hiveplane-ctrl`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CtrlEgressTarget {
    pub namespace: String,
    pub port: u16,
}

/// Default TCP port for Kubernetes apiserver egress targets when omitted.
pub const DEFAULT_APISERVER_EGRESS_PORT: u16 = 6443;

/// Target CIDR and TCP port for sandbox egress to the Kubernetes apiserver.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ApiServerEgressTarget {
    pub cidr: String,
    pub port: u16,
}

/// Determines whether a NetworkPolicy should be created for the given agent.
pub fn needs_network_policy(agent: &Agent) -> bool {
    match &agent.spec.template.security_context {
        Some(ctx) => !matches!(ctx.sandbox_level, SandboxLevel::None),
        // Default sandbox level is Basic, so yes
        None => true,
    }
}

/// Build a NetworkPolicy that restricts agent pod egress based on the agent template's
/// security context.
///
/// The policy targets pods via the `hiveplane.dev/agent` label selector, so it
/// applies to all pods in the agent Deployment.
pub async fn build_network_policy(
    agent: &Agent,
    namespace: &str,
    ctrl_target: &CtrlEgressTarget,
    apiserver_targets: &[ApiServerEgressTarget],
) -> NetworkPolicy {
    let agent_name = agent.name_any();
    let policy_name = format!("agent-{}-netpol", agent_name);

    let security = agent
        .spec
        .template
        .security_context
        .clone()
        .unwrap_or_default();
    let egress_rules = build_egress_rules(&security, ctrl_target, apiserver_targets).await;

    let owner_ref = OwnerReference {
        api_version: Agent::api_version(&()).to_string(),
        kind: Agent::kind(&()).to_string(),
        name: agent_name.clone(),
        uid: agent.metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    };

    NetworkPolicy {
        metadata: ObjectMeta {
            name: Some(policy_name),
            namespace: Some(namespace.to_string()),
            labels: Some(BTreeMap::from([
                (
                    "app.kubernetes.io/managed-by".to_string(),
                    "hiveplane-operator".to_string(),
                ),
                ("hiveplane.dev/agent".to_string(), agent_name.clone()),
            ])),
            owner_references: Some(vec![owner_ref]),
            ..Default::default()
        },
        spec: Some(NetworkPolicySpec {
            // Target pods belonging to this agent
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "hiveplane.dev/agent".to_string(),
                    agent_name,
                )])),
                ..Default::default()
            }),
            // We only restrict egress; ingress is left open by default
            policy_types: Some(vec!["Egress".to_string()]),
            egress: Some(egress_rules),
            ..Default::default()
        }),
    }
}

/// Build egress rules based on the security context.
async fn build_egress_rules(
    security: &AgentSecurityContext,
    ctrl_target: &CtrlEgressTarget,
    apiserver_targets: &[ApiServerEgressTarget],
) -> Vec<NetworkPolicyEgressRule> {
    let mut rules = Vec::new();

    // Rule 1: Always allow DNS (UDP+TCP 53), but only to known cluster DNS pods.
    rules.push(dns_egress_rule());

    // Rule 2: Always allow the proxy sidecar to reach hiveplane-ctrl gRPC.
    rules.push(ctrl_egress_rule(ctrl_target));

    // Rule 3: Allow configured Kubernetes apiserver targets (cluster Service IP and/or
    // post-DNAT control-plane endpoints).
    rules.extend(apiserver_egress_rules(apiserver_targets));

    // Rule 4: Resolve allowed endpoints to IP-based egress rules.
    // There is no implicit cluster-wide egress allow-list anymore; Basic mode
    // must also declare concrete destinations via `allowed_endpoints`.
    if !security.allowed_endpoints.is_empty() {
        let endpoint_rules = resolve_endpoint_rules(&security.allowed_endpoints).await;
        rules.extend(endpoint_rules);
    }

    rules
}

/// Allow egress from the agent pod to configured Kubernetes apiserver endpoints.
pub fn apiserver_egress_rules(targets: &[ApiServerEgressTarget]) -> Vec<NetworkPolicyEgressRule> {
    let mut by_port: BTreeMap<u16, BTreeSet<String>> = BTreeMap::new();
    for target in targets {
        by_port
            .entry(target.port)
            .or_default()
            .insert(target.cidr.clone());
    }

    by_port
        .into_iter()
        .map(|(port, cidrs)| NetworkPolicyEgressRule {
            ports: Some(vec![NetworkPolicyPort {
                protocol: Some("TCP".to_string()),
                port: Some(IntOrString::Int(i32::from(port))),
                ..Default::default()
            }]),
            to: Some(
                cidrs
                    .into_iter()
                    .map(|cidr| NetworkPolicyPeer {
                        ip_block: Some(IPBlock { cidr, except: None }),
                        ..Default::default()
                    })
                    .collect(),
            ),
        })
        .collect()
}

/// Allow egress from the agent pod (proxy sidecar) to `hiveplane-ctrl` gRPC.
fn ctrl_egress_rule(target: &CtrlEgressTarget) -> NetworkPolicyEgressRule {
    NetworkPolicyEgressRule {
        ports: Some(vec![NetworkPolicyPort {
            protocol: Some("TCP".to_string()),
            port: Some(IntOrString::Int(i32::from(target.port))),
            ..Default::default()
        }]),
        to: Some(vec![NetworkPolicyPeer {
            namespace_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "kubernetes.io/metadata.name".to_string(),
                    target.namespace.clone(),
                )])),
                ..Default::default()
            }),
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "app.kubernetes.io/name".to_string(),
                    "hiveplane-ctrl".to_string(),
                )])),
                ..Default::default()
            }),
            ..Default::default()
        }]),
    }
}

/// Allow DNS resolution (kube-dns / CoreDNS).
fn dns_egress_rule() -> NetworkPolicyEgressRule {
    NetworkPolicyEgressRule {
        ports: Some(vec![
            NetworkPolicyPort {
                protocol: Some("UDP".to_string()),
                port: Some(IntOrString::Int(53)),
                ..Default::default()
            },
            NetworkPolicyPort {
                protocol: Some("TCP".to_string()),
                port: Some(IntOrString::Int(53)),
                ..Default::default()
            },
        ]),
        to: Some(vec![
            NetworkPolicyPeer {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        "kube-system".to_string(),
                    )])),
                    ..Default::default()
                }),
                pod_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "k8s-app".to_string(),
                        "kube-dns".to_string(),
                    )])),
                    ..Default::default()
                }),
                ..Default::default()
            },
            NetworkPolicyPeer {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        "kube-system".to_string(),
                    )])),
                    ..Default::default()
                }),
                pod_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "k8s-app".to_string(),
                        "coredns".to_string(),
                    )])),
                    ..Default::default()
                }),
                ..Default::default()
            },
            NetworkPolicyPeer {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        "kube-system".to_string(),
                    )])),
                    ..Default::default()
                }),
                pod_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "app.kubernetes.io/name".to_string(),
                        "coredns".to_string(),
                    )])),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ]),
    }
}

/// Parse each entry in `allowed_endpoints` and produce egress rules.
///
/// Supports three formats:
/// - CIDR notation: `"10.5.0.0/16"` → used directly as IPBlock
/// - Bare IP: `"1.2.3.4"` → becomes `1.2.3.4/32`
/// - Hostname: `"api.openai.com"` → resolved to IPs via DNS at reconcile time
async fn resolve_endpoint_rules(endpoints: &[String]) -> Vec<NetworkPolicyEgressRule> {
    let mut peers: Vec<NetworkPolicyPeer> = Vec::new();

    for endpoint in endpoints {
        let resolved = resolve_endpoint(endpoint).await;
        for cidr in resolved {
            peers.push(NetworkPolicyPeer {
                ip_block: Some(IPBlock { cidr, except: None }),
                ..Default::default()
            });
        }
    }

    if peers.is_empty() {
        return vec![];
    }

    // Single rule covering all allowed endpoints, any port
    vec![NetworkPolicyEgressRule {
        to: Some(peers),
        ports: None,
    }]
}

/// Format an IP address as a single-host CIDR (`/32` for IPv4, `/128` for IPv6).
fn ip_host_cidr(ip: IpAddr) -> String {
    match ip {
        IpAddr::V4(v4) => format!("{}/32", v4),
        IpAddr::V6(v6) => format!("{}/128", v6),
    }
}

/// Convert resolved socket addresses into sorted, deduplicated host CIDRs.
fn socket_addrs_to_cidrs(addrs: impl IntoIterator<Item = std::net::SocketAddr>) -> Vec<String> {
    addrs
        .into_iter()
        .map(|addr| ip_host_cidr(addr.ip()))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

/// Resolve a single endpoint entry to one or more CIDRs.
async fn resolve_endpoint(endpoint: &str) -> Vec<String> {
    // Already a CIDR?
    if endpoint.contains('/') {
        return vec![endpoint.to_string()];
    }

    // Bare IP address (with optional brackets around IPv6)?
    let bare = endpoint
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(endpoint);
    if let Ok(ip) = bare.parse::<IpAddr>() {
        return vec![ip_host_cidr(ip)];
    }

    // Strip wildcard prefix for resolution (e.g., "*.openai.com" → "openai.com")
    let hostname = endpoint.trim_start_matches("*.");

    // Hostname → DNS resolution
    match tokio::net::lookup_host(format!("{}:443", hostname)).await {
        Ok(addrs) => {
            let cidrs = socket_addrs_to_cidrs(addrs);

            if cidrs.is_empty() {
                warn!(
                    endpoint = %endpoint,
                    "DNS resolution returned no addresses"
                );
            } else {
                info!(
                    endpoint = %endpoint,
                    resolved_count = cidrs.len(),
                    "resolved endpoint to IPs"
                );
            }
            cidrs
        }
        Err(e) => {
            warn!(
                endpoint = %endpoint,
                error = %e,
                "failed to resolve endpoint, skipping"
            );
            vec![]
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_agent_fixture(security_context: Option<AgentSecurityContext>) -> Agent {
        Agent::new(
            "agent-a",
            hiveplane_core::types::agent::AgentSpec {
                template: hiveplane_core::types::agent::AgentTemplateSpec {
                    image: "ghcr.io/hiveplane/echo-agent:test".into(),
                    runtime: Default::default(),
                    model: None,
                    resources: None,
                    security_context,
                },
                scaling: None,
                scheduling: None,
                budget: None,
                history_config: None,
                safety: None,
            },
        )
    }

    #[test]
    fn test_needs_network_policy_default() {
        let agent = make_agent_fixture(None);
        // Default sandbox level is Basic → needs policy
        assert!(needs_network_policy(&agent));
    }

    #[test]
    fn test_needs_network_policy_none() {
        let agent = make_agent_fixture(Some(AgentSecurityContext {
            sandbox_level: SandboxLevel::None,
            ..Default::default()
        }));
        assert!(!needs_network_policy(&agent));
    }

    #[test]
    fn test_dns_rule_has_both_protocols() {
        let rule = dns_egress_rule();
        let ports = rule.ports.unwrap();
        assert_eq!(ports.len(), 2);
        assert!(ports.iter().any(|p| p.protocol.as_deref() == Some("UDP")));
        assert!(ports.iter().any(|p| p.protocol.as_deref() == Some("TCP")));
    }

    #[test]
    fn test_dns_rule_targets_cluster_dns_pods() {
        let rule = dns_egress_rule();
        let peers = rule.to.unwrap();
        assert_eq!(peers.len(), 3);
        assert!(peers.iter().all(|peer| peer.namespace_selector.is_some()));
        let pod_selectors: Vec<_> = peers
            .iter()
            .filter_map(|peer| peer.pod_selector.as_ref())
            .collect();
        assert_eq!(pod_selectors.len(), 3);
    }

    #[tokio::test]
    async fn test_resolve_cidr_passthrough() {
        let result = resolve_endpoint("10.0.0.0/16").await;
        assert_eq!(result, vec!["10.0.0.0/16"]);
    }

    #[tokio::test]
    async fn test_resolve_bare_ip() {
        let result = resolve_endpoint("1.2.3.4").await;
        assert_eq!(result, vec!["1.2.3.4/32"]);
    }

    #[tokio::test]
    async fn test_resolve_bogus_hostname() {
        let result = resolve_endpoint("this.host.definitely.does.not.exist.invalid").await;
        assert!(result.is_empty());
    }

    fn default_ctrl_target() -> CtrlEgressTarget {
        CtrlEgressTarget {
            namespace: "hiveplane".to_string(),
            port: hiveplane_core::ctrl::GRPC_PORT,
        }
    }

    #[test]
    fn test_ctrl_egress_rule_targets_ctrl_pod_and_port() {
        let target = CtrlEgressTarget {
            namespace: "custom-hp".to_string(),
            port: 19090,
        };
        let rule = ctrl_egress_rule(&target);

        let ports = rule.ports.expect("ctrl rule should have ports");
        assert_eq!(ports.len(), 1);
        assert_eq!(ports[0].protocol.as_deref(), Some("TCP"));
        assert_eq!(ports[0].port, Some(IntOrString::Int(19090)));

        let peers = rule.to.expect("ctrl rule should have peers");
        assert_eq!(peers.len(), 1);
        assert!(peers[0].ip_block.is_none());
        assert_eq!(
            peers[0]
                .namespace_selector
                .as_ref()
                .and_then(|s| s.match_labels.as_ref())
                .and_then(|m| m.get("kubernetes.io/metadata.name"))
                .map(String::as_str),
            Some("custom-hp")
        );
        assert_eq!(
            peers[0]
                .pod_selector
                .as_ref()
                .and_then(|s| s.match_labels.as_ref())
                .and_then(|m| m.get("app.kubernetes.io/name"))
                .map(String::as_str),
            Some("hiveplane-ctrl")
        );
    }

    #[tokio::test]
    async fn test_basic_mode_has_no_implicit_cluster_internal_egress() {
        let security = AgentSecurityContext {
            sandbox_level: SandboxLevel::Basic,
            ..Default::default()
        };
        let target = default_ctrl_target();
        let rules = build_egress_rules(&security, &target, &[]).await;
        // DNS + narrow ctrl gRPC only; no broad cluster CIDR IPBlock rule.
        assert_eq!(rules.len(), 2);
        assert_eq!(rules[0], dns_egress_rule());
        assert_eq!(rules[1], ctrl_egress_rule(&target));
        assert!(
            rules
                .iter()
                .all(|rule| { rule.to.iter().flatten().all(|peer| peer.ip_block.is_none()) })
        );
    }

    #[tokio::test]
    async fn test_strict_mode_no_cluster_internal() {
        let security = AgentSecurityContext {
            sandbox_level: SandboxLevel::Strict,
            ..Default::default()
        };
        let target = default_ctrl_target();
        let rules = build_egress_rules(&security, &target, &[]).await;
        // DNS + narrow ctrl gRPC only (no allowed endpoints specified).
        assert_eq!(rules.len(), 2);
        assert_eq!(rules[0], dns_egress_rule());
        assert_eq!(rules[1], ctrl_egress_rule(&target));
        assert!(
            rules
                .iter()
                .all(|rule| { rule.to.iter().flatten().all(|peer| peer.ip_block.is_none()) })
        );
    }

    #[tokio::test]
    async fn test_build_network_policy_includes_dns_ctrl_and_allowed_endpoints() {
        let agent = make_agent_fixture(Some(AgentSecurityContext {
            sandbox_level: SandboxLevel::Basic,
            allowed_endpoints: vec!["1.2.3.4".to_string()],
            ..Default::default()
        }));
        let target = CtrlEgressTarget {
            namespace: "custom-hp".to_string(),
            port: 19090,
        };
        let policy = build_network_policy(&agent, "tenant-a", &target, &[]).await;
        let egress = policy
            .spec
            .expect("NetworkPolicy should have spec")
            .egress
            .expect("NetworkPolicy should have egress rules");

        assert_eq!(egress.len(), 3);
        assert_eq!(egress[0], dns_egress_rule());
        assert_eq!(egress[1], ctrl_egress_rule(&target));
        let endpoint_peers = egress[2]
            .to
            .as_ref()
            .expect("endpoint rule should have peers");
        assert_eq!(endpoint_peers.len(), 1);
        assert_eq!(
            endpoint_peers[0].ip_block.as_ref().map(|b| b.cidr.as_str()),
            Some("1.2.3.4/32")
        );
    }

    #[test]
    fn test_apiserver_egress_rules_empty() {
        assert!(apiserver_egress_rules(&[]).is_empty());
    }

    #[test]
    fn test_apiserver_egress_rules_single_ipv4() {
        let rules = apiserver_egress_rules(&[ApiServerEgressTarget {
            cidr: "10.96.0.1/32".to_string(),
            port: 443,
        }]);
        assert_eq!(rules.len(), 1);

        let ports = rules[0].ports.as_ref().expect("rule should have ports");
        assert_eq!(ports.len(), 1);
        assert_eq!(ports[0].protocol.as_deref(), Some("TCP"));
        assert_eq!(ports[0].port, Some(IntOrString::Int(443)));

        let peers = rules[0].to.as_ref().expect("rule should have peers");
        assert_eq!(peers.len(), 1);
        assert_eq!(
            peers[0].ip_block,
            Some(IPBlock {
                cidr: "10.96.0.1/32".to_string(),
                except: None,
            })
        );
    }

    #[test]
    fn test_apiserver_egress_rules_groups_sorts_and_deduplicates_across_ports() {
        let rules = apiserver_egress_rules(&[
            ApiServerEgressTarget {
                cidr: "192.168.1.11/32".to_string(),
                port: 6443,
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
                cidr: "192.168.1.10/32".to_string(),
                port: 6443,
            },
        ]);
        assert_eq!(rules.len(), 2);

        let port_443 = rules[0].ports.as_ref().unwrap();
        assert_eq!(port_443.len(), 1);
        assert_eq!(port_443[0].protocol.as_deref(), Some("TCP"));
        assert_eq!(port_443[0].port, Some(IntOrString::Int(443)));
        let cidrs_443: Vec<&str> = rules[0]
            .to
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.ip_block.as_ref().unwrap().cidr.as_str())
            .collect();
        assert_eq!(cidrs_443, vec!["10.96.0.1/32"]);

        let port_6443 = rules[1].ports.as_ref().unwrap();
        assert_eq!(port_6443.len(), 1);
        assert_eq!(port_6443[0].protocol.as_deref(), Some("TCP"));
        assert_eq!(port_6443[0].port, Some(IntOrString::Int(6443)));
        let cidrs_6443: Vec<&str> = rules[1]
            .to
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.ip_block.as_ref().unwrap().cidr.as_str())
            .collect();
        assert_eq!(cidrs_6443, vec!["192.168.1.10/32", "192.168.1.11/32"]);
    }

    #[test]
    fn test_apiserver_egress_rules_ipv6() {
        let rules = apiserver_egress_rules(&[ApiServerEgressTarget {
            cidr: "fd00::1/128".to_string(),
            port: 6443,
        }]);
        assert_eq!(rules.len(), 1);
        let ports = rules[0].ports.as_ref().unwrap();
        assert_eq!(ports[0].protocol.as_deref(), Some("TCP"));
        assert_eq!(ports[0].port, Some(IntOrString::Int(6443)));
        let peers = rules[0].to.as_ref().unwrap();
        assert_eq!(
            peers[0].ip_block,
            Some(IPBlock {
                cidr: "fd00::1/128".to_string(),
                except: None,
            })
        );
    }

    #[tokio::test]
    async fn test_basic_and_strict_sandbox_levels_include_apiserver_egress_rules() {
        let ctrl_target = default_ctrl_target();
        let apiserver_targets = vec![
            ApiServerEgressTarget {
                cidr: "10.96.0.1/32".to_string(),
                port: 443,
            },
            ApiServerEgressTarget {
                cidr: "192.168.1.10/32".to_string(),
                port: 6443,
            },
        ];

        for level in [SandboxLevel::Basic, SandboxLevel::Strict] {
            let agent = make_agent_fixture(Some(AgentSecurityContext {
                sandbox_level: level,
                ..Default::default()
            }));
            let policy =
                build_network_policy(&agent, "tenant-a", &ctrl_target, &apiserver_targets).await;
            let egress = policy
                .spec
                .expect("NetworkPolicy should have spec")
                .egress
                .expect("NetworkPolicy should have egress rules");

            assert_eq!(egress.len(), 4);
            assert_eq!(egress[0], dns_egress_rule());
            assert_eq!(egress[1], ctrl_egress_rule(&ctrl_target));
            assert_eq!(&egress[2..], apiserver_egress_rules(&apiserver_targets));
        }
    }

    #[tokio::test]
    async fn test_resolve_endpoint_bare_ipv4_and_ipv6() {
        assert_eq!(
            resolve_endpoint("0.250.250.254").await,
            vec!["0.250.250.254/32"]
        );
        assert_eq!(
            resolve_endpoint("fd07:b51a:cc66:f0::fe").await,
            vec!["fd07:b51a:cc66:f0::fe/128"]
        );
        assert_eq!(
            resolve_endpoint("[fd07:b51a:cc66:f0::fe]").await,
            vec!["fd07:b51a:cc66:f0::fe/128"]
        );
    }

    #[test]
    fn test_socket_addrs_to_cidrs_formats_ipv4_and_ipv6_deterministically() {
        use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};

        let addrs = vec![
            SocketAddr::new(
                IpAddr::V6("fd07:b51a:cc66:f0::fe".parse::<Ipv6Addr>().unwrap()),
                443,
            ),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 250, 250, 254)), 443),
            SocketAddr::new(
                IpAddr::V6("fd07:b51a:cc66:f0::fe".parse::<Ipv6Addr>().unwrap()),
                443,
            ),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::new(0, 250, 250, 254)), 80),
        ];
        assert_eq!(
            socket_addrs_to_cidrs(addrs),
            vec!["0.250.250.254/32", "fd07:b51a:cc66:f0::fe/128"]
        );
    }

    #[tokio::test]
    async fn test_resolve_endpoint_rules_preserves_ipv6_prefix_length() {
        let rules = resolve_endpoint_rules(&[
            "0.250.250.254".to_string(),
            "fd07:b51a:cc66:f0::fe".to_string(),
        ])
        .await;
        assert_eq!(rules.len(), 1);
        let cidrs: Vec<&str> = rules[0]
            .to
            .as_ref()
            .unwrap()
            .iter()
            .map(|p| p.ip_block.as_ref().unwrap().cidr.as_str())
            .collect();
        assert_eq!(cidrs, vec!["0.250.250.254/32", "fd07:b51a:cc66:f0::fe/128"]);
    }
}
