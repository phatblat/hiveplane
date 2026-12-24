use hiveplane_core::types::runtime_report::{
    RbacPreflightCheck, RbacPreflightReport, RbacPreflightStatus,
};
use k8s_openapi::api::authorization::v1::{
    ResourceAttributes, ResourceRule, SelfSubjectAccessReview, SelfSubjectAccessReviewSpec,
    SelfSubjectRulesReview, SelfSubjectRulesReviewSpec,
};
use kube::{Api, Client, api::PostParams};
use time::OffsetDateTime;

const WILDCARD: &str = "*";
const MONITORED_GROUPS: &[&str] = &[
    "",
    "apps",
    "batch",
    "hiveplane.dev",
    "networking.k8s.io",
    "rbac.authorization.k8s.io",
];

struct Probe {
    id: &'static str,
    group: &'static str,
    resource: &'static str,
    verb: &'static str,
    namespaced: bool,
    subresource: Option<&'static str>,
    title: &'static str,
    success_detail: &'static str,
    failure_detail: &'static str,
    severity: RbacPreflightStatus,
}

struct IntendedRule {
    group: &'static str,
    resource: &'static str,
    verbs: &'static [&'static str],
}

pub async fn run(kube_client: Client, namespace: &str) -> RbacPreflightReport {
    let checks = run_checks(kube_client, namespace).await;
    let status = aggregate_status(&checks);

    RbacPreflightReport {
        status,
        install_scope: "namespaced".to_string(),
        namespace: namespace.to_string(),
        summary: summary_for_status(status),
        next_step: next_step_for_status(status),
        checks,
        reported_at: OffsetDateTime::now_utc(),
    }
}

async fn run_checks(kube_client: Client, namespace: &str) -> Vec<RbacPreflightCheck> {
    let reviews: Api<SelfSubjectAccessReview> = Api::all(kube_client.clone());
    let probes = vec![
        Probe {
            id: "deployments-create",
            group: "apps",
            resource: "deployments",
            verb: "create",
            namespaced: true,
            subresource: None,
            title: "Can create Deployments",
            success_detail: "Operator can create runtime Deployments in the target namespace.",
            failure_detail: "Operator is missing create on apps/deployments in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "deployments-patch",
            group: "apps",
            resource: "deployments",
            verb: "patch",
            namespaced: true,
            subresource: None,
            title: "Can patch Deployments",
            success_detail: "Operator can server-side-apply runtime Deployments in the target namespace.",
            failure_detail: "Operator is missing patch on apps/deployments in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "configmaps-create",
            group: "",
            resource: "configmaps",
            verb: "create",
            namespaced: true,
            subresource: None,
            title: "Can create ConfigMaps",
            success_detail: "Operator can create task and recovery ConfigMaps in the target namespace.",
            failure_detail: "Operator is missing create on core/configmaps in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "configmaps-patch",
            group: "",
            resource: "configmaps",
            verb: "patch",
            namespaced: true,
            subresource: None,
            title: "Can patch ConfigMaps",
            success_detail: "Operator can server-side-apply task and recovery ConfigMaps in the target namespace.",
            failure_detail: "Operator is missing patch on core/configmaps in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "serviceaccounts-create",
            group: "",
            resource: "serviceaccounts",
            verb: "create",
            namespaced: true,
            subresource: None,
            title: "Can create ServiceAccounts",
            success_detail: "Operator can create per-agent ServiceAccounts in the target namespace.",
            failure_detail: "Operator is missing create on core/serviceaccounts in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "serviceaccounts-patch",
            group: "",
            resource: "serviceaccounts",
            verb: "patch",
            namespaced: true,
            subresource: None,
            title: "Can patch ServiceAccounts",
            success_detail: "Operator can server-side-apply per-agent ServiceAccounts in the target namespace.",
            failure_detail: "Operator is missing patch on core/serviceaccounts in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "roles-create",
            group: "rbac.authorization.k8s.io",
            resource: "roles",
            verb: "create",
            namespaced: true,
            subresource: None,
            title: "Can create Roles",
            success_detail: "Operator can create per-agent Roles in the target namespace.",
            failure_detail: "Operator is missing create on rbac.authorization.k8s.io/roles in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "roles-patch",
            group: "rbac.authorization.k8s.io",
            resource: "roles",
            verb: "patch",
            namespaced: true,
            subresource: None,
            title: "Can patch Roles",
            success_detail: "Operator can server-side-apply per-agent Roles in the target namespace.",
            failure_detail: "Operator is missing patch on rbac.authorization.k8s.io/roles in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "rolebindings-create",
            group: "rbac.authorization.k8s.io",
            resource: "rolebindings",
            verb: "create",
            namespaced: true,
            subresource: None,
            title: "Can create RoleBindings",
            success_detail: "Operator can bind per-agent Roles in the target namespace.",
            failure_detail: "Operator is missing create on rbac.authorization.k8s.io/rolebindings in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "rolebindings-patch",
            group: "rbac.authorization.k8s.io",
            resource: "rolebindings",
            verb: "patch",
            namespaced: true,
            subresource: None,
            title: "Can patch RoleBindings",
            success_detail: "Operator can server-side-apply per-agent RoleBindings in the target namespace.",
            failure_detail: "Operator is missing patch on rbac.authorization.k8s.io/rolebindings in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "agenttasks-status-patch",
            group: "hiveplane.dev",
            resource: "agenttasks",
            verb: "patch",
            namespaced: true,
            subresource: Some("status"),
            title: "Can patch AgentTask status",
            success_detail: "Runtime identities can report progress by patching AgentTask status.",
            failure_detail: "Operator/runtime path is missing patch on hiveplane.dev/agenttasks/status in the target namespace.",
            severity: RbacPreflightStatus::Blocked,
        },
        Probe {
            id: "validatingwebhookconfigurations-patch",
            group: "admissionregistration.k8s.io",
            resource: "validatingwebhookconfigurations",
            verb: "patch",
            namespaced: false,
            subresource: None,
            title: "Can patch ValidatingWebhookConfiguration",
            success_detail: "Operator can maintain the validating webhook CA bundle.",
            failure_detail: "Operator is missing patch on admissionregistration.k8s.io/validatingwebhookconfigurations.",
            severity: RbacPreflightStatus::Warn,
        },
    ];

    let mut checks = Vec::with_capacity(probes.len());
    for probe in probes {
        checks.push(run_probe(&reviews, &probe, namespace).await);
    }
    checks.push(run_rules_review(kube_client, namespace).await);
    checks
}

async fn run_probe(
    reviews: &Api<SelfSubjectAccessReview>,
    probe: &Probe,
    namespace: &str,
) -> RbacPreflightCheck {
    let review = SelfSubjectAccessReview {
        metadata: Default::default(),
        spec: SelfSubjectAccessReviewSpec {
            non_resource_attributes: None,
            resource_attributes: Some(ResourceAttributes {
                group: Some(probe.group.to_string()),
                field_selector: None,
                label_selector: None,
                name: None,
                namespace: probe.namespaced.then(|| namespace.to_string()),
                resource: Some(probe.resource.to_string()),
                subresource: probe.subresource.map(ToString::to_string),
                verb: Some(probe.verb.to_string()),
                version: None,
            }),
        },
        status: None,
    };

    match reviews.create(&PostParams::default(), &review).await {
        Ok(response) => {
            let allowed = response
                .status
                .as_ref()
                .map(|status| status.allowed)
                .unwrap_or(false);
            let denied_reason = response
                .status
                .as_ref()
                .and_then(|status| status.reason.clone());

            if allowed {
                RbacPreflightCheck {
                    id: probe.id.to_string(),
                    status: RbacPreflightStatus::Pass,
                    title: probe.title.to_string(),
                    detail: probe.success_detail.to_string(),
                }
            } else {
                let detail = denied_reason
                    .map(|reason| format!("{} Reason: {}.", probe.failure_detail, reason))
                    .unwrap_or_else(|| probe.failure_detail.to_string());
                RbacPreflightCheck {
                    id: probe.id.to_string(),
                    status: probe.severity,
                    title: probe.title.to_string(),
                    detail,
                }
            }
        }
        Err(error) => RbacPreflightCheck {
            id: probe.id.to_string(),
            status: probe.severity,
            title: probe.title.to_string(),
            detail: format!(
                "{} Kubernetes access review call failed: {}.",
                probe.failure_detail, error
            ),
        },
    }
}

async fn run_rules_review(kube_client: Client, namespace: &str) -> RbacPreflightCheck {
    let reviews: Api<SelfSubjectRulesReview> = Api::all(kube_client);
    let review = SelfSubjectRulesReview {
        metadata: Default::default(),
        spec: SelfSubjectRulesReviewSpec {
            namespace: Some(namespace.to_string()),
        },
        status: None,
    };

    match reviews.create(&PostParams::default(), &review).await {
        Ok(response) => {
            let Some(status) = response.status else {
                return RbacPreflightCheck {
                    id: "rules-review-unavailable".to_string(),
                    status: RbacPreflightStatus::Warn,
                    title: "Can inspect namespace RBAC rules".to_string(),
                    detail: "SelfSubjectRulesReview returned no status, so broad permission detection could not run.".to_string(),
                };
            };

            let broad_grants = broad_grants(&status.resource_rules);
            if broad_grants.is_empty() && !status.incomplete {
                return RbacPreflightCheck {
                    id: "operator-rules-minimum".to_string(),
                    status: RbacPreflightStatus::Pass,
                    title: "Operator namespace grants match the intended preflight minimum".to_string(),
                    detail: "SelfSubjectRulesReview did not report wildcard or extra namespace-scoped grants for the critical preflight resources.".to_string(),
                };
            }

            let mut findings = broad_grants.join("; ");
            if status.incomplete {
                let evaluation_error = status
                    .evaluation_error
                    .map(|error| format!(" Evaluation error: {error}."))
                    .unwrap_or_default();
                if findings.is_empty() {
                    findings = format!(
                        "Kubernetes marked the rule review incomplete, so broad permission detection may have missed grants.{evaluation_error}"
                    );
                } else {
                    findings.push_str(&format!(
                        "; Kubernetes marked the rule review incomplete, so more grants may exist.{evaluation_error}"
                    ));
                }
            }

            RbacPreflightCheck {
                id: "operator-rules-broader-than-intended".to_string(),
                status: RbacPreflightStatus::Warn,
                title: "Operator namespace grants are broader than the intended minimum"
                    .to_string(),
                detail: format!(
                    "SelfSubjectRulesReview found grants outside the current critical preflight model: {findings}"
                ),
            }
        }
        Err(error) => RbacPreflightCheck {
            id: "rules-review-unavailable".to_string(),
            status: RbacPreflightStatus::Warn,
            title: "Can inspect namespace RBAC rules".to_string(),
            detail: format!(
                "SelfSubjectRulesReview failed, so broad permission detection could not run. Kubernetes error: {error}."
            ),
        },
    }
}

fn broad_grants(rules: &[ResourceRule]) -> Vec<String> {
    let intended = intended_rules();
    let mut grants = Vec::new();

    for rule in rules {
        let groups = rule.api_groups.as_deref().unwrap_or_default();
        let resources = rule.resources.as_deref().unwrap_or_default();
        let verbs = rule.verbs.as_slice();

        if groups.iter().any(|group| group == WILDCARD) {
            grants.push(format_rule_finding(rule, "wildcard API group"));
            continue;
        }

        if resources.iter().any(|resource| resource == WILDCARD) {
            grants.push(format_rule_finding(rule, "wildcard resource"));
            continue;
        }

        if verbs.iter().any(|verb| verb == WILDCARD) {
            grants.push(format_rule_finding(rule, "wildcard verb"));
            continue;
        }

        for group in groups {
            for resource in resources {
                let Some(intended_rule) = intended
                    .iter()
                    .find(|rule| rule.group == group && rule.resource == resource)
                else {
                    if MONITORED_GROUPS.contains(&group.as_str()) {
                        grants.push(format!(
                            "{} {} is outside the intended preflight resource set",
                            display_group(group),
                            resource
                        ));
                    }
                    continue;
                };

                let extra_verbs = verbs
                    .iter()
                    .filter(|verb| !intended_rule.verbs.contains(&verb.as_str()))
                    .cloned()
                    .collect::<Vec<_>>();

                if !extra_verbs.is_empty() {
                    grants.push(format!(
                        "{} {} allows extra verbs [{}]",
                        display_group(group),
                        resource,
                        extra_verbs.join(", ")
                    ));
                }
            }
        }
    }

    grants.sort();
    grants.dedup();
    grants
}

fn intended_rules() -> Vec<IntendedRule> {
    vec![
        IntendedRule {
            group: "apps",
            resource: "deployments",
            verbs: &["get", "list", "watch", "create", "patch"],
        },
        IntendedRule {
            group: "",
            resource: "pods",
            verbs: &["get", "list", "watch", "patch", "delete"],
        },
        IntendedRule {
            group: "",
            resource: "configmaps",
            verbs: &["get", "list", "watch", "create", "patch"],
        },
        IntendedRule {
            group: "",
            resource: "serviceaccounts",
            verbs: &["create", "patch"],
        },
        IntendedRule {
            group: "batch",
            resource: "jobs",
            verbs: &["get", "list", "watch", "create", "patch", "delete"],
        },
        IntendedRule {
            group: "rbac.authorization.k8s.io",
            resource: "roles",
            verbs: &["create", "patch"],
        },
        IntendedRule {
            group: "rbac.authorization.k8s.io",
            resource: "rolebindings",
            verbs: &["create", "patch"],
        },
        IntendedRule {
            group: "networking.k8s.io",
            resource: "networkpolicies",
            verbs: &["get", "list", "watch", "create", "patch", "delete"],
        },
        IntendedRule {
            group: "hiveplane.dev",
            resource: "agents",
            verbs: &["get", "list", "watch", "create", "patch", "delete"],
        },
        IntendedRule {
            group: "hiveplane.dev",
            resource: "agenttasks",
            verbs: &["get", "list", "watch", "create", "patch", "delete"],
        },
        IntendedRule {
            group: "hiveplane.dev",
            resource: "agents/status",
            verbs: &["get", "update", "patch"],
        },
        IntendedRule {
            group: "hiveplane.dev",
            resource: "agenttasks/status",
            verbs: &["get", "update", "patch"],
        },
    ]
}

fn format_rule_finding(rule: &ResourceRule, reason: &str) -> String {
    format!(
        "{} on groups [{}], resources [{}], verbs [{}]",
        reason,
        rule.api_groups
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|group| display_group(group))
            .collect::<Vec<_>>()
            .join(", "),
        rule.resources.as_deref().unwrap_or_default().join(", "),
        rule.verbs.join(", ")
    )
}

fn display_group(group: &str) -> &str {
    if group.is_empty() { "core" } else { group }
}

fn aggregate_status(checks: &[RbacPreflightCheck]) -> RbacPreflightStatus {
    if checks
        .iter()
        .any(|check| check.status == RbacPreflightStatus::Blocked)
    {
        RbacPreflightStatus::Blocked
    } else if checks
        .iter()
        .any(|check| check.status == RbacPreflightStatus::Warn)
    {
        RbacPreflightStatus::Warn
    } else {
        RbacPreflightStatus::Pass
    }
}

fn summary_for_status(status: RbacPreflightStatus) -> String {
    match status {
        RbacPreflightStatus::Pass => {
            "Live RBAC preflight passed for the operator's critical install and runtime actions."
                .to_string()
        }
        RbacPreflightStatus::Warn => {
            "Live RBAC preflight found non-blocking gaps or broad permissions that still need follow-up."
                .to_string()
        }
        RbacPreflightStatus::Blocked => {
            "Live RBAC preflight found missing permissions that would break install or runtime behavior."
                .to_string()
        }
    }
}

fn next_step_for_status(status: RbacPreflightStatus) -> String {
    match status {
        RbacPreflightStatus::Pass => {
            "You can proceed with install and then continue trimming broad permissions.".to_string()
        }
        RbacPreflightStatus::Warn => {
            "Review the warning checks and tighten the operator ClusterRole before marking RBAC healthy.".to_string()
        }
        RbacPreflightStatus::Blocked => {
            "Grant the missing permissions shown below, then rerun preflight from the bootstrap security card.".to_string()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(groups: &[&str], resources: &[&str], verbs: &[&str]) -> ResourceRule {
        ResourceRule {
            api_groups: Some(groups.iter().map(|value| value.to_string()).collect()),
            resource_names: None,
            resources: Some(resources.iter().map(|value| value.to_string()).collect()),
            verbs: verbs.iter().map(|value| value.to_string()).collect(),
        }
    }

    #[test]
    fn broad_grants_passes_intended_probe_verbs() {
        let findings = broad_grants(&[
            rule(&["apps"], &["deployments"], &["create"]),
            rule(&[""], &["configmaps"], &["create"]),
            rule(&["hiveplane.dev"], &["agenttasks/status"], &["patch"]),
        ]);

        assert!(findings.is_empty());
    }

    #[test]
    fn broad_grants_flags_extra_verbs_on_intended_resources() {
        let findings = broad_grants(&[rule(&[""], &["pods"], &["get", "create", "delete"])]);

        assert_eq!(findings, vec!["core pods allows extra verbs [create]"]);
    }

    #[test]
    fn broad_grants_flags_unexpected_resources_in_monitored_groups() {
        let findings = broad_grants(&[rule(&[""], &["services"], &["create"])]);

        assert_eq!(
            findings,
            vec!["core services is outside the intended preflight resource set"]
        );
    }

    #[test]
    fn broad_grants_flags_wildcards() {
        let findings = broad_grants(&[
            rule(&["*"], &["deployments"], &["create"]),
            rule(&["apps"], &["*"], &["create"]),
            rule(&["apps"], &["deployments"], &["*"]),
        ]);

        assert_eq!(findings.len(), 3);
        assert!(
            findings
                .iter()
                .any(|finding| finding.starts_with("wildcard API group"))
        );
        assert!(
            findings
                .iter()
                .any(|finding| finding.starts_with("wildcard resource"))
        );
        assert!(
            findings
                .iter()
                .any(|finding| finding.starts_with("wildcard verb"))
        );
    }
}
