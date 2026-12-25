use std::collections::BTreeMap;
use std::sync::Arc;

use futures::StreamExt;
use hiveplane_core::types::agent::{
    Agent, AgentPhase, BudgetAction, BudgetStatusValue, FailMode, Provider, ScalingConfig,
    ScalingMetricType, TokenUsageStatus,
};
use hiveplane_core::types::task::{AgentTask, TaskPhase};
use k8s_openapi::api::apps::v1::{Deployment, DeploymentSpec};
use k8s_openapi::api::core::v1::{
    Container, ContainerPort, EnvVar, EnvVarSource, ObjectFieldSelector, PodSecurityContext,
    PodSpec, PodTemplateSpec, Probe, ProjectedVolumeSource, ResourceRequirements,
    SecretKeySelector, SecretVolumeSource, SecurityContext, ServiceAccount,
    ServiceAccountTokenProjection, TCPSocketAction, Volume, VolumeMount, VolumeProjection,
};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::rbac::v1::{Role, RoleBinding};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, ObjectMeta, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams};
use kube::runtime::controller::{Action, Controller};
use kube::runtime::watcher;
use kube::{Api, Client, Resource, ResourceExt};
use tracing::{error, info, warn};

use crate::context::{Context, ProxySettings};
use crate::ctrl_client::{AgentUsage, CtrlClient};
use crate::error::{Error, Result};
use crate::metrics::{AgentLabels, ControllerLabels, Metrics, ReconcileLabels};
use crate::sandbox::{network, pod_security, rbac};
use crate::webhook::validate as webhook_validate;

const DEFAULT_PROXY_IMAGE: &str = concat!(
    "ghcr.io/hiveplane/hiveplane-proxy:",
    env!("CARGO_PKG_VERSION")
);
const CTRL_SHARED_TOKEN_SECRET_NAME: &str = "hiveplane-ctrl-shared-token";
const CTRL_SHARED_TOKEN_SECRET_KEY: &str = "shared-token";
const WORKLOAD_IDENTITY_VOLUME_NAME: &str = "workload-identity";
const WORKLOAD_IDENTITY_MOUNT_PATH: &str = "/var/run/secrets/hiveplane/workload-identity";
const WORKLOAD_IDENTITY_TOKEN_AUDIENCE: &str = "hiveplane-ctrl";
const WORKLOAD_IDENTITY_TOKEN_EXPIRATION_SECONDS: i64 = 3600;

/// Success-path requeue cadence for the Agent controller.
///
/// This also bounds the staleness window for NetworkPolicy DNS
/// resolution (see `crate::sandbox::network`): each reconcile re-resolves
/// hostname `allowedEndpoints` and server-side-applies the resulting
/// CIDRs. Raising this interval widens the DNS drift window for cloud
/// endpoints with short TTLs — review `sandbox/network.rs` before changing.
pub(crate) const AGENT_RECONCILE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

/// Reconcile an Agent resource.
///
/// The Agent controller:
/// 1. Computes desired replicas based on scaling config and queue depth
/// 2. Creates/updates a Deployment to run agent pod instances
/// 3. Updates status with replica counts
async fn reconcile(agent: Arc<Agent>, ctx: Arc<Context>) -> Result<Action> {
    let start = std::time::Instant::now();
    let result = reconcile_inner(&agent, &ctx).await;
    ctx.metrics
        .reconciliation_duration_seconds
        .get_or_create(&ControllerLabels {
            controller: "agent".into(),
        })
        .observe(start.elapsed().as_secs_f64());
    result
}

async fn reconcile_inner(agent: &Agent, ctx: &Context) -> Result<Action> {
    let name = agent.name_any();
    let namespace = agent
        .namespace()
        .ok_or(Error::MissingObjectKey(".metadata.namespace"))?;

    info!(agent = %name, namespace = %namespace, "reconciling Agent");

    let agents: Api<Agent> = Api::namespaced(ctx.client.clone(), &namespace);
    let deployments: Api<Deployment> = Api::namespaced(ctx.client.clone(), &namespace);

    // Determine desired replicas based on scaling config
    let scaling = agent.spec.scaling.as_ref();
    let min_replicas = scaling.map(|s| s.min_replicas).unwrap_or(1);
    let max_replicas = scaling.map(|s| s.max_replicas).unwrap_or(10);

    let agent_labels = AgentLabels {
        namespace: namespace.clone(),
        agent: name.clone(),
    };

    let desired_replicas = if has_queue_depth_metric(scaling) {
        let (pending, running) = count_tasks_by_phase(&ctx.client, &namespace, &name).await?;

        ctx.metrics
            .tasks_pending
            .get_or_create(&agent_labels)
            .set(pending as i64);
        ctx.metrics
            .tasks_running
            .get_or_create(&agent_labels)
            .set(running as i64);

        let target = queue_depth_target_or_warn(&name, scaling);
        compute_desired_replicas(pending, running, target, min_replicas, max_replicas)
    } else {
        min_replicas
    };

    // Manual pause via hiveplane.dev/paused annotation takes precedence over autoscaling
    let desired_replicas = if agent
        .annotations()
        .get("hiveplane.dev/paused")
        .map(|v| v == "true")
        .unwrap_or(false)
    {
        info!(agent = %name, "agent paused via annotation");
        0
    } else {
        desired_replicas
    };

    // Apply budget action: Pause scales to 0 when budget is exceeded; Alert and Throttle keep replicas
    let desired_replicas = apply_budget_action(agent, desired_replicas);

    // Build the Deployment for this agent
    let deployment = build_deployment(
        agent,
        &namespace,
        desired_replicas,
        &ctx.proxy_settings,
        ctx.ctrl_client.shared_token(),
    )?;

    // Apply the Deployment using server-side apply
    let ssapply = PatchParams::apply("hiveplane-operator").force();
    let applied = deployments
        .patch(
            &deployment_name(&name),
            &ssapply,
            &Patch::Apply(&deployment),
        )
        .await?;

    // Apply per-Agent ServiceAccount, Role, RoleBinding
    let sa_api: Api<ServiceAccount> = Api::namespaced(ctx.client.clone(), &namespace);
    let role_api: Api<Role> = Api::namespaced(ctx.client.clone(), &namespace);
    let rb_api: Api<RoleBinding> = Api::namespaced(ctx.client.clone(), &namespace);
    let sa_name = rbac::agent_sa_name(&name);

    sa_api
        .patch(
            &sa_name,
            &ssapply,
            &Patch::Apply(&rbac::build_service_account(agent, &namespace)),
        )
        .await?;
    role_api
        .patch(
            &sa_name,
            &ssapply,
            &Patch::Apply(&rbac::build_role(agent, &namespace)),
        )
        .await?;
    rb_api
        .patch(
            &sa_name,
            &ssapply,
            &Patch::Apply(&rbac::build_role_binding(agent, &namespace)),
        )
        .await?;
    info!(agent = %name, sa = %sa_name, "ServiceAccount/Role/RoleBinding applied");

    // Apply or remove NetworkPolicy based on sandbox config
    let netpol_api: Api<NetworkPolicy> = Api::namespaced(ctx.client.clone(), &namespace);
    let netpol_name = format!("agent-{}-netpol", name);

    if network::needs_network_policy(agent) {
        let ctrl_target = ctx.proxy_settings.ctrl_egress_target();
        let netpol = network::build_network_policy(
            agent,
            &namespace,
            &ctrl_target,
            &ctx.proxy_settings.apiserver_egress_targets,
        )
        .await;
        netpol_api
            .patch(&netpol_name, &ssapply, &Patch::Apply(&netpol))
            .await?;
        info!(agent = %name, "NetworkPolicy applied");
    } else if netpol_api.get(&netpol_name).await.is_ok() {
        netpol_api
            .delete(&netpol_name, &DeleteParams::default())
            .await?;
        info!(agent = %name, "NetworkPolicy removed (sandbox disabled)");
    }

    // Read the Deployment status to get replica counts
    let ready_replicas = applied
        .status
        .as_ref()
        .and_then(|s| s.ready_replicas)
        .unwrap_or(0);

    let phase = if ready_replicas >= desired_replicas {
        AgentPhase::Running
    } else if ready_replicas > 0 {
        AgentPhase::Scaling
    } else {
        AgentPhase::Pending
    };

    // Update metrics gauges
    ctx.metrics
        .agent_desired_replicas
        .get_or_create(&agent_labels)
        .set(desired_replicas as i64);
    ctx.metrics
        .agent_ready_replicas
        .get_or_create(&agent_labels)
        .set(ready_replicas as i64);

    let projected_usage = match ctx.ctrl_client.get_agent_usage(&namespace, &name).await {
        Ok(usage) => project_agent_usage(agent, usage),
        Err(e) => {
            warn!(namespace = %namespace, agent = %name, error = %e, "ctrl: failed to fetch usage (non-fatal)");
            None
        }
    };

    patch_agent_status(
        &agents,
        &name,
        phase,
        "Deployment applied",
        desired_replicas,
        ready_replicas,
        agent.metadata.generation,
        projected_usage,
    )
    .await?;

    info!(
        agent = %name,
        desired = desired_replicas,
        ready = ready_replicas,
        "Agent reconciled"
    );

    let ctrl_payload = build_ctrl_payload(agent, ctx.proxy_settings.default_fail_mode);
    if let Err(e) = ctx
        .ctrl_client
        .push_agent_config(&namespace, &name, ctrl_payload)
        .await
    {
        warn!(namespace = %namespace, agent = %name, error = %e, "ctrl: failed to push config (non-fatal)");
    }

    Ok(Action::requeue(AGENT_RECONCILE_INTERVAL))
}

// ============================================================
// Autoscaling helpers
// ============================================================

fn has_queue_depth_metric(scaling: Option<&ScalingConfig>) -> bool {
    scaling.is_some_and(|s| {
        s.metrics
            .iter()
            .any(|m| matches!(m.type_, ScalingMetricType::QueueDepth))
    })
}

fn get_queue_depth_target(scaling: Option<&ScalingConfig>) -> Option<u32> {
    scaling.and_then(|s| {
        s.metrics
            .iter()
            .find(|m| matches!(m.type_, ScalingMetricType::QueueDepth))
            .and_then(|m| m.target.parse::<u32>().ok())
    })
}

fn queue_depth_target_or_warn(agent_name: &str, scaling: Option<&ScalingConfig>) -> u32 {
    match get_queue_depth_target(scaling) {
        Some(target) => target,
        None => {
            warn!(
                agent = %agent_name,
                "invalid queue depth target, falling back to 1 pending task per replica"
            );
            1
        }
    }
}

fn compute_desired_replicas(
    pending: u32,
    running: u32,
    target_per_replica: u32,
    min: i32,
    max: i32,
) -> i32 {
    let total_tasks = pending + running;
    let target = if target_per_replica == 0 {
        1
    } else {
        target_per_replica
    };
    let needed = total_tasks.div_ceil(target) as i32;
    needed.max(min).min(max)
}

async fn count_tasks_by_phase(
    client: &Client,
    namespace: &str,
    agent_name: &str,
) -> Result<(u32, u32)> {
    let tasks: Api<AgentTask> = Api::namespaced(client.clone(), namespace);
    // Server-side label filter: the task controller labels each task with
    // hiveplane.dev/agent on first reconciliation, enabling O(1) filtering here.
    let lp = ListParams::default().labels(&format!("hiveplane.dev/agent={}", agent_name));
    let task_list = tasks.list(&lp).await?;
    let (mut pending, mut running) = (0u32, 0u32);
    for t in &task_list.items {
        match t.status.as_ref().and_then(|s| s.phase.as_ref()) {
            Some(TaskPhase::Pending) | None => pending += 1,
            Some(TaskPhase::Running) => running += 1,
            _ => {}
        }
    }
    Ok((pending, running))
}

fn deployment_name(agent_name: &str) -> String {
    format!("agent-{}", agent_name)
}

/// Environment prefix the proxy reads for a provider's key and base URL
/// (`crates/hiveplane-proxy/src/config.rs`). Ollama takes neither.
pub(crate) fn provider_env_prefix(provider: &Provider) -> Option<&'static str> {
    match provider {
        Provider::OpenAI => Some("OPENAI"),
        Provider::Anthropic => Some("ANTHROPIC"),
        Provider::Google => Some("GEMINI"),
        Provider::Omp => Some("OMP_GATEWAY"),
        Provider::Ollama | Provider::Custom(_) => None,
    }
}

/// Build an EnvVar whose value comes from a Kubernetes Secret key reference.
fn secret_env_var(name: &str, secret_name: &str, key: &str) -> EnvVar {
    EnvVar {
        name: name.to_string(),
        value_from: Some(EnvVarSource {
            secret_key_ref: Some(SecretKeySelector {
                name: secret_name.to_string(),
                key: key.to_string(),
                optional: Some(true), // region and endpoint-url may not exist
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Override desired replicas based on budget status reported by the proxy.
/// Pause (default): scale to 0 when exceeded (reject all new work).
/// Alert: keep replicas, log warning (never blocks traffic).
/// Throttle: keep replicas, log warning (proxy enforces sliding-window rate limit).
fn apply_budget_action(agent: &Agent, computed_replicas: i32) -> i32 {
    let budget_exceeded = agent
        .status
        .as_ref()
        .and_then(|s| s.budget_status.as_ref())
        .map(|s| s == &BudgetStatusValue::Exceeded)
        .unwrap_or(false);

    if !budget_exceeded {
        return computed_replicas;
    }

    match agent.spec.budget.as_ref().and_then(|b| b.action.as_ref()) {
        Some(BudgetAction::Alert) => {
            warn!(agent = %agent.name_any(), "budget exceeded — alert mode, keeping replicas");
            computed_replicas
        }
        Some(BudgetAction::Throttle) => {
            warn!(
                agent = %agent.name_any(),
                "budget exceeded — throttle mode, keeping replicas (proxy enforces rate limit)"
            );
            computed_replicas
        }
        // Pause is the default action
        _ => {
            warn!(agent = %agent.name_any(), "budget exceeded — pausing agent (replicas -> 0)");
            0
        }
    }
}

fn project_agent_usage(
    agent: &Agent,
    usage: AgentUsage,
) -> Option<(TokenUsageStatus, BudgetStatusValue)> {
    let budget_status = match agent.spec.budget.as_ref() {
        Some(budget)
            if budget
                .max_tokens_per_hour
                .is_some_and(|limit| usage.tokens_this_hour >= limit as u64)
                || budget.max_cost_per_day.is_some_and(|limit| {
                    usage.cost_microdollars_today >= (limit * 1_000_000.0).round() as u64
                }) =>
        {
            BudgetStatusValue::Exceeded
        }
        _ => BudgetStatusValue::Ok,
    };

    Some((
        TokenUsageStatus {
            total_tokens: usage.tokens_this_hour,
            total_cost_microdollars: usage.cost_microdollars_today,
        },
        budget_status,
    ))
}

/// The fail mode an Agent runs with: its own `spec.budget.failMode`, else the operator default.
fn resolve_fail_mode(agent: &Agent, default: FailMode) -> FailMode {
    agent
        .spec
        .budget
        .as_ref()
        .and_then(|b| b.fail_mode)
        .unwrap_or(default)
}

fn build_ctrl_payload(
    agent: &Agent,
    default_fail_mode: FailMode,
) -> crate::ctrl_client::AgentConfigPayload {
    use crate::ctrl_client::{AgentConfigPayload, BudgetPayload};

    let budget = agent.spec.budget.as_ref().map(|b| BudgetPayload {
        max_tokens_per_hour: b.max_tokens_per_hour.map(|v| v as u64),
        max_cost_per_day: b.max_cost_per_day,
        action: b.action.as_ref().map(|action| {
            match action {
                BudgetAction::Pause => "pause",
                BudgetAction::Alert => "alert",
                BudgetAction::Throttle => "throttle",
            }
            .to_string()
        }),
        throttle_requests_per_minute: b.throttle_requests_per_minute,
    });
    let allowed_models = agent
        .spec
        .budget
        .as_ref()
        .and_then(|b| b.allowed_models.clone());
    let safety_mode = agent.spec.safety.as_ref().map(|s| {
        match s.redaction_mode {
            hiveplane_core::types::agent::SafetyMode::Off => "off",
            hiveplane_core::types::agent::SafetyMode::Monitor => "monitor",
            hiveplane_core::types::agent::SafetyMode::Enforce => "enforce",
        }
        .to_string()
    });
    AgentConfigPayload {
        budget,
        allowed_models,
        safety_mode,
        fail_mode: Some(resolve_fail_mode(agent, default_fail_mode).to_string()),
    }
}

fn build_deployment(
    agent: &Agent,
    namespace: &str,
    replicas: i32,
    proxy_settings: &ProxySettings,
    ctrl_shared_token: Option<&str>,
) -> Result<Deployment> {
    let agent_name = agent.name_any();
    let dep_name = deployment_name(&agent_name);

    let validation_errors = webhook_validate::validate_agent(&agent.spec);
    if !validation_errors.is_empty() {
        return Err(Error::Validation(format!(
            "Agent {agent_name} failed validation: {}",
            validation_errors.join("; ")
        )));
    }

    let labels = deployment_labels(&agent_name);
    let resources = build_agent_resources(agent);
    let agent_env = build_agent_env(agent, &agent_name, namespace);
    let security_ctx = agent.spec.template.security_context.as_ref();
    let (scratch_volumes, scratch_mounts) = pod_security::scratch_volumes();
    let agent_container =
        build_agent_container(agent, agent_env, resources, scratch_mounts.clone());
    let (mut proxy_volumes, mut proxy_volume_mounts) = build_proxy_secret_volumes(agent);
    let (workload_identity_volume, workload_identity_mount) = build_workload_identity_volume();
    proxy_volumes.push(workload_identity_volume);
    proxy_volume_mounts.push(workload_identity_mount);
    let proxy_env = build_proxy_env(
        agent,
        &agent_name,
        namespace,
        proxy_settings,
        ctrl_shared_token,
    );
    let proxy_container = build_proxy_container(proxy_env, proxy_volume_mounts, scratch_mounts);

    // Build node selector from scheduling config
    let node_selector = agent
        .spec
        .scheduling
        .as_ref()
        .and_then(|s| s.node_selector.clone());

    // Merge scratch volumes with any proxy secret volumes
    let all_volumes: Vec<Volume> = scratch_volumes.into_iter().chain(proxy_volumes).collect();

    // Set owner reference so the Deployment is garbage collected with the agent
    let owner_ref = agent_owner_reference(agent, &agent_name);

    let runtime_class_name = security_ctx.and_then(|c| c.runtime_class.clone());
    let pod_security_context: PodSecurityContext =
        pod_security::build_pod_security_context(security_ctx);

    Ok(Deployment {
        metadata: ObjectMeta {
            name: Some(dep_name),
            namespace: Some(namespace.to_string()),
            labels: Some(labels.clone()),
            owner_references: Some(vec![owner_ref]),
            ..Default::default()
        },
        spec: Some(DeploymentSpec {
            replicas: Some(replicas),
            selector: LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "hiveplane.dev/agent".to_string(),
                    agent_name.clone(),
                )])),
                ..Default::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels),
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    service_account_name: Some(rbac::agent_sa_name(&agent_name)),
                    automount_service_account_token: Some(true),
                    security_context: Some(pod_security_context),
                    runtime_class_name,
                    containers: vec![agent_container, proxy_container],
                    node_selector,
                    volumes: Some(all_volumes),
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    })
}

fn deployment_labels(agent_name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "app.kubernetes.io/name".to_string(),
            "hiveplane-agent".to_string(),
        ),
        (
            "app.kubernetes.io/managed-by".to_string(),
            "hiveplane-operator".to_string(),
        ),
        ("hiveplane.dev/agent".to_string(), agent_name.to_string()),
    ])
}

fn build_agent_resources(agent: &Agent) -> Option<ResourceRequirements> {
    agent
        .spec
        .template
        .resources
        .as_ref()
        .map(|resources| ResourceRequirements {
            limits: resources.limits.as_ref().map(|limits| {
                limits
                    .iter()
                    .map(|(key, value)| (key.clone(), Quantity(value.clone())))
                    .collect()
            }),
            requests: resources.requests.as_ref().map(|requests| {
                requests
                    .iter()
                    .map(|(key, value)| (key.clone(), Quantity(value.clone())))
                    .collect()
            }),
            ..Default::default()
        })
}

fn build_agent_env(agent: &Agent, agent_name: &str, namespace: &str) -> Vec<EnvVar> {
    let mut env = vec![
        EnvVar {
            name: "HIVEPLANE_AGENT_NAME".to_string(),
            value: Some(agent_name.to_string()),
            ..Default::default()
        },
        EnvVar {
            name: "HIVEPLANE_NAMESPACE".to_string(),
            value: Some(namespace.to_string()),
            ..Default::default()
        },
        EnvVar {
            name: "HIVEPLANE_RUNTIME".to_string(),
            value: Some(agent.spec.template.runtime.to_string()),
            ..Default::default()
        },
    ];

    if let Some(model) = &agent.spec.template.model {
        env.push(EnvVar {
            name: "HIVEPLANE_MODEL_PROVIDER".to_string(),
            value: Some(model.provider.to_string()),
            ..Default::default()
        });
        env.push(EnvVar {
            name: "HIVEPLANE_MODEL_NAME".to_string(),
            value: Some(model.name.clone()),
            ..Default::default()
        });
    }

    let proxy_base = "http://localhost:9099";
    env.extend([
        EnvVar {
            name: "OPENAI_BASE_URL".into(),
            value: Some(format!("{}/openai", proxy_base)),
            ..Default::default()
        },
        EnvVar {
            name: "ANTHROPIC_BASE_URL".into(),
            value: Some(format!("{}/anthropic", proxy_base)),
            ..Default::default()
        },
        EnvVar {
            name: "GEMINI_BASE_URL".into(),
            value: Some(format!("{}/gemini", proxy_base)),
            ..Default::default()
        },
        EnvVar {
            name: "OLLAMA_BASE_URL".into(),
            value: Some(format!("{}/ollama", proxy_base)),
            ..Default::default()
        },
        EnvVar {
            name: "OMP_PROXY_URL".into(),
            value: Some(format!("{}/omp", proxy_base)),
            ..Default::default()
        },
    ]);

    env
}

fn build_agent_container(
    agent: &Agent,
    env: Vec<EnvVar>,
    resources: Option<ResourceRequirements>,
    volume_mounts: Vec<VolumeMount>,
) -> Container {
    let security_context: SecurityContext = pod_security::build_container_security_context();
    Container {
        name: "agent".to_string(),
        image: Some(agent.spec.template.image.clone()),
        image_pull_policy: Some("IfNotPresent".to_string()),
        env: Some(env),
        resources,
        security_context: Some(security_context),
        volume_mounts: if volume_mounts.is_empty() {
            None
        } else {
            Some(volume_mounts)
        },
        ..Default::default()
    }
}

fn build_proxy_secret_volumes(agent: &Agent) -> (Vec<Volume>, Vec<VolumeMount>) {
    let Some(secret_name) = agent
        .spec
        .template
        .model
        .as_ref()
        .and_then(|model| model.secret_ref.clone())
    else {
        return (Vec::new(), Vec::new());
    };

    (
        vec![Volume {
            name: "llm-api-keys".to_string(),
            secret: Some(SecretVolumeSource {
                secret_name: Some(secret_name),
                ..Default::default()
            }),
            ..Default::default()
        }],
        vec![VolumeMount {
            name: "llm-api-keys".to_string(),
            mount_path: "/etc/hiveplane/secrets".to_string(),
            read_only: Some(true),
            ..Default::default()
        }],
    )
}

fn build_workload_identity_volume() -> (Volume, VolumeMount) {
    (
        Volume {
            name: WORKLOAD_IDENTITY_VOLUME_NAME.to_string(),
            projected: Some(ProjectedVolumeSource {
                sources: Some(vec![VolumeProjection {
                    service_account_token: Some(ServiceAccountTokenProjection {
                        audience: Some(WORKLOAD_IDENTITY_TOKEN_AUDIENCE.to_string()),
                        expiration_seconds: Some(WORKLOAD_IDENTITY_TOKEN_EXPIRATION_SECONDS),
                        path: "token".to_string(),
                    }),
                    ..Default::default()
                }]),
                ..Default::default()
            }),
            ..Default::default()
        },
        VolumeMount {
            name: WORKLOAD_IDENTITY_VOLUME_NAME.to_string(),
            mount_path: WORKLOAD_IDENTITY_MOUNT_PATH.to_string(),
            read_only: Some(true),
            ..Default::default()
        },
    )
}

fn build_proxy_env(
    agent: &Agent,
    agent_name: &str,
    namespace: &str,
    proxy_settings: &ProxySettings,
    ctrl_shared_token: Option<&str>,
) -> Vec<EnvVar> {
    let mut proxy_env = vec![
        EnvVar {
            name: "PORT".into(),
            value: Some("9099".into()),
            ..Default::default()
        },
        EnvVar {
            name: "HIVEPLANE_AGENT_NAME".into(),
            value: Some(agent_name.to_string()),
            ..Default::default()
        },
        EnvVar {
            name: "HIVEPLANE_NAMESPACE".into(),
            value: Some(namespace.to_string()),
            ..Default::default()
        },
        EnvVar {
            name: "HIVEPLANE_POD_NAME".into(),
            value_from: Some(EnvVarSource {
                field_ref: Some(ObjectFieldSelector {
                    field_path: "metadata.name".into(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        EnvVar {
            name: "HIVEPLANE_CTRL_ADDRESS".into(),
            value: Some(proxy_settings.ctrl_grpc_url.clone()),
            ..Default::default()
        },
        EnvVar {
            name: "HIVEPLANE_FAIL_MODE".into(),
            value: Some(resolve_fail_mode(agent, proxy_settings.default_fail_mode).to_string()),
            ..Default::default()
        },
    ];

    if let Some(pricing_json) = &proxy_settings.pricing_json {
        proxy_env.push(EnvVar {
            name: "HIVEPLANE_PRICING_JSON".into(),
            value: Some(pricing_json.clone()),
            ..Default::default()
        });
    }

    if ctrl_shared_token.is_some_and(|token| !token.is_empty()) {
        proxy_env.push(EnvVar {
            name: "HIVEPLANE_CTRL_SHARED_TOKEN".into(),
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: CTRL_SHARED_TOKEN_SECRET_NAME.to_string(),
                    key: CTRL_SHARED_TOKEN_SECRET_KEY.to_string(),
                    optional: Some(false),
                }),
                ..Default::default()
            }),
            ..Default::default()
        });
    }

    if let Some(model) = &agent.spec.template.model
        && let Some(prefix) = provider_env_prefix(&model.provider)
    {
        if let Some(secret_name) = &model.secret_ref {
            proxy_env.push(EnvVar {
                name: format!("{prefix}_API_KEY"),
                value_from: Some(EnvVarSource {
                    secret_key_ref: Some(SecretKeySelector {
                        name: secret_name.clone(),
                        key: "api-key".to_string(),
                        optional: Some(false),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        if let Some(base_url) = model
            .base_url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            proxy_env.push(EnvVar {
                name: format!("{prefix}_BASE_URL"),
                value: Some(base_url.to_string()),
                ..Default::default()
            });
        }
    }

    if let Some(history_config) = &agent.spec.history_config {
        if let Some(backend) = &history_config.backend {
            proxy_env.push(EnvVar {
                name: "HIVEPLANE_HISTORY_BACKEND".into(),
                value: Some(backend.to_string()),
                ..Default::default()
            });
        }
        if let Some(root) = &history_config.root {
            proxy_env.push(EnvVar {
                name: "HIVEPLANE_HISTORY_ROOT".into(),
                value: Some(root.clone()),
                ..Default::default()
            });
        }
        if let Some(mode) = &history_config.recovery_mode {
            proxy_env.push(EnvVar {
                name: "HIVEPLANE_RECOVERY_MODE".into(),
                value: Some(mode.to_string()),
                ..Default::default()
            });
        }
        if let Some(secret_name) = &history_config.credentials_secret {
            proxy_env.push(secret_env_var(
                "AWS_ACCESS_KEY_ID",
                secret_name,
                "access-key-id",
            ));
            proxy_env.push(secret_env_var(
                "AWS_SECRET_ACCESS_KEY",
                secret_name,
                "secret-access-key",
            ));
            proxy_env.push(secret_env_var("AWS_DEFAULT_REGION", secret_name, "region"));
            proxy_env.push(secret_env_var(
                "AWS_ENDPOINT_URL",
                secret_name,
                "endpoint-url",
            ));
            proxy_env.push(secret_env_var("AWS_ALLOW_HTTP", secret_name, "allow-http"));
        }
    }

    proxy_env
}

fn build_proxy_container(
    proxy_env: Vec<EnvVar>,
    proxy_volume_mounts: Vec<VolumeMount>,
    scratch_mounts: Vec<VolumeMount>,
) -> Container {
    let security_context: SecurityContext = pod_security::build_container_security_context();
    let image =
        std::env::var("HIVEPLANE_PROXY_IMAGE").unwrap_or_else(|_| DEFAULT_PROXY_IMAGE.to_string());

    let mut all_mounts = scratch_mounts;
    all_mounts.extend(proxy_volume_mounts);

    Container {
        name: "hiveplane-proxy".to_string(),
        image: Some(image),
        image_pull_policy: Some("IfNotPresent".to_string()),
        ports: Some(vec![ContainerPort {
            container_port: 9099,
            ..Default::default()
        }]),
        readiness_probe: Some(Probe {
            tcp_socket: Some(TCPSocketAction {
                port: IntOrString::Int(9099),
                ..Default::default()
            }),
            initial_delay_seconds: Some(1),
            period_seconds: Some(1),
            timeout_seconds: Some(1),
            failure_threshold: Some(30),
            ..Default::default()
        }),
        env: Some(proxy_env),
        security_context: Some(security_context),
        volume_mounts: if all_mounts.is_empty() {
            None
        } else {
            Some(all_mounts)
        },
        ..Default::default()
    }
}

fn agent_owner_reference(agent: &Agent, agent_name: &str) -> OwnerReference {
    OwnerReference {
        api_version: Agent::api_version(&()).to_string(),
        kind: Agent::kind(&()).to_string(),
        name: agent_name.to_string(),
        uid: agent.metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

async fn patch_agent_status(
    agents: &Api<Agent>,
    name: &str,
    phase: AgentPhase,
    message: &str,
    desired: i32,
    ready: i32,
    observed_generation: Option<i64>,
    projected_usage: Option<(TokenUsageStatus, BudgetStatusValue)>,
) -> Result<()> {
    let status = build_agent_status_patch(
        phase,
        message.to_string(),
        desired,
        ready,
        observed_generation,
        projected_usage,
    );

    agents
        .patch_status(
            name,
            &PatchParams::apply("hiveplane-operator"),
            &Patch::Merge(status),
        )
        .await?;

    Ok(())
}

fn build_agent_status_patch(
    phase: AgentPhase,
    message: String,
    desired: i32,
    ready: i32,
    observed_generation: Option<i64>,
    projected_usage: Option<(TokenUsageStatus, BudgetStatusValue)>,
) -> serde_json::Value {
    let mut status = serde_json::Map::new();
    status.insert(
        "phase".to_string(),
        serde_json::to_value(phase).expect("serialize agent phase"),
    );
    status.insert("desiredReplicas".to_string(), serde_json::json!(desired));
    status.insert("readyReplicas".to_string(), serde_json::json!(ready));
    status.insert("message".to_string(), serde_json::Value::String(message));
    if let Some(observed_generation) = observed_generation {
        status.insert(
            "observedGeneration".to_string(),
            serde_json::json!(observed_generation),
        );
    }
    if let Some((token_usage, budget_status)) = projected_usage {
        status.insert(
            "tokenUsage".to_string(),
            serde_json::to_value(token_usage).expect("serialize token usage"),
        );
        status.insert(
            "budgetStatus".to_string(),
            serde_json::to_value(budget_status).expect("serialize budget status"),
        );
    }
    serde_json::json!({ "status": status })
}

fn error_policy(agent: Arc<Agent>, err: &Error, _ctx: Arc<Context>) -> Action {
    error!(
        agent = %agent.name_any(),
        error = %err,
        "reconciliation error"
    );
    Action::requeue(std::time::Duration::from_secs(5))
}

/// Start one Agent Controller per watched namespace.
pub async fn run(
    client: Client,
    metrics: Arc<Metrics>,
    ctrl_client: Arc<CtrlClient>,
    proxy_settings: ProxySettings,
    watch_namespaces: Vec<String>,
) -> anyhow::Result<()> {
    let ctx = Arc::new(Context {
        client: client.clone(),
        metrics: metrics.clone(),
        ctrl_client,
        proxy_settings,
    });

    info!(namespaces = ?watch_namespaces, "starting Agent controllers");

    let handles: Vec<_> = watch_namespaces
        .into_iter()
        .map(|ns| {
            let client = client.clone();
            let metrics = metrics.clone();
            let ctx = ctx.clone();
            tokio::spawn(async move {
                let agents: Api<Agent> = Api::namespaced(client.clone(), &ns);
                let deployments: Api<Deployment> = Api::namespaced(client.clone(), &ns);
                let netpols: Api<NetworkPolicy> = Api::namespaced(client.clone(), &ns);

                Controller::new(agents, watcher::Config::default())
                    .owns(deployments, watcher::Config::default())
                    .owns(netpols, watcher::Config::default())
                    .run(reconcile, error_policy, ctx)
                    .for_each(|res| {
                        let metrics = metrics.clone();
                        let ns = ns.clone();
                        async move {
                            match res {
                                Ok(obj) => {
                                    metrics
                                        .reconciliations_total
                                        .get_or_create(&ReconcileLabels {
                                            controller: "agent".into(),
                                            result: "success".into(),
                                        })
                                        .inc();
                                    info!(namespace = %ns, resource = ?obj, "reconciled");
                                }
                                Err(e) => {
                                    metrics
                                        .reconciliations_total
                                        .get_or_create(&ReconcileLabels {
                                            controller: "agent".into(),
                                            result: "error".into(),
                                        })
                                        .inc();
                                    error!(namespace = %ns, error = %e, "reconcile failed");
                                }
                            }
                        }
                    })
                    .await;
            })
        })
        .collect();

    futures::future::join_all(handles).await;
    Ok(())
}

#[cfg(test)]
#[path = "agent_test.rs"]
mod tests;
