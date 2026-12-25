use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use hiveplane_core::types::agent::{Agent, BudgetAction, BudgetStatusValue, HistoryConfig};
use hiveplane_core::types::task::{AgentTask, AgentTaskStatus, TaskPhase};
use hiveplane_history::{DEFAULT_MAX_CONTEXT_TOKENS, truncate_messages};
use k8s_openapi::api::core::v1::{ConfigMap, Pod};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use kube::api::{DeleteParams, ListParams, Patch, PatchParams, Preconditions};
use kube::runtime::controller::{Action, Controller};
use kube::runtime::watcher;
use kube::{Api, Client, Resource, ResourceExt};
use std::collections::BTreeMap;
use tracing::{debug, error, info, warn};

use crate::context::{Context, ProxySettings};
use crate::ctrl_client::CtrlClient;
use crate::error::{Error, Result};
use crate::history_summary::{TerminalHistorySummary, load_terminal_history_summary_for_namespace};
use crate::metrics::{ControllerLabels, Metrics, ReconcileLabels};
use crate::ttl_cleanup::{build_store_from_config_for_namespace, parse_history_path};

const TASK_NAME_KEY: &str = "taskName";
const TASK_INPUT_CONFIG_MAP_KEY: &str = "taskInputConfigMap";
const TASK_ATTEMPT_KEY: &str = "taskAttempt";

struct TerminalStatusPatchArgs<'a> {
    phase: TaskPhase,
    message: String,
    assigned_pod: Option<String>,
    attempts: u32,
    start_time: Option<String>,
    completion_time: String,
    history_ref: Option<String>,
    history_summary: Option<&'a TerminalHistorySummary>,
}

async fn reconcile(task: Arc<AgentTask>, ctx: Arc<Context>) -> Result<Action> {
    let start = std::time::Instant::now();
    let result = reconcile_inner(&task, &ctx).await;
    ctx.metrics
        .reconciliation_duration_seconds
        .get_or_create(&ControllerLabels {
            controller: "task".into(),
        })
        .observe(start.elapsed().as_secs_f64());
    result
}

async fn reconcile_inner(task: &AgentTask, ctx: &Context) -> Result<Action> {
    let name = task.name_any();
    let namespace = task
        .namespace()
        .ok_or(Error::MissingObjectKey(".metadata.namespace"))?;

    let tasks: Api<AgentTask> = Api::namespaced(ctx.client.clone(), &namespace);

    // Ensure the agent label is present so the agent controller can use server-side
    // label selectors instead of client-side filtering (O(N) → O(1)).
    let agent_label_key = "hiveplane.dev/agent";
    let agent_name = &task.spec.agent_ref;
    let needs_label = task
        .labels()
        .get(agent_label_key)
        .map(|v| v != agent_name)
        .unwrap_or(true);
    if needs_label {
        let label_patch = serde_json::json!({
            "metadata": { "labels": { agent_label_key: agent_name } }
        });
        tasks
            .patch(
                &name,
                &PatchParams::apply("hiveplane-operator"),
                &Patch::Merge(&label_patch),
            )
            .await?;
    }

    let phase = task.status.as_ref().and_then(|s| s.phase.as_ref()).cloned();

    // Gate: if approval is required and the task has no phase yet, enter AwaitingApproval.
    if phase.is_none()
        && let Some(policy) = &task.spec.approval
        && policy.required
    {
        let status = serde_json::json!({
            "status": {
                "phase": TaskPhase::AwaitingApproval,
                "message": "Waiting for approval — run: hivectl approve <name>",
            }
        });
        tasks
            .patch_status(
                &name,
                &PatchParams::apply("hiveplane-operator"),
                &Patch::Merge(status),
            )
            .await?;
        return Ok(Action::requeue(Duration::from_secs(5)));
    }

    match phase {
        None | Some(TaskPhase::Pending) => {
            reconcile_pending(task, &name, &namespace, &tasks, ctx).await
        }
        Some(TaskPhase::Running) => reconcile_running(task, &name, &namespace, &tasks, ctx).await,
        Some(TaskPhase::Succeeded) | Some(TaskPhase::Failed) => {
            reconcile_terminal(task, &name, &namespace, &tasks, ctx).await
        }
        Some(TaskPhase::AwaitingApproval) => {
            reconcile_awaiting_approval(task, &name, &namespace, &tasks).await
        }
    }
}

const ANNOTATION_APPROVED_BY: &str = "hiveplane.dev/approved-by";
const ANNOTATION_REJECTED_BY: &str = "hiveplane.dev/rejected-by";
const ANNOTATION_REJECTION_REASON: &str = "hiveplane.dev/rejection-reason";

/// Handle a task in the AwaitingApproval state.
/// Transitions to Pending when `hiveplane.dev/approved-by` is set (and the
/// approver is in the allowlist if configured). Transitions to Failed when
/// `hiveplane.dev/rejected-by` is set or when `approval.timeout` expires.
async fn reconcile_awaiting_approval(
    task: &AgentTask,
    name: &str,
    _namespace: &str,
    tasks_api: &Api<AgentTask>,
) -> Result<Action> {
    info!(task = %name, "reconciling AwaitingApproval task");

    let approved_by = task.annotations().get(ANNOTATION_APPROVED_BY).cloned();
    let rejected_by = task.annotations().get(ANNOTATION_REJECTED_BY).cloned();
    let rejection_reason = task.annotations().get(ANNOTATION_REJECTION_REASON).cloned();

    // Approval check — validate against optional allowlist
    if let Some(approver) = approved_by {
        let allowed = task
            .spec
            .approval
            .as_ref()
            .map(|p| approval_subject_allowed(&p.approvers, &approver))
            .unwrap_or(true);

        if allowed {
            info!(task = %name, approved_by = %approver, "task approved");
            let status = serde_json::json!({
                "status": {
                    "phase": TaskPhase::Pending,
                    "message": format!("Approved by {approver}"),
                }
            });
            tasks_api
                .patch_status(
                    name,
                    &PatchParams::apply("hiveplane-operator"),
                    &Patch::Merge(status),
                )
                .await?;
            return Ok(Action::requeue(Duration::from_secs(1)));
        }
        warn!(task = %name, attempted_by = %approver, "approval by unauthorized subject, ignoring");
    }

    // Rejection check
    if let Some(rejector) = rejected_by {
        let allowed = task
            .spec
            .approval
            .as_ref()
            .map(|p| approval_subject_allowed(&p.approvers, &rejector))
            .unwrap_or(true);
        if !allowed {
            warn!(task = %name, attempted_by = %rejector, "rejection by unauthorized subject, ignoring");
            return Ok(Action::requeue(Duration::from_secs(5)));
        }
        let reason = rejection_reason.as_deref().unwrap_or("no reason given");
        warn!(task = %name, rejected_by = %rejector, reason = %reason, "task rejected");
        let status = serde_json::json!({
            "status": {
                "phase": TaskPhase::Failed,
                "message": format!("Rejected by {rejector}: {reason}"),
            }
        });
        tasks_api
            .patch_status(
                name,
                &PatchParams::apply("hiveplane-operator"),
                &Patch::Merge(status),
            )
            .await?;
        return Ok(Action::requeue(Duration::from_secs(300)));
    }

    // Approval timeout check
    if let Some(policy) = &task.spec.approval
        && let Some(timeout_str) = &policy.timeout
        && let Some(timeout) = parse_duration(timeout_str)
        && let Some(creation_ts) = task.metadata.creation_timestamp.as_ref()
    {
        let created_at = creation_ts.0.as_second().max(0) as u64;
        if unix_now().saturating_sub(created_at) > timeout.as_secs() {
            warn!(task = %name, "approval timed out");
            let status = serde_json::json!({
                "status": {
                    "phase": TaskPhase::Failed,
                    "message": "Approval timed out",
                }
            });
            tasks_api
                .patch_status(
                    name,
                    &PatchParams::apply("hiveplane-operator"),
                    &Patch::Merge(status),
                )
                .await?;
            return Ok(Action::requeue(Duration::from_secs(300)));
        }
    }

    Ok(Action::requeue(Duration::from_secs(5)))
}

fn approval_subject_allowed(approvers: &[String], subject: &str) -> bool {
    approvers.is_empty() || approvers.iter().any(|candidate| candidate == subject)
}

fn is_agent_paused_by_budget(agent: &Agent) -> bool {
    let budget_exceeded = agent
        .status
        .as_ref()
        .and_then(|status| status.budget_status.as_ref())
        .is_some_and(|status| status == &BudgetStatusValue::Exceeded);
    let pause_action = agent
        .spec
        .budget
        .as_ref()
        .and_then(|budget| budget.action.as_ref())
        .is_none_or(|action| matches!(action, BudgetAction::Pause));
    budget_exceeded && pause_action
}

async fn agent_is_paused_by_budget(
    client: &Client,
    namespace: &str,
    agent_name: &str,
) -> Result<bool> {
    let agents: Api<Agent> = Api::namespaced(client.clone(), namespace);
    let agent = agents.get(agent_name).await?;
    Ok(is_agent_paused_by_budget(&agent))
}

/// Handle a task in the Pending state:
/// 1. Check dependencies
/// 2. Find an available pod in the agent
/// 3. Create input ConfigMap
/// 4. Annotate the pod with the task assignment
/// 5. Transition to Running
async fn reconcile_pending(
    task: &AgentTask,
    name: &str,
    namespace: &str,
    tasks_api: &Api<AgentTask>,
    ctx: &Context,
) -> Result<Action> {
    info!(task = %name, "reconciling Pending task");

    // Find an available pod in the referenced agent
    let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), namespace);
    let agent_ref = &task.spec.agent_ref;
    let lp = ListParams::default().labels(&format!("hiveplane.dev/agent={}", agent_ref));
    let pod_list = pods.list(&lp).await?;
    let available_pod = pod_list
        .items
        .iter()
        .find(|pod| pod_is_available_for_task(pod));

    let pod = match available_pod {
        Some(p) => p,
        None => {
            if agent_is_paused_by_budget(&ctx.client, namespace, agent_ref).await? {
                warn!(
                    task = %name,
                    agent = %agent_ref,
                    "budget pause left no available pods; failing task"
                );
                patch_task_status(
                    tasks_api,
                    name,
                    TaskPhase::Failed,
                    "Agent budget exceeded; task cannot start while the agent is paused",
                    task.status.as_ref(),
                )
                .await?;
                return Ok(Action::requeue(Duration::from_secs(300)));
            }
            info!(task = %name, agent = %agent_ref, "no available pods, waiting");
            return Ok(Action::requeue(Duration::from_secs(5)));
        }
    };

    let pod_name = pod.name_any();
    let next_attempt = task.status.as_ref().map(|s| s.attempts).unwrap_or(0) + 1;

    // Create a ConfigMap with the task input
    let configmaps: Api<ConfigMap> = Api::namespaced(ctx.client.clone(), namespace);
    let existing_input_data = match configmaps.get(&input_configmap_name(name)).await {
        Ok(configmap) => configmap.data,
        Err(kube::Error::Api(resp)) if resp.code == 404 => None,
        Err(e) => return Err(e.into()),
    };
    let input_cm = if let Some(existing_data) = existing_input_data.as_ref() {
        build_input_configmap_with_existing(
            task,
            name,
            namespace,
            next_attempt,
            Some(existing_data),
        )
    } else {
        build_input_configmap(task, name, namespace, next_attempt)
    };
    let ssapply = PatchParams::apply("hiveplane-operator").force();
    configmaps
        .patch(
            &format!("agenttask-{}-input", name),
            &ssapply,
            &Patch::Apply(&input_cm),
        )
        .await?;

    // Annotate the pod with the task assignment
    let pod_patch = serde_json::json!({
        "metadata": {
            "annotations": build_assignment_annotations(name, next_attempt),
        }
    });
    pods.patch(
        &pod_name,
        &PatchParams::apply("hiveplane-operator"),
        &Patch::Merge(pod_patch),
    )
    .await?;

    // Transition to Running
    let now = unix_now().to_string();

    let status = serde_json::json!({
        "status": AgentTaskStatus {
            phase: Some(TaskPhase::Running),
            message: Some(format!("Assigned to pod {}", pod_name)),
            assigned_pod: Some(pod_name.clone()),
            attempts: next_attempt,
            start_time: Some(now),
            completion_time: None,
            history_ref: Some(format!("{}/{}/{}/", namespace, agent_ref, name)),
            last_run_cost: task.status.as_ref().and_then(|s| s.last_run_cost),
            last_run_duration_secs: task.status.as_ref().and_then(|s| s.last_run_duration_secs),
            run_count: task.status.as_ref().and_then(|s| s.run_count),
        }
    });
    tasks_api
        .patch_status(
            name,
            &PatchParams::apply("hiveplane-operator"),
            &Patch::Merge(status),
        )
        .await?;

    info!(task = %name, pod = %pod_name, "task assigned and running");
    Ok(Action::requeue(Duration::from_secs(5)))
}

#[derive(Debug, PartialEq, Eq)]
enum RunningPodDecision {
    Succeeded,
    Failed(String),
    TimedOut,
    PodTerminated(String),
    StillRunning,
}

fn is_task_timed_out(
    task: &AgentTask,
    name: &str,
    status: &AgentTaskStatus,
    now: u64,
) -> Option<bool> {
    let Some(timeout_str) = &task.spec.timeout else {
        return Some(false);
    };
    let (Some(start_str), Some(timeout)) = (&status.start_time, parse_duration(timeout_str)) else {
        return Some(false);
    };
    let start = parse_task_unix_seconds(name, "start_time", start_str)?;
    Some(now.saturating_sub(start) > timeout.as_secs())
}

fn evaluate_running_pod(
    pod: &Pod,
    task_name: &str,
    timeout_exceeded: Option<bool>,
) -> RunningPodDecision {
    if pod_is_assigned_to(pod, task_name) {
        let annotations = pod.metadata.annotations.as_ref();
        match annotations
            .and_then(|a| a.get("hiveplane.dev/task-result"))
            .map(String::as_str)
        {
            Some("succeeded") => return RunningPodDecision::Succeeded,
            Some("failed") => {
                let msg = annotations
                    .and_then(|a| a.get("hiveplane.dev/task-error"))
                    .cloned()
                    .unwrap_or_else(|| "Agent reported failure".to_string());
                return RunningPodDecision::Failed(msg);
            }
            _ => {}
        }
    }

    if timeout_exceeded == Some(true) {
        return RunningPodDecision::TimedOut;
    }

    let pod_phase = pod
        .status
        .as_ref()
        .and_then(|s| s.phase.as_deref())
        .unwrap_or("");
    if pod_phase == "Failed" || pod_phase == "Unknown" {
        return RunningPodDecision::PodTerminated(pod_phase.to_string());
    }

    RunningPodDecision::StillRunning
}

/// Handle a task in the Running state:
/// 1. Check the assigned pod for a completion annotation
/// 2. Check for timeout or pod termination
/// 3. On completion, handle success/failure/retry
async fn reconcile_running(
    task: &AgentTask,
    name: &str,
    namespace: &str,
    tasks_api: &Api<AgentTask>,
    ctx: &Context,
) -> Result<Action> {
    let status = task.status.as_ref().cloned().unwrap_or_default();

    // Load agent to get history config for recovery context writing.
    let history_config =
        load_agent_history_config(&ctx.client, namespace, &task.spec.agent_ref, name).await;

    let timeout_exceeded = is_task_timed_out(task, name, &status, unix_now());

    // Check if the assigned pod still exists and has a result
    let pod_name = match &status.assigned_pod {
        Some(p) => p.clone(),
        None => {
            if timeout_exceeded == Some(true) {
                warn!(task = %name, "task timed out");
                return handle_failure(
                    task,
                    name,
                    tasks_api,
                    "Timed out",
                    &status,
                    history_config.as_ref(),
                    &ctx.client,
                )
                .await;
            }
            // No assigned pod — shouldn't happen, reset to Pending
            warn!(task = %name, "running task has no assigned pod, resetting");
            patch_task_status(
                tasks_api,
                name,
                TaskPhase::Pending,
                "Lost pod assignment",
                Some(&status),
            )
            .await?;
            return Ok(Action::requeue(Duration::from_secs(5)));
        }
    };

    let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), namespace);
    match pods.get(&pod_name).await {
        Ok(pod) => match evaluate_running_pod(&pod, name, timeout_exceeded) {
            RunningPodDecision::Succeeded => {
                info!(task = %name, "task succeeded");

                cleanup_pod_annotations(&pods, &pod_name).await?;
                let now = unix_now().to_string();
                // Terminal metrics are backfilled by reconcile_terminal from
                // history summaries after the task transitions to terminal.
                let status_patch = build_terminal_status_patch(TerminalStatusPatchArgs {
                    phase: TaskPhase::Succeeded,
                    message: "Task completed successfully".to_string(),
                    assigned_pod: Some(pod_name),
                    attempts: status.attempts,
                    start_time: status.start_time.clone(),
                    completion_time: now,
                    history_ref: status.history_ref.clone(),
                    history_summary: None,
                });
                tasks_api
                    .patch_status(
                        name,
                        &PatchParams::apply("hiveplane-operator"),
                        &Patch::Merge(status_patch),
                    )
                    .await?;
                // Requeue quickly so reconcile_terminal can backfill metrics from history.
                return Ok(Action::requeue(Duration::from_secs(2)));
            }
            RunningPodDecision::Failed(msg) => {
                warn!(task = %name, error = %msg, "task failed");
                cleanup_pod_annotations(&pods, &pod_name).await?;
                return handle_failure(
                    task,
                    name,
                    tasks_api,
                    &msg,
                    &status,
                    history_config.as_ref(),
                    &ctx.client,
                )
                .await;
            }
            RunningPodDecision::TimedOut => {
                warn!(task = %name, pod = %pod_name, "task timed out; deleting its pod");
                if delete_task_pod(&pods, &pod, name).await? == DeletePodOutcome::Conflict {
                    return Ok(Action::requeue(Duration::from_secs(1)));
                }
                return handle_failure(
                    task,
                    name,
                    tasks_api,
                    "Timed out",
                    &status,
                    history_config.as_ref(),
                    &ctx.client,
                )
                .await;
            }
            RunningPodDecision::PodTerminated(pod_phase) => {
                warn!(task = %name, pod_phase = %pod_phase, "assigned pod is no longer running");
                if delete_task_pod(&pods, &pod, name).await? == DeletePodOutcome::Conflict {
                    return Ok(Action::requeue(Duration::from_secs(1)));
                }
                return handle_failure(
                    task,
                    name,
                    tasks_api,
                    "Pod terminated",
                    &status,
                    history_config.as_ref(),
                    &ctx.client,
                )
                .await;
            }
            RunningPodDecision::StillRunning => {
                // Still running, check again soon
            }
        },
        Err(kube::Error::Api(resp)) if resp.code == 404 => {
            let reason = if timeout_exceeded == Some(true) {
                warn!(task = %name, pod = %pod_name, "task timed out and assigned pod was already deleted");
                "Timed out"
            } else {
                warn!(task = %name, pod = %pod_name, "assigned pod was deleted");
                "Pod was deleted"
            };
            return handle_failure(
                task,
                name,
                tasks_api,
                reason,
                &status,
                history_config.as_ref(),
                &ctx.client,
            )
            .await;
        }
        Err(e) => return Err(e.into()),
    }

    Ok(Action::requeue(Duration::from_secs(5)))
}

async fn reconcile_terminal(
    task: &AgentTask,
    name: &str,
    namespace: &str,
    tasks_api: &Api<AgentTask>,
    ctx: &Context,
) -> Result<Action> {
    let Some(status) = task.status.as_ref() else {
        return Ok(Action::requeue(terminal_requeue_delay(name)));
    };

    if terminal_status_needs_history_backfill(status) {
        let history_config =
            load_agent_history_config(&ctx.client, namespace, &task.spec.agent_ref, name).await;
        if let Some(summary) = load_terminal_history_summary_for_namespace(
            &ctx.client,
            namespace,
            status.history_ref.as_deref(),
            history_config.as_ref(),
        )
        .await
        {
            let phase = status.phase.clone().unwrap_or(TaskPhase::Succeeded);
            let message = status
                .message
                .clone()
                .unwrap_or_else(|| "Task completed".to_string());
            let completion_time = status
                .completion_time
                .clone()
                .unwrap_or_else(|| unix_now().to_string());
            let patch = build_terminal_status_patch(TerminalStatusPatchArgs {
                phase,
                message,
                assigned_pod: status.assigned_pod.clone(),
                attempts: status.attempts,
                start_time: status.start_time.clone(),
                completion_time,
                history_ref: status.history_ref.clone(),
                history_summary: Some(&summary),
            });
            tasks_api
                .patch_status(
                    name,
                    &PatchParams::apply("hiveplane-operator"),
                    &Patch::Merge(patch),
                )
                .await?;
            info!(task = %name, "terminal task metrics backfilled from history store");
            return Ok(Action::requeue(terminal_requeue_delay(name)));
        }

        // Requeue quickly while waiting for summary flush, then give up after 5 min.
        let Some(completion_unix) = status
            .completion_time
            .as_deref()
            .and_then(|raw| parse_task_unix_seconds(name, "completion_time", raw))
        else {
            info!(task = %name, "terminal task missing valid completion time; accepting missing metrics");
            return Ok(Action::requeue(terminal_requeue_delay(name)));
        };
        if unix_now().saturating_sub(completion_unix) > 300 {
            info!(task = %name, "terminal task metrics backfill timed out; accepting missing metrics");
            return Ok(Action::requeue(terminal_requeue_delay(name)));
        }
        info!(task = %name, "terminal task awaiting history summary backfill");
        return Ok(Action::requeue(Duration::from_secs(2)));
    }

    Ok(Action::requeue(terminal_requeue_delay(name)))
}

/// Compute a 300-second ±30s requeue delay derived deterministically from
/// the task name. Spreads identical terminal-task requeues across a 60s
/// window to avoid thundering herds when many tasks complete together.
pub(crate) fn terminal_requeue_delay(task_name: &str) -> Duration {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    task_name.hash(&mut hasher);
    let offset_secs = (hasher.finish() % 61) as i64 - 30;
    Duration::from_secs((300 + offset_secs) as u64)
}

/// Build the data map for recovery ConfigMap keys from truncated messages.
/// This is extracted as a pure function for unit testability.
pub(crate) fn build_recovery_patch(
    entries: &[hiveplane_history::HistoryEntry],
    recovery_mode: &str,
    max_tokens: u32,
) -> BTreeMap<String, String> {
    let truncated = truncate_messages(entries, max_tokens);
    let messages_json = serde_json::to_string(&truncated).unwrap_or_else(|_| "[]".to_string());
    let mut data = BTreeMap::new();
    data.insert("recoveryMessages".to_string(), messages_json);
    data.insert("recoveryMode".to_string(), recovery_mode.to_string());
    data
}

/// Write recovery context (truncated messages + recovery mode) into the task's input ConfigMap.
/// This is best-effort: callers should log and continue on error.
async fn write_recovery_context(
    client: &Client,
    namespace: &str,
    task_name: &str,
    history_ref: &str,
    history_config: &HistoryConfig,
    max_context_tokens: u32,
) -> anyhow::Result<()> {
    let store = tokio::time::timeout(
        Duration::from_secs(5),
        build_store_from_config_for_namespace(client, namespace, history_config),
    )
    .await
    .map_err(|_| anyhow::anyhow!("timeout building history store"))??;

    let paths = tokio::time::timeout(Duration::from_secs(5), store.list(history_ref))
        .await
        .map_err(|_| anyhow::anyhow!("timeout listing history paths"))??;

    if paths.is_empty() {
        return Ok(());
    }

    // Find most recent path by epoch_ms
    let most_recent = paths
        .iter()
        .filter_map(|p| parse_history_path(p).map(|(_, _, _, _, epoch_ms)| (epoch_ms, p)))
        .max_by_key(|(epoch_ms, _)| *epoch_ms)
        .map(|(_, p)| p.clone());

    let path = match most_recent {
        Some(p) => p,
        None => return Ok(()),
    };

    let record = tokio::time::timeout(Duration::from_secs(5), store.read(&path))
        .await
        .map_err(|_| anyhow::anyhow!("timeout reading history record"))??;

    let recovery_mode = history_config
        .recovery_mode
        .as_ref()
        .map(|m| m.to_string())
        .unwrap_or_else(|| "fresh-start".to_string());
    let patch_data = build_recovery_patch(&record.entries, &recovery_mode, max_context_tokens);

    let cm_name = format!("agenttask-{}-input", task_name);
    let cm_patch = serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": cm_name,
            "namespace": namespace,
        },
        "data": patch_data,
    });

    let cms: Api<ConfigMap> = Api::namespaced(client.clone(), namespace);
    cms.patch(
        &cm_name,
        &PatchParams::apply("hiveplane-operator").force(),
        &Patch::Apply(cm_patch),
    )
    .await?;

    Ok(())
}

/// Handle a task failure — retry if attempts remain, otherwise mark as Failed.
async fn handle_failure(
    task: &AgentTask,
    name: &str,
    tasks_api: &Api<AgentTask>,
    reason: &str,
    status: &AgentTaskStatus,
    history_config: Option<&HistoryConfig>,
    client: &Client,
) -> Result<Action> {
    let namespace = task.namespace().unwrap_or_else(|| "default".to_string());
    let max_attempts = task.spec.retries.unwrap_or(0) + 1;

    if status.attempts < max_attempts {
        info!(
            task = %name,
            attempt = status.attempts,
            max = max_attempts,
            "retrying task"
        );

        // Write recovery context if agent has recovery_mode and task has history_ref (best-effort)
        if let (Some(history_ref), Some(config)) = (&status.history_ref, history_config)
            && config.recovery_mode.is_some()
        {
            match write_recovery_context(
                client,
                &namespace,
                name,
                history_ref,
                config,
                DEFAULT_MAX_CONTEXT_TOKENS,
            )
            .await
            {
                Ok(()) => {
                    info!(task = %name, "recovery context written to input ConfigMap");
                }
                Err(e) => {
                    warn!(task = %name, error = %e, "failed to write recovery context (best-effort, continuing)");
                }
            }
        }

        let status_patch = serde_json::json!({
            "status": AgentTaskStatus {
                phase: Some(TaskPhase::Pending),
                message: Some(format!("Retry after: {}", reason)),
                assigned_pod: None,
                attempts: status.attempts,
                start_time: None,
                completion_time: None,
                history_ref: status.history_ref.clone(),
                last_run_cost: status.last_run_cost,
                last_run_duration_secs: status.last_run_duration_secs,
                run_count: status.run_count,
            }
        });
        tasks_api
            .patch_status(
                name,
                &PatchParams::apply("hiveplane-operator"),
                &Patch::Merge(status_patch),
            )
            .await?;
        Ok(Action::requeue(Duration::from_secs(2)))
    } else {
        let now = unix_now().to_string();
        // Terminal metrics are backfilled by reconcile_terminal from history summaries.
        let status_patch = build_terminal_status_patch(TerminalStatusPatchArgs {
            phase: TaskPhase::Failed,
            message: format!("Failed after {} attempts: {}", status.attempts, reason),
            assigned_pod: status.assigned_pod.clone(),
            attempts: status.attempts,
            start_time: status.start_time.clone(),
            completion_time: now,
            history_ref: status.history_ref.clone(),
            history_summary: None,
        });
        tasks_api
            .patch_status(
                name,
                &PatchParams::apply("hiveplane-operator"),
                &Patch::Merge(status_patch),
            )
            .await?;
        // Requeue quickly so reconcile_terminal can backfill metrics from history.
        Ok(Action::requeue(Duration::from_secs(2)))
    }
}

fn build_terminal_status_patch(args: TerminalStatusPatchArgs<'_>) -> serde_json::Value {
    let TerminalStatusPatchArgs {
        phase,
        message,
        assigned_pod,
        attempts,
        start_time,
        completion_time,
        history_ref,
        history_summary,
    } = args;

    let mut status = serde_json::Map::new();
    status.insert("phase".to_string(), status_value(phase));
    status.insert("message".to_string(), serde_json::Value::String(message));
    status.insert("assignedPod".to_string(), status_value(assigned_pod));
    status.insert("attempts".to_string(), serde_json::json!(attempts));
    status.insert("startTime".to_string(), status_value(start_time));
    status.insert(
        "completionTime".to_string(),
        serde_json::Value::String(completion_time),
    );
    status.insert("historyRef".to_string(), status_value(history_ref));

    if let Some(summary) = history_summary {
        status.insert(
            "lastRunCost".to_string(),
            serde_json::json!(summary.last_run_cost),
        );
        status.insert(
            "lastRunDurationSecs".to_string(),
            serde_json::json!(summary.last_run_duration_secs),
        );
        status.insert("runCount".to_string(), serde_json::json!(summary.run_count));
    }

    serde_json::json!({ "status": status })
}

fn parse_task_unix_seconds(task_name: &str, field: &'static str, raw: &str) -> Option<u64> {
    match raw.parse::<u64>() {
        Ok(value) => Some(value),
        Err(error) => {
            warn!(
                task = %task_name,
                field,
                value = %raw,
                error = %error,
                "invalid task timestamp, skipping time-based transition"
            );
            None
        }
    }
}

fn terminal_status_needs_history_backfill(status: &AgentTaskStatus) -> bool {
    status.history_ref.is_some()
        && (status.last_run_cost.is_none()
            || status.last_run_duration_secs.is_none()
            || status.run_count.unwrap_or(0) == 0)
}

async fn load_agent_history_config(
    client: &Client,
    namespace: &str,
    agent_name: &str,
    task_name: &str,
) -> Option<HistoryConfig> {
    let agents: Api<Agent> = Api::namespaced(client.clone(), namespace);
    match agents.get(agent_name).await {
        Ok(agent) => agent.spec.history_config,
        Err(error) => {
            warn!(
                task = %task_name,
                agent = %agent_name,
                error = %error,
                "failed to load agent for task history configuration"
            );
            None
        }
    }
}

fn input_configmap_name(task_name: &str) -> String {
    format!("agenttask-{}-input", task_name)
}

fn build_assignment_annotations(task_name: &str, attempt: u32) -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "hiveplane.dev/assigned-task".to_string(),
            task_name.to_string(),
        ),
        (
            "hiveplane.dev/task-input-configmap".to_string(),
            input_configmap_name(task_name),
        ),
        (
            "hiveplane.dev/task-attempt".to_string(),
            attempt.to_string(),
        ),
    ])
}

fn build_assignment_data(task_name: &str, attempt: u32) -> BTreeMap<String, String> {
    BTreeMap::from([
        (TASK_NAME_KEY.to_string(), task_name.to_string()),
        (
            TASK_INPUT_CONFIG_MAP_KEY.to_string(),
            input_configmap_name(task_name),
        ),
        (TASK_ATTEMPT_KEY.to_string(), attempt.to_string()),
    ])
}

fn status_value<T>(value: T) -> serde_json::Value
where
    T: serde::Serialize,
{
    match serde_json::to_value(value) {
        Ok(value) => value,
        Err(error) => {
            debug_assert!(
                false,
                "serializing operator-managed task status field should not fail: {error}"
            );
            serde_json::Value::Null
        }
    }
}

/// Build a ConfigMap containing the task input, so the agent pod can read it.
fn build_input_configmap(task: &AgentTask, name: &str, namespace: &str, attempt: u32) -> ConfigMap {
    build_input_configmap_with_existing(task, name, namespace, attempt, None)
}

fn build_input_configmap_with_existing(
    task: &AgentTask,
    name: &str,
    namespace: &str,
    attempt: u32,
    existing_data: Option<&BTreeMap<String, String>>,
) -> ConfigMap {
    let owner_ref = OwnerReference {
        api_version: AgentTask::api_version(&()).to_string(),
        kind: AgentTask::kind(&()).to_string(),
        name: name.to_string(),
        uid: task.metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    };

    let mut data = build_assignment_data(name, attempt);
    data.insert("prompt".to_string(), task.spec.input.prompt.clone());
    if let Some(cm_ref) = &task.spec.input.config_map_ref {
        data.insert("contextConfigMapRef".to_string(), cm_ref.clone());
    }
    if let Some(timeout) = &task.spec.timeout {
        data.insert("timeout".to_string(), timeout.clone());
    }
    preserve_recovery_fields(&mut data, existing_data);

    ConfigMap {
        metadata: k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta {
            name: Some(input_configmap_name(name)),
            namespace: Some(namespace.to_string()),
            labels: Some(BTreeMap::from([
                (
                    "app.kubernetes.io/managed-by".to_string(),
                    "hiveplane-operator".to_string(),
                ),
                ("hiveplane.dev/task".to_string(), name.to_string()),
            ])),
            owner_references: Some(vec![owner_ref]),
            ..Default::default()
        },
        data: Some(data),
        ..Default::default()
    }
}

fn preserve_recovery_fields(
    data: &mut BTreeMap<String, String>,
    existing_data: Option<&BTreeMap<String, String>>,
) {
    let Some(existing_data) = existing_data else {
        return;
    };

    for key in ["recoveryMessages", "recoveryMode"] {
        if let Some(value) = existing_data.get(key) {
            data.insert(key.to_string(), value.clone());
        }
    }
}

fn pod_is_available_for_task(pod: &Pod) -> bool {
    let has_task = pod
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get("hiveplane.dev/assigned-task"))
        .is_some();

    pod_is_ready(pod) && pod.metadata.deletion_timestamp.is_none() && !has_task
}

fn pod_is_ready(pod: &Pod) -> bool {
    let phase_running = pod
        .status
        .as_ref()
        .and_then(|status| status.phase.as_deref())
        .is_some_and(|phase| phase == "Running");
    let ready_condition = pod
        .status
        .as_ref()
        .and_then(|status| status.conditions.as_ref())
        .is_some_and(|conditions| {
            conditions
                .iter()
                .any(|condition| condition.type_ == "Ready" && condition.status == "True")
        });

    phase_running && ready_condition
}

fn pod_is_assigned_to(pod: &Pod, task_name: &str) -> bool {
    pod.metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get("hiveplane.dev/assigned-task"))
        .is_some_and(|assigned| assigned == task_name)
}

fn delete_params_for_pod(pod: &Pod) -> DeleteParams {
    let uid = pod.metadata.uid.clone();
    let resource_version = pod.metadata.resource_version.clone();
    let preconditions = if uid.is_some() || resource_version.is_some() {
        Some(Preconditions {
            uid,
            resource_version,
        })
    } else {
        None
    };
    DeleteParams {
        preconditions,
        ..Default::default()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum DeletePodOutcome {
    /// Pod was deleted, was already gone (404), or is no longer assigned to this task.
    DeletedOrGone,
    /// Pod changed concurrently (409/412); caller should requeue and re-inspect the pod.
    Conflict,
}

fn classify_delete_error_status(code: u16) -> Option<DeletePodOutcome> {
    match code {
        404 => Some(DeletePodOutcome::DeletedOrGone),
        409 | 412 => Some(DeletePodOutcome::Conflict),
        _ => None,
    }
}

/// Delete a task's pod so its Deployment replaces it. A pod already gone or since given
/// to another task returns `DeletedOrGone`; a concurrent modification (`409`/`412`)
/// returns `Conflict` so the caller requeues and re-inspects the pod before failing the task.
async fn delete_task_pod(pods: &Api<Pod>, pod: &Pod, task_name: &str) -> Result<DeletePodOutcome> {
    if !pod_is_assigned_to(pod, task_name) {
        return Ok(DeletePodOutcome::DeletedOrGone);
    }
    let pod_name = pod.name_any();
    match pods.delete(&pod_name, &delete_params_for_pod(pod)).await {
        Ok(_) => Ok(DeletePodOutcome::DeletedOrGone),
        Err(kube::Error::Api(resp)) => match classify_delete_error_status(resp.code) {
            Some(DeletePodOutcome::DeletedOrGone) => Ok(DeletePodOutcome::DeletedOrGone),
            Some(DeletePodOutcome::Conflict) => {
                debug!(
                    task = %task_name,
                    pod = %pod_name,
                    status_code = resp.code,
                    "pod changed concurrently; requeuing to re-inspect before failing task"
                );
                Ok(DeletePodOutcome::Conflict)
            }
            None => Err(kube::Error::Api(resp).into()),
        },
        Err(e) => Err(e.into()),
    }
}

/// Remove task-related annotations from a pod after completion, freeing it for new tasks.
async fn cleanup_pod_annotations(pods: &Api<Pod>, pod_name: &str) -> Result<()> {
    // JSON merge patch with null removes the key
    let patch = serde_json::json!({
        "metadata": {
            "annotations": {
                "hiveplane.dev/assigned-task": null,
                "hiveplane.dev/task-input-configmap": null,
                "hiveplane.dev/task-result": null,
                "hiveplane.dev/task-error": null,
                "hiveplane.dev/task-output": null,
            }
        }
    });
    pods.patch(
        pod_name,
        &PatchParams::apply("hiveplane-operator"),
        &Patch::Merge(patch),
    )
    .await?;
    Ok(())
}

async fn patch_task_status(
    tasks: &Api<AgentTask>,
    name: &str,
    phase: TaskPhase,
    message: &str,
    existing: Option<&AgentTaskStatus>,
) -> Result<()> {
    let default = AgentTaskStatus::default();
    let existing = existing.unwrap_or(&default);
    let status = serde_json::json!({
        "status": AgentTaskStatus {
            phase: Some(phase),
            message: Some(message.to_string()),
            assigned_pod: existing.assigned_pod.clone(),
            attempts: existing.attempts,
            start_time: existing.start_time.clone(),
            completion_time: existing.completion_time.clone(),
            history_ref: existing.history_ref.clone(),
            last_run_cost: existing.last_run_cost,
            last_run_duration_secs: existing.last_run_duration_secs,
            run_count: existing.run_count,
        }
    });
    tasks
        .patch_status(
            name,
            &PatchParams::apply("hiveplane-operator"),
            &Patch::Merge(status),
        )
        .await?;
    Ok(())
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// Parse a positive human-readable duration string like "10m", "1h", "30s", "7d".
pub(crate) fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    let (rest, multiplier) = match s.chars().next_back()? {
        's' => (s.strip_suffix('s')?, 1u64),
        'm' => (s.strip_suffix('m')?, 60u64),
        'h' => (s.strip_suffix('h')?, 3600u64),
        'd' => (s.strip_suffix('d')?, 86_400u64),
        _ => return None,
    };
    let value = rest.parse::<u64>().ok()?;
    if value == 0 {
        return None;
    }
    value.checked_mul(multiplier).map(Duration::from_secs)
}

fn error_policy(task: Arc<AgentTask>, err: &Error, _ctx: Arc<Context>) -> Action {
    error!(
        task = %task.name_any(),
        error = %err,
        "reconciliation error"
    );
    Action::requeue(Duration::from_secs(5))
}

/// Start one AgentTask Controller per watched namespace.
pub async fn run(
    client: Client,
    metrics: Arc<Metrics>,
    watch_namespaces: Vec<String>,
) -> anyhow::Result<()> {
    let ctx = Arc::new(Context {
        client: client.clone(),
        metrics: metrics.clone(),
        ctrl_client: Arc::new(CtrlClient::new(String::new())),
        proxy_settings: ProxySettings::default(),
    });

    info!(namespaces = ?watch_namespaces, "starting AgentTask controllers");

    let handles: Vec<_> = watch_namespaces
        .into_iter()
        .map(|ns| {
            let client = client.clone();
            let metrics = metrics.clone();
            let ctx = ctx.clone();
            tokio::spawn(async move {
                let tasks: Api<AgentTask> = Api::namespaced(client.clone(), &ns);
                let pods: Api<Pod> = Api::namespaced(client.clone(), &ns);
                let configmaps: Api<ConfigMap> = Api::namespaced(client.clone(), &ns);

                Controller::new(tasks, watcher::Config::default())
                    .owns(configmaps, watcher::Config::default())
                    .watches(pods, watcher::Config::default(), |pod| {
                        pod.metadata
                            .annotations
                            .as_ref()
                            .and_then(|a| a.get("hiveplane.dev/assigned-task"))
                            .map(|task_name| {
                                let namespace =
                                    pod.metadata.namespace.clone().unwrap_or_default();
                                kube::runtime::reflector::ObjectRef::new(task_name)
                                    .within(&namespace)
                            })
                    })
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
                                            controller: "task".into(),
                                            result: "success".into(),
                                        })
                                        .inc();
                                    info!(namespace = %ns, resource = ?obj, "reconciled");
                                }
                                Err(e) => {
                                    metrics
                                        .reconciliations_total
                                        .get_or_create(&ReconcileLabels {
                                            controller: "task".into(),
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
#[path = "task_test.rs"]
mod tests;
