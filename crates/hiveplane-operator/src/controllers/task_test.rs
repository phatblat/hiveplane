use super::*;
use hiveplane_core::types::task::{AgentTaskSpec, TaskInput};

fn make_task(name: &str) -> AgentTask {
    AgentTask::new(
        name,
        AgentTaskSpec {
            agent_ref: "agent-a".to_string(),
            input: TaskInput {
                prompt: "run".to_string(),
                config_map_ref: Some("context".to_string()),
            },
            timeout: Some("10m".to_string()),
            retries: Some(1),
            approval: None,
        },
    )
}

#[test]
fn parse_duration_supports_seconds_minutes_and_hours() {
    assert_eq!(parse_duration("1s"), Some(Duration::from_secs(1)));
    assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
    assert_eq!(parse_duration("10m"), Some(Duration::from_secs(600)));
    assert_eq!(parse_duration("2h"), Some(Duration::from_secs(7200)));
    assert_eq!(parse_duration("5d"), Some(Duration::from_secs(5 * 86_400)));
    assert_eq!(parse_duration("7d"), Some(Duration::from_secs(7 * 86_400)));
}

#[test]
fn parse_duration_rejects_zero() {
    for raw in ["0s", "0m", "0h", "0d"] {
        assert_eq!(parse_duration(raw), None, "expected `{raw}` to be rejected");
    }
}

#[test]
fn parse_duration_rejects_overflow_without_panicking() {
    for raw in [
        "999999999999999999d",
        "999999999999999999h",
        "999999999999999999m",
    ] {
        assert_eq!(parse_duration(raw), None, "expected `{raw}` to return None");
    }
}

#[test]
fn assignment_data_uses_stable_keys() {
    let data = build_assignment_data("task-a", 2);

    assert_eq!(data.get(TASK_NAME_KEY).map(String::as_str), Some("task-a"));
    assert_eq!(
        data.get(TASK_INPUT_CONFIG_MAP_KEY).map(String::as_str),
        Some("agenttask-task-a-input")
    );
    assert_eq!(data.get(TASK_ATTEMPT_KEY).map(String::as_str), Some("2"));
}

#[test]
fn build_input_configmap_includes_owner_and_context() {
    let mut task = make_task("task-a");
    task.metadata.uid = Some("uid-1".to_string());

    let configmap = build_input_configmap(&task, "task-a", "default", 1);
    let data = configmap.data.as_ref().unwrap();
    let owner = &configmap.metadata.owner_references.as_ref().unwrap()[0];

    assert_eq!(data.get("prompt").map(String::as_str), Some("run"));
    assert_eq!(
        data.get("contextConfigMapRef").map(String::as_str),
        Some("context")
    );
    assert_eq!(owner.kind, "AgentTask");
    assert_eq!(owner.name, "task-a");
}

#[test]
fn build_terminal_status_patch_includes_history_summary_when_present() {
    let summary = TerminalHistorySummary {
        last_run_cost: 0.25,
        last_run_duration_secs: 4.5,
        run_count: 2,
        attempt: 1,
        budget_tokens_used: None,
        budget_cost_used_usd: None,
        budget_action: None,
        enforcement_reason: None,
        summary_timestamp: time::OffsetDateTime::UNIX_EPOCH,
    };

    let patch = build_terminal_status_patch(TerminalStatusPatchArgs {
        phase: TaskPhase::Succeeded,
        message: "ok".to_string(),
        assigned_pod: Some("pod-a".to_string()),
        attempts: 1,
        start_time: Some("123".to_string()),
        completion_time: "456".to_string(),
        history_ref: Some("default/agent-a/task-a/".to_string()),
        history_summary: Some(&summary),
    });

    assert_eq!(patch["status"]["lastRunCost"], serde_json::json!(0.25));
    assert_eq!(
        patch["status"]["lastRunDurationSecs"],
        serde_json::json!(4.5)
    );
    assert_eq!(patch["status"]["runCount"], serde_json::json!(2));
}

#[test]
fn build_terminal_status_patch_omits_metrics_without_history_summary() {
    let patch = build_terminal_status_patch(TerminalStatusPatchArgs {
        phase: TaskPhase::Failed,
        message: "no summary".to_string(),
        assigned_pod: Some("pod-a".to_string()),
        attempts: 2,
        start_time: Some("123".to_string()),
        completion_time: "456".to_string(),
        history_ref: Some("default/agent-a/task-a/".to_string()),
        history_summary: None,
    });

    assert!(patch["status"].get("lastRunCost").is_none());
    assert!(patch["status"].get("lastRunDurationSecs").is_none());
    assert!(patch["status"].get("runCount").is_none());
}

#[test]
fn parse_task_unix_seconds_rejects_invalid_values() {
    assert_eq!(
        parse_task_unix_seconds("task-a", "start_time", "123"),
        Some(123)
    );
    assert_eq!(
        parse_task_unix_seconds("task-a", "start_time", "not-a-timestamp"),
        None
    );
}

#[test]
fn approval_subject_allowed_accepts_empty_allowlist() {
    assert!(approval_subject_allowed(&[], "owner@example.com"));
}

#[test]
fn approval_subject_allowed_requires_exact_match_when_configured() {
    assert!(approval_subject_allowed(
        &["owner@example.com".to_string()],
        "owner@example.com"
    ));
    assert!(!approval_subject_allowed(
        &["owner@example.com".to_string()],
        "other@example.com"
    ));
}

#[test]
fn terminal_status_backfill_detection_requires_history_and_metrics() {
    let status = AgentTaskStatus {
        history_ref: Some("default/agent-a/task-a/".to_string()),
        ..Default::default()
    };
    assert!(terminal_status_needs_history_backfill(&status));

    let complete = AgentTaskStatus {
        history_ref: Some("default/agent-a/task-a/".to_string()),
        last_run_cost: Some(0.1),
        last_run_duration_secs: Some(1.5),
        run_count: Some(1),
        ..Default::default()
    };
    assert!(!terminal_status_needs_history_backfill(&complete));
}

#[test]
fn terminal_requeue_delay_jitter_within_30s_window() {
    for name in &[
        "task-a",
        "task-b",
        "task-c",
        "alpha",
        "beta",
        "gamma",
        "this-is-a-much-longer-task-name",
    ] {
        let d = terminal_requeue_delay(name).as_secs();
        assert!(
            (270..=330).contains(&d),
            "delay {d}s for {name} outside [270,330]"
        );
    }
}

#[test]
fn terminal_requeue_delay_is_deterministic_per_name() {
    let a = terminal_requeue_delay("task-a");
    let b = terminal_requeue_delay("task-a");
    assert_eq!(a, b);
}

fn pod(ready: bool, assigned: bool, deleting: bool) -> Pod {
    let mut metadata = serde_json::json!({ "name": "agent-pod" });
    if assigned {
        metadata["annotations"] = serde_json::json!({ "hiveplane.dev/assigned-task": "task-a" });
    }
    if deleting {
        metadata["deletionTimestamp"] = serde_json::json!("2026-01-01T00:00:00Z");
    }
    serde_json::from_value(serde_json::json!({
        "metadata": metadata,
        "status": {
            "phase": "Running",
            "conditions": [{ "type": "Ready", "status": if ready { "True" } else { "False" } }],
        },
    }))
    .expect("pod fixture")
}

#[test]
fn ready_unassigned_pod_is_available() {
    assert!(pod_is_available_for_task(&pod(true, false, false)));
}

#[test]
fn assigned_pod_is_not_available() {
    assert!(!pod_is_available_for_task(&pod(true, true, false)));
}

#[test]
fn terminating_pod_is_not_available() {
    assert!(!pod_is_available_for_task(&pod(true, false, true)));
}

#[test]
fn unready_pod_is_not_available() {
    assert!(!pod_is_available_for_task(&pod(false, false, false)));
}

#[test]
fn pod_is_assigned_to_matches_only_the_named_task() {
    let assigned = pod(true, true, false);
    assert!(pod_is_assigned_to(&assigned, "task-a"));
    assert!(!pod_is_assigned_to(&assigned, "task-b"));
    assert!(!pod_is_assigned_to(&pod(true, false, false), "task-a"));
}

#[test]
fn delete_params_for_pod_sets_uid_and_resource_version_preconditions() {
    let mut target = pod(true, true, false);
    target.metadata.uid = Some("pod-uid-123".to_string());
    target.metadata.resource_version = Some("42".to_string());

    let params = delete_params_for_pod(&target);
    let preconditions = params.preconditions.expect("preconditions should be set");
    assert_eq!(preconditions.uid.as_deref(), Some("pod-uid-123"));
    assert_eq!(preconditions.resource_version.as_deref(), Some("42"));

    let empty = pod(true, true, false);
    assert!(delete_params_for_pod(&empty).preconditions.is_none());
}

#[test]
fn delete_error_status_classifies_404_as_gone_and_409_412_as_conflict() {
    assert_eq!(
        classify_delete_error_status(404),
        Some(DeletePodOutcome::DeletedOrGone)
    );
    assert_eq!(
        classify_delete_error_status(409),
        Some(DeletePodOutcome::Conflict)
    );
    assert_eq!(
        classify_delete_error_status(412),
        Some(DeletePodOutcome::Conflict)
    );
    assert_eq!(classify_delete_error_status(403), None);
    assert_eq!(classify_delete_error_status(500), None);
}

#[test]
fn evaluate_running_pod_prefers_result_over_timeout_and_invalid_timestamp() {
    let mut succeeded_pod = pod(true, true, false);
    succeeded_pod.metadata.annotations.as_mut().unwrap().insert(
        "hiveplane.dev/task-result".to_string(),
        "succeeded".to_string(),
    );
    assert_eq!(
        evaluate_running_pod(&succeeded_pod, "task-a", Some(true)),
        RunningPodDecision::Succeeded
    );
    assert_eq!(
        evaluate_running_pod(&succeeded_pod, "task-a", None),
        RunningPodDecision::Succeeded
    );

    let mut failed_pod = pod(true, true, false);
    let annotations = failed_pod.metadata.annotations.as_mut().unwrap();
    annotations.insert(
        "hiveplane.dev/task-result".to_string(),
        "failed".to_string(),
    );
    annotations.insert("hiveplane.dev/task-error".to_string(), "boom".to_string());
    assert_eq!(
        evaluate_running_pod(&failed_pod, "task-a", Some(true)),
        RunningPodDecision::Failed("boom".to_string())
    );
    assert_eq!(
        evaluate_running_pod(&failed_pod, "task-a", None),
        RunningPodDecision::Failed("boom".to_string())
    );
}

#[test]
fn evaluate_running_pod_handles_timeout_termination_and_reassignment() {
    let running_pod = pod(true, true, false);
    assert_eq!(
        evaluate_running_pod(&running_pod, "task-a", Some(true)),
        RunningPodDecision::TimedOut
    );
    assert_eq!(
        evaluate_running_pod(&running_pod, "task-a", Some(false)),
        RunningPodDecision::StillRunning
    );
    assert_eq!(
        evaluate_running_pod(&running_pod, "task-a", None),
        RunningPodDecision::StillRunning
    );

    let mut terminated_pod = pod(false, true, false);
    terminated_pod.status.as_mut().unwrap().phase = Some("Failed".to_string());
    assert_eq!(
        evaluate_running_pod(&terminated_pod, "task-a", Some(false)),
        RunningPodDecision::PodTerminated("Failed".to_string())
    );

    let mut unknown_pod = pod(false, true, false);
    unknown_pod.status.as_mut().unwrap().phase = Some("Unknown".to_string());
    assert_eq!(
        evaluate_running_pod(&unknown_pod, "task-a", Some(false)),
        RunningPodDecision::PodTerminated("Unknown".to_string())
    );

    let mut reassigned_pod = pod(true, true, false);
    let annotations = reassigned_pod.metadata.annotations.as_mut().unwrap();
    annotations.insert(
        "hiveplane.dev/assigned-task".to_string(),
        "task-b".to_string(),
    );
    annotations.insert(
        "hiveplane.dev/task-result".to_string(),
        "succeeded".to_string(),
    );
    assert_eq!(
        evaluate_running_pod(&reassigned_pod, "task-a", Some(true)),
        RunningPodDecision::TimedOut
    );
}

#[test]
fn is_task_timed_out_evaluates_elapsed_time_and_invalid_timestamps() {
    let task = make_task("task-a"); // timeout: 10m = 600s
    let status = AgentTaskStatus {
        start_time: Some("1000".to_string()),
        ..Default::default()
    };
    assert_eq!(
        is_task_timed_out(&task, "task-a", &status, 1600),
        Some(false)
    );
    assert_eq!(
        is_task_timed_out(&task, "task-a", &status, 1601),
        Some(true)
    );

    let bad_status = AgentTaskStatus {
        start_time: Some("not-a-timestamp".to_string()),
        ..Default::default()
    };
    assert_eq!(is_task_timed_out(&task, "task-a", &bad_status, 2000), None);
}

#[test]
fn is_agent_paused_by_budget_only_matches_pause_action() {
    use hiveplane_core::types::agent::{
        AgentRuntime, AgentSpec, AgentStatus, AgentTemplateSpec, BudgetConfig,
    };

    let make_agent = |action: Option<BudgetAction>, status: BudgetStatusValue| {
        let mut agent = Agent::new(
            "agent-a",
            AgentSpec {
                template: AgentTemplateSpec {
                    image: "img:v1".to_string(),
                    runtime: AgentRuntime::Python,
                    model: None,
                    resources: None,
                    security_context: None,
                },
                scaling: None,
                scheduling: None,
                budget: Some(BudgetConfig {
                    max_tokens_per_hour: Some(10),
                    max_cost_per_day: None,
                    action,
                    throttle_requests_per_minute: None,
                    allowed_models: None,
                    fail_mode: None,
                }),
                history_config: None,
                safety: None,
            },
        );
        agent.status = Some(AgentStatus {
            budget_status: Some(status),
            ..Default::default()
        });
        agent
    };

    assert!(is_agent_paused_by_budget(&make_agent(
        Some(BudgetAction::Pause),
        BudgetStatusValue::Exceeded
    )));
    assert!(is_agent_paused_by_budget(&make_agent(
        None,
        BudgetStatusValue::Exceeded
    )));
    assert!(!is_agent_paused_by_budget(&make_agent(
        Some(BudgetAction::Throttle),
        BudgetStatusValue::Exceeded
    )));
    assert!(!is_agent_paused_by_budget(&make_agent(
        Some(BudgetAction::Alert),
        BudgetStatusValue::Exceeded
    )));
    assert!(!is_agent_paused_by_budget(&make_agent(
        Some(BudgetAction::Pause),
        BudgetStatusValue::Ok
    )));
}
