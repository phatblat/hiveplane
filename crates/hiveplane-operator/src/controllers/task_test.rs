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
    assert_eq!(parse_duration("30s"), Some(Duration::from_secs(30)));
    assert_eq!(parse_duration("10m"), Some(Duration::from_secs(600)));
    assert_eq!(parse_duration("2h"), Some(Duration::from_secs(7200)));
    assert_eq!(parse_duration("5d"), Some(Duration::from_secs(5 * 86_400)));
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
