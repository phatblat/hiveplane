mod live_support;

use anyhow::{Result, bail};
use live_support::{LiveScenario, LiveSuite};
use serde_json::Value;
use std::time::Duration;

/// Every scenario, in run order. `bootstrap` creates and watches one namespace for each.
const SCENARIOS: &[&str] = &[
    "agent-template-and-task",
    "task-timeout-single-replica",
    "task-timeout-queue-depth",
    "metering-token-usage",
    "budget-pause-enforcement",
    "budget-throttle-enforcement",
    "budget-alert-no-block",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker, kind, kubectl, helm, and HIVEPLANE_LIVE_TESTS=1"]
async fn live_operator_kind_suite() -> Result<()> {
    let suite = LiveSuite::from_env()?;
    suite.bootstrap(SCENARIOS).await?;

    macro_rules! run_scenario {
        ($suite:expr, $name:literal, $scenario_fn:ident) => {{
            let scenario = $suite.begin_scenario($name)?;
            let namespace = scenario.namespace().to_string();
            let result = $scenario_fn(scenario).await;
            if let Err(error) = &result {
                eprintln!("==> scenario '{}' failed: {error:#}", $name);
                $suite.dump_namespace_diagnostics(&namespace);
            }
            let cleanup = $suite.cleanup_namespace(&namespace);
            result?;
            cleanup?;
        }};
    }

    let run_result = async {
        run_scenario!(
            &suite,
            "agent-template-and-task",
            agent_template_and_task_execution
        );
        run_scenario!(
            &suite,
            "task-timeout-single-replica",
            task_timeout_single_replica
        );
        run_scenario!(&suite, "task-timeout-queue-depth", task_timeout_queue_depth);
        run_scenario!(&suite, "metering-token-usage", metering_token_usage);
        run_scenario!(&suite, "budget-pause-enforcement", budget_pause_enforcement);
        run_scenario!(
            &suite,
            "budget-throttle-enforcement",
            budget_throttle_enforcement
        );
        run_scenario!(&suite, "budget-alert-no-block", budget_alert_no_block);
        Ok(())
    }
    .await;

    suite.teardown();
    run_result
}

// ---------------------------------------------------------------------------
// Scenario: agent-template-and-task
// ---------------------------------------------------------------------------

async fn agent_template_and_task_execution(scenario: LiveScenario<'_>) -> Result<()> {
    scenario.apply_echo_agent_rbac()?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: echo-agent
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
    securityContext:
      sandboxLevel: none
  safety:
    allowedPaths:
      - /api/chat
  scaling:
    minReplicas: 1
    maxReplicas: 1
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase("agent", "echo-agent", "Running", Duration::from_secs(120))
        .await?;
    scenario
        .wait_for_resource("deployment", "agent-echo-agent", Duration::from_secs(60))
        .await?;
    scenario
        .wait_for_pod_ready("hiveplane.dev/agent=echo-agent", Duration::from_secs(120))
        .await?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: hello-task
  namespace: {namespace}
spec:
  agentRef: echo-agent
  input:
    prompt: "Say hello from the live operator suite."
  timeout: 5m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;

    let task = scenario
        .wait_for_phase(
            "agenttask",
            "hello-task",
            "Succeeded",
            Duration::from_secs(180),
        )
        .await?;
    let history_ref = task
        .pointer("/status/historyRef")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !history_ref.contains("/echo-agent/hello-task/") {
        bail!("expected historyRef to include agent/task path, got '{history_ref}'");
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Scenarios: task-timeout-single-replica, task-timeout-queue-depth
// ---------------------------------------------------------------------------

async fn task_timeout_single_replica(scenario: LiveScenario<'_>) -> Result<()> {
    task_timeout_frees_pod(scenario, "minReplicas: 1\n    maxReplicas: 1").await
}

async fn task_timeout_queue_depth(scenario: LiveScenario<'_>) -> Result<()> {
    task_timeout_frees_pod(
        scenario,
        "minReplicas: 1\n    maxReplicas: 2\n    metrics:\n      - type: QueueDepth\n        target: \"1\"",
    )
    .await
}

/// A task that times out retries on a replacement pod, and the next task is not left Pending.
async fn task_timeout_frees_pod(scenario: LiveScenario<'_>, scaling: &str) -> Result<()> {
    scenario.apply_echo_agent_rbac()?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: timeout-agent
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
    securityContext:
      sandboxLevel: none
  safety:
    allowedPaths:
      - /api/chat
  scaling:
    {scaling}
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agent",
            "timeout-agent",
            "Running",
            Duration::from_secs(120),
        )
        .await?;
    scenario
        .wait_for_pod_ready(
            "hiveplane.dev/agent=timeout-agent",
            Duration::from_secs(120),
        )
        .await?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: slow-task
  namespace: {namespace}
spec:
  agentRef: timeout-agent
  input:
    prompt: "SLOW_RESPONSE timeout check"
  timeout: 20s
  retries: 1
"#,
        namespace = scenario.namespace()
    ))?;

    let slow = scenario
        .wait_for_phase("agenttask", "slow-task", "Failed", Duration::from_secs(300))
        .await?;
    let attempts = slow
        .pointer("/status/attempts")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    if attempts != 2 {
        bail!("expected the timed-out task to run 2 attempts, got {attempts}");
    }

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: after-timeout
  namespace: {namespace}
spec:
  agentRef: timeout-agent
  input:
    prompt: "hello after timeout"
  timeout: 2m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;
    scenario
        .wait_for_phase(
            "agenttask",
            "after-timeout",
            "Succeeded",
            Duration::from_secs(240),
        )
        .await?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Scenario: metering-token-usage
// Validates the ctrl metering pipeline: proxy -> ctrl ledger -> operator
// projection into Agent.status.tokenUsage within the normal reconcile window.
// ---------------------------------------------------------------------------

async fn metering_token_usage(scenario: LiveScenario<'_>) -> Result<()> {
    scenario.apply_echo_agent_rbac()?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: metering-agent
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
    securityContext:
      sandboxLevel: none
  safety:
    allowedPaths:
      - /api/chat
  scaling:
    minReplicas: 1
    maxReplicas: 1
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agent",
            "metering-agent",
            "Running",
            Duration::from_secs(120),
        )
        .await?;
    scenario
        .wait_for_pod_ready(
            "hiveplane.dev/agent=metering-agent",
            Duration::from_secs(120),
        )
        .await?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: metering-task
  namespace: {namespace}
spec:
  agentRef: metering-agent
  input:
    prompt: "Count some tokens please."
  timeout: 5m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agenttask",
            "metering-task",
            "Succeeded",
            Duration::from_secs(180),
        )
        .await?;

    // Give the Agent reconciler up to one normal cycle to project ctrl usage.
    scenario
        .wait_for(
            "Agent tokenUsage.totalTokens > 0",
            Duration::from_secs(30),
            Duration::from_secs(3),
            || {
                let agent = scenario.get_json("agent", "metering-agent")?;
                let tokens = agent
                    .pointer("/status/tokenUsage/totalTokens")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if tokens > 0 {
                    Ok(Some(tokens))
                } else {
                    Ok(None)
                }
            },
        )
        .await
        .map(|tokens| {
            eprintln!("==> metering: totalTokens={tokens}");
        })?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Scenario: budget-pause-enforcement
// Pool with maxTokensPerHour=1 (effectively 0 budget). After the first task
// exhausts it the agent budgetStatus should flip to "exceeded" and a second
// task must fail (proxy rejects with 429 → task phase Failed).
// ---------------------------------------------------------------------------

async fn budget_pause_enforcement(scenario: LiveScenario<'_>) -> Result<()> {
    scenario.apply_echo_agent_rbac()?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: budget-pause-agent
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
    securityContext:
      sandboxLevel: none
  safety:
    allowedPaths:
      - /api/chat
  scaling:
    minReplicas: 1
    maxReplicas: 1
  budget:
    maxTokensPerHour: 1
    action: pause
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agent",
            "budget-pause-agent",
            "Running",
            Duration::from_secs(120),
        )
        .await?;
    scenario
        .wait_for_pod_ready(
            "hiveplane.dev/agent=budget-pause-agent",
            Duration::from_secs(120),
        )
        .await?;

    // First task — should exhaust the 1-token budget.
    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: budget-task-1
  namespace: {namespace}
spec:
  agentRef: budget-pause-agent
  input:
    prompt: "Hello budget test."
  timeout: 5m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;

    // Task may succeed or fail depending on in-flight token reservation logic;
    // either way the budget should be exceeded after it completes/is rejected.
    scenario
        .wait_for(
            "budget-task-1 reaches terminal phase",
            Duration::from_secs(180),
            Duration::from_secs(3),
            || {
                let task = scenario.get_json("agenttask", "budget-task-1")?;
                let phase = task
                    .pointer("/status/phase")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if matches!(phase, "Succeeded" | "Failed") {
                    Ok(Some(phase.to_string()))
                } else {
                    Ok(None)
                }
            },
        )
        .await?;

    // Wait for operator to write budgetStatus=exceeded.
    scenario
        .wait_for(
            "Agent budgetStatus=exceeded",
            Duration::from_secs(60),
            Duration::from_secs(3),
            || {
                let agent = scenario.get_json("agent", "budget-pause-agent")?;
                let status = agent
                    .pointer("/status/budgetStatus")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if status == "exceeded" {
                    Ok(Some(()))
                } else {
                    Ok(None)
                }
            },
        )
        .await?;

    // Second task — proxy should reject it immediately (budget exceeded, action=pause).
    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: budget-task-2
  namespace: {namespace}
spec:
  agentRef: budget-pause-agent
  input:
    prompt: "This should be blocked."
  timeout: 2m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agenttask",
            "budget-task-2",
            "Failed",
            Duration::from_secs(120),
        )
        .await?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Scenario: budget-throttle-enforcement
// Pool with maxTokensPerHour=1 and action=throttle should enter exceeded
// budget status and subsequent task should fail from proxy-side throttle.
// ---------------------------------------------------------------------------

async fn budget_throttle_enforcement(scenario: LiveScenario<'_>) -> Result<()> {
    scenario.apply_echo_agent_rbac()?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: budget-throttle-agent
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
    securityContext:
      sandboxLevel: none
  safety:
    allowedPaths:
      - /api/chat
  scaling:
    minReplicas: 1
    maxReplicas: 1
  budget:
    maxTokensPerHour: 1
    action: throttle
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agent",
            "budget-throttle-agent",
            "Running",
            Duration::from_secs(120),
        )
        .await?;
    scenario
        .wait_for_pod_ready(
            "hiveplane.dev/agent=budget-throttle-agent",
            Duration::from_secs(120),
        )
        .await?;

    // First task pushes usage over the tiny budget.
    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: throttle-task-1
  namespace: {namespace}
spec:
  agentRef: budget-throttle-agent
  input:
    prompt: "Hello throttle budget test."
  timeout: 5m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for(
            "throttle-task-1 reaches terminal phase",
            Duration::from_secs(180),
            Duration::from_secs(3),
            || {
                let task = scenario.get_json("agenttask", "throttle-task-1")?;
                let phase = task
                    .pointer("/status/phase")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if matches!(phase, "Succeeded" | "Failed") {
                    Ok(Some(()))
                } else {
                    Ok(None)
                }
            },
        )
        .await?;

    scenario
        .wait_for(
            "Agent budgetStatus=exceeded in throttle mode",
            Duration::from_secs(60),
            Duration::from_secs(3),
            || {
                let agent = scenario.get_json("agent", "budget-throttle-agent")?;
                let status = agent
                    .pointer("/status/budgetStatus")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if status == "exceeded" {
                    Ok(Some(()))
                } else {
                    Ok(None)
                }
            },
        )
        .await?;

    // Submit two back-to-back tasks while exceeded so at least one deterministically hits
    // the 1-RPM sliding window even if the 30s reconcile wait overlapped with task-1's window.
    let mut saw_throttled_failure = false;
    for task_name in ["throttle-task-2", "throttle-task-3"] {
        scenario.apply_yaml(&format!(
            r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: {task_name}
  namespace: {namespace}
spec:
  agentRef: budget-throttle-agent
  input:
    prompt: "This should be throttled."
  timeout: 2m
  retries: 0
"#,
            namespace = scenario.namespace()
        ))?;

        let phase = scenario
            .wait_for(
                &format!("{task_name} reaches terminal phase"),
                Duration::from_secs(120),
                Duration::from_secs(2),
                || {
                    let task = scenario.get_json("agenttask", task_name)?;
                    let phase = task
                        .pointer("/status/phase")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    if matches!(phase.as_str(), "Succeeded" | "Failed") {
                        Ok(Some(phase))
                    } else {
                        Ok(None)
                    }
                },
            )
            .await?;
        if phase == "Failed" {
            saw_throttled_failure = true;
            break;
        }
    }
    if !saw_throttled_failure {
        bail!("expected at least one back-to-back task to fail from proxy throttling");
    }

    // Verify after follow-up tasks (post-exceeded reconcile) that the Agent stayed at 1 replica.
    let agent = scenario.get_json("agent", "budget-throttle-agent")?;
    let desired_replicas = agent
        .pointer("/status/desiredReplicas")
        .and_then(Value::as_i64)
        .unwrap_or_default();
    if desired_replicas != 1 {
        bail!(
            "expected budget-throttle-agent desiredReplicas=1 (not paused), got {desired_replicas}"
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Scenario: budget-alert-no-block
// Pool with maxTokensPerHour=1 and action=alert. Budget is exceeded but task
// must still succeed — alert mode never blocks requests.
// ---------------------------------------------------------------------------

async fn budget_alert_no_block(scenario: LiveScenario<'_>) -> Result<()> {
    scenario.apply_echo_agent_rbac()?;

    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: budget-alert-agent
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
    securityContext:
      sandboxLevel: none
  safety:
    allowedPaths:
      - /api/chat
  scaling:
    minReplicas: 1
    maxReplicas: 1
  budget:
    maxTokensPerHour: 1
    action: alert
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agent",
            "budget-alert-agent",
            "Running",
            Duration::from_secs(120),
        )
        .await?;
    scenario
        .wait_for_pod_ready(
            "hiveplane.dev/agent=budget-alert-agent",
            Duration::from_secs(120),
        )
        .await?;

    // First task — over budget but alert mode should let it through.
    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: alert-task-1
  namespace: {namespace}
spec:
  agentRef: budget-alert-agent
  input:
    prompt: "Hello alert budget test."
  timeout: 5m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agenttask",
            "alert-task-1",
            "Succeeded",
            Duration::from_secs(180),
        )
        .await?;

    // Second task — budget already exceeded but alert never blocks.
    scenario.apply_yaml(&format!(
        r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: alert-task-2
  namespace: {namespace}
spec:
  agentRef: budget-alert-agent
  input:
    prompt: "This should still succeed in alert mode."
  timeout: 5m
  retries: 0
"#,
        namespace = scenario.namespace()
    ))?;

    scenario
        .wait_for_phase(
            "agenttask",
            "alert-task-2",
            "Succeeded",
            Duration::from_secs(180),
        )
        .await?;

    // budgetStatus should be exceeded even though tasks succeeded.
    scenario
        .wait_for(
            "Agent budgetStatus=exceeded in alert mode",
            Duration::from_secs(30),
            Duration::from_secs(3),
            || {
                let agent = scenario.get_json("agent", "budget-alert-agent")?;
                let status = agent
                    .pointer("/status/budgetStatus")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if status == "exceeded" {
                    Ok(Some(()))
                } else {
                    Ok(None)
                }
            },
        )
        .await?;

    Ok(())
}
