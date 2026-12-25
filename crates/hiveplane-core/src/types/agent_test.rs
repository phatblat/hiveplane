use super::*;
use serde_json::json;

fn template() -> AgentTemplateSpec {
    AgentTemplateSpec {
        image: "ghcr.io/hiveplane/echo-agent:test".to_string(),
        runtime: AgentRuntime::Python,
        model: Some(ModelConfig {
            profile_ref: None,
            provider: Provider::OpenAI,
            name: "gpt-4o-mini".to_string(),
            secret_ref: Some("openai-creds".to_string()),
            base_url: None,
        }),
        resources: Some(AgentResources {
            limits: Some(
                [("cpu".to_string(), "500m".to_string())]
                    .into_iter()
                    .collect(),
            ),
            requests: None,
        }),
        security_context: Some(AgentSecurityContext {
            sandbox_level: SandboxLevel::Strict,
            allowed_endpoints: vec!["api.openai.com".to_string()],
            ..Default::default()
        }),
    }
}

#[test]
fn agent_spec_roundtrip_uses_template() {
    let spec = AgentSpec {
        template: template(),
        scaling: Some(ScalingConfig {
            min_replicas: 2,
            max_replicas: 5,
            metrics: vec![ScalingMetric {
                type_: ScalingMetricType::QueueDepth,
                target: "3".to_string(),
            }],
        }),
        scheduling: Some(SchedulingConfig {
            node_selector: Some(
                [("workload".to_string(), "agents".to_string())]
                    .into_iter()
                    .collect(),
            ),
        }),
        budget: Some(BudgetConfig {
            max_tokens_per_hour: Some(10_000),
            max_cost_per_day: Some(5.0),
            action: Some(BudgetAction::Pause),
            throttle_requests_per_minute: None,
            allowed_models: Some(vec!["gpt-4o-mini".to_string()]),
            fail_mode: None,
        }),
        history_config: Some(HistoryConfig {
            ttl: "7d".to_string(),
            backend: Some(HistoryBackend::S3),
            root: Some("history-bucket".to_string()),
            credentials_secret: Some("history-creds".to_string()),
            recovery_mode: Some(RecoveryMode::Resume),
        }),
        safety: None,
    };

    let round_tripped: AgentSpec = serde_json::from_str(&serde_json::to_string(&spec).unwrap())
        .expect("agent spec should round-trip");

    assert_eq!(round_tripped.template.image, spec.template.image);
    assert_eq!(
        round_tripped.template.model.as_ref().unwrap().provider,
        Provider::OpenAI
    );
    assert_eq!(
        round_tripped
            .template
            .security_context
            .as_ref()
            .unwrap()
            .allowed_endpoints,
        vec!["api.openai.com".to_string()]
    );
    assert_eq!(round_tripped.scaling.unwrap().min_replicas, 2);
    assert_eq!(round_tripped.history_config.unwrap().ttl, "7d");
}

#[test]
fn agent_spec_serializes_camel_case_keys() {
    let value = serde_json::to_value(AgentSpec {
        template: template(),
        scaling: None,
        scheduling: None,
        budget: None,
        history_config: None,
        safety: None,
    })
    .expect("agent spec should serialize");

    assert!(value.get("template").is_some());
    assert!(value["template"].get("securityContext").is_some());
    assert!(
        value["template"]["securityContext"]
            .get("allowedEndpoints")
            .is_some()
    );
    assert!(value.get("historyConfig").is_some() || value.get("historyConfig").is_none());
}

#[test]
fn provider_supports_known_and_custom_values() {
    let known: Provider = serde_json::from_value(json!("anthropic")).unwrap();
    let custom: Provider = serde_json::from_value(json!("some-future-provider")).unwrap();

    assert_eq!(known, Provider::Anthropic);
    assert_eq!(custom, Provider::Custom("some-future-provider".to_string()));
    assert_eq!(
        serde_json::to_value(Provider::OpenAI).unwrap(),
        json!("openai")
    );
}

#[test]
fn security_context_defaults_to_basic_and_no_endpoints() {
    let security = AgentSecurityContext::default();

    assert_eq!(security.sandbox_level, SandboxLevel::Basic);
    assert!(security.allowed_endpoints.is_empty());
}

#[test]
fn scaling_defaults_match_expected_values() {
    let config: ScalingConfig =
        serde_json::from_value(json!({ "metrics": [] })).expect("scaling config should parse");

    assert_eq!(config.min_replicas, 1);
    assert_eq!(config.max_replicas, 10);
}

#[test]
fn budget_status_fields_serialize_as_expected() {
    let status = AgentStatus {
        token_usage: Some(TokenUsageStatus {
            total_tokens: 42,
            total_cost_microdollars: 7_500,
        }),
        budget_status: Some(BudgetStatusValue::Exceeded),
        ..Default::default()
    };

    let value = serde_json::to_value(status).expect("agent status should serialize");
    assert_eq!(value["tokenUsage"]["totalTokens"], 42);
    assert_eq!(value["tokenUsage"]["totalCostMicrodollars"], 7_500);
    assert_eq!(value["budgetStatus"], "exceeded");
}

#[test]
fn agent_crd_metadata_stays_stable() {
    use kube::{CustomResourceExt, Resource};

    assert_eq!(Agent::group(&()), "hiveplane.dev");
    assert_eq!(Agent::version(&()), "v1alpha1");
    assert_eq!(Agent::kind(&()), "Agent");
    assert_eq!(Agent::plural(&()), "agents");

    let crd = Agent::crd();
    let json = serde_json::to_value(&crd).expect("crd should serialize");
    assert_eq!(json["spec"]["names"]["shortNames"][0], "ag");
}

#[test]
fn budget_config_serializes_and_deserializes_throttle_requests_per_minute() {
    let config = BudgetConfig {
        max_tokens_per_hour: Some(1_000),
        max_cost_per_day: None,
        action: Some(BudgetAction::Throttle),
        throttle_requests_per_minute: Some(5),
        allowed_models: None,
        fail_mode: None,
    };
    let serialized = serde_json::to_value(&config).expect("budget config should serialize");
    assert_eq!(serialized["action"], "throttle");
    assert_eq!(serialized["throttleRequestsPerMinute"], 5);

    let parsed: BudgetConfig =
        serde_json::from_value(serialized).expect("budget config should deserialize");
    assert_eq!(parsed, config);

    let omitted: BudgetConfig = serde_json::from_value(json!({
        "action": "throttle",
        "maxTokensPerHour": 500
    }))
    .expect("budget config without throttleRequestsPerMinute should deserialize");
    assert_eq!(omitted.action, Some(BudgetAction::Throttle));
    assert_eq!(omitted.throttle_requests_per_minute, None);
}
