use super::*;
use hiveplane_core::types::agent::*;

fn make_agent(name: &str) -> Agent {
    let mut agent = Agent::new(
        name,
        AgentSpec {
            template: AgentTemplateSpec {
                image: "ghcr.io/hiveplane/echo-agent:test".to_string(),
                runtime: AgentRuntime::Python,
                model: None,
                resources: None,
                security_context: None,
            },
            scaling: None,
            scheduling: None,
            budget: None,
            history_config: None,
            safety: None,
        },
    );
    agent.metadata.uid = Some("test-uid-123".to_string());
    agent
}

fn proxy_settings() -> ProxySettings {
    ProxySettings {
        ctrl_grpc_url: "http://hiveplane-ctrl:9090".to_string(),
        ctrl_namespace: "hiveplane".to_string(),
        default_fail_mode: FailMode::Open,
        pricing_json: None,
        apiserver_egress_targets: Vec::new(),
    }
}

fn pod_spec(dep: &Deployment) -> &PodSpec {
    dep.spec.as_ref().unwrap().template.spec.as_ref().unwrap()
}

#[test]
fn deployment_name_formats_stably() {
    assert_eq!(deployment_name("research-agent"), "agent-research-agent");
    assert_eq!(deployment_name("x"), "agent-x");
}

#[test]
fn agent_reconcile_interval_bounds_dns_staleness() {
    // NetworkPolicy DNS resolution in sandbox/network.rs relies on each
    // agent reconcile re-resolving hostname `allowedEndpoints`. If this
    // interval grows, the DNS staleness window grows with it — keep it
    // at or below 60s or revisit the sandbox DNS refresh strategy.
    assert!(
        AGENT_RECONCILE_INTERVAL <= std::time::Duration::from_secs(60),
        "AGENT_RECONCILE_INTERVAL ({:?}) exceeds the 60s DNS staleness budget \
         documented in sandbox/network.rs",
        AGENT_RECONCILE_INTERVAL,
    );
}

#[test]
fn build_deployment_uses_agent_template() {
    let mut agent = make_agent("research-agent");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::OpenAI,
        name: "gpt-4o-mini".to_string(),
        secret_ref: None,
        base_url: None,
    });

    let dep = build_deployment(&agent, "default", 3, &proxy_settings(), None)
        .expect("deployment should build");
    let spec = dep.spec.as_ref().unwrap();
    let pod_spec = spec.template.spec.as_ref().unwrap();
    let agent_container = &pod_spec.containers[0];
    let proxy_container = &pod_spec.containers[1];
    let env = agent_container.env.as_ref().unwrap();

    assert_eq!(dep.metadata.name.as_deref(), Some("agent-research-agent"));
    assert_eq!(spec.replicas, Some(3));
    assert_eq!(
        agent_container.image.as_deref(),
        Some("ghcr.io/hiveplane/echo-agent:test")
    );
    assert_eq!(proxy_container.image.as_deref(), Some(DEFAULT_PROXY_IMAGE));
    assert!(env.iter().any(|var| {
        var.name == "HIVEPLANE_AGENT_NAME" && var.value.as_deref() == Some("research-agent")
    }));
    assert!(env.iter().any(|var| {
        var.name == "HIVEPLANE_MODEL_NAME" && var.value.as_deref() == Some("gpt-4o-mini")
    }));
}

#[test]
fn build_deployment_injects_ctrl_address_into_proxy() {
    let agent = make_agent("ctrl-address-agent");

    let dep = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("deployment should build");
    let proxy = &pod_spec(&dep).containers[1];
    let env = proxy.env.as_ref().expect("proxy env must be present");

    assert!(env.iter().any(|var| {
        var.name == "HIVEPLANE_CTRL_ADDRESS"
            && var.value.as_deref() == Some("http://hiveplane-ctrl:9090")
    }));
    assert!(
        env.iter().any(|var| {
            var.name == "HIVEPLANE_FAIL_MODE" && var.value.as_deref() == Some("open")
        })
    );
}

#[test]
fn build_deployment_injects_ctrl_shared_token_into_proxy_when_configured() {
    let agent = make_agent("ctrl-token-agent");

    let dep = build_deployment(
        &agent,
        "default",
        1,
        &proxy_settings(),
        Some("shared-token"),
    )
    .expect("deployment should build");
    let proxy = &pod_spec(&dep).containers[1];
    let env = proxy.env.as_ref().expect("proxy env must be present");

    let token_env = env
        .iter()
        .find(|var| var.name == "HIVEPLANE_CTRL_SHARED_TOKEN")
        .expect("proxy env should include ctrl token");
    let secret_ref = token_env
        .value_from
        .as_ref()
        .and_then(|source| source.secret_key_ref.as_ref())
        .expect("ctrl token should come from Secret");
    assert_eq!(secret_ref.name, "hiveplane-ctrl-shared-token");
    assert_eq!(secret_ref.key, "shared-token");
    assert!(token_env.value.is_none());
}

#[test]
fn build_deployment_mounts_model_secret_into_proxy() {
    let mut agent = make_agent("agent-a");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::Anthropic,
        name: "claude".to_string(),
        secret_ref: Some("provider-secret".to_string()),
        base_url: None,
    });

    let dep = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("deployment should build");
    let pod_spec = pod_spec(&dep);
    let proxy = &pod_spec.containers[1];

    let secret_vol = pod_spec
        .volumes
        .as_ref()
        .unwrap()
        .iter()
        .find(|v| v.name == "llm-api-keys")
        .expect("llm-api-keys volume must be present");
    assert_eq!(
        secret_vol.secret.as_ref().unwrap().secret_name.as_deref(),
        Some("provider-secret")
    );

    let secret_mount = proxy
        .volume_mounts
        .as_ref()
        .unwrap()
        .iter()
        .find(|m| m.mount_path == "/etc/hiveplane/secrets")
        .expect("proxy must have /etc/hiveplane/secrets mount");
    assert_eq!(secret_mount.name, "llm-api-keys");
}

#[test]
fn build_deployment_mounts_projected_workload_identity_token_into_proxy() {
    let agent = make_agent("workload-identity-agent");

    let dep = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("deployment should build");
    let pod_spec = pod_spec(&dep);

    let workload_identity_volume = pod_spec
        .volumes
        .as_ref()
        .expect("pod volumes must be present")
        .iter()
        .find(|volume| volume.name == "workload-identity")
        .expect("workload identity volume must be present");
    let token_projection = workload_identity_volume
        .projected
        .as_ref()
        .and_then(|projected| projected.sources.as_ref())
        .and_then(|sources| sources.first())
        .and_then(|source| source.service_account_token.as_ref())
        .expect("workload identity volume must project a service account token");
    assert_eq!(token_projection.audience.as_deref(), Some("hiveplane-ctrl"));
    assert_eq!(token_projection.expiration_seconds, Some(3600));
    assert_eq!(token_projection.path, "token");

    let proxy_mount = pod_spec.containers[1]
        .volume_mounts
        .as_ref()
        .expect("proxy volume mounts must be present")
        .iter()
        .find(|mount| mount.name == "workload-identity")
        .expect("proxy must mount workload identity volume");
    assert_eq!(
        proxy_mount.mount_path,
        "/var/run/secrets/hiveplane/workload-identity"
    );
    assert_eq!(proxy_mount.read_only, Some(true));

    let agent_mounts = pod_spec.containers[0]
        .volume_mounts
        .as_ref()
        .expect("agent volume mounts must be present");
    assert!(
        agent_mounts
            .iter()
            .all(|mount| mount.name != "workload-identity"),
        "agent container must not mount workload identity volume"
    );
}

#[test]
fn build_deployment_applies_strict_security_context_defaults() {
    let agent = make_agent("secure-agent");
    let dep = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("deployment should build");
    let pod_spec = pod_spec(&dep);

    // Pod-level: non-root, RuntimeDefault seccomp, scoped per-agent SA token.
    let pod_sec = pod_spec
        .security_context
        .as_ref()
        .expect("pod security context must be set");
    assert_eq!(pod_sec.run_as_non_root, Some(true));
    let seccomp = pod_sec
        .seccomp_profile
        .as_ref()
        .expect("seccomp must be set");
    assert_eq!(seccomp.type_, "RuntimeDefault");
    assert_eq!(pod_spec.automount_service_account_token, Some(true));

    // Container-level: readOnlyRootFilesystem, no privilege escalation, drop ALL caps
    for container in &pod_spec.containers {
        let sec = container
            .security_context
            .as_ref()
            .unwrap_or_else(|| panic!("container {} must have securityContext", container.name));
        assert_eq!(
            sec.read_only_root_filesystem,
            Some(true),
            "container {}",
            container.name
        );
        assert_eq!(
            sec.allow_privilege_escalation,
            Some(false),
            "container {}",
            container.name
        );
        assert_eq!(
            sec.run_as_non_root,
            Some(true),
            "container {}",
            container.name
        );
        let caps = sec.capabilities.as_ref().expect("capabilities must be set");
        assert_eq!(caps.drop, Some(vec!["ALL".to_string()]));
    }

    // Scratch volumes present
    let volumes = pod_spec.volumes.as_ref().expect("volumes must be present");
    assert!(volumes.iter().any(|v| v.name == "scratch-tmp"));
    assert!(volumes.iter().any(|v| v.name == "scratch-var-cache"));

    // Both containers have scratch volume mounts
    for container in &pod_spec.containers {
        let mounts = container
            .volume_mounts
            .as_ref()
            .unwrap_or_else(|| panic!("container {} must have volume mounts", container.name));
        assert!(
            mounts.iter().any(|m| m.mount_path == "/tmp"),
            "container {} must mount /tmp",
            container.name
        );
        assert!(
            mounts.iter().any(|m| m.mount_path == "/var/cache"),
            "container {} must mount /var/cache",
            container.name
        );
    }
}

#[test]
fn apply_budget_action_pauses_only_when_exceeded() {
    let mut agent = make_agent("agent-a");
    agent.spec.budget = Some(BudgetConfig {
        max_tokens_per_hour: Some(100),
        max_cost_per_day: None,
        action: Some(BudgetAction::Pause),
        throttle_requests_per_minute: None,
        allowed_models: None,
        fail_mode: None,
    });
    agent.status = Some(AgentStatus {
        budget_status: Some(BudgetStatusValue::Exceeded),
        ..Default::default()
    });

    assert_eq!(apply_budget_action(&agent, 3), 0);

    agent.status = Some(AgentStatus {
        budget_status: Some(BudgetStatusValue::Ok),
        ..Default::default()
    });
    assert_eq!(apply_budget_action(&agent, 3), 3);
}

#[test]
fn apply_budget_action_keeps_replicas_for_throttle_and_alert_when_exceeded() {
    for action in [BudgetAction::Throttle, BudgetAction::Alert] {
        let mut agent = make_agent("agent-keep");
        agent.spec.budget = Some(BudgetConfig {
            max_tokens_per_hour: Some(100),
            max_cost_per_day: None,
            action: Some(action.clone()),
            throttle_requests_per_minute: Some(3),
            allowed_models: None,
            fail_mode: None,
        });
        agent.status = Some(AgentStatus {
            budget_status: Some(BudgetStatusValue::Exceeded),
            ..Default::default()
        });

        assert_eq!(
            apply_budget_action(&agent, 3),
            3,
            "expected {action:?} to keep replicas when exceeded"
        );
    }
}

#[test]
fn queue_depth_target_or_warn_defaults_to_one_on_invalid_value() {
    let scaling = ScalingConfig {
        min_replicas: 1,
        max_replicas: 5,
        metrics: vec![ScalingMetric {
            type_: ScalingMetricType::QueueDepth,
            target: "nope".to_string(),
        }],
    };

    assert_eq!(queue_depth_target_or_warn("agent-a", Some(&scaling)), 1);
}

#[test]
fn build_deployment_rejects_resume_without_history_backend_and_root() {
    let mut agent = make_agent("agent-a");
    agent.spec.history_config = Some(HistoryConfig {
        ttl: "7d".to_string(),
        backend: None,
        root: None,
        credentials_secret: None,
        recovery_mode: Some(RecoveryMode::Resume),
    });

    let error = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect_err("invalid resume config");

    assert!(matches!(error, Error::Validation(_)));
}

#[test]
fn build_agent_status_patch_projects_ctrl_usage_fields() {
    let mut agent = make_agent("agent-a");
    agent.spec.budget = Some(BudgetConfig {
        max_tokens_per_hour: Some(100),
        max_cost_per_day: Some(0.5),
        action: None,
        throttle_requests_per_minute: None,
        allowed_models: None,
        fail_mode: None,
    });
    let usage = crate::ctrl_client::AgentUsage {
        tokens_this_hour: 100,
        cost_microdollars_today: 400_000,
    };
    let patch = build_agent_status_patch(
        AgentPhase::Running,
        "ok".to_string(),
        3,
        2,
        Some(7),
        project_agent_usage(&agent, usage),
    );

    assert_eq!(patch["status"]["phase"], serde_json::json!("Running"));
    assert_eq!(patch["status"]["desiredReplicas"], serde_json::json!(3));
    assert_eq!(patch["status"]["readyReplicas"], serde_json::json!(2));
    assert_eq!(patch["status"]["observedGeneration"], serde_json::json!(7));
    assert_eq!(
        patch["status"]["tokenUsage"],
        serde_json::json!({
            "totalTokens": 100,
            "totalCostMicrodollars": 400_000,
        })
    );
    assert_eq!(
        patch["status"]["budgetStatus"],
        serde_json::json!("exceeded")
    );
}

#[test]
fn build_agent_status_patch_omits_usage_fields_when_ctrl_usage_is_unavailable() {
    let patch =
        build_agent_status_patch(AgentPhase::Running, "ok".to_string(), 3, 2, Some(7), None);

    assert!(patch["status"].get("tokenUsage").is_none());
    assert!(patch["status"].get("budgetStatus").is_none());
}

fn agent_with_allowed_models(models: Vec<String>) -> Agent {
    let mut agent = make_agent("agent-allowed");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::OpenAI,
        name: "gpt-4o".to_string(),
        secret_ref: None,
        base_url: None,
    });
    agent.spec.budget = Some(BudgetConfig {
        max_tokens_per_hour: None,
        max_cost_per_day: None,
        action: None,
        throttle_requests_per_minute: None,
        allowed_models: Some(models),
        fail_mode: None,
    });
    agent
}

#[test]
fn allowed_models_current_model_names_accepted() {
    let agent = agent_with_allowed_models(vec!["gpt-5".into(), "claude-sonnet-4-6".into()]);
    build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("current model names should validate");
}

#[test]
fn allowed_models_control_character_entry_rejected() {
    let agent = agent_with_allowed_models(vec!["gpt-5\x00".into()]);
    let err = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect_err("control character entry should fail");
    assert!(format!("{err}").contains("control characters"));
}

#[test]
fn allowed_models_empty_entry_rejected() {
    let agent = agent_with_allowed_models(vec!["gpt-4o".into(), "".into()]);
    let err = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect_err("empty entry should fail");
    assert!(format!("{err}").contains("empty"));
}

#[test]
fn allowed_models_whitespace_entry_rejected() {
    let agent = agent_with_allowed_models(vec!["gpt-4o ".into()]);
    let err = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect_err("trailing space should fail");
    assert!(format!("{err}").contains("whitespace"));
}

#[test]
fn allowed_models_known_entries_pass() {
    let agent = agent_with_allowed_models(vec!["gpt-4o".into(), "gpt-4o-mini".into()]);
    build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("known models should validate");
}

#[test]
fn allowed_models_custom_provider_skips_catalog_check() {
    let mut agent = agent_with_allowed_models(vec!["any-bespoke-model".into()]);
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::Custom("bespoke".into()),
        name: "any-bespoke-model".into(),
        secret_ref: None,
        base_url: None,
    });
    build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("custom provider should skip strict known-name check");
}

#[test]
fn ctrl_payload_no_budget_yields_none_fields() {
    let agent = make_agent("p");
    let payload = build_ctrl_payload(&agent, FailMode::Open);
    assert!(payload.budget.is_none());
    assert!(payload.allowed_models.is_none());
    assert!(payload.safety_mode.is_none());
    assert_eq!(payload.fail_mode.as_deref(), Some("open"));
}

#[test]
fn ctrl_payload_maps_budget_spec() {
    let mut agent = make_agent("p");
    agent.spec.budget = Some(BudgetConfig {
        max_tokens_per_hour: Some(5_000),
        max_cost_per_day: Some(10.0),
        action: Some(BudgetAction::Alert),
        throttle_requests_per_minute: None,
        allowed_models: Some(vec!["gpt-4o".into()]),
        fail_mode: None,
    });
    let payload = build_ctrl_payload(&agent, FailMode::Open);
    let budget = payload.budget.expect("budget should be present");
    assert_eq!(budget.max_tokens_per_hour, Some(5_000));
    assert_eq!(budget.max_cost_per_day, Some(10.0));
    assert_eq!(budget.action.as_deref(), Some("alert"));
    assert_eq!(budget.throttle_requests_per_minute, None);
    assert_eq!(
        payload.allowed_models.as_deref(),
        Some(["gpt-4o".to_string()].as_slice())
    );
    assert_eq!(payload.fail_mode.as_deref(), Some("open"));
}

#[test]
fn ctrl_payload_forwards_throttle_action_and_rpm() {
    let mut agent = make_agent("p-throttle");
    agent.spec.budget = Some(BudgetConfig {
        max_tokens_per_hour: Some(1_000),
        max_cost_per_day: None,
        action: Some(BudgetAction::Throttle),
        throttle_requests_per_minute: Some(5),
        allowed_models: None,
        fail_mode: None,
    });
    let payload = build_ctrl_payload(&agent, FailMode::Open);
    let budget = payload.budget.expect("budget should be present");
    assert_eq!(budget.action.as_deref(), Some("throttle"));
    assert_eq!(budget.throttle_requests_per_minute, Some(5));
}
fn proxy_env_of(agent: &Agent) -> Vec<EnvVar> {
    let dep = build_deployment(agent, "default", 1, &proxy_settings(), None)
        .expect("deployment should build");
    pod_spec(&dep).containers[1]
        .env
        .clone()
        .expect("proxy env must be present")
}

#[test]
fn build_deployment_injects_provider_key_into_proxy_env() {
    let mut agent = make_agent("keyed");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::Anthropic,
        name: "claude".to_string(),
        secret_ref: Some("anthropic-credentials".to_string()),
        base_url: None,
    });

    let env = proxy_env_of(&agent);
    let key = env
        .iter()
        .find(|var| var.name == "ANTHROPIC_API_KEY")
        .expect("proxy needs ANTHROPIC_API_KEY");
    let selector = key
        .value_from
        .as_ref()
        .and_then(|source| source.secret_key_ref.as_ref())
        .expect("key must come from the secretRef Secret");
    assert_eq!(selector.name, "anthropic-credentials");
    assert_eq!(selector.key, "api-key");
    assert_eq!(selector.optional, Some(false));
    assert!(env.iter().all(|var| var.name != "ANTHROPIC_BASE_URL"));
}

#[test]
fn build_deployment_passes_model_base_url_to_proxy() {
    let mut agent = make_agent("gateway");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::OpenAI,
        name: "local-model".to_string(),
        secret_ref: None,
        base_url: Some("http://host.docker.internal:8002".to_string()),
    });

    let env = proxy_env_of(&agent);
    assert!(env.iter().any(|var| {
        var.name == "OPENAI_BASE_URL"
            && var.value.as_deref() == Some("http://host.docker.internal:8002")
    }));
    assert!(env.iter().all(|var| var.name != "OPENAI_API_KEY"));
}

#[test]
fn build_deployment_passes_omp_gateway_token_and_url_to_proxy() {
    let mut agent = make_agent("omp");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::Omp,
        name: "anthropic/claude-sonnet-5".to_string(),
        secret_ref: Some("omp-gateway-token".to_string()),
        base_url: Some("http://host.docker.internal:4000".to_string()),
    });

    let env = proxy_env_of(&agent);
    let key = env
        .iter()
        .find(|var| var.name == "OMP_GATEWAY_API_KEY")
        .expect("proxy needs OMP_GATEWAY_API_KEY");
    let selector = key
        .value_from
        .as_ref()
        .and_then(|source| source.secret_key_ref.as_ref())
        .expect("token must come from the secretRef Secret");
    assert_eq!(selector.name, "omp-gateway-token");
    assert_eq!(selector.key, "api-key");
    assert!(env.iter().any(|var| {
        var.name == "OMP_GATEWAY_BASE_URL"
            && var.value.as_deref() == Some("http://host.docker.internal:4000")
    }));
}

#[test]
fn build_deployment_maps_google_to_gemini_env() {
    let mut agent = make_agent("gemini");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::Google,
        name: "gemini".to_string(),
        secret_ref: Some("google-credentials".to_string()),
        base_url: None,
    });

    assert!(
        proxy_env_of(&agent)
            .iter()
            .any(|var| var.name == "GEMINI_API_KEY")
    );
}

#[test]
fn build_deployment_sets_no_key_env_for_ollama() {
    let mut agent = make_agent("local");
    agent.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::Ollama,
        name: "llama3".to_string(),
        secret_ref: Some("unused".to_string()),
        base_url: None,
    });

    assert!(
        proxy_env_of(&agent)
            .iter()
            .all(|var| !var.name.ends_with("_API_KEY"))
    );
}

#[test]
fn agent_fail_mode_overrides_the_operator_default() {
    let mut agent = make_agent("fail-mode-agent");
    agent.spec.budget = Some(BudgetConfig {
        max_tokens_per_hour: None,
        max_cost_per_day: None,
        action: None,
        throttle_requests_per_minute: None,
        allowed_models: None,
        fail_mode: Some(FailMode::Closed),
    });

    let payload = build_ctrl_payload(&agent, FailMode::Open);
    assert_eq!(payload.fail_mode.as_deref(), Some("closed"));
    let env = proxy_env_of(&agent);
    assert!(env.iter().any(|var| {
        var.name == "HIVEPLANE_FAIL_MODE" && var.value.as_deref() == Some("closed")
    }));
}

#[test]
fn proxy_env_carries_pricing_json_when_set() {
    let agent = make_agent("priced-agent");
    let json = r#"{"m1":{"input_per_million":1.0,"output_per_million":2.0}}"#;
    let settings = ProxySettings {
        pricing_json: Some(json.to_string()),
        ..proxy_settings()
    };

    let dep =
        build_deployment(&agent, "default", 1, &settings, None).expect("deployment should build");
    let env = pod_spec(&dep).containers[1].env.clone().unwrap();
    assert!(
        env.iter().any(|var| {
            var.name == "HIVEPLANE_PRICING_JSON" && var.value.as_deref() == Some(json)
        })
    );

    let plain = proxy_env_of(&agent);
    assert!(plain.iter().all(|var| var.name != "HIVEPLANE_PRICING_JSON"));
}

#[test]
fn operator_default_fail_mode_reaches_ctrl_and_proxy() {
    let agent = make_agent("default-fail-mode-agent");
    let settings = ProxySettings {
        default_fail_mode: FailMode::Closed,
        ..proxy_settings()
    };

    let payload = build_ctrl_payload(&agent, settings.default_fail_mode);
    assert_eq!(payload.fail_mode.as_deref(), Some("closed"));
    let dep =
        build_deployment(&agent, "default", 1, &settings, None).expect("deployment should build");
    let env = pod_spec(&dep).containers[1].env.clone().unwrap();
    assert!(env.iter().any(|var| {
        var.name == "HIVEPLANE_FAIL_MODE" && var.value.as_deref() == Some("closed")
    }));
}

#[test]
fn build_deployment_injects_pod_name_downward_api_into_proxy_env() {
    let agent = make_agent("pod-name-agent");
    let env = proxy_env_of(&agent);

    let pod_name_env = env
        .iter()
        .find(|var| var.name == "HIVEPLANE_POD_NAME")
        .expect("proxy env should include HIVEPLANE_POD_NAME");
    assert!(pod_name_env.value.is_none());
    let field_ref = pod_name_env
        .value_from
        .as_ref()
        .and_then(|source| source.field_ref.as_ref())
        .expect("HIVEPLANE_POD_NAME should come from Downward API fieldRef");
    assert_eq!(field_ref.field_path, "metadata.name");
}

#[test]
fn build_proxy_env_trims_padded_model_base_url_and_omits_blank() {
    let mut padded = make_agent("padded-url");
    padded.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::OpenAI,
        name: "local-model".to_string(),
        secret_ref: None,
        base_url: Some("  http://host.docker.internal:8002  ".to_string()),
    });
    let env = build_proxy_env(&padded, "padded-url", "default", &proxy_settings(), None);
    assert!(env.iter().any(|var| {
        var.name == "OPENAI_BASE_URL"
            && var.value.as_deref() == Some("http://host.docker.internal:8002")
    }));

    let mut blank = make_agent("blank-url");
    blank.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::OpenAI,
        name: "local-model".to_string(),
        secret_ref: None,
        base_url: Some("   ".to_string()),
    });
    let env = build_proxy_env(&blank, "blank-url", "default", &proxy_settings(), None);
    assert!(env.iter().all(|var| var.name != "OPENAI_BASE_URL"));
}

#[test]
fn build_deployment_rejects_invalid_or_unsupported_model_base_url() {
    let mut invalid = make_agent("bad-url");
    invalid.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::OpenAI,
        name: "gpt-4o".to_string(),
        secret_ref: None,
        base_url: Some("ftp://api.example.com".to_string()),
    });
    let err = build_deployment(&invalid, "default", 1, &proxy_settings(), None)
        .expect_err("invalid baseUrl should fail deployment validation");
    assert!(matches!(err, Error::Validation(_)));
    assert!(format!("{err}").contains("spec.template.model.baseUrl"));

    let mut ollama = make_agent("ollama-url");
    ollama.spec.template.model = Some(ModelConfig {
        profile_ref: None,
        provider: Provider::Ollama,
        name: "llama3".to_string(),
        secret_ref: None,
        base_url: Some("http://localhost:11434".to_string()),
    });
    let err = build_deployment(&ollama, "default", 1, &proxy_settings(), None)
        .expect_err("ollama baseUrl should fail deployment validation");
    assert!(matches!(err, Error::Validation(_)));
    assert!(format!("{err}").contains("not supported for provider `ollama`"));
}

#[test]
fn build_deployment_injects_omp_proxy_url_into_agent() {
    let agent = make_agent("omp-agent");
    let dep = build_deployment(&agent, "default", 1, &proxy_settings(), None)
        .expect("deployment should build");
    let env = pod_spec(&dep).containers[0]
        .env
        .as_ref()
        .expect("agent env must be present");

    assert!(env.iter().any(|var| {
        var.name == "OMP_PROXY_URL" && var.value.as_deref() == Some("http://localhost:9099/omp")
    }));
}
