use hiveplane_core::types::agent::{AgentSpec, ModelConfig, Provider};
use hiveplane_core::types::task::AgentTaskSpec;

/// Validate an `AgentSpec` and return all field-level errors.
pub fn validate_agent(spec: &AgentSpec) -> Vec<String> {
    let mut errors = Vec::new();

    if spec.template.image.trim().is_empty() {
        errors.push("spec.template.image: must not be empty".to_string());
    }

    if let Some(model) = &spec.template.model {
        if model.name.trim().is_empty() {
            errors.push("spec.template.model.name: must not be empty".to_string());
        }
        validate_model_base_url(model, &mut errors);
    }

    if let Some(history) = &spec.history_config
        && history.recovery_mode.is_some()
        && history.backend.is_none()
    {
        errors.push("spec.historyConfig.backend: required when recoveryMode is set".to_string());
    }
    if let Some(history) = &spec.history_config
        && history.recovery_mode == Some(hiveplane_core::types::agent::RecoveryMode::Resume)
        && history
            .root
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .is_none()
    {
        errors.push("spec.historyConfig.root: required when recoveryMode is resume".to_string());
    }

    if let Some(budget) = &spec.budget {
        if let Some(rpm) = budget.throttle_requests_per_minute
            && !(1..=hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE).contains(&rpm)
        {
            errors.push(format!(
                "spec.budget.throttleRequestsPerMinute: must be between 1 and {}",
                hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE
            ));
        }
        if let Some(models) = &budget.allowed_models {
            for (i, model) in models.iter().enumerate() {
                if model.trim().is_empty() {
                    errors.push(format!("spec.budget.allowedModels[{i}]: must not be empty"));
                    continue;
                }
                if model.trim() != model || model.chars().any(char::is_whitespace) {
                    errors.push(format!(
                        "spec.budget.allowedModels[{i}]: must not contain leading, trailing, or embedded whitespace"
                    ));
                    continue;
                }
                if model.chars().any(char::is_control) {
                    errors.push(format!(
                        "spec.budget.allowedModels[{i}]: must not contain control characters"
                    ));
                }
            }
        }
    }

    errors
}

fn validate_model_base_url(model: &ModelConfig, errors: &mut Vec<String>) {
    let Some(raw) = model.base_url.as_deref() else {
        if model.provider == Provider::Omp {
            errors.push(
                "spec.template.model.baseUrl: required for provider `omp` (the auth-gateway URL)"
                    .to_string(),
            );
        }
        return;
    };

    if crate::controllers::agent::provider_env_prefix(&model.provider).is_none() {
        errors.push(format!(
            "spec.template.model.baseUrl: not supported for provider `{}`",
            model.provider
        ));
        return;
    }

    if raw.trim().is_empty() {
        let message = if model.provider == Provider::Omp {
            "spec.template.model.baseUrl: required for provider `omp` (the auth-gateway URL)"
        } else {
            "spec.template.model.baseUrl: must not be empty"
        };
        errors.push(message.to_string());
        return;
    }

    if raw.trim() != raw || raw.chars().any(char::is_whitespace) {
        errors.push(
            "spec.template.model.baseUrl: must not contain leading, trailing, or embedded whitespace"
                .to_string(),
        );
        return;
    }

    if raw.chars().any(char::is_control) {
        errors.push("spec.template.model.baseUrl: must not contain control characters".to_string());
        return;
    }

    match reqwest::Url::parse(raw) {
        Err(_) => {
            errors.push(
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL".to_string(),
            );
        }
        Ok(url)
            if !matches!(url.scheme(), "http" | "https")
                || url.cannot_be_a_base()
                || url.host_str().is_none_or(str::is_empty) =>
        {
            errors.push(
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL with a host"
                    .to_string(),
            );
        }
        Ok(url) if url.query().is_some() || url.fragment().is_some() => {
            errors.push(
                "spec.template.model.baseUrl: must not include a query string or fragment"
                    .to_string(),
            );
        }
        Ok(_) => {}
    }
}

/// Validate an `AgentTaskSpec` and return all field-level errors.
pub fn validate_agent_task(spec: &AgentTaskSpec) -> Vec<String> {
    let mut errors = Vec::new();

    if spec.agent_ref.trim().is_empty() {
        errors.push("spec.agentRef: must not be empty".to_string());
    }
    if spec.input.prompt.trim().is_empty() {
        errors.push("spec.input.prompt: must not be empty".to_string());
    }
    if let Some(timeout) = &spec.timeout
        && crate::controllers::task::parse_duration(timeout).is_none()
    {
        errors.push(format!(
            "spec.timeout: `{timeout}` must be a positive whole number followed by s, m, h or d (for example 10m)"
        ));
    }
    if let Some(timeout) = spec.approval.as_ref().and_then(|p| p.timeout.as_deref())
        && crate::controllers::task::parse_duration(timeout).is_none()
    {
        errors.push(format!(
            "spec.approval.timeout: `{timeout}` must be a positive whole number followed by s, m, h or d (for example 10m)"
        ));
    }
    errors
}

#[cfg(test)]
mod tests {
    use super::*;
    use hiveplane_core::types::agent::{
        AgentRuntime, AgentSpec, AgentTemplateSpec, BudgetConfig, HistoryConfig, ModelConfig,
        Provider, RecoveryMode,
    };
    use hiveplane_core::types::task::{AgentTaskSpec, ApprovalPolicy, TaskInput};

    fn minimal_agent_spec(image: &str) -> AgentSpec {
        AgentSpec {
            template: AgentTemplateSpec {
                image: image.to_string(),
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
        }
    }

    fn minimal_task_spec(agent_ref: &str, prompt: &str) -> AgentTaskSpec {
        AgentTaskSpec {
            agent_ref: agent_ref.to_string(),
            input: TaskInput {
                prompt: prompt.to_string(),
                config_map_ref: None,
            },
            timeout: None,
            retries: None,
            approval: None,
        }
    }

    #[test]
    fn valid_agent_passes() {
        let spec = minimal_agent_spec("my-image:v1");
        assert!(validate_agent(&spec).is_empty());
    }

    #[test]
    fn empty_image_fails() {
        let spec = minimal_agent_spec("  ");
        let errors = validate_agent(&spec);
        assert!(errors.iter().any(|e| e.contains("image")));
    }

    #[test]
    fn empty_model_name_fails() {
        let mut spec = minimal_agent_spec("img:v1");
        spec.template.model = Some(ModelConfig {
            profile_ref: None,
            provider: Provider::OpenAI,
            name: "".to_string(),
            secret_ref: None,
            base_url: None,
        });
        let errors = validate_agent(&spec);
        assert!(errors.iter().any(|e| e.contains("model.name")));
    }

    #[test]
    fn omp_provider_without_base_url_fails() {
        let mut spec = minimal_agent_spec("img:v1");
        spec.template.model = Some(ModelConfig {
            profile_ref: None,
            provider: Provider::Omp,
            name: "anthropic/claude-sonnet-5".to_string(),
            secret_ref: Some("omp-gateway-token".to_string()),
            base_url: None,
        });
        let errors = validate_agent(&spec);
        assert!(errors.iter().any(|e| e.contains("model.baseUrl")));
    }

    #[test]
    fn omp_provider_accepts_any_allowed_model() {
        let mut spec = minimal_agent_spec("img:v1");
        spec.template.model = Some(ModelConfig {
            profile_ref: None,
            provider: Provider::Omp,
            name: "anthropic/claude-sonnet-5".to_string(),
            secret_ref: Some("omp-gateway-token".to_string()),
            base_url: Some("http://host.docker.internal:4000".to_string()),
        });
        spec.budget = Some(BudgetConfig {
            max_tokens_per_hour: None,
            max_cost_per_day: None,
            action: None,
            throttle_requests_per_minute: None,
            allowed_models: Some(vec!["anthropic/claude-sonnet-5".to_string()]),
            fail_mode: None,
        });
        assert!(validate_agent(&spec).is_empty());
    }

    #[test]
    fn recovery_mode_without_backend_fails() {
        let mut spec = minimal_agent_spec("img:v1");
        spec.history_config = Some(HistoryConfig {
            ttl: "7d".to_string(),
            backend: None,
            root: None,
            credentials_secret: None,
            recovery_mode: Some(RecoveryMode::Resume),
        });
        let errors = validate_agent(&spec);
        assert!(errors.iter().any(|e| e.contains("backend")));
    }

    #[test]
    fn empty_allowed_model_entry_fails() {
        let mut spec = minimal_agent_spec("img:v1");
        spec.budget = Some(BudgetConfig {
            max_tokens_per_hour: None,
            max_cost_per_day: None,
            action: None,
            throttle_requests_per_minute: None,
            allowed_models: Some(vec!["gpt-4o".to_string(), "".to_string()]),
            fail_mode: None,
        });
        let errors = validate_agent(&spec);
        assert!(errors.iter().any(|e| e.contains("allowedModels")));
    }

    #[test]
    fn resume_without_history_root_fails() {
        let mut spec = minimal_agent_spec("img:v1");
        spec.history_config = Some(HistoryConfig {
            ttl: "7d".to_string(),
            backend: Some(hiveplane_core::types::agent::HistoryBackend::Local),
            root: None,
            credentials_secret: None,
            recovery_mode: Some(RecoveryMode::Resume),
        });
        let errors = validate_agent(&spec);
        assert!(errors.iter().any(|e| e.contains("historyConfig.root")));
    }

    #[test]
    fn whitespace_in_allowed_models_fails() {
        let mut spec = minimal_agent_spec("img:v1");
        spec.budget = Some(BudgetConfig {
            max_tokens_per_hour: None,
            max_cost_per_day: None,
            action: None,
            throttle_requests_per_minute: None,
            allowed_models: Some(vec![" gpt-4o".to_string()]),
            fail_mode: None,
        });
        let errors = validate_agent(&spec);
        assert!(errors.iter().any(|e| e.contains("whitespace")));
    }

    #[test]
    fn current_model_names_accepted_for_all_providers() {
        let cases = [
            (Provider::OpenAI, "gpt-5", None),
            (Provider::Anthropic, "claude-sonnet-4-6", None),
            (Provider::Google, "gemini-2.5-pro", None),
            (Provider::Ollama, "llama3.3:70b", None),
            (
                Provider::Omp,
                "anthropic/claude-sonnet-5",
                Some("http://host.docker.internal:4000"),
            ),
            (Provider::Custom("vllm".into()), "my-org/custom-model", None),
        ];

        for (provider, model_name, base_url) in cases {
            let mut spec = minimal_agent_spec("img:v1");
            spec.template.model = Some(ModelConfig {
                profile_ref: None,
                provider: provider.clone(),
                name: model_name.to_string(),
                secret_ref: None,
                base_url: base_url.map(str::to_string),
            });
            spec.budget = Some(BudgetConfig {
                max_tokens_per_hour: None,
                max_cost_per_day: None,
                action: None,
                throttle_requests_per_minute: None,
                allowed_models: Some(vec![model_name.to_string()]),
                fail_mode: None,
            });
            let errors = validate_agent(&spec);
            assert!(
                errors.is_empty(),
                "expected `{model_name}` to be accepted for provider `{provider}`, got: {errors:?}"
            );
        }
    }

    #[test]
    fn control_characters_in_allowed_models_fail() {
        for bad_model in ["gpt-5\x00", "gpt-5\x1b"] {
            let mut spec = minimal_agent_spec("img:v1");
            spec.budget = Some(BudgetConfig {
                max_tokens_per_hour: None,
                max_cost_per_day: None,
                action: None,
                throttle_requests_per_minute: None,
                allowed_models: Some(vec![bad_model.to_string()]),
                fail_mode: None,
            });
            let errors = validate_agent(&spec);
            assert!(
                errors
                    .iter()
                    .any(|e| e
                        == "spec.budget.allowedModels[0]: must not contain control characters"),
                "expected control character error for `{bad_model:?}`, got: {errors:?}"
            );
        }
    }

    #[test]
    fn valid_model_base_urls_pass_for_supported_providers() {
        let providers = [
            Provider::OpenAI,
            Provider::Anthropic,
            Provider::Google,
            Provider::Omp,
        ];
        let urls = [
            "http://host.docker.internal:4000",
            "https://api.example.com/v1",
        ];

        for provider in providers {
            for url in urls {
                let mut spec = minimal_agent_spec("img:v1");
                spec.template.model = Some(ModelConfig {
                    profile_ref: None,
                    provider: provider.clone(),
                    name: "test-model".to_string(),
                    secret_ref: None,
                    base_url: Some(url.to_string()),
                });
                let errors = validate_agent(&spec);
                assert!(
                    errors.is_empty(),
                    "expected `{url}` to pass for `{provider}`, got: {errors:?}"
                );
            }
        }
    }

    #[test]
    fn blank_model_base_url_fails() {
        for blank in ["", "   "] {
            let mut openai = minimal_agent_spec("img:v1");
            openai.template.model = Some(ModelConfig {
                profile_ref: None,
                provider: Provider::OpenAI,
                name: "gpt-4o".to_string(),
                secret_ref: None,
                base_url: Some(blank.to_string()),
            });
            let errors = validate_agent(&openai);
            assert_eq!(
                errors,
                vec!["spec.template.model.baseUrl: must not be empty"]
            );

            let mut omp = minimal_agent_spec("img:v1");
            omp.template.model = Some(ModelConfig {
                profile_ref: None,
                provider: Provider::Omp,
                name: "anthropic/claude-sonnet-5".to_string(),
                secret_ref: None,
                base_url: Some(blank.to_string()),
            });
            let errors = validate_agent(&omp);
            assert_eq!(
                errors,
                vec![
                    "spec.template.model.baseUrl: required for provider `omp` (the auth-gateway URL)"
                ]
            );
        }
    }

    #[test]
    fn whitespace_in_model_base_url_fails() {
        for bad_url in [
            " https://api.example.com",
            "https://api.example.com ",
            "https://api.example.com /v1",
            "https://api.example.com\n",
        ] {
            let mut spec = minimal_agent_spec("img:v1");
            spec.template.model = Some(ModelConfig {
                profile_ref: None,
                provider: Provider::OpenAI,
                name: "gpt-4o".to_string(),
                secret_ref: None,
                base_url: Some(bad_url.to_string()),
            });
            let errors = validate_agent(&spec);
            assert_eq!(
                errors,
                vec![
                    "spec.template.model.baseUrl: must not contain leading, trailing, or embedded whitespace"
                ],
                "unexpected errors for `{bad_url:?}`"
            );
        }
    }

    #[test]
    fn control_characters_in_model_base_url_fails() {
        for bad_url in ["https://api.example.com\x00", "https://api.example.com\x1b"] {
            let mut spec = minimal_agent_spec("img:v1");
            spec.template.model = Some(ModelConfig {
                profile_ref: None,
                provider: Provider::OpenAI,
                name: "gpt-4o".to_string(),
                secret_ref: None,
                base_url: Some(bad_url.to_string()),
            });
            let errors = validate_agent(&spec);
            assert_eq!(
                errors,
                vec!["spec.template.model.baseUrl: must not contain control characters"],
                "unexpected errors for `{bad_url:?}`"
            );
        }
    }

    #[test]
    fn invalid_scheme_or_unparseable_model_base_url_fails() {
        for (bad_url, expected) in [
            (
                "ftp://api.example.com",
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL with a host",
            ),
            (
                "file:///etc/passwd",
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL with a host",
            ),
            (
                "javascript:alert(1)",
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL with a host",
            ),
            (
                "api.example.com",
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL",
            ),
            (
                "http://[invalid",
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL",
            ),
            (
                "https://",
                "spec.template.model.baseUrl: must be a valid http:// or https:// URL",
            ),
            (
                "https://api.example.com/v1?api-version=2024",
                "spec.template.model.baseUrl: must not include a query string or fragment",
            ),
            (
                "https://api.example.com/v1#frag",
                "spec.template.model.baseUrl: must not include a query string or fragment",
            ),
        ] {
            let mut spec = minimal_agent_spec("img:v1");
            spec.template.model = Some(ModelConfig {
                profile_ref: None,
                provider: Provider::Anthropic,
                name: "claude-sonnet-4-6".to_string(),
                secret_ref: None,
                base_url: Some(bad_url.to_string()),
            });
            let errors = validate_agent(&spec);
            assert_eq!(
                errors,
                vec![expected],
                "unexpected errors for `{bad_url:?}`"
            );
        }
    }

    #[test]
    fn model_base_url_rejected_for_unsupported_providers() {
        for (provider, expected) in [
            (
                Provider::Ollama,
                "spec.template.model.baseUrl: not supported for provider `ollama`",
            ),
            (
                Provider::Custom("vllm".into()),
                "spec.template.model.baseUrl: not supported for provider `vllm`",
            ),
        ] {
            let mut spec = minimal_agent_spec("img:v1");
            spec.template.model = Some(ModelConfig {
                profile_ref: None,
                provider,
                name: "llama3".to_string(),
                secret_ref: None,
                base_url: Some("http://localhost:11434".to_string()),
            });
            let errors = validate_agent(&spec);
            assert_eq!(errors, vec![expected]);
        }
    }

    #[test]
    fn valid_task_passes() {
        let spec = minimal_task_spec("my-agent", "do something");
        assert!(validate_agent_task(&spec).is_empty());
    }

    #[test]
    fn empty_agent_ref_fails() {
        let spec = minimal_task_spec("", "prompt");
        let errors = validate_agent_task(&spec);
        assert!(errors.iter().any(|e| e.contains("agentRef")));
    }

    #[test]
    fn empty_prompt_fails() {
        let spec = minimal_task_spec("agent", "");
        let errors = validate_agent_task(&spec);
        assert!(errors.iter().any(|e| e.contains("prompt")));
    }

    #[test]
    fn unparseable_timeout_fails() {
        let mut spec = minimal_task_spec("agent", "prompt");
        spec.timeout = Some("10min".to_string());
        let errors = validate_agent_task(&spec);
        assert_eq!(errors.len(), 1);
        assert!(errors[0].starts_with("spec.timeout:"));
    }

    #[test]
    fn parseable_timeout_passes() {
        let mut spec = minimal_task_spec("agent", "prompt");
        spec.timeout = Some("20s".to_string());
        spec.approval = Some(ApprovalPolicy {
            required: true,
            approvers: vec![],
            timeout: Some("1h".to_string()),
        });
        assert!(validate_agent_task(&spec).is_empty());
    }

    #[test]
    fn zero_and_overflowing_timeouts_fail_for_task_and_approval() {
        for bad in [
            "0s",
            "0m",
            "0h",
            "0d",
            "999999999999999999d",
            "999999999999999999h",
            "999999999999999999m",
        ] {
            let mut task_spec = minimal_task_spec("agent", "prompt");
            task_spec.timeout = Some(bad.to_string());
            let task_errors = validate_agent_task(&task_spec);
            assert_eq!(task_errors.len(), 1, "expected 1 error for `{bad}`");
            assert!(task_errors[0].starts_with("spec.timeout:"));
            assert!(task_errors[0].contains("positive whole number"));

            let mut approval_spec = minimal_task_spec("agent", "prompt");
            approval_spec.approval = Some(ApprovalPolicy {
                required: true,
                approvers: vec![],
                timeout: Some(bad.to_string()),
            });
            let approval_errors = validate_agent_task(&approval_spec);
            assert_eq!(approval_errors.len(), 1, "expected 1 error for `{bad}`");
            assert!(approval_errors[0].starts_with("spec.approval.timeout:"));
            assert!(approval_errors[0].contains("positive whole number"));
        }
    }

    #[test]
    fn throttle_requests_per_minute_bounds_are_enforced() {
        for invalid_rpm in [
            0,
            hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE + 1,
        ] {
            let mut invalid_spec = minimal_agent_spec("img:v1");
            invalid_spec.budget = Some(BudgetConfig {
                max_tokens_per_hour: Some(1_000),
                max_cost_per_day: None,
                action: Some(hiveplane_core::types::agent::BudgetAction::Throttle),
                throttle_requests_per_minute: Some(invalid_rpm),
                allowed_models: None,
                fail_mode: None,
            });
            assert_eq!(
                validate_agent(&invalid_spec),
                vec![format!(
                    "spec.budget.throttleRequestsPerMinute: must be between 1 and {}",
                    hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE
                )],
                "expected throttle_requests_per_minute={invalid_rpm} to fail"
            );
        }

        for valid_rpm in [
            Some(1),
            Some(5),
            Some(hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE),
            None,
        ] {
            let mut valid_spec = minimal_agent_spec("img:v1");
            valid_spec.budget = Some(BudgetConfig {
                max_tokens_per_hour: Some(1_000),
                max_cost_per_day: None,
                action: Some(hiveplane_core::types::agent::BudgetAction::Throttle),
                throttle_requests_per_minute: valid_rpm,
                allowed_models: None,
                fail_mode: None,
            });
            assert!(
                validate_agent(&valid_spec).is_empty(),
                "expected throttle_requests_per_minute={valid_rpm:?} to pass"
            );
        }
    }
}
