use hiveplane_core::types::agent::AgentSpec;
use hiveplane_core::types::task::AgentTaskSpec;

/// Validate an `AgentSpec` and return all field-level errors.
pub fn validate_agent(spec: &AgentSpec) -> Vec<String> {
    let mut errors = Vec::new();

    if spec.template.image.trim().is_empty() {
        errors.push("spec.template.image: must not be empty".to_string());
    }

    if let Some(model) = &spec.template.model
        && model.name.trim().is_empty()
    {
        errors.push("spec.template.model.name: must not be empty".to_string());
    }

    if let Some(model) = &spec.template.model
        && model.provider == hiveplane_core::types::agent::Provider::Omp
        && model
            .base_url
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .is_none()
    {
        errors.push(
            "spec.template.model.baseUrl: required for provider `omp` (the auth-gateway URL)"
                .to_string(),
        );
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

    if let Some(budget) = &spec.budget
        && let Some(models) = &budget.allowed_models
    {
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

    errors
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
            "spec.timeout: `{timeout}` must be a whole number followed by s, m, h or d (for example 10m)"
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
    use hiveplane_core::types::task::{AgentTaskSpec, TaskInput};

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
        assert!(validate_agent_task(&spec).is_empty());
    }
}
