use std::env;

const DEFAULT_OLLAMA_HOST: &str = "localhost";
const DEFAULT_OLLAMA_PORT: &str = "11434";
const DEFAULT_OLLAMA_BASE_URL: &str = "http://localhost:11434";
const DEFAULT_WORKLOAD_TOKEN_PATH: &str = "/var/run/secrets/hiveplane/workload-identity/token";

fn build_ollama_base_url(ollama_host: &str, ollama_port: &str) -> String {
    let candidate = format!("http://{}:{}", ollama_host, ollama_port);
    if reqwest::Url::parse(&candidate).is_ok() {
        candidate
    } else {
        tracing::warn!(
            ollama_host = ollama_host,
            ollama_port = ollama_port,
            computed_ollama_base_url = candidate.as_str(),
            fallback_ollama_base_url = DEFAULT_OLLAMA_BASE_URL,
            "invalid Ollama base URL from OLLAMA_HOST/OLLAMA_PORT; using fallback"
        );
        DEFAULT_OLLAMA_BASE_URL.to_string()
    }
}

/// Runtime configuration loaded from environment variables.
#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub openai_api_key: Option<String>,
    pub anthropic_api_key: Option<String>,
    pub gemini_api_key: Option<String>,
    pub ollama_base_url: String,
    /// Optional override for the OpenAI upstream base URL (used in tests / Azure OpenAI).
    pub openai_base_url: Option<String>,
    /// Optional override for the Anthropic upstream base URL (used in tests).
    pub anthropic_base_url: Option<String>,
    /// Optional override for the Gemini upstream base URL (used in tests).
    pub gemini_base_url: Option<String>,
    /// Client token for an `omp auth-gateway` (OMP_GATEWAY_API_KEY env var).
    pub omp_gateway_api_key: Option<String>,
    /// Base URL of an `omp auth-gateway` (OMP_GATEWAY_BASE_URL env var). The `/omp`
    /// route exists only when this is set.
    pub omp_gateway_base_url: Option<String>,
    /// Agent name this proxy sidecar belongs to (from HIVEPLANE_AGENT_NAME env var).
    pub agent_name: Option<String>,
    /// Kubernetes namespace for the agent (from HIVEPLANE_NAMESPACE env var).
    pub namespace: Option<String>,
    /// Current pod name / hostname (from HOSTNAME env var when running in Kubernetes).
    pub hostname: Option<String>,
    /// Current pod name for ctrl stream identity (from HIVEPLANE_POD_NAME, falling back to HOSTNAME).
    pub pod_name: Option<String>,
    /// AgentTask name this proxy is serving (from HIVEPLANE_TASK_NAME env var).
    pub task_name: Option<String>,
    /// Current task attempt number (from HIVEPLANE_TASK_ATTEMPT env var, default 1).
    pub task_attempt: u32,
    /// hiveplane-ctrl gRPC address (HIVEPLANE_CTRL_ADDRESS env var).
    pub ctrl_address: Option<String>,
    /// Shared bearer token for hiveplane-ctrl gRPC auth (HIVEPLANE_CTRL_SHARED_TOKEN env var).
    pub ctrl_shared_token: Option<String>,
    /// File holding the projected workload identity token forwarded to hiveplane-ctrl
    /// (HIVEPLANE_WORKLOAD_TOKEN_PATH env var). Read on every connection attempt.
    pub ctrl_workload_token_path: String,
    /// Fail mode: "open" (default) or "closed" (HIVEPLANE_FAIL_MODE env var).
    pub fail_mode: String,
}

impl Config {
    /// Load configuration from environment variables with sensible defaults.
    pub fn from_env() -> Self {
        Self::from_lookup(|key| env::var(key).ok())
    }

    fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let port: u16 = lookup("PORT").and_then(|v| v.parse().ok()).unwrap_or(9099);

        let ollama_host = lookup("OLLAMA_HOST").unwrap_or_else(|| DEFAULT_OLLAMA_HOST.to_string());
        let ollama_port = lookup("OLLAMA_PORT").unwrap_or_else(|| DEFAULT_OLLAMA_PORT.to_string());
        let ollama_base_url = build_ollama_base_url(&ollama_host, &ollama_port);
        let workload_token_path = lookup("HIVEPLANE_WORKLOAD_TOKEN_PATH")
            .unwrap_or_else(|| DEFAULT_WORKLOAD_TOKEN_PATH.to_string());
        let non_blank = |key: &str| {
            lookup(key)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let pod_name = non_blank("HIVEPLANE_POD_NAME").or_else(|| non_blank("HOSTNAME"));

        Self {
            port,
            openai_api_key: lookup("OPENAI_API_KEY"),
            anthropic_api_key: lookup("ANTHROPIC_API_KEY"),
            gemini_api_key: lookup("GEMINI_API_KEY"),
            ollama_base_url,
            openai_base_url: lookup("OPENAI_BASE_URL"),
            anthropic_base_url: lookup("ANTHROPIC_BASE_URL"),
            gemini_base_url: lookup("GEMINI_BASE_URL"),
            omp_gateway_api_key: lookup("OMP_GATEWAY_API_KEY"),
            omp_gateway_base_url: lookup("OMP_GATEWAY_BASE_URL"),
            agent_name: lookup("HIVEPLANE_AGENT_NAME"),
            namespace: lookup("HIVEPLANE_NAMESPACE"),
            hostname: lookup("HOSTNAME"),
            pod_name,
            task_name: lookup("HIVEPLANE_TASK_NAME"),
            task_attempt: lookup("HIVEPLANE_TASK_ATTEMPT")
                .and_then(|v| v.parse().ok())
                .unwrap_or(1),
            ctrl_address: lookup("HIVEPLANE_CTRL_ADDRESS"),
            ctrl_shared_token: lookup("HIVEPLANE_CTRL_SHARED_TOKEN"),
            ctrl_workload_token_path: workload_token_path,
            fail_mode: lookup("HIVEPLANE_FAIL_MODE").unwrap_or_else(|| "open".into()),
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            port: 9099,
            openai_api_key: None,
            anthropic_api_key: None,
            gemini_api_key: None,
            ollama_base_url: DEFAULT_OLLAMA_BASE_URL.to_string(),
            openai_base_url: None,
            anthropic_base_url: None,
            gemini_base_url: None,
            omp_gateway_api_key: None,
            omp_gateway_base_url: None,
            agent_name: None,
            namespace: None,
            hostname: None,
            pod_name: None,
            task_name: None,
            task_attempt: 1,
            ctrl_address: None,
            ctrl_shared_token: None,
            ctrl_workload_token_path: DEFAULT_WORKLOAD_TOKEN_PATH.to_string(),
            fail_mode: "open".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Config, DEFAULT_OLLAMA_BASE_URL, DEFAULT_WORKLOAD_TOKEN_PATH, build_ollama_base_url,
    };

    #[test]
    fn build_ollama_base_url_accepts_valid_host_and_port() {
        let url = build_ollama_base_url("ollama.local", "11434");
        assert_eq!(url, "http://ollama.local:11434");
    }

    #[test]
    fn build_ollama_base_url_falls_back_for_invalid_host() {
        let url = build_ollama_base_url("", "11434");
        assert_eq!(url, DEFAULT_OLLAMA_BASE_URL);
    }

    #[test]
    fn build_ollama_base_url_falls_back_for_invalid_port() {
        let url = build_ollama_base_url("localhost", "not-a-port");
        assert_eq!(url, DEFAULT_OLLAMA_BASE_URL);
    }

    #[test]
    fn from_lookup_reads_ctrl_shared_token() {
        let config = Config::from_lookup(|key| match key {
            "HIVEPLANE_CTRL_SHARED_TOKEN" => Some("shared-token".to_string()),
            _ => None,
        });

        assert_eq!(config.ctrl_shared_token.as_deref(), Some("shared-token"));
    }

    #[test]
    fn from_lookup_uses_configured_workload_token_path() {
        let config = Config::from_lookup(|key| match key {
            "HIVEPLANE_WORKLOAD_TOKEN_PATH" => Some("/projected/workload-token".to_string()),
            _ => None,
        });

        assert_eq!(config.ctrl_workload_token_path, "/projected/workload-token");
    }

    #[test]
    fn from_lookup_defaults_workload_token_path() {
        let config = Config::from_lookup(|_| None);

        assert_eq!(config.ctrl_workload_token_path, DEFAULT_WORKLOAD_TOKEN_PATH);
    }

    #[test]
    fn from_lookup_prefers_hiveplane_pod_name_over_hostname() {
        let config = Config::from_lookup(|key| match key {
            "HIVEPLANE_POD_NAME" => Some("agent-pod-abc".to_string()),
            "HOSTNAME" => Some("custom-host".to_string()),
            _ => None,
        });

        assert_eq!(config.pod_name.as_deref(), Some("agent-pod-abc"));
    }

    #[test]
    fn from_lookup_falls_back_to_hostname_when_pod_name_is_blank() {
        let config = Config::from_lookup(|key| match key {
            "HIVEPLANE_POD_NAME" => Some("   ".to_string()),
            "HOSTNAME" => Some("fallback-host".to_string()),
            _ => None,
        });

        assert_eq!(config.pod_name.as_deref(), Some("fallback-host"));
    }

    #[test]
    fn from_lookup_returns_none_when_pod_name_and_hostname_are_absent() {
        let config = Config::from_lookup(|_| None);

        assert_eq!(config.pod_name, None);
    }
}
