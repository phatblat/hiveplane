use std::{env, fs, io};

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
    /// AgentTask name this proxy is serving (from HIVEPLANE_TASK_NAME env var).
    pub task_name: Option<String>,
    /// Current task attempt number (from HIVEPLANE_TASK_ATTEMPT env var, default 1).
    pub task_attempt: u32,
    /// hiveplane-ctrl gRPC address (HIVEPLANE_CTRL_ADDRESS env var).
    pub ctrl_address: Option<String>,
    /// Shared bearer token for hiveplane-ctrl gRPC auth (HIVEPLANE_CTRL_SHARED_TOKEN env var).
    pub ctrl_shared_token: Option<String>,
    /// Projected workload identity token forwarded to hiveplane-ctrl, when available.
    pub ctrl_workload_token: Option<String>,
    /// Fail mode: "open" (default) or "closed" (HIVEPLANE_FAIL_MODE env var).
    pub fail_mode: String,
}

impl Config {
    /// Load configuration from environment variables with sensible defaults.
    pub fn from_env() -> Self {
        Self::from_lookup_and_read(|key| env::var(key).ok(), |path| fs::read_to_string(path))
    }

    #[cfg(test)]
    fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        Self::from_lookup_and_read(lookup, |path| fs::read_to_string(path))
    }

    fn from_lookup_and_read<F, R>(lookup: F, read_to_string: R) -> Self
    where
        F: Fn(&str) -> Option<String>,
        R: Fn(&str) -> io::Result<String>,
    {
        let port: u16 = lookup("PORT").and_then(|v| v.parse().ok()).unwrap_or(9099);

        let ollama_host = lookup("OLLAMA_HOST").unwrap_or_else(|| DEFAULT_OLLAMA_HOST.to_string());
        let ollama_port = lookup("OLLAMA_PORT").unwrap_or_else(|| DEFAULT_OLLAMA_PORT.to_string());
        let ollama_base_url = build_ollama_base_url(&ollama_host, &ollama_port);
        let workload_token_path = lookup("HIVEPLANE_WORKLOAD_TOKEN_PATH")
            .unwrap_or_else(|| DEFAULT_WORKLOAD_TOKEN_PATH.to_string());
        let ctrl_workload_token = read_to_string(&workload_token_path)
            .ok()
            .map(|token| token.trim().to_string())
            .filter(|token| !token.is_empty());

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
            task_name: lookup("HIVEPLANE_TASK_NAME"),
            task_attempt: lookup("HIVEPLANE_TASK_ATTEMPT")
                .and_then(|v| v.parse().ok())
                .unwrap_or(1),
            ctrl_address: lookup("HIVEPLANE_CTRL_ADDRESS"),
            ctrl_shared_token: lookup("HIVEPLANE_CTRL_SHARED_TOKEN"),
            ctrl_workload_token,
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
            task_name: None,
            task_attempt: 1,
            ctrl_address: None,
            ctrl_shared_token: None,
            ctrl_workload_token: None,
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
    fn from_lookup_reads_workload_token_from_configured_path() {
        let config = Config::from_lookup_and_read(
            |key| match key {
                "HIVEPLANE_WORKLOAD_TOKEN_PATH" => Some("/projected/workload-token".to_string()),
                _ => None,
            },
            |path| {
                assert_eq!(path, "/projected/workload-token");
                Ok("projected-token\n".to_string())
            },
        );

        assert_eq!(
            config.ctrl_workload_token.as_deref(),
            Some("projected-token")
        );
    }

    #[test]
    fn from_lookup_keeps_workload_token_absent_when_file_is_missing() {
        let config = Config::from_lookup_and_read(
            |_| None,
            |path| {
                assert_eq!(path, DEFAULT_WORKLOAD_TOKEN_PATH);
                Err(std::io::Error::new(std::io::ErrorKind::NotFound, "missing"))
            },
        );

        assert_eq!(config.ctrl_workload_token, None);
    }
}
