use crate::config::Config;

/// Supported upstream AI providers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Provider {
    OpenAI,
    Anthropic,
    Gemini,
    Ollama,
    /// An `omp auth-gateway`, spoken to over omp's pi-native transport.
    OmpGateway,
}

impl Provider {
    /// Return the base URL for the upstream provider API.
    ///
    /// Checks optional override fields in Config first (for testing and Azure OpenAI).
    /// Falls back to the hardcoded production URLs.
    pub fn upstream_base_url<'a>(&'a self, config: &'a Config) -> &'a str {
        match self {
            Provider::OpenAI => config
                .openai_base_url
                .as_deref()
                .unwrap_or("https://api.openai.com"),
            Provider::Anthropic => config
                .anthropic_base_url
                .as_deref()
                .unwrap_or("https://api.anthropic.com"),
            Provider::Gemini => config
                .gemini_base_url
                .as_deref()
                .unwrap_or("https://generativelanguage.googleapis.com"),
            Provider::Ollama => &config.ollama_base_url,
            // The route is mounted only when the URL is set, so the fallback is unreachable.
            Provider::OmpGateway => config.omp_gateway_base_url.as_deref().unwrap_or_default(),
        }
    }
}

/// Apply provider-specific authentication to a request builder.
pub fn apply_auth(
    builder: reqwest::RequestBuilder,
    provider: &Provider,
    config: &Config,
) -> reqwest::RequestBuilder {
    match provider {
        Provider::OpenAI => {
            if let Some(key) = &config.openai_api_key {
                builder.header("Authorization", format!("Bearer {}", key))
            } else {
                builder
            }
        }
        Provider::Anthropic => {
            if let Some(key) = &config.anthropic_api_key {
                builder.header("x-api-key", key.as_str())
            } else {
                builder
            }
        }
        Provider::Gemini => {
            if let Some(key) = &config.gemini_api_key {
                builder.query(&[("key", key.as_str())])
            } else {
                builder
            }
        }
        Provider::Ollama => builder,
        Provider::OmpGateway => {
            if let Some(key) = &config.omp_gateway_api_key {
                builder.header("Authorization", format!("Bearer {}", key))
            } else {
                builder
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_upstream_base_urls() {
        let config = Config::default();
        assert_eq!(
            Provider::OpenAI.upstream_base_url(&config),
            "https://api.openai.com"
        );
        assert_eq!(
            Provider::Anthropic.upstream_base_url(&config),
            "https://api.anthropic.com"
        );
        assert_eq!(
            Provider::Gemini.upstream_base_url(&config),
            "https://generativelanguage.googleapis.com"
        );
        assert_eq!(
            Provider::Ollama.upstream_base_url(&config),
            "http://localhost:11434"
        );
    }

    #[test]
    fn test_ollama_base_url_uses_config() {
        let config = Config {
            ollama_base_url: "http://custom-ollama:8080".to_string(),
            ..Config::default()
        };
        assert_eq!(
            Provider::Ollama.upstream_base_url(&config),
            "http://custom-ollama:8080"
        );
    }
}
