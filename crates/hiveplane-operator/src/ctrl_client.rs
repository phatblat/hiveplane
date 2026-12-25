use serde::{Deserialize, Serialize};

pub struct CtrlClient {
    pub base_url: String,
    http: reqwest::Client,
    shared_token: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AgentConfigPayload {
    pub budget: Option<BudgetPayload>,
    pub allowed_models: Option<Vec<String>>,
    pub safety_mode: Option<String>,
    pub fail_mode: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct BudgetPayload {
    pub max_tokens_per_hour: Option<u64>,
    pub max_cost_per_day: Option<f64>,
    /// `pause`, `alert`, or `throttle`: ctrl blocks traffic on `pause`, rate-limits on
    /// `throttle`, and never blocks on `alert`.
    pub action: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub throttle_requests_per_minute: Option<u32>,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentUsage {
    pub tokens_this_hour: u64,
    pub cost_microdollars_today: u64,
}

impl CtrlClient {
    pub fn new(base_url: String) -> Self {
        Self::with_shared_token(base_url, None)
    }

    pub fn with_shared_token(base_url: String, shared_token: Option<String>) -> Self {
        Self {
            base_url,
            http: reqwest::Client::new(),
            shared_token: shared_token.filter(|token| !token.is_empty()),
        }
    }

    pub fn shared_token(&self) -> Option<&str> {
        self.shared_token.as_deref()
    }

    pub async fn push_agent_config(
        &self,
        namespace: &str,
        agent_id: &str,
        payload: AgentConfigPayload,
    ) -> anyhow::Result<()> {
        let resp = self
            .build_agent_config_request(namespace, agent_id, payload)?
            .send()
            .await?;
        if resp.status().is_success() {
            tracing::debug!(namespace, agent_id, "ctrl_client: config pushed");
            Ok(())
        } else {
            anyhow::bail!(
                "ctrl_client: push failed for {}/{}: status {}",
                namespace,
                agent_id,
                resp.status()
            )
        }
    }

    pub async fn get_agent_usage(
        &self,
        namespace: &str,
        agent_id: &str,
    ) -> anyhow::Result<AgentUsage> {
        let resp = self
            .build_agent_usage_request(namespace, agent_id)?
            .send()
            .await?;
        if resp.status().is_success() {
            Ok(resp.json().await?)
        } else {
            anyhow::bail!(
                "ctrl_client: usage read failed for {}/{}: status {}",
                namespace,
                agent_id,
                resp.status()
            )
        }
    }

    fn build_agent_config_request(
        &self,
        namespace: &str,
        agent_id: &str,
        payload: AgentConfigPayload,
    ) -> anyhow::Result<reqwest::RequestBuilder> {
        let url = self.build_agent_url(namespace, agent_id, "config")?;
        let mut request = self.http.post(url).json(&payload);
        if let Some(token) = self.shared_token() {
            request = request.bearer_auth(token);
        }
        Ok(request)
    }

    fn build_agent_usage_request(
        &self,
        namespace: &str,
        agent_id: &str,
    ) -> anyhow::Result<reqwest::RequestBuilder> {
        let url = self.build_agent_url(namespace, agent_id, "usage")?;
        let mut request = self.http.get(url);
        if let Some(token) = self.shared_token() {
            request = request.bearer_auth(token);
        }
        Ok(request)
    }

    fn build_agent_url(
        &self,
        namespace: &str,
        agent_id: &str,
        leaf: &str,
    ) -> anyhow::Result<reqwest::Url> {
        validate_path_segment("namespace", namespace)?;
        validate_path_segment("agent_id", agent_id)?;
        let mut url = reqwest::Url::parse(&self.base_url)
            .map_err(|err| anyhow::anyhow!("ctrl_client: invalid base_url: {err}"))?;
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("ctrl_client: base_url cannot be a base"))?
            .pop_if_empty()
            .extend(["internal", "agents", namespace, agent_id, leaf]);
        Ok(url)
    }
}

fn validate_path_segment(label: &str, value: &str) -> anyhow::Result<()> {
    if value.is_empty()
        || value == "."
        || value == ".."
        || value.chars().any(|c| {
            c.is_whitespace() || c.is_control() || matches!(c, '/' | '\\' | '?' | '#' | '%')
        })
    {
        anyhow::bail!("ctrl_client: invalid {label}: {value:?}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::AUTHORIZATION;

    #[test]
    fn payload_serializes_budget_correctly() {
        let payload = AgentConfigPayload {
            budget: Some(BudgetPayload {
                max_tokens_per_hour: Some(100_000),
                max_cost_per_day: Some(5.0),
                action: Some("alert".into()),
                throttle_requests_per_minute: None,
            }),
            allowed_models: Some(vec!["gpt-4o".into()]),
            safety_mode: Some("monitor".into()),
            fail_mode: Some("open".into()),
        };
        let json = serde_json::to_string(&payload).unwrap();
        assert!(json.contains("max_tokens_per_hour"));
        assert!(json.contains("100000"));
        assert!(json.contains(r#""action":"alert""#));
        assert!(!json.contains("throttle_requests_per_minute"));

        let throttled = AgentConfigPayload {
            budget: Some(BudgetPayload {
                max_tokens_per_hour: Some(10_000),
                max_cost_per_day: None,
                action: Some("throttle".into()),
                throttle_requests_per_minute: Some(5),
            }),
            allowed_models: None,
            safety_mode: None,
            fail_mode: Some("open".into()),
        };
        let throttled_json = serde_json::to_string(&throttled).unwrap();
        assert!(throttled_json.contains(r#""action":"throttle""#));
        assert!(throttled_json.contains(r#""throttle_requests_per_minute":5"#));
    }

    #[test]
    fn payload_with_no_budget_serializes() {
        let payload = AgentConfigPayload {
            budget: None,
            allowed_models: None,
            safety_mode: None,
            fail_mode: Some("open".into()),
        };
        let json = serde_json::to_string(&payload).unwrap();
        assert!(json.contains("fail_mode"));
        assert!(json.contains("open"));
    }

    #[test]
    fn build_agent_config_request_adds_bearer_auth_when_token_is_present() {
        let client = CtrlClient::with_shared_token(
            "http://hiveplane-ctrl:8080".to_string(),
            Some("shared-token".to_string()),
        );

        let request = client
            .build_agent_config_request("team-a", "agent-a", empty_payload())
            .expect("request builder should build")
            .build()
            .expect("request should build");

        assert_eq!(request.method(), reqwest::Method::POST);
        assert_eq!(
            request.url().as_str(),
            "http://hiveplane-ctrl:8080/internal/agents/team-a/agent-a/config"
        );
        assert_eq!(
            request
                .headers()
                .get(AUTHORIZATION)
                .and_then(|h| h.to_str().ok()),
            Some("Bearer shared-token")
        );
    }

    #[test]
    fn build_agent_config_request_omits_bearer_auth_when_token_is_absent() {
        let client = CtrlClient::new("http://hiveplane-ctrl:8080".to_string());

        let request = client
            .build_agent_config_request("team-a", "agent-a", empty_payload())
            .expect("request builder should build")
            .build()
            .expect("request should build");

        assert!(!request.headers().contains_key(AUTHORIZATION));
    }

    #[test]
    fn build_agent_usage_request_adds_bearer_auth_when_token_is_present() {
        let client = CtrlClient::with_shared_token(
            "http://hiveplane-ctrl:8080".to_string(),
            Some("shared-token".to_string()),
        );

        let request = client
            .build_agent_usage_request("team-a", "agent-a")
            .expect("request builder should build")
            .build()
            .expect("request should build");

        assert_eq!(request.method(), reqwest::Method::GET);
        assert_eq!(
            request.url().as_str(),
            "http://hiveplane-ctrl:8080/internal/agents/team-a/agent-a/usage"
        );
        assert_eq!(
            request
                .headers()
                .get(AUTHORIZATION)
                .and_then(|h| h.to_str().ok()),
            Some("Bearer shared-token")
        );
    }

    #[test]
    fn build_agent_usage_request_omits_bearer_auth_when_token_is_absent() {
        let client = CtrlClient::new("http://hiveplane-ctrl:8080".to_string());

        let request = client
            .build_agent_usage_request("team-a", "agent-a")
            .expect("request builder should build")
            .build()
            .expect("request should build");

        assert!(!request.headers().contains_key(AUTHORIZATION));
    }

    #[test]
    fn request_builders_reject_blank_or_slash_containing_segments() {
        let client = CtrlClient::new("http://hiveplane-ctrl:8080".to_string());

        for (namespace, agent_id) in [
            ("", "agent-a"),
            ("   ", "agent-a"),
            (" team-a", "agent-a"),
            ("ns/a", "agent-a"),
            ("ns\\a", "agent-a"),
            ("ns?x=1", "agent-a"),
            ("ns#frag", "agent-a"),
            ("ns%2Fa", "agent-a"),
            (".", "agent-a"),
            ("..", "agent-a"),
            ("ns\n", "agent-a"),
            ("default", ""),
            ("default", "   "),
            ("default", "agent-a "),
            ("default", "agent/a"),
            ("default", "agent\\a"),
            ("default", "agent?x=1"),
            ("default", "agent#frag"),
            ("default", "agent%20a"),
            ("default", "."),
            ("default", ".."),
            ("default", "agent\ta"),
        ] {
            assert!(
                client
                    .build_agent_config_request(namespace, agent_id, empty_payload())
                    .is_err(),
                "config request should reject ({namespace:?}, {agent_id:?})"
            );
            assert!(
                client
                    .build_agent_usage_request(namespace, agent_id)
                    .is_err(),
                "usage request should reject ({namespace:?}, {agent_id:?})"
            );
        }
    }

    fn empty_payload() -> AgentConfigPayload {
        AgentConfigPayload {
            budget: None,
            allowed_models: None,
            safety_mode: None,
            fail_mode: None,
        }
    }
}
