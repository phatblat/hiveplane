use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};

use crate::agent_store::{AgentConfig, AgentStore};
use crate::auth::SharedToken;
use crate::budget::{BudgetLedger, usd_to_microdollars};

#[derive(Clone)]
pub struct HttpState {
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    shared_token: Option<SharedToken>,
}

#[derive(Debug, Deserialize)]
pub struct AgentConfigRequest {
    pub budget: Option<BudgetRequest>,
    pub allowed_models: Option<Vec<String>>,
    pub safety_mode: Option<String>,
    pub fail_mode: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct BudgetRequest {
    pub max_tokens_per_hour: Option<u64>,
    pub max_cost_per_day: Option<f64>,
    pub action: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AgentUsageResponse {
    tokens_this_hour: u64,
    cost_microdollars_today: u64,
}

pub fn router(store: Arc<AgentStore>) -> Router {
    router_with_auth_and_ledger(store, BudgetLedger::new(), None)
}

pub fn router_with_auth(store: Arc<AgentStore>, shared_token: Option<SharedToken>) -> Router {
    router_with_auth_and_ledger(store, BudgetLedger::new(), shared_token)
}

pub fn router_with_auth_and_ledger(
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    shared_token: Option<SharedToken>,
) -> Router {
    Router::new()
        .route("/internal/agents/{agent_id}/config", post(put_agent_config))
        .route("/internal/agents/{agent_id}/usage", get(get_agent_usage))
        .with_state(HttpState {
            store,
            ledger,
            shared_token,
        })
}

async fn put_agent_config(
    State(state): State<HttpState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    if let Some(shared_token) = &state.shared_token {
        if !shared_token.validate_http_headers(&headers) {
            tracing::warn!(agent_id = %agent_id, "ctrl: rejected unauthenticated config update");
            return StatusCode::UNAUTHORIZED;
        }
    }

    let body = match serde_json::from_slice::<AgentConfigRequest>(&body) {
        Ok(body) => body,
        Err(_) => return StatusCode::BAD_REQUEST,
    };

    let config = AgentConfig {
        max_tokens_per_hour: body.budget.as_ref().and_then(|b| b.max_tokens_per_hour),
        max_cost_per_day_microdollars: body
            .budget
            .as_ref()
            .and_then(|b| b.max_cost_per_day)
            .map(usd_to_microdollars),
        allowed_models: body.allowed_models.unwrap_or_default(),
        safety_mode: body.safety_mode.unwrap_or_else(|| "monitor".into()),
        fail_mode: body.fail_mode.unwrap_or_else(|| "open".into()),
        budget_blocks: body.budget.as_ref().and_then(|b| b.action.as_deref()) != Some("alert"),
    };
    state.store.upsert(&agent_id, config).await;
    tracing::info!(agent_id = %agent_id, "ctrl: agent config updated");
    StatusCode::OK
}

async fn get_agent_usage(
    State(state): State<HttpState>,
    Path(agent_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<AgentUsageResponse>, StatusCode> {
    if let Some(shared_token) = &state.shared_token {
        if !shared_token.validate_http_headers(&headers) {
            tracing::warn!(agent_id = %agent_id, "ctrl: rejected unauthenticated usage read");
            return Err(StatusCode::UNAUTHORIZED);
        }
    }

    let (tokens_this_hour, cost_microdollars_today) = state.ledger.snapshot(&agent_id).await;
    Ok(Json(AgentUsageResponse {
        tokens_this_hour,
        cost_microdollars_today,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::{Method, Request};
    use tower::ServiceExt;

    async fn make_store() -> Arc<AgentStore> {
        AgentStore::new()
    }

    #[tokio::test]
    async fn put_config_returns_200_and_stores_config() {
        let store = make_store().await;
        let app = router(Arc::clone(&store));

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/internal/agents/agent-a/config")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"budget":{"max_tokens_per_hour":100000},"fail_mode":"open"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let cfg = store.get("agent-a").await.expect("config should exist");
        assert_eq!(cfg.max_tokens_per_hour, Some(100_000));
        assert_eq!(cfg.fail_mode, "open");
    }

    #[tokio::test]
    async fn put_config_with_empty_body_uses_defaults() {
        let store = make_store().await;
        let app = router(Arc::clone(&store));

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/internal/agents/agent-b/config")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let cfg = store.get("agent-b").await.expect("config should exist");
        assert!(cfg.max_tokens_per_hour.is_none());
        assert_eq!(cfg.fail_mode, "open");
        assert_eq!(cfg.safety_mode, "monitor");
    }

    #[tokio::test]
    async fn get_usage_returns_current_ledger_snapshot_when_authenticated() {
        let store = make_store().await;
        let ledger = crate::budget::BudgetLedger::new();
        ledger.record("agent-a", 321, 654).await;
        let app = router_with_auth_and_ledger(
            Arc::clone(&store),
            Arc::clone(&ledger),
            Some(SharedToken::new("secret-token".into()).unwrap()),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/internal/agents/agent-a/usage")
                    .header("authorization", "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let body = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            serde_json::json!({
                "tokensThisHour": 321,
                "costMicrodollarsToday": 654,
            })
        );
    }

    #[tokio::test]
    async fn get_usage_rejects_missing_shared_token_when_configured() {
        let store = make_store().await;
        let ledger = crate::budget::BudgetLedger::new();
        let app = router_with_auth_and_ledger(
            Arc::clone(&store),
            ledger,
            Some(SharedToken::new("secret-token".into()).unwrap()),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/internal/agents/agent-a/usage")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn put_config_maps_budget_action_to_budget_blocks() {
        for (action_json, expected_blocks) in [
            (r#"{"budget":{"action":"alert"}}"#, false),
            (r#"{"budget":{"action":"pause"}}"#, true),
            (r#"{"budget":{"action":"throttle"}}"#, true),
            (r#"{"budget":{"max_tokens_per_hour":100}}"#, true),
        ] {
            let store = make_store().await;
            let app = router(Arc::clone(&store));
            let resp = app
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/internal/agents/agent-action/config")
                        .header("content-type", "application/json")
                        .body(Body::from(action_json))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let cfg = store.get("agent-action").await.expect("config stored");
            assert_eq!(cfg.budget_blocks, expected_blocks, "for {action_json}");
        }
    }
}
