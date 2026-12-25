use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};

use crate::agent_store::{AgentConfig, AgentKey, AgentStore, CtrlBudgetAction};
use crate::auth::SharedToken;
use crate::budget::{BudgetLedger, usd_to_microdollars};
use crate::checkpoint::CheckpointManager;

#[derive(Clone)]
pub struct HttpState {
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    shared_token: Option<SharedToken>,
    checkpoint: Option<Arc<CheckpointManager>>,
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
    pub throttle_requests_per_minute: Option<u32>,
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
    router_with_checkpoint(store, ledger, shared_token, None)
}

pub fn router_with_checkpoint(
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    shared_token: Option<SharedToken>,
    checkpoint: Option<Arc<CheckpointManager>>,
) -> Router {
    Router::new()
        .route(
            "/internal/agents/{namespace}/{agent_id}/config",
            post(put_agent_config),
        )
        .route(
            "/internal/agents/{namespace}/{agent_id}/usage",
            get(get_agent_usage),
        )
        .with_state(HttpState {
            store,
            ledger,
            shared_token,
            checkpoint,
        })
}

async fn put_agent_config(
    State(state): State<HttpState>,
    Path((namespace, agent_id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    if let Some(shared_token) = &state.shared_token
        && !shared_token.validate_http_headers(&headers)
    {
        tracing::warn!(
            namespace = %namespace,
            agent_id = %agent_id,
            "ctrl: rejected unauthenticated config update"
        );
        return StatusCode::UNAUTHORIZED;
    }

    let Ok(key) = AgentKey::try_new(namespace, agent_id) else {
        return StatusCode::BAD_REQUEST;
    };

    let body = match serde_json::from_slice::<AgentConfigRequest>(&body) {
        Ok(body) => body,
        Err(_) => return StatusCode::BAD_REQUEST,
    };

    if let Some(rpm) = body
        .budget
        .as_ref()
        .and_then(|b| b.throttle_requests_per_minute)
        && !(1..=hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE).contains(&rpm)
    {
        return StatusCode::BAD_REQUEST;
    }

    let budget_action = match body.budget.as_ref().and_then(|b| b.action.as_deref()) {
        None | Some("pause") => CtrlBudgetAction::Pause,
        Some("alert") => CtrlBudgetAction::Alert,
        Some("throttle") => CtrlBudgetAction::Throttle,
        Some(_) => return StatusCode::BAD_REQUEST,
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
        budget_action,
        throttle_requests_per_minute: body
            .budget
            .as_ref()
            .and_then(|b| b.throttle_requests_per_minute),
    };
    state.store.upsert(&key, config).await;
    if let Some(checkpoint) = &state.checkpoint
        && let Err(error) = checkpoint.flush().await
    {
        tracing::warn!(
            namespace = %key.namespace,
            agent_id = %key.agent_id,
            error = %error,
            "ctrl: failed to flush checkpoint after config update"
        );
    }
    tracing::info!(
        namespace = %key.namespace,
        agent_id = %key.agent_id,
        "ctrl: agent config updated"
    );
    StatusCode::OK
}

async fn get_agent_usage(
    State(state): State<HttpState>,
    Path((namespace, agent_id)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<Json<AgentUsageResponse>, StatusCode> {
    if let Some(shared_token) = &state.shared_token
        && !shared_token.validate_http_headers(&headers)
    {
        tracing::warn!(
            namespace = %namespace,
            agent_id = %agent_id,
            "ctrl: rejected unauthenticated usage read"
        );
        return Err(StatusCode::UNAUTHORIZED);
    }

    let Ok(key) = AgentKey::try_new(namespace, agent_id) else {
        return Err(StatusCode::BAD_REQUEST);
    };

    let (tokens_this_hour, cost_microdollars_today) = state.ledger.snapshot(&key).await;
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
                    .uri("/internal/agents/default/agent-a/config")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"budget":{"max_tokens_per_hour":100000},"fail_mode":"open"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let cfg = store
            .get(&AgentKey::new("default", "agent-a"))
            .await
            .expect("config should exist");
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
                    .uri("/internal/agents/default/agent-b/config")
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::OK);
        let cfg = store
            .get(&AgentKey::new("default", "agent-b"))
            .await
            .expect("config should exist");
        assert!(cfg.max_tokens_per_hour.is_none());
        assert_eq!(cfg.fail_mode, "open");
        assert_eq!(cfg.safety_mode, "monitor");
    }

    #[tokio::test]
    async fn get_usage_returns_current_ledger_snapshot_when_authenticated() {
        let store = make_store().await;
        let ledger = crate::budget::BudgetLedger::new();
        ledger
            .record(&AgentKey::new("default", "agent-a"), 321, 654)
            .await;
        let app = router_with_auth_and_ledger(
            Arc::clone(&store),
            Arc::clone(&ledger),
            Some(SharedToken::new("secret-token".into()).unwrap()),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/internal/agents/default/agent-a/usage")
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
                    .uri("/internal/agents/default/agent-a/usage")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn put_config_maps_budget_action_and_throttle_rpm() {
        for (action_json, expected_action, expected_rpm, expected_effective_rpm) in [
            (
                r#"{"budget":{"action":"alert"}}"#,
                CtrlBudgetAction::Alert,
                None,
                1,
            ),
            (
                r#"{"budget":{"action":"pause"}}"#,
                CtrlBudgetAction::Pause,
                None,
                1,
            ),
            (
                r#"{"budget":{"action":"throttle"}}"#,
                CtrlBudgetAction::Throttle,
                None,
                1,
            ),
            (
                r#"{"budget":{"action":"throttle","throttle_requests_per_minute":5}}"#,
                CtrlBudgetAction::Throttle,
                Some(5),
                5,
            ),
            (
                r#"{"budget":{"max_tokens_per_hour":100}}"#,
                CtrlBudgetAction::Pause,
                None,
                1,
            ),
        ] {
            let store = make_store().await;
            let app = router(Arc::clone(&store));
            let resp = app
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/internal/agents/default/agent-action/config")
                        .header("content-type", "application/json")
                        .body(Body::from(action_json))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "for {action_json}");
            let cfg = store
                .get(&AgentKey::new("default", "agent-action"))
                .await
                .expect("config stored");
            assert_eq!(cfg.budget_action, expected_action, "for {action_json}");
            assert_eq!(
                cfg.throttle_requests_per_minute, expected_rpm,
                "for {action_json}"
            );
            assert_eq!(
                cfg.effective_throttle_rpm(),
                expected_effective_rpm,
                "for {action_json}"
            );
        }
    }

    #[tokio::test]
    async fn put_config_rejects_zero_throttle_requests_per_minute() {
        let store = make_store().await;
        let app = router(Arc::clone(&store));
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/internal/agents/default/agent-zero/config")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"budget":{"action":"throttle","throttle_requests_per_minute":0}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert!(
            store
                .get(&AgentKey::new("default", "agent-zero"))
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn same_agent_name_in_different_namespaces_has_isolated_config_and_usage() {
        let store = make_store().await;
        let ledger = crate::budget::BudgetLedger::new();
        ledger
            .record(&AgentKey::new("ns-a", "agent-a"), 111, 222)
            .await;
        ledger
            .record(&AgentKey::new("ns-b", "agent-a"), 333, 444)
            .await;
        let app = router_with_auth_and_ledger(Arc::clone(&store), Arc::clone(&ledger), None);

        let resp_a = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/internal/agents/ns-a/agent-a/config")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"budget":{"max_tokens_per_hour":1000}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_a.status(), StatusCode::OK);

        let resp_b = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/internal/agents/ns-b/agent-a/config")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"budget":{"max_tokens_per_hour":2000}}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp_b.status(), StatusCode::OK);

        assert_eq!(
            store
                .get(&AgentKey::new("ns-a", "agent-a"))
                .await
                .unwrap()
                .max_tokens_per_hour,
            Some(1000)
        );
        assert_eq!(
            store
                .get(&AgentKey::new("ns-b", "agent-a"))
                .await
                .unwrap()
                .max_tokens_per_hour,
            Some(2000)
        );

        let usage_a = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/internal/agents/ns-a/agent-a/usage")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(usage_a.status(), StatusCode::OK);
        let body_a = to_bytes(usage_a.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body_a).unwrap(),
            serde_json::json!({
                "tokensThisHour": 111,
                "costMicrodollarsToday": 222,
            })
        );

        let usage_b = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/internal/agents/ns-b/agent-a/usage")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(usage_b.status(), StatusCode::OK);
        let body_b = to_bytes(usage_b.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&body_b).unwrap(),
            serde_json::json!({
                "tokensThisHour": 333,
                "costMicrodollarsToday": 444,
            })
        );
    }

    #[tokio::test]
    async fn whitespace_path_segments_return_bad_request() {
        let store = make_store().await;
        let app = router(store);

        for (method, uri) in [
            (Method::POST, "/internal/agents/%20/agent-a/config"),
            (Method::POST, "/internal/agents/default/%20/config"),
            (Method::POST, "/internal/agents/%20default/agent-a/config"),
            (Method::POST, "/internal/agents/ns%2Fa/agent-a/config"),
            (Method::POST, "/internal/agents/default/agent%0Aa/config"),
            (Method::GET, "/internal/agents/%20/agent-a/usage"),
            (Method::GET, "/internal/agents/default/%20/usage"),
            (Method::GET, "/internal/agents/default%20/agent-a/usage"),
            (Method::GET, "/internal/agents/ns%2Fa/agent-a/usage"),
            (Method::GET, "/internal/agents/default/agent%0Aa/usage"),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method.clone())
                        .uri(uri)
                        .header("content-type", "application/json")
                        .body(if method == Method::POST {
                            Body::from("{}")
                        } else {
                            Body::empty()
                        })
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "for {method} {uri}");
        }
    }

    #[tokio::test]
    async fn put_config_rejects_unknown_budget_action_and_excessive_throttle_rpm() {
        let store = make_store().await;
        let app = router(Arc::clone(&store));

        for payload in [
            r#"{"budget":{"action":"throtlle"}}"#,
            r#"{"budget":{"action":"Throttle"}}"#,
            r#"{"budget":{"action":"throttle","throttle_requests_per_minute":10001}}"#,
        ] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri("/internal/agents/default/agent-bad/config")
                        .header("content-type", "application/json")
                        .body(Body::from(payload))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST, "for {payload}");
        }
        assert!(
            store
                .get(&AgentKey::new("default", "agent-bad"))
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn put_config_flushes_checkpoint_write_through() {
        let store = make_store().await;
        let ledger = crate::budget::BudgetLedger::new();
        let backend = crate::checkpoint::MemoryCheckpointBackend::new();
        let checkpoint = CheckpointManager::new(
            Arc::clone(&backend) as Arc<dyn crate::checkpoint::CheckpointBackend>,
            Arc::clone(&store),
            Arc::clone(&ledger),
        );
        let app = router_with_checkpoint(
            Arc::clone(&store),
            Arc::clone(&ledger),
            None,
            Some(checkpoint),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/internal/agents/team-a/agent-persist/config")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"allowed_models":["gpt-4o"],"budget":{"max_tokens_per_hour":100,"action":"throttle","throttle_requests_per_minute":3},"fail_mode":"closed"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(backend.raw().await.is_some());

        let restored_store = AgentStore::new();
        let restored_ledger = crate::budget::BudgetLedger::new();
        let restored_manager = CheckpointManager::new(
            backend as Arc<dyn crate::checkpoint::CheckpointBackend>,
            Arc::clone(&restored_store),
            restored_ledger,
        );
        restored_manager.restore_all().await.unwrap();

        let cfg = restored_store
            .get(&AgentKey::new("team-a", "agent-persist"))
            .await
            .expect("config should be persisted to checkpoint backend");
        assert_eq!(cfg.allowed_models, vec!["gpt-4o".to_string()]);
        assert_eq!(cfg.max_tokens_per_hour, Some(100));
        assert_eq!(cfg.budget_action, CtrlBudgetAction::Throttle);
        assert_eq!(cfg.throttle_requests_per_minute, Some(3));
        assert_eq!(cfg.fail_mode, "closed");
    }

    #[tokio::test]
    async fn put_config_returns_200_when_checkpoint_flush_fails() {
        let store = make_store().await;
        let ledger = crate::budget::BudgetLedger::new();
        let backend = crate::checkpoint::MemoryCheckpointBackend::new();
        backend.set_fail_saves(true);
        let checkpoint = CheckpointManager::new(
            Arc::clone(&backend) as Arc<dyn crate::checkpoint::CheckpointBackend>,
            Arc::clone(&store),
            Arc::clone(&ledger),
        );
        let app = router_with_checkpoint(
            Arc::clone(&store),
            Arc::clone(&ledger),
            None,
            Some(checkpoint),
        );

        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/internal/agents/team-a/agent-transient/config")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        r#"{"allowed_models":["gpt-4o"],"fail_mode":"closed"}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(backend.raw().await.is_none());

        let cfg = store
            .get(&AgentKey::new("team-a", "agent-transient"))
            .await
            .expect("in-memory store should still be updated");
        assert_eq!(cfg.allowed_models, vec!["gpt-4o".to_string()]);
        assert_eq!(cfg.fail_mode, "closed");
    }
}
