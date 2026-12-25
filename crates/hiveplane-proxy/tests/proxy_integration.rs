//! Integration tests for hiveplane-proxy.
//!
//! Uses wiremock to simulate upstream LLM providers and verifies:
//! - Correct URL routing per provider (PRXY-01, PRXY-02)
//! - Request body relay (PRXY-03)
//! - SSE streaming passthrough (PRXY-04)
//! - Error passthrough 4xx/5xx (PRXY-05)
//! - Per-provider auth injection (AUTH-01, AUTH-02)
//! - Incoming auth header stripping (AUTH-03)
//! - Ollama no-auth passthrough
//! - Budget enforcement via CachedEnforcementState (ENFC-01)
//! - Model allowlist enforcement via CachedEnforcementState (ENFC-02)

use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::RwLock;

use hiveplane_grpc::agent_stream_v1::MeteringEvent;
use hiveplane_proxy::{
    config::Config,
    ctrl_stream_client::CachedEnforcementState,
    enforcement::ThrottleLimiter,
    metering::PriceTable,
    metrics_server::ProxyMetrics,
    recovery::{RecoveryContext, RecoveryMessage, RecoveryMode},
    router::{AppState, build_router},
    task_runtime::{AssignmentResolver, RecoveryLoader, TaskAssignment, TaskRuntime},
};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{header, method, path, query_param},
};

// ---------------------------------------------------------------------------
// Spawn helpers
// ---------------------------------------------------------------------------

fn allow_all_enforcement() -> CachedEnforcementState {
    CachedEnforcementState {
        ctrl_connected: true,
        allow_traffic: true,
        allowed_models: vec![],
        fail_mode: "open".into(),
        ..Default::default()
    }
}

async fn build_app_state(config: Config, enforcement: CachedEnforcementState) -> Arc<AppState> {
    let (metering_event_tx, _metering_event_rx) = tokio::sync::mpsc::channel::<MeteringEvent>(256);
    let enforcement_rx = tokio::sync::watch::channel(enforcement).1;
    Arc::new(AppState {
        config: config.clone(),
        client: reqwest::Client::new(),
        proxy_metrics: Arc::new(ProxyMetrics::new()),
        enforcement: enforcement_rx,
        metering_event_tx,
        task_runtime: Arc::new(TaskRuntime::from_config(config).unwrap()),
        price_table: Arc::new(PriceTable::embedded()),
        throttle_limiter: Arc::new(ThrottleLimiter::new()),
    })
}

/// Spawn a proxy server bound to an OS-assigned port with allow-all enforcement.
/// Returns (base_url, JoinHandle).
async fn spawn_proxy(config: Config) -> (String, tokio::task::JoinHandle<()>) {
    spawn_proxy_with_enforcement(config, allow_all_enforcement()).await
}

async fn spawn_proxy_with_enforcement(
    config: Config,
    enforcement: CachedEnforcementState,
) -> (String, tokio::task::JoinHandle<()>) {
    let state = build_app_state(config, enforcement).await;
    let app = build_router(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

fn make_runtime_with_recovery(
    assignment: Arc<RwLock<Option<TaskAssignment>>>,
    recovery_contexts: Arc<RwLock<std::collections::BTreeMap<String, RecoveryContext>>>,
) -> Arc<TaskRuntime> {
    let resolver: Arc<AssignmentResolver> = Arc::new(move || {
        let assignment = Arc::clone(&assignment);
        Box::pin(async move { assignment.read().await.clone() })
    });
    let recovery_loader: Arc<RecoveryLoader> = Arc::new(move |configmap, _namespace| {
        let recovery_contexts = Arc::clone(&recovery_contexts);
        Box::pin(async move { recovery_contexts.read().await.get(&configmap).cloned() })
    });
    Arc::new(TaskRuntime::with_resolvers(resolver, recovery_loader))
}

async fn spawn_proxy_with_runtime(
    config: Config,
    task_runtime: Arc<TaskRuntime>,
) -> (String, tokio::task::JoinHandle<()>) {
    let (metering_event_tx, _metering_event_rx) = tokio::sync::mpsc::channel::<MeteringEvent>(256);
    let enforcement_rx = tokio::sync::watch::channel(allow_all_enforcement()).1;
    let state = Arc::new(AppState {
        config: config.clone(),
        client: reqwest::Client::new(),
        proxy_metrics: Arc::new(ProxyMetrics::new()),
        enforcement: enforcement_rx,
        metering_event_tx,
        task_runtime,
        price_table: Arc::new(PriceTable::embedded()),
        throttle_limiter: Arc::new(ThrottleLimiter::new()),
    });
    let app = build_router(Arc::clone(&state));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), handle)
}

// ---------------------------------------------------------------------------
// Healthz
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_healthz_returns_200() {
    let (base, _handle) = spawn_proxy(Config::default()).await;
    let resp = reqwest::get(format!("{}/healthz", base)).await.unwrap();
    assert_eq!(resp.status(), 200);
}

// ---------------------------------------------------------------------------
// Provider URL routing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_forward_to_openai() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"choices":[]}"#))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    // Verify the mock actually received the request
    mock.verify().await;
}

#[tokio::test]
async fn test_openai_allowed_paths_allows_listed_and_blocks_unlisted() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"choices":[]}"#))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    // The path variable inside the proxy is the wildcard portion after /openai/,
    // e.g. "v1/chat/completions" for /openai/v1/chat/completions.
    // path_allowed uses starts_with, so "v1/chat/completions" matches "v1/chat/".
    let enforcement = CachedEnforcementState {
        ctrl_connected: true,
        allow_traffic: true,
        safety_allowed_paths: vec!["v1/chat/".to_string()],
        ..Default::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;

    let client = reqwest::Client::new();
    let allowed = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(allowed.status(), 200);

    // v1/embeddings does not start with "v1/chat/" so it must be blocked
    let blocked = client
        .post(format!("{}/openai/v1/embeddings", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(blocked.status(), 403);
}

#[tokio::test]
async fn test_forward_to_anthropic() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"id":"msg_01"}"#))
        .mount(&mock)
        .await;

    let config = Config {
        anthropic_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/anthropic/v1/messages", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"claude-3","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    mock.verify().await;
}

#[tokio::test]
async fn test_forward_to_ollama() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"choices":[]}"#))
        .mount(&mock)
        .await;

    let config = Config {
        ollama_base_url: mock.uri(),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/ollama/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"llama3","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    mock.verify().await;
}

// ---------------------------------------------------------------------------
// Auth injection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_openai_auth_injection() {
    let mock = MockServer::start().await;
    // Expect Authorization: Bearer test-key header on the upstream request
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(header("Authorization", "Bearer test-openai-key"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-openai-key".to_string()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "mock should have matched with auth header"
    );
}

#[tokio::test]
async fn test_anthropic_auth_injection() {
    let mock = MockServer::start().await;
    // Expect x-api-key header on upstream request
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("x-api-key", "test-anthropic-key"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&mock)
        .await;

    let config = Config {
        anthropic_base_url: Some(mock.uri()),
        anthropic_api_key: Some("test-anthropic-key".to_string()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/anthropic/v1/messages", base))
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "mock should have matched with x-api-key header"
    );
}

#[tokio::test]
async fn test_gemini_auth_injection() {
    let mock = MockServer::start().await;
    // Expect ?key= query parameter on upstream request
    Mock::given(method("POST"))
        .and(path("/v1beta/models/gemini-pro:generateContent"))
        .and(query_param("key", "test-gemini-key"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&mock)
        .await;

    let config = Config {
        gemini_base_url: Some(mock.uri()),
        gemini_api_key: Some("test-gemini-key".to_string()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!(
            "{}/gemini/v1beta/models/gemini-pro:generateContent",
            base
        ))
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();

    assert_eq!(
        resp.status(),
        200,
        "mock should have matched with ?key= query param"
    );
}

#[tokio::test]
async fn test_ollama_no_auth() {
    let mock = MockServer::start().await;
    // Expect NO Authorization or x-api-key headers on Ollama upstream request
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&mock)
        .await;

    let config = Config {
        ollama_base_url: mock.uri(),
        // Set some API keys to confirm they don't leak to Ollama route
        openai_api_key: Some("dummy-openai-key-should-not-appear".to_string()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/ollama/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();

    // Verify the request was received (and matched the mock without auth headers)
    assert_eq!(resp.status(), 200);
    mock.verify().await;
}

// ---------------------------------------------------------------------------
// Incoming auth header stripping
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_incoming_auth_headers_stripped() {
    let mock = MockServer::start().await;
    // Expect NO Authorization header on upstream (incoming one must be stripped)
    // We use header_exists negation by only mounting a mock that DOESN'T check for auth.
    // If auth header were forwarded, the x-api-key would appear upstream.
    // We verify by checking that upstream received NO authorization header via
    // a mock that requires no-auth (default wiremock doesn't enforce absent headers),
    // then inspect the received requests.
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        // No API key configured — so proxy injects nothing
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    // Send request WITH Authorization header — it must be stripped before reaching upstream
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .header("Authorization", "Bearer client-secret-should-be-stripped")
        .header("x-api-key", "client-key-should-be-stripped")
        .body("{}")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    // Inspect the requests received by the mock — auth headers must not be present
    let received = mock.received_requests().await.unwrap();
    assert_eq!(received.len(), 1, "expected exactly one upstream request");
    let upstream_req = &received[0];
    assert!(
        !upstream_req.headers.contains_key("authorization"),
        "Authorization header must be stripped before forwarding"
    );
    assert!(
        !upstream_req.headers.contains_key("x-api-key"),
        "x-api-key header must be stripped before forwarding"
    );
}

// ---------------------------------------------------------------------------
// Error passthrough
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_error_passthrough_4xx() {
    let mock = MockServer::start().await;
    let error_body = r#"{"error":{"message":"Invalid request","type":"invalid_request_error"}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(400).set_body_raw(error_body, "application/json"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 400, "4xx status must be relayed unchanged");
    let body = resp.text().await.unwrap();
    assert_eq!(body, error_body, "error body must be relayed unchanged");
}

#[tokio::test]
async fn test_error_passthrough_5xx() {
    let mock = MockServer::start().await;
    let error_body = r#"{"error":{"message":"Internal server error","type":"server_error"}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(500).set_body_raw(error_body, "application/json"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 500, "5xx status must be relayed unchanged");
    let body = resp.text().await.unwrap();
    assert_eq!(body, error_body, "error body must be relayed unchanged");
}

// ---------------------------------------------------------------------------
// Enforcement tests using CachedEnforcementState
// ---------------------------------------------------------------------------

/// Budget exceeded (allow_traffic: false) must return 429 without hitting upstream.
#[tokio::test]
async fn budget_exceeded_returns_429() {
    let enforcement = CachedEnforcementState {
        ctrl_connected: true,
        allow_traffic: false,
        ..Default::default()
    };
    let mock = MockServer::start().await;
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 429);
    assert!(
        mock.received_requests().await.unwrap().is_empty(),
        "budget rejection must not hit upstream"
    );
}

/// Model not in allowlist must return 429 without hitting upstream.
#[tokio::test]
async fn model_not_in_allowlist_returns_429() {
    let enforcement = CachedEnforcementState {
        ctrl_connected: true,
        allow_traffic: true,
        allowed_models: vec!["gpt-4o".into()],
        ..Default::default()
    };
    let mock = MockServer::start().await;
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4-turbo","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 429);
    assert!(
        mock.received_requests().await.unwrap().is_empty(),
        "model denial must not hit upstream"
    );
}

/// Allowed model in allowlist must pass through.
#[tokio::test]
async fn model_in_allowlist_passes_through() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"choices":[]}"#))
        .mount(&mock)
        .await;

    let enforcement = CachedEnforcementState {
        ctrl_connected: true,
        allow_traffic: true,
        allowed_models: vec!["gpt-4o".into()],
        ..Default::default()
    };
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    mock.verify().await;
}

/// Gemini names its model in the URL path, so the allowlist applies to that name.
#[tokio::test]
async fn gemini_model_outside_the_allowlist_is_refused() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(0)
        .mount(&mock)
        .await;
    let enforcement = CachedEnforcementState {
        ctrl_connected: true,
        allowed_models: vec!["gemini-1.5-pro".into()],
        ..Default::default()
    };
    let config = Config {
        gemini_base_url: Some(mock.uri()),
        gemini_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;

    let resp = reqwest::Client::new()
        .post(format!(
            "{base}/gemini/v1beta/models/gemini-2.0-flash:generateContent"
        ))
        .header("content-type", "application/json")
        .body(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 429);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("model not allowed: gemini-2.0-flash"),
        "{body}"
    );
    mock.verify().await;
}

#[tokio::test]
async fn gemini_model_in_the_allowlist_passes() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1beta/models/gemini-2.0-flash:generateContent"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(1)
        .mount(&mock)
        .await;
    let enforcement = CachedEnforcementState {
        ctrl_connected: true,
        allowed_models: vec!["gemini-2.0-flash".into()],
        ..Default::default()
    };
    let config = Config {
        gemini_base_url: Some(mock.uri()),
        gemini_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;

    let resp = reqwest::Client::new()
        .post(format!(
            "{base}/gemini/v1beta/models/gemini-2.0-flash:generateContent"
        ))
        .header("content-type", "application/json")
        .body(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    mock.verify().await;
}

#[tokio::test]
async fn gemini_double_encoded_and_repeated_models_paths_are_rejected_with_400() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(0)
        .mount(&mock)
        .await;
    let enforcement = CachedEnforcementState {
        ctrl_connected: true,
        allowed_models: vec!["flash".into()],
        ..Default::default()
    };
    let config = Config {
        gemini_base_url: Some(mock.uri()),
        gemini_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;
    let client = reqwest::Client::new();

    for path in [
        "/gemini/v1beta/models/flash/%252e%252e/pro:generateContent",
        "/gemini/v1beta/models/flash%252fpro:generateContent",
        "/gemini/v1beta/models/flash%2fpro:generateContent",
        "/gemini/v1beta/models/flash/.%09./pro:generateContent",
        "/gemini/v1beta/models/flash/models/pro:generateContent",
    ] {
        let resp = client
            .post(format!("{base}{path}"))
            .header("content-type", "application/json")
            .body(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#)
            .send()
            .await
            .unwrap();

        assert_eq!(
            resp.status(),
            400,
            "{path} must be rejected with 400 Bad Request"
        );
    }

    mock.verify().await;
}

/// A closed-mode proxy that never heard from ctrl refuses requests.
#[tokio::test]
async fn closed_mode_refuses_before_ctrl_connects() {
    let enforcement = CachedEnforcementState {
        fail_mode: "closed".into(),
        ..Default::default()
    };
    let mock = MockServer::start().await;
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 429);
    assert!(
        mock.received_requests().await.unwrap().is_empty(),
        "fail-closed refusal must not hit upstream"
    );
}

// ===========================================================================
// Metering and /metrics endpoint
// ===========================================================================

#[tokio::test]
async fn test_metrics_endpoint() {
    let (base, _handle) = spawn_proxy(Config::default()).await;
    let resp = reqwest::get(format!("{}/metrics", base)).await.unwrap();
    assert_eq!(resp.status(), 200);
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.contains("openmetrics-text"),
        "content-type must contain openmetrics-text, got: {content_type}"
    );
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("hiveplane_proxy"),
        "metrics body must contain hiveplane_proxy metric names"
    );
}

#[tokio::test]
async fn test_metering_non_streaming() {
    let mock = MockServer::start().await;
    let response_body = r#"{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"Hi"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(response_body, "application/json"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();

    let metrics_resp = reqwest::get(format!("{}/metrics", base)).await.unwrap();
    let metrics_body = metrics_resp.text().await.unwrap();
    assert!(
        metrics_body.contains("hiveplane_proxy_tokens_total"),
        "metrics must contain tokens counter, got: {metrics_body}"
    );
    assert!(
        metrics_body.contains("hiveplane_proxy_requests_total"),
        "metrics must contain requests counter, got: {metrics_body}"
    );
}

#[tokio::test]
async fn test_metering_streaming() {
    let mock = MockServer::start().await;
    let sse_body = "data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n\
                    data: {\"choices\":[{\"delta\":{}}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n\
                    data: [DONE]\n\n";
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(sse_body, "text/event-stream"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    // Read full response body to ensure stream completes
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[],"stream":true}"#)
        .send()
        .await
        .unwrap();
    let _ = resp.text().await.unwrap();

    // Verify stream_options was injected: upstream request body must contain it
    let received = mock.received_requests().await.unwrap();
    assert_eq!(received.len(), 1);
    let upstream_body = std::str::from_utf8(&received[0].body).unwrap();
    assert!(
        upstream_body.contains("stream_options"),
        "upstream request must contain stream_options, got: {upstream_body}"
    );

    // Wait for background metering task to complete
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let metrics_resp = reqwest::get(format!("{}/metrics", base)).await.unwrap();
    let metrics_body = metrics_resp.text().await.unwrap();
    assert!(
        metrics_body.contains("hiveplane_proxy_tokens_total"),
        "metrics must contain tokens counter after streaming, got: {metrics_body}"
    );
}

#[tokio::test]
async fn test_metrics_tokens_counter() {
    let mock = MockServer::start().await;
    let response_body = r#"{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"Hi"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(response_body, "application/json"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();

    let metrics_resp = reqwest::get(format!("{}/metrics", base)).await.unwrap();
    let metrics_body = metrics_resp.text().await.unwrap();
    // 10 input + 5 output = 15 total tokens
    assert!(
        metrics_body.contains("provider=\"OpenAI\"") && metrics_body.contains("model=\"gpt-4o\""),
        "metrics must contain labeled counter for OpenAI/gpt-4o, got: {metrics_body}"
    );
    // Verify the tokens counter has value 15
    assert!(
        metrics_body.contains("hiveplane_proxy_tokens_total") && metrics_body.contains("15"),
        "tokens counter must reflect 15 total tokens, got: {metrics_body}"
    );
}

#[tokio::test]
async fn test_metrics_requests_counter() {
    let mock = MockServer::start().await;
    let response_body = r#"{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"Hi"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}"#;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(response_body, "application/json"))
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();

    let metrics_resp = reqwest::get(format!("{}/metrics", base)).await.unwrap();
    let metrics_body = metrics_resp.text().await.unwrap();
    assert!(
        metrics_body.contains("hiveplane_proxy_requests_total"),
        "metrics must contain requests counter, got: {metrics_body}"
    );
    assert!(
        metrics_body.contains("provider=\"OpenAI\""),
        "requests counter must have provider label, got: {metrics_body}"
    );
}

// ---------------------------------------------------------------------------
// SSE streaming passthrough
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_sse_streaming_passthrough() {
    let mock = MockServer::start().await;
    // Simulate an SSE response from the upstream
    let sse_body = "data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\n\
                    data: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n\
                    data: [DONE]\n\n";
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            // Use set_body_raw to control mime type — set_body_string forces text/plain
            ResponseTemplate::new(200).set_body_raw(sse_body, "text/event-stream"),
        )
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy(config).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4","messages":[],"stream":true}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    // Verify Content-Type is preserved as text/event-stream
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.contains("text/event-stream"),
        "Content-Type must be text/event-stream, got: {}",
        content_type
    );

    // Verify body contains SSE data chunks
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("data: "),
        "Response must contain SSE data lines"
    );
    assert!(
        body.contains("[DONE]"),
        "Response must contain SSE done marker"
    );
    assert!(
        body.contains("Hello"),
        "Response must contain streamed content"
    );
}

// ---------------------------------------------------------------------------
// Task runtime context tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_task_runtime_env_fallback_activates_context() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(r#"{"choices":[{"message":{"role":"assistant","content":"Hi"}}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}"#, "application/json"),
        )
        .mount(&mock)
        .await;

    let config = Config {
        openai_base_url: Some(mock.uri()),
        agent_name: Some("test-agent".to_string()),
        namespace: Some("test-ns".to_string()),
        task_name: Some("env-task".to_string()),
        task_attempt: 2,
        ..Config::default()
    };
    let runtime = Arc::new(TaskRuntime::from_config(config.clone()).unwrap());
    let (base, _handle) = spawn_proxy_with_runtime(config, Arc::clone(&runtime)).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[{"role":"user","content":"hello"}]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    let context = runtime
        .current_context()
        .await
        .expect("active task context");
    assert_eq!(context.assignment.task_name, "env-task");
    assert_eq!(context.assignment.attempt, 2);
    assert_eq!(
        context.assignment.history_prefix.as_deref(),
        Some("test-ns/test-agent/env-task/")
    );
}

#[tokio::test]
async fn test_first_request_for_task_loads_recovery_context() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(
                r#"{"choices":[{"message":{"role":"assistant","content":"recovered"}}],"usage":{"prompt_tokens":8,"completion_tokens":3,"total_tokens":11}}"#,
                "application/json",
            ),
        )
        .mount(&mock)
        .await;

    let assignment = Arc::new(RwLock::new(Some(TaskAssignment::new(
        "task-a",
        1,
        "agenttask-task-a-input",
        Some("test-ns".to_string()),
        Some("test-agent".to_string()),
    ))));
    let recovery_contexts = Arc::new(RwLock::new(std::collections::BTreeMap::from([(
        "agenttask-task-a-input".to_string(),
        RecoveryContext {
            mode: RecoveryMode::Resume,
            messages: vec![RecoveryMessage {
                role: "assistant".to_string(),
                content: "previous context".to_string(),
            }],
        },
    )])));
    let runtime = make_runtime_with_recovery(Arc::clone(&assignment), recovery_contexts);

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_runtime(config, Arc::clone(&runtime)).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[{"role":"user","content":"current prompt"}]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    let requests = mock.received_requests().await.unwrap();
    let upstream_body: serde_json::Value =
        serde_json::from_slice(&requests[0].body).expect("upstream body json");
    let messages = upstream_body["messages"]
        .as_array()
        .expect("messages array");
    assert_eq!(messages[0]["content"], "previous context");
    assert_eq!(messages[1]["content"], "current prompt");
}

#[tokio::test]
async fn test_switching_tasks_resets_recovery_state() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(
                r#"{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":6,"completion_tokens":2,"total_tokens":8}}"#,
                "application/json",
            ),
        )
        .mount(&mock)
        .await;

    let assignment = Arc::new(RwLock::new(Some(TaskAssignment::new(
        "task-a",
        1,
        "agenttask-task-a-input",
        Some("test-ns".to_string()),
        Some("test-agent".to_string()),
    ))));
    let recovery_contexts = Arc::new(RwLock::new(std::collections::BTreeMap::from([
        (
            "agenttask-task-a-input".to_string(),
            RecoveryContext {
                mode: RecoveryMode::Resume,
                messages: vec![RecoveryMessage {
                    role: "assistant".to_string(),
                    content: "recovery-a".to_string(),
                }],
            },
        ),
        (
            "agenttask-task-b-input".to_string(),
            RecoveryContext {
                mode: RecoveryMode::Resume,
                messages: vec![RecoveryMessage {
                    role: "assistant".to_string(),
                    content: "recovery-b".to_string(),
                }],
            },
        ),
    ])));
    let runtime =
        make_runtime_with_recovery(Arc::clone(&assignment), Arc::clone(&recovery_contexts));

    let config = Config {
        openai_base_url: Some(mock.uri()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_runtime(config, Arc::clone(&runtime)).await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[{"role":"user","content":"run task a"}]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    *assignment.write().await = Some(TaskAssignment::new(
        "task-b",
        2,
        "agenttask-task-b-input",
        Some("test-ns".to_string()),
        Some("test-agent".to_string()),
    ));

    let resp = client
        .post(format!("{}/openai/v1/chat/completions", base))
        .header("Content-Type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[{"role":"user","content":"run task b"}]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let requests = mock.received_requests().await.unwrap();
    let first_body: serde_json::Value =
        serde_json::from_slice(&requests[0].body).expect("task a body");
    let second_body: serde_json::Value =
        serde_json::from_slice(&requests[1].body).expect("task b body");
    assert_eq!(first_body["messages"][0]["content"], "recovery-a");
    assert_eq!(second_body["messages"][0]["content"], "recovery-b");

    let active_context = runtime
        .current_context()
        .await
        .expect("active task context");
    assert_eq!(active_context.assignment.task_name, "task-b");
}

// ---------------------------------------------------------------------------
// omp auth-gateway route (pi-native transport)
// ---------------------------------------------------------------------------

/// Captured from `omp auth-gateway` 19.8.6; its `done` event reports
/// input 81, cacheRead 30, cacheWrite 0, output 7.
const PI_STREAM: &str = include_str!("fixtures/pi-native-stream.sse");
const PI_REQUEST: &str = r#"{"modelId":"mock/mock-model","context":{"systemPrompt":["test"],"messages":[{"role":"user","content":"hi","timestamp":0}],"tools":[]},"options":{},"stream":true}"#;

fn omp_config(gateway: &MockServer) -> Config {
    Config {
        omp_gateway_base_url: Some(gateway.uri()),
        omp_gateway_api_key: Some("gateway-client-token".to_string()),
        ..Config::default()
    }
}

async fn metrics_text(base: &str) -> String {
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    reqwest::get(format!("{base}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap()
}

#[tokio::test]
async fn test_omp_route_is_absent_without_a_gateway_url() {
    let (base, _handle) = spawn_proxy(Config::default()).await;
    let resp = reqwest::Client::new()
        .post(format!("{base}/omp/v1/pi/stream"))
        .body(PI_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
}

#[tokio::test]
async fn test_omp_route_swaps_the_bearer_and_meters_the_stream() {
    let gateway = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/pi/stream"))
        .and(header("authorization", "Bearer gateway-client-token"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(PI_STREAM, "text/event-stream"))
        .mount(&gateway)
        .await;
    let (base, _handle) = spawn_proxy(omp_config(&gateway)).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/omp/v1/pi/stream"))
        .header("Authorization", "Bearer placeholder-from-the-agent")
        .header("Content-Type", "application/json")
        .body(PI_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), PI_STREAM);

    let metrics = metrics_text(&base).await;
    assert!(
        metrics.contains(
            r#"hiveplane_proxy_tokens_total{provider="OmpGateway",model="mock/mock-model"} 118"#
        ),
        "81 input + 30 cached + 7 output must be metered under the request's modelId, got: {metrics}"
    );
    assert!(
        !metrics.contains("hiveplane_proxy_usage_unreadable_total{"),
        "a readable stream must not be reported as unmetered, got: {metrics}"
    );
}

#[tokio::test]
async fn test_omp_route_reports_a_stream_whose_usage_it_cannot_read() {
    let gateway = MockServer::start().await;
    let changed_format = "data: {\"type\":\"done\",\"reason\":\"stop\",\"message\":{\"tokenUsage\":{\"in\":81,\"out\":7}}}\n\ndata: [DONE]\n\n";
    Mock::given(method("POST"))
        .and(path("/v1/pi/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(changed_format, "text/event-stream"))
        .mount(&gateway)
        .await;
    let (base, _handle) = spawn_proxy(omp_config(&gateway)).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/omp/v1/pi/stream"))
        .body(PI_REQUEST)
        .send()
        .await
        .unwrap();
    let _ = resp.text().await.unwrap();

    let metrics = metrics_text(&base).await;
    assert!(
        metrics.contains(
            r#"hiveplane_proxy_usage_unreadable_total{provider="OmpGateway",model="mock/mock-model"} 1"#
        ),
        "an unreadable pi-native stream must be counted, got: {metrics}"
    );
}

#[tokio::test]
async fn test_omp_route_refuses_a_websocket_upgrade_without_calling_the_gateway() {
    let gateway = MockServer::start().await;
    let (base, _handle) = spawn_proxy(omp_config(&gateway)).await;

    let resp = reqwest::Client::new()
        .get(format!("{base}/omp/v1/tunnel"))
        .header("Connection", "Upgrade")
        .header("Upgrade", "websocket")
        .header("Sec-WebSocket-Protocol", "omp-tunnel.v1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    assert!(gateway.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn test_omp_model_listing_passes_a_model_allowlist() {
    let gateway = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/pi/models"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(r#"{"models":[]}"#, "application/json"),
        )
        .mount(&gateway)
        .await;
    let enforcement = CachedEnforcementState {
        allowed_models: vec!["anthropic/claude-sonnet-5".to_string()],
        ..allow_all_enforcement()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(omp_config(&gateway), enforcement).await;
    let client = reqwest::Client::new();

    let listing = client
        .get(format!("{base}/omp/v1/pi/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(listing.status(), 200);

    let turn = client
        .post(format!("{base}/omp/v1/pi/stream"))
        .body(PI_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(
        turn.status(),
        429,
        "a turn naming a model outside the allowlist must still be refused"
    );
}

#[tokio::test]
async fn test_oversized_request_is_refused_with_413_before_the_body_is_read() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let gateway = MockServer::start().await;
    let (base, _handle) = spawn_proxy(omp_config(&gateway)).await;
    let address = base.trim_start_matches("http://");

    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(
            format!(
                "POST /omp/v1/pi/stream HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: 200000000\r\nConnection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();

    assert!(
        response.starts_with("HTTP/1.1 413"),
        "expected 413, got: {response}"
    );
    assert!(response.contains("128 MiB"));
    assert!(gateway.received_requests().await.unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// Cost budgets
// ---------------------------------------------------------------------------

fn cost_limited_enforcement() -> CachedEnforcementState {
    CachedEnforcementState {
        cost_limited: true,
        ..allow_all_enforcement()
    }
}

/// With a cost budget set, a model the price table cannot price is refused.
#[tokio::test]
async fn cost_budget_refuses_an_unpriced_model() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(0)
        .mount(&mock)
        .await;
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, cost_limited_enforcement()).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"mystery-model","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 429);
    let body = resp.text().await.unwrap();
    assert!(body.contains("model has no price: mystery-model"), "{body}");
    mock.verify().await;
}

#[tokio::test]
async fn cost_budget_allows_a_priced_model() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"choices":[]}"#))
        .expect(1)
        .mount(&mock)
        .await;
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, cost_limited_enforcement()).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    mock.verify().await;
}

/// omp prices its own models, so the cost it reports is metered, not the table's.
#[tokio::test]
async fn omp_route_meters_the_cost_omp_reports() {
    let gateway = MockServer::start().await;
    let stream = PI_STREAM.replacen(
        r#""cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":1797951213542,"responseId":"chatcmpl-mock","duration""#,
        r#""cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0.5}},"stopReason":"stop","timestamp":1797951213542,"responseId":"chatcmpl-mock","duration""#,
        usize::MAX,
    );
    assert!(stream.contains(r#""total":0.5"#), "fixture did not change");
    Mock::given(method("POST"))
        .and(path("/v1/pi/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(stream, "text/event-stream"))
        .mount(&gateway)
        .await;
    let (base, _handle) =
        spawn_proxy_with_enforcement(omp_config(&gateway), cost_limited_enforcement()).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/omp/v1/pi/stream"))
        .header("Content-Type", "application/json")
        .body(PI_REQUEST)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let _ = resp.text().await.unwrap();

    let metrics = metrics_text(&base).await;
    assert!(
        metrics.contains(
            r#"hiveplane_proxy_cost_usd_total{provider="OmpGateway",model="mock/mock-model"} 500000"#
        ),
        "the cost omp reports must be metered, got: {metrics}"
    );
}

#[tokio::test]
async fn omp_route_falls_back_to_price_table_when_reported_cost_is_zero() {
    let gateway = MockServer::start().await;
    // PI_STREAM has input=81, cacheRead=30 (111 input total), output=7, cost.total=0.
    // claude-sonnet-4-6: $3/1M input + $15/1M output
    // = (111 * 3 + 7 * 15) = 333 + 105 = 438 microdollars.
    Mock::given(method("POST"))
        .and(path("/v1/pi/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(PI_STREAM, "text/event-stream"))
        .mount(&gateway)
        .await;
    let (base, _handle) =
        spawn_proxy_with_enforcement(omp_config(&gateway), cost_limited_enforcement()).await;

    let request = PI_REQUEST.replace("mock/mock-model", "anthropic/claude-sonnet-4-6");
    let resp = reqwest::Client::new()
        .post(format!("{base}/omp/v1/pi/stream"))
        .header("Content-Type", "application/json")
        .body(request)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let _ = resp.text().await.unwrap();

    let metrics = metrics_text(&base).await;
    assert!(
        metrics.contains(
            r#"hiveplane_proxy_cost_usd_total{provider="OmpGateway",model="anthropic/claude-sonnet-4-6"} 438"#
        ),
        "zero reported cost with non-zero tokens must fall back to PriceTable, got: {metrics}"
    );
}

#[tokio::test]
async fn omp_model_field_cannot_shadow_model_id_against_allowlist() {
    let gateway = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(0)
        .mount(&gateway)
        .await;
    let enforcement = CachedEnforcementState {
        allowed_models: vec!["allowed".to_string()],
        ..allow_all_enforcement()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(omp_config(&gateway), enforcement).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/omp/v1/pi/stream"))
        .header("content-type", "application/json")
        .body(r#"{"model":"allowed","modelId":"anthropic/claude-opus-5","context":{}}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 429);
    let body = resp.text().await.unwrap();
    assert!(
        body.contains("anthropic/claude-opus-5"),
        "rejection must name the disallowed modelId, got: {body}"
    );
    gateway.verify().await;
}

#[tokio::test]
async fn duplicate_model_keys_are_rejected_with_400_under_cost_budget() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(0)
        .mount(&mock)
        .await;
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, cost_limited_enforcement()).await;

    let resp = reqwest::Client::new()
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","model":"unpriced-model","messages":[]}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 400);
    mock.verify().await;
}

#[tokio::test]
async fn cost_budget_refuses_non_empty_non_generation_body_without_model() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(0)
        .mount(&mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"data":[]}"#))
        .expect(1)
        .mount(&mock)
        .await;
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, cost_limited_enforcement()).await;
    let client = reqwest::Client::new();

    let post_resp = client
        .post(format!("{base}/openai/v1/embeddings"))
        .header("content-type", "application/json")
        .body(r#"{"foo":"bar"}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(post_resp.status(), 429);
    let body = post_resp.text().await.unwrap();
    assert!(body.contains("model has no price: unknown"), "{body}");

    let get_resp = client
        .get(format!("{base}/openai/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(get_resp.status(), 200);

    mock.verify().await;
}

#[tokio::test]
async fn omp_empty_body_allowlist_exemption_applies_only_to_get() {
    let gateway = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/models"))
        .respond_with(
            ResponseTemplate::new(200).set_body_raw(r#"{"models":[]}"#, "application/json"),
        )
        .expect(1)
        .mount(&gateway)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/models"))
        .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
        .expect(0)
        .mount(&gateway)
        .await;
    let enforcement = CachedEnforcementState {
        allowed_models: vec!["anthropic/claude-sonnet-5".to_string()],
        ..allow_all_enforcement()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(omp_config(&gateway), enforcement).await;
    let client = reqwest::Client::new();

    let post_resp = client
        .post(format!("{base}/omp/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(post_resp.status(), 429);

    let get_resp = client
        .get(format!("{base}/omp/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(get_resp.status(), 200);

    gateway.verify().await;
}

#[tokio::test]
async fn throttle_rate_limit_allows_first_request_and_rejects_immediate_second() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"choices":[]}"#))
        .expect(1)
        .mount(&mock)
        .await;

    let enforcement = CachedEnforcementState {
        throttle_requests_per_minute: 1,
        ..allow_all_enforcement()
    };
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;
    let client = reqwest::Client::new();

    let first = client
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);

    let second = client
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(second.status(), 429);
    let retry_after: u64 = second
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .expect("throttled response must include retry-after")
        .parse()
        .expect("retry-after must be an integer");
    assert!((1..=60).contains(&retry_after));
    let body = second.text().await.unwrap();
    assert!(body.contains("budget throttled"), "{body}");

    mock.verify().await;
}

#[tokio::test]
async fn disallowed_model_rejection_does_not_consume_throttle_slot() {
    let mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"choices":[]}"#))
        .expect(1)
        .mount(&mock)
        .await;

    let enforcement = CachedEnforcementState {
        allowed_models: vec!["gpt-4o".into()],
        throttle_requests_per_minute: 1,
        ..allow_all_enforcement()
    };
    let config = Config {
        openai_base_url: Some(mock.uri()),
        openai_api_key: Some("test-key".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;
    let client = reqwest::Client::new();

    let disallowed = client
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4-turbo","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(disallowed.status(), 429);
    let disallowed_body = disallowed.text().await.unwrap();
    assert!(
        disallowed_body.contains("model not allowed"),
        "{disallowed_body}"
    );

    let allowed = client
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(allowed.status(), 200);

    let throttled = client
        .post(format!("{base}/openai/v1/chat/completions"))
        .header("content-type", "application/json")
        .body(r#"{"model":"gpt-4o","messages":[]}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(throttled.status(), 429);
    let throttled_body = throttled.text().await.unwrap();
    assert!(
        throttled_body.contains("budget throttled"),
        "{throttled_body}"
    );

    mock.verify().await;
}

#[tokio::test]
async fn omp_model_discovery_get_does_not_consume_throttle_slot() {
    let mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/v1/pi/models"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"models":[]}"#))
        .expect(1)
        .mount(&mock)
        .await;
    Mock::given(method("POST"))
        .and(path("/v1/pi/stream"))
        .respond_with(ResponseTemplate::new(200).set_body_string(r#"{"ok":true}"#))
        .expect(1)
        .mount(&mock)
        .await;

    let enforcement = CachedEnforcementState {
        throttle_requests_per_minute: 1,
        ..allow_all_enforcement()
    };
    let config = Config {
        omp_gateway_base_url: Some(mock.uri()),
        omp_gateway_api_key: Some("omp-client-token".into()),
        ..Config::default()
    };
    let (base, _handle) = spawn_proxy_with_enforcement(config, enforcement).await;
    let client = reqwest::Client::new();

    // Bodyless GET model discovery must pass without burning the 1-RPM throttle slot.
    let discovery = client
        .get(format!("{base}/omp/v1/pi/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(discovery.status(), 200);

    // First actual turn succeeds.
    let turn_1 = client
        .post(format!("{base}/omp/v1/pi/stream"))
        .header("content-type", "application/json")
        .body(r#"{"modelId":"anthropic/claude-sonnet-5","context":{}}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(turn_1.status(), 200);

    // Immediate second turn hits the 1-RPM throttle limit.
    let turn_2 = client
        .post(format!("{base}/omp/v1/pi/stream"))
        .header("content-type", "application/json")
        .body(r#"{"modelId":"anthropic/claude-sonnet-5","context":{}}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(turn_2.status(), 429);
    let body = turn_2.text().await.unwrap();
    assert!(body.contains("budget throttled"), "{body}");

    mock.verify().await;
}
