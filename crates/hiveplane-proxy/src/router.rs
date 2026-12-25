use std::sync::Arc;

use crate::{
    config::Config,
    ctrl_stream_client::CachedEnforcementState,
    enforcement::ThrottleLimiter,
    error::ProxyError,
    forward::forward_request,
    metering::PriceTable,
    metrics_server::{self, ProxyMetrics},
    provider::Provider,
    task_runtime::TaskRuntime,
};
use axum::{
    Router,
    body::Body,
    extract::{Path, Request, State},
    http::{Response, StatusCode},
    routing::{any, get},
};
use hiveplane_grpc::agent_stream_v1::MeteringEvent;

/// Shared application state passed to all handlers.
pub struct AppState {
    pub config: Config,
    pub client: reqwest::Client,
    pub proxy_metrics: Arc<ProxyMetrics>,
    /// Live enforcement state cached from hiveplane-ctrl.
    pub enforcement: tokio::sync::watch::Receiver<CachedEnforcementState>,
    /// Channel for sending metering events to hiveplane-ctrl.
    pub metering_event_tx: tokio::sync::mpsc::Sender<MeteringEvent>,
    pub task_runtime: Arc<TaskRuntime>,
    /// Model prices: the embedded table overlaid with `HIVEPLANE_PRICING_JSON`.
    pub price_table: Arc<PriceTable>,
    /// Sliding-window limiter enforcing `throttle_requests_per_minute` when over budget.
    pub throttle_limiter: Arc<ThrottleLimiter>,
}

impl std::fmt::Debug for AppState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppState")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

/// Build the axum router with all routes.
pub fn build_router(state: Arc<AppState>) -> Router {
    let mut router = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics_server::metrics_handler));

    if remote_provider_route_enabled(&state.config.openai_api_key, &state.config.openai_base_url) {
        router = router.route("/openai/{*path}", any(forward_openai));
    }

    if remote_provider_route_enabled(
        &state.config.anthropic_api_key,
        &state.config.anthropic_base_url,
    ) {
        router = router.route("/anthropic/{*path}", any(forward_anthropic));
    }

    if remote_provider_route_enabled(&state.config.gemini_api_key, &state.config.gemini_base_url) {
        router = router.route("/gemini/{*path}", any(forward_gemini));
    }

    if state.config.omp_gateway_base_url.is_some() {
        router = router.route("/omp/{*path}", any(forward_omp));
    }

    router
        .route("/ollama/{*path}", any(forward_ollama))
        .with_state(state)
}

fn remote_provider_route_enabled(
    secret: &Option<String>,
    base_url_override: &Option<String>,
) -> bool {
    secret.is_some() || base_url_override.is_some()
}

/// Liveness probe — returns 200 OK if process is alive.
async fn healthz() -> StatusCode {
    StatusCode::OK
}

/// Readiness probe — returns 200 once proxy state is initialized and serving.
/// Config and task runtime are always initialized before the router is built,
/// so this endpoint confirms the proxy is ready to accept traffic.
async fn readyz(State(_state): State<Arc<AppState>>) -> StatusCode {
    StatusCode::OK
}

async fn forward_openai(
    State(state): State<Arc<AppState>>,
    Path(path): Path<String>,
    req: Request<Body>,
) -> Result<Response<Body>, ProxyError> {
    let query = req.uri().query().map(|q| q.to_string());
    forward_request(&state, &Provider::OpenAI, &path, query.as_deref(), req).await
}

async fn forward_anthropic(
    State(state): State<Arc<AppState>>,
    Path(path): Path<String>,
    req: Request<Body>,
) -> Result<Response<Body>, ProxyError> {
    let query = req.uri().query().map(|q| q.to_string());
    forward_request(&state, &Provider::Anthropic, &path, query.as_deref(), req).await
}

async fn forward_gemini(
    State(state): State<Arc<AppState>>,
    Path(path): Path<String>,
    req: Request<Body>,
) -> Result<Response<Body>, ProxyError> {
    let query = req.uri().query().map(|q| q.to_string());
    forward_request(&state, &Provider::Gemini, &path, query.as_deref(), req).await
}

async fn forward_ollama(
    State(state): State<Arc<AppState>>,
    Path(path): Path<String>,
    req: Request<Body>,
) -> Result<Response<Body>, ProxyError> {
    let query = req.uri().query().map(|q| q.to_string());
    forward_request(&state, &Provider::Ollama, &path, query.as_deref(), req).await
}

/// Forward omp's pi-native transport to an `omp auth-gateway`.
///
/// omp first tries the gateway's delta tunnel, a WebSocket this proxy cannot carry. A
/// refused upgrade makes omp send the same turn as a plain POST, which is metered.
async fn forward_omp(
    State(state): State<Arc<AppState>>,
    Path(path): Path<String>,
    req: Request<Body>,
) -> Result<Response<Body>, ProxyError> {
    if req.headers().contains_key(axum::http::header::UPGRADE) {
        return Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .header("content-type", "application/json")
            .body(Body::from(
                r#"{"error":"the proxy does not carry WebSocket upgrades"}"#,
            ))
            .unwrap_or_default());
    }
    let query = req.uri().query().map(|q| q.to_string());
    forward_request(&state, &Provider::OmpGateway, &path, query.as_deref(), req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;
    use http::Request;
    use tower::ServiceExt;

    fn make_test_metering_tx() -> tokio::sync::mpsc::Sender<MeteringEvent> {
        tokio::sync::mpsc::channel(16).0
    }

    fn test_state() -> Arc<AppState> {
        test_state_with_config(Config::default())
    }

    fn test_state_with_config(config: Config) -> Arc<AppState> {
        Arc::new(AppState {
            config: config.clone(),
            client: reqwest::Client::new(),
            proxy_metrics: Arc::new(ProxyMetrics::new()),
            enforcement: tokio::sync::watch::channel(CachedEnforcementState::default()).1,
            metering_event_tx: make_test_metering_tx(),
            task_runtime: Arc::new(TaskRuntime::from_config(config).unwrap()),
            price_table: Arc::new(PriceTable::embedded()),
            throttle_limiter: Arc::new(ThrottleLimiter::new()),
        })
    }

    #[tokio::test]
    async fn test_healthz() {
        let app = build_router(test_state());
        let req = Request::builder()
            .uri("/healthz")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// Verify sanitize_headers (via forward module) strips sensitive headers.
    /// The forward module tests cover this directly; this is a smoke test that
    /// the router compiles and routes exist.
    #[test]
    fn test_sanitize_headers_removes_auth() {
        use crate::forward::sanitize_headers_for_test;
        use axum::http::{HeaderName, HeaderValue};

        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("authorization"),
            HeaderValue::from_static("Bearer secret"),
        );
        headers.insert(
            HeaderName::from_static("x-api-key"),
            HeaderValue::from_static("dummy-api-key"),
        );
        headers.insert(
            HeaderName::from_static("content-type"),
            HeaderValue::from_static("application/json"),
        );

        let sanitized = sanitize_headers_for_test(&headers);
        assert!(!sanitized.contains_key("authorization"));
        assert!(!sanitized.contains_key("x-api-key"));
        assert!(sanitized.contains_key("content-type"));
    }

    #[test]
    fn test_sanitize_headers_preserves_safe_headers() {
        use crate::forward::sanitize_headers_for_test;
        use axum::http::{HeaderName, HeaderValue};

        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("accept"),
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            HeaderName::from_static("user-agent"),
            HeaderValue::from_static("test/1.0"),
        );

        let sanitized = sanitize_headers_for_test(&headers);
        assert!(sanitized.contains_key("accept"));
        assert!(sanitized.contains_key("user-agent"));
    }

    #[test]
    fn test_sanitize_headers_removes_auth_case_insensitively() {
        use crate::forward::sanitize_headers_for_test;
        use axum::http::{HeaderName, HeaderValue};

        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_bytes(b"AUTHORIZATION").expect("header name should parse"),
            HeaderValue::from_static("Bearer secret"),
        );
        headers.insert(
            HeaderName::from_bytes(b"X-API-KEY").expect("header name should parse"),
            HeaderValue::from_static("dummy-api-key"),
        );

        let sanitized = sanitize_headers_for_test(&headers);
        assert!(!sanitized.contains_key("authorization"));
        assert!(!sanitized.contains_key("x-api-key"));
    }

    #[tokio::test]
    async fn test_openai_route_disabled_without_credentials_or_override() {
        let app = build_router(test_state());
        let req = Request::builder()
            .uri("/openai/v1/chat/completions")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_openai_route_enabled_when_configured_passes_enforcement() {
        // With no ctrl connected and fail_mode=open (default), enforcement passes.
        // The request reaches the upstream (which rejects with 4xx because body is empty
        // and auth key is fake), but the route is registered and enforcement allows it.
        let app = build_router(test_state_with_config(Config {
            openai_api_key: Some("test-key".to_string()),
            ..Config::default()
        }));
        let req = Request::builder()
            .uri("/openai/v1/chat/completions")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        // The route is registered (not 404) and enforcement passes (not 429).
        // Actual status depends on upstream; accept any non-404/non-429 response.
        assert_ne!(resp.status(), StatusCode::NOT_FOUND);
        assert_ne!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[tokio::test]
    async fn test_ollama_route_stays_registered() {
        // Ollama route is always registered (no key required). With no ctrl connected
        // and fail_mode=open (default), enforcement passes and the request attempts
        // to reach Ollama. Since Ollama is not running in tests, we expect a 5xx.
        let app = build_router(test_state());
        let req = Request::builder()
            .uri("/ollama/api/tags")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        // The route is registered (not 404) and enforcement passes (not 429).
        assert_ne!(resp.status(), StatusCode::NOT_FOUND);
        assert_ne!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }
}
