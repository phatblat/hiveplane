use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use thiserror::Error;

/// Errors that can occur during proxy operations.
#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("upstream request failed: {0}")]
    Upstream(#[from] reqwest::Error),

    #[error("failed to read request body: {0}")]
    BodyRead(#[from] axum::Error),

    #[error("invalid request: {0}")]
    InvalidRequest(String),

    #[error("request body too large: {0}")]
    PayloadTooLarge(String),

    #[error("internal error: {0}")]
    Internal(String),

    #[error("budget exceeded: {0}")]
    BudgetExceeded(String),

    #[error("model not allowed: {0}")]
    ModelNotAllowed(String),
}

impl IntoResponse for ProxyError {
    fn into_response(self) -> Response {
        let (status, message) = match &self {
            // reqwest error strings may include full URLs; avoid echoing upstream URLs
            // (for example Gemini `?key=` auth) back to clients.
            ProxyError::Upstream(_) => (
                StatusCode::BAD_GATEWAY,
                "upstream request failed".to_string(),
            ),
            ProxyError::BodyRead(e) => (StatusCode::BAD_REQUEST, e.to_string()),
            ProxyError::InvalidRequest(msg) => (StatusCode::BAD_REQUEST, msg.clone()),
            ProxyError::PayloadTooLarge(msg) => (StatusCode::PAYLOAD_TOO_LARGE, msg.clone()),
            ProxyError::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg.clone()),
            ProxyError::BudgetExceeded(msg) => (StatusCode::TOO_MANY_REQUESTS, msg.clone()),
            ProxyError::ModelNotAllowed(msg) => (StatusCode::FORBIDDEN, msg.clone()),
        };

        let body = serde_json::json!({ "error": message });
        (status, axum::Json(body)).into_response()
    }
}
