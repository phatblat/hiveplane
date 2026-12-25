use axum::{
    body::Body,
    http::{Response, StatusCode},
};

use crate::ctrl_stream_client::{CachedEnforcementState, GRACE_SECS};
use crate::metering::PriceTable;
use crate::provider::Provider;

/// Check enforcement state and return an HTTP rejection response, or None to allow.
pub fn check_and_respond(state: &CachedEnforcementState, model: &str) -> Option<Response<Body>> {
    let reason = state.check_allowed(model, GRACE_SECS)?;
    Some(enforcement_rejection_response(&reason))
}

/// With a cost budget set, refuse a model the price table cannot price: its cost would be
/// counted as zero and the budget would never run out. omp reports its own cost, so its
/// route is exempt.
pub fn refuse_unpriced(
    state: &CachedEnforcementState,
    provider: &Provider,
    model: &str,
    has_body: bool,
    prices: &PriceTable,
) -> Option<Response<Body>> {
    if !state.ctrl_connected
        && state
            .disconnected_since
            .is_none_or(|since| since.elapsed().as_secs() >= GRACE_SECS)
        && state.fail_mode != "closed"
    {
        return None;
    }
    if state.cost_limited && *provider != Provider::OmpGateway {
        if model == "unknown" {
            if has_body {
                return Some(enforcement_rejection_response(
                    "model has no price: unknown",
                ));
            }
            return None;
        }
        if !prices.has_model(model) {
            return Some(enforcement_rejection_response(&format!(
                "model has no price: {model}"
            )));
        }
    }
    None
}

fn enforcement_rejection_response(reason: &str) -> Response<Body> {
    let body = serde_json::json!({ "error": reason });
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header("content-type", "application/json")
        .header("retry-after", "60")
        .body(Body::from(body.to_string()))
        .unwrap_or_else(|_| {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .body(Body::empty())
                .unwrap()
        })
}

/// Parse a cost string like "$1.50", "1.50", or "5" into f64.
/// Kept for potential use in config parsing.
pub fn parse_cost_usd(s: &str) -> Option<f64> {
    if s.is_empty() {
        return None;
    }
    s.strip_prefix('$').unwrap_or(s).parse::<f64>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn connected_allow_all() -> CachedEnforcementState {
        CachedEnforcementState {
            ctrl_connected: true,
            allow_traffic: true,
            ..Default::default()
        }
    }

    #[test]
    fn no_rejection_for_allowed_request() {
        let state = connected_allow_all();
        assert!(check_and_respond(&state, "gpt-4o").is_none());
    }

    #[test]
    fn rejects_when_budget_exceeded() {
        let state = CachedEnforcementState {
            ctrl_connected: true,
            allow_traffic: false,
            ..Default::default()
        };
        let resp = check_and_respond(&state, "gpt-4o").expect("should reject");
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[test]
    fn rejects_disallowed_model() {
        let state = CachedEnforcementState {
            ctrl_connected: true,
            allowed_models: vec!["gpt-4o".into()],
            ..Default::default()
        };
        let resp = check_and_respond(&state, "claude-3").expect("should reject");
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[test]
    fn parse_cost_usd_handles_dollar_sign() {
        assert_eq!(parse_cost_usd("$5.00"), Some(5.0));
        assert_eq!(parse_cost_usd("10"), Some(10.0));
        assert_eq!(parse_cost_usd(""), None);
        assert_eq!(parse_cost_usd("$"), None);
    }

    #[test]
    fn rejects_fail_closed_after_grace() {
        let state = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - std::time::Duration::from_secs(60)),
            fail_mode: "closed".into(),
            ..Default::default()
        };
        let resp = check_and_respond(&state, "gpt-4o").expect("should reject");
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[test]
    fn refuse_unpriced_lifts_in_fail_open_after_grace() {
        let state = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - std::time::Duration::from_secs(60)),
            fail_mode: "open".into(),
            cost_limited: true,
            ..Default::default()
        };
        let prices = PriceTable::embedded();
        assert!(
            refuse_unpriced(&state, &Provider::OpenAI, "unpriced-model", true, &prices).is_none()
        );
    }

    #[test]
    fn refuse_unpriced_rejects_unknown_model_with_body() {
        let state = CachedEnforcementState {
            cost_limited: true,
            ..connected_allow_all()
        };
        let prices = PriceTable::embedded();
        let resp = refuse_unpriced(&state, &Provider::OpenAI, "unknown", true, &prices)
            .expect("unknown model with request body must be refused");
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    }

    #[test]
    fn refuse_unpriced_allows_unknown_model_without_body() {
        let state = CachedEnforcementState {
            cost_limited: true,
            ..connected_allow_all()
        };
        let prices = PriceTable::embedded();
        assert!(refuse_unpriced(&state, &Provider::OpenAI, "unknown", false, &prices).is_none());
    }
}
