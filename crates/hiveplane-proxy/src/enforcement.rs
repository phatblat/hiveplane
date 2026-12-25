use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::{
    body::Body,
    http::{Response, StatusCode},
};

use crate::ctrl_stream_client::{CachedEnforcementState, GRACE_SECS};
use crate::metering::PriceTable;
use crate::provider::Provider;

const THROTTLE_WINDOW: Duration = Duration::from_secs(60);
const MAX_TRACKED_REQUESTS: usize =
    hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE as usize;

/// Sliding-window rate limiter tracking forwarded LLM request timestamps over the last 60 seconds.
#[derive(Debug, Default)]
pub struct ThrottleLimiter {
    timestamps: Mutex<VecDeque<Instant>>,
}

impl ThrottleLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a forwarded request if allowed under `limit_per_min` (`0` = unlimited).
    /// Returns `Err(retry_after)` without recording the request when the limit is reached.
    pub fn check_and_record(&self, limit_per_min: u32) -> Result<(), Duration> {
        self.check_and_record_at(limit_per_min, Instant::now())
    }

    pub(crate) fn check_and_record_at(
        &self,
        limit_per_min: u32,
        now: Instant,
    ) -> Result<(), Duration> {
        let mut timestamps = self
            .timestamps
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while let Some(&oldest) = timestamps.front() {
            if now.saturating_duration_since(oldest) >= THROTTLE_WINDOW {
                timestamps.pop_front();
            } else {
                break;
            }
        }

        let effective_limit = (limit_per_min as usize).min(MAX_TRACKED_REQUESTS);
        if effective_limit > 0 && timestamps.len() >= effective_limit {
            let blocking = timestamps[timestamps.len() - effective_limit];
            let elapsed = now.saturating_duration_since(blocking);
            let remaining = THROTTLE_WINDOW
                .saturating_sub(elapsed)
                .max(Duration::from_secs(1));
            return Err(remaining);
        }

        if timestamps.len() >= MAX_TRACKED_REQUESTS {
            timestamps.pop_front();
        }
        timestamps.push_back(now);
        Ok(())
    }
}

/// Enforce the active sliding-window throttle limit (if any) and record allowed requests.
pub fn check_throttle(
    state: &CachedEnforcementState,
    limiter: &ThrottleLimiter,
) -> Option<Response<Body>> {
    let limit = state.active_throttle_rpm(GRACE_SECS);
    let Err(retry_after) = limiter.check_and_record(limit) else {
        return None;
    };
    Some(rate_limit_rejection_response(
        "budget throttled: rate limit exceeded",
        retry_after_seconds(retry_after),
    ))
}

fn retry_after_seconds(retry_after: Duration) -> u64 {
    let secs = retry_after.as_secs();
    let ceil = if retry_after.subsec_nanos() > 0 {
        secs.saturating_add(1)
    } else {
        secs
    };
    ceil.max(1)
}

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
    rate_limit_rejection_response(reason, 60)
}

fn rate_limit_rejection_response(reason: &str, retry_after_secs: u64) -> Response<Body> {
    let body = serde_json::json!({ "error": reason });
    Response::builder()
        .status(StatusCode::TOO_MANY_REQUESTS)
        .header("content-type", "application/json")
        .header("retry-after", retry_after_secs.to_string())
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

    #[test]
    fn throttle_limiter_enforces_sliding_window_and_retry_after() {
        let limiter = ThrottleLimiter::new();
        let start = Instant::now();

        assert_eq!(limiter.check_and_record_at(2, start), Ok(()));
        assert_eq!(
            limiter.check_and_record_at(2, start + Duration::from_secs(10)),
            Ok(())
        );
        // 3rd request at t=15s must be rejected; oldest is at t=0s, so 45s remain.
        assert_eq!(
            limiter.check_and_record_at(2, start + Duration::from_secs(15)),
            Err(Duration::from_secs(45))
        );
        // Rejected request must not consume a slot; still blocked until t=60s.
        assert_eq!(
            limiter.check_and_record_at(2, start + Duration::from_secs(59)),
            Err(Duration::from_secs(1))
        );
        // Once 60s window slides past t=0s, request is allowed again.
        assert_eq!(
            limiter.check_and_record_at(2, start + Duration::from_secs(60)),
            Ok(())
        );
        // Next immediate request is blocked until t=10s + 60s = 70s (10s remaining).
        assert_eq!(
            limiter.check_and_record_at(2, start + Duration::from_secs(60)),
            Err(Duration::from_secs(10))
        );
    }

    #[test]
    fn throttle_limiter_counts_pre_throttle_requests_immediately() {
        let limiter = ThrottleLimiter::new();
        let start = Instant::now();

        // Request forwarded before entering throttled state (limit == 0).
        assert_eq!(limiter.check_and_record_at(0, start), Ok(()));
        // Budget exceeds right after; with limit == 1, an immediate follow-up is throttled.
        assert_eq!(
            limiter.check_and_record_at(1, start + Duration::from_secs(5)),
            Err(Duration::from_secs(55))
        );
        // After the 60s window passes, the next request succeeds.
        assert_eq!(
            limiter.check_and_record_at(1, start + Duration::from_secs(60)),
            Ok(())
        );
    }

    #[test]
    fn check_throttle_returns_429_with_retry_after_and_lifts_on_fail_open() {
        let limiter = ThrottleLimiter::new();
        let throttled = CachedEnforcementState {
            throttle_requests_per_minute: 1,
            ..connected_allow_all()
        };

        assert!(check_throttle(&throttled, &limiter).is_none());
        let resp = check_throttle(&throttled, &limiter).expect("second request must be throttled");
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            resp.headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let retry_after: u64 = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .expect("retry-after header")
            .parse()
            .expect("numeric retry-after");
        assert!((1..=60).contains(&retry_after));

        // Fail-open after disconnect grace period lifts throttling.
        let fail_open = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - Duration::from_secs(60)),
            fail_mode: "open".into(),
            throttle_requests_per_minute: 1,
            ..Default::default()
        };
        assert!(check_throttle(&fail_open, &limiter).is_none());
    }

    #[test]
    fn retry_after_seconds_rounds_up_with_minimum_one() {
        assert_eq!(retry_after_seconds(Duration::ZERO), 1);
        assert_eq!(retry_after_seconds(Duration::from_millis(100)), 1);
        assert_eq!(retry_after_seconds(Duration::from_secs(1)), 1);
        assert_eq!(retry_after_seconds(Duration::from_millis(1_001)), 2);
        assert_eq!(retry_after_seconds(Duration::from_secs(60)), 60);
    }

    #[test]
    fn throttle_limiter_clamps_limit_above_tracking_capacity() {
        let limiter = ThrottleLimiter::new();
        let now = Instant::now();
        {
            let mut guard = limiter.timestamps.lock().unwrap();
            for _ in 0..MAX_TRACKED_REQUESTS {
                guard.push_back(now);
            }
        }
        assert_eq!(
            limiter.check_and_record_at(u32::MAX, now),
            Err(Duration::from_secs(60))
        );
    }
}
