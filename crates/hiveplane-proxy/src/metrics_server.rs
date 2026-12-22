use std::sync::Arc;

use axum::{extract::State, http::StatusCode, response::IntoResponse};
use prometheus_client::{
    encoding::{EncodeLabelSet, text::encode},
    metrics::{counter::Counter, family::Family},
    registry::Registry,
};

use crate::router::AppState;

/// Labels attached to each proxy metric series.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct ProxyRequestLabels {
    pub provider: String,
    pub model: String,
}

/// Labels for safety detection counters.
#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
pub struct SafetyDetectionLabels {
    /// Detection class: "pii_redaction", "prompt_injection", "egress_blocked"
    pub kind: String,
    /// "monitor" or "enforce"
    pub mode: String,
}

/// Prometheus metric families for the proxy.
pub struct ProxyMetrics {
    pub registry: Registry,
    /// Total tokens processed (input + output combined).
    pub tokens_total: Family<ProxyRequestLabels, Counter>,
    /// Total cost stored as microdollars (cost_usd * 1_000_000 as u64).
    pub cost_microdollars_total: Family<ProxyRequestLabels, Counter>,
    /// Total requests proxied (incremented even when usage extraction fails).
    pub requests_total: Family<ProxyRequestLabels, Counter>,
    /// Total requests rejected due to budget — registered now, incremented in Phase 4.
    pub budget_exceeded_total: Family<ProxyRequestLabels, Counter>,
    /// Total budget breaches where action was alert and request was allowed.
    pub budget_breach_alerted_total: Family<ProxyRequestLabels, Counter>,
    /// Total budget breaches where request was blocked.
    pub budget_breach_blocked_total: Family<ProxyRequestLabels, Counter>,
    /// Total safety detections (PII, injection, egress) keyed by kind + enforcement mode.
    pub safety_detections_total: Family<SafetyDetectionLabels, Counter>,
    /// Successful omp gateway responses whose token usage could not be read. Non-zero
    /// means omp's pi-native format changed and those requests went unmetered.
    pub usage_unreadable_total: Family<ProxyRequestLabels, Counter>,
}

impl ProxyMetrics {
    pub fn new() -> Self {
        let mut registry = Registry::default();

        let tokens_total = Family::<ProxyRequestLabels, Counter>::default();
        registry.register(
            "hiveplane_proxy_tokens",
            "Total tokens processed",
            tokens_total.clone(),
        );

        let cost_microdollars_total = Family::<ProxyRequestLabels, Counter>::default();
        registry.register(
            "hiveplane_proxy_cost_usd",
            "Total cost in microdollars",
            cost_microdollars_total.clone(),
        );

        let requests_total = Family::<ProxyRequestLabels, Counter>::default();
        registry.register(
            "hiveplane_proxy_requests",
            "Total requests proxied",
            requests_total.clone(),
        );

        let budget_exceeded_total = Family::<ProxyRequestLabels, Counter>::default();
        registry.register(
            "hiveplane_proxy_budget_exceeded",
            "Total requests rejected due to budget",
            budget_exceeded_total.clone(),
        );

        let budget_breach_alerted_total = Family::<ProxyRequestLabels, Counter>::default();
        registry.register(
            "hiveplane_proxy_budget_breach_alerted",
            "Total budget breaches where alert mode allowed the request",
            budget_breach_alerted_total.clone(),
        );

        let budget_breach_blocked_total = Family::<ProxyRequestLabels, Counter>::default();
        registry.register(
            "hiveplane_proxy_budget_breach_blocked",
            "Total budget breaches where request was blocked",
            budget_breach_blocked_total.clone(),
        );

        let safety_detections_total = Family::<SafetyDetectionLabels, Counter>::default();
        registry.register(
            "hiveplane_safety_detections",
            "Total safety detections by kind and enforcement mode",
            safety_detections_total.clone(),
        );

        let usage_unreadable_total = Family::<ProxyRequestLabels, Counter>::default();
        registry.register(
            "hiveplane_proxy_usage_unreadable",
            "Successful omp gateway responses whose token usage could not be read",
            usage_unreadable_total.clone(),
        );

        Self {
            registry,
            tokens_total,
            cost_microdollars_total,
            requests_total,
            budget_exceeded_total,
            budget_breach_alerted_total,
            budget_breach_blocked_total,
            safety_detections_total,
            usage_unreadable_total,
        }
    }
}

impl Default for ProxyMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Axum handler that encodes the Prometheus registry and returns OpenMetrics text.
pub async fn metrics_handler(
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, StatusCode> {
    let mut buf = String::new();
    encode(&mut buf, &state.proxy_metrics.registry).map_err(|e| {
        tracing::warn!(%e, "failed to encode prometheus metrics");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;
    Ok((
        [(
            axum::http::header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        buf,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_proxy_metrics_new_creates_valid_registry() {
        let metrics = ProxyMetrics::new();
        let mut buf = String::new();
        encode(&mut buf, &metrics.registry).unwrap();
        // prometheus-client emits HELP lines with the registered name
        assert!(buf.contains("hiveplane_proxy_tokens"), "buf: {buf}");
        assert!(buf.contains("hiveplane_proxy_cost_usd"), "buf: {buf}");
        assert!(buf.contains("hiveplane_proxy_requests"), "buf: {buf}");
        assert!(
            buf.contains("hiveplane_proxy_budget_exceeded"),
            "buf: {buf}"
        );
        assert!(
            buf.contains("hiveplane_proxy_budget_breach_alerted"),
            "buf: {buf}"
        );
        assert!(
            buf.contains("hiveplane_proxy_budget_breach_blocked"),
            "buf: {buf}"
        );
    }

    #[test]
    fn test_tokens_counter_increments() {
        let metrics = ProxyMetrics::new();
        metrics
            .tokens_total
            .get_or_create(&ProxyRequestLabels {
                provider: "OpenAI".into(),
                model: "gpt-4o".into(),
            })
            .inc_by(15);

        let mut buf = String::new();
        encode(&mut buf, &metrics.registry).unwrap();
        assert!(buf.contains("provider=\"OpenAI\""));
        assert!(buf.contains("model=\"gpt-4o\""));
    }
}
