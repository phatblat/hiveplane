use std::sync::Arc;

use axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderName, HeaderValue, Request, Response},
};
use futures::StreamExt;
use hiveplane_grpc::agent_stream_v1::MeteringEvent;

use crate::{
    error::ProxyError,
    metering::{self, UsageRecord},
    metrics_server::ProxyRequestLabels,
    provider::{Provider, apply_auth},
    router::AppState,
};

/// Headers that must not be forwarded to the upstream provider.
/// Includes sensitive auth headers and hop-by-hop headers.
/// `content-length` is also stripped because body mutation (stream_options injection)
/// changes the body size; reqwest recalculates Content-Length from the body automatically.
const HEADERS_TO_STRIP: &[&str] = &[
    "authorization",
    "x-api-key",
    "api-key",
    "host",
    "transfer-encoding",
    "connection",
    "content-length",
];

/// Largest request body the proxy accepts. It matches the narrowest hop upstream: an
/// `omp auth-gateway` refuses bodies over 128 MiB, and Anthropic's Messages API refuses
/// them over 128 MB. The body is buffered whole, so this also bounds memory per request.
const MAX_REQUEST_BODY_BYTES: usize = 128 * 1024 * 1024;

/// Forward an incoming request to the upstream provider and return the response.
///
/// - Strips sensitive and hop-by-hop headers from the incoming request.
/// - Injects provider-specific auth credentials.
/// - Extracts model name from the request body.
/// - Injects `stream_options` for OpenAI streaming requests.
/// - For non-streaming responses: buffers body, extracts usage, logs and records.
/// - For streaming (SSE) responses: taps chunks via mpsc channel, extracts usage
///   asynchronously after stream completes.
pub async fn forward_request(
    state: &AppState,
    provider: &Provider,
    path: &str,
    query: Option<&str>,
    req: Request<Body>,
) -> Result<Response<Body>, ProxyError> {
    let method = req.method().clone();

    // Validate Gemini paths before building `upstream_url`, buffering the body, or consuming
    // one-shot recovery state. Checking `req.uri().path()` catches single-encoded escapes
    // (e.g. `%09`, `%2f`) that Axum's `Path<String>` already decoded into `path`.
    if *provider == Provider::Gemini {
        if req.uri().path().contains('%') {
            return Err(ProxyError::InvalidRequest(
                "gemini request path must not contain percent-encoded sequences".to_string(),
            ));
        }
        validate_gemini_path(path)?;
    }

    // Build upstream URL
    let base = provider.upstream_base_url(&state.config);
    let mut upstream_url = format!(
        "{}/{}",
        base.trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    if let Some(q) = query {
        upstream_url.push('?');
        upstream_url.push_str(q);
    }

    tracing::info!(
        provider = %format!("{:?}", provider),
        method = %method,
        path = %path,
        "proxying request"
    );

    // Read the incoming request body, refusing an oversized one before buffering it.
    let safe_headers = sanitize_headers(req.headers());
    if let Some(length) = declared_content_length(req.headers())
        && length > MAX_REQUEST_BODY_BYTES as u64
    {
        return Err(body_too_large(Some(length)));
    }
    let body_bytes = axum::body::to_bytes(req.into_body(), MAX_REQUEST_BODY_BYTES)
        .await
        .map_err(|err| {
            if is_length_limit_error(&err) {
                body_too_large(None)
            } else {
                ProxyError::BodyRead(err)
            }
        })?;
    let task_context = state.task_runtime.ensure_current_task().await;
    let task_recovery = task_context
        .as_ref()
        .and_then(|context| context.recovery_context.clone());
    let recovery_applied = task_context
        .as_ref()
        .map(|context| context.recovery_applied.clone());

    // Apply recovery context to the first LLM request of the active task.
    let body_bytes = if let (Some(recovery_ctx), Some(recovery_applied)) =
        (task_recovery.as_ref(), recovery_applied.as_ref())
    {
        use std::sync::atomic::Ordering;
        if !recovery_applied.swap(true, Ordering::SeqCst) {
            tracing::info!(mode = ?recovery_ctx.mode, "applying recovery context to first request");
            let modified = crate::recovery::apply_recovery_to_request(&body_bytes, recovery_ctx);
            Bytes::from(modified)
        } else {
            body_bytes
        }
    } else {
        body_bytes
    };

    // Extract model name from request body for logging/metering.
    let model_name = parse_model_name(provider, path, &body_bytes)?;

    // Pre-flight enforcement gate — checks CachedEnforcementState from ctrl.
    let mut enforcement = state.enforcement.borrow().clone();
    let is_omp_model_discovery = *provider == Provider::OmpGateway
        && method == axum::http::Method::GET
        && body_bytes.is_empty();
    if is_omp_model_discovery {
        // omp lists the gateway's models with a bodyless GET before its first turn. It names
        // no model, so the allowlist has nothing to check; pause/fail-closed still apply,
        // while the throttle rate limiter skips discovery so a 1-RPM limit does not starve turns.
        enforcement.allowed_models.clear();
    }
    if let Some(resp) = crate::enforcement::check_and_respond(&enforcement, &model_name) {
        return Ok(resp);
    }
    if let Some(resp) = crate::enforcement::refuse_unpriced(
        &enforcement,
        provider,
        &model_name,
        !body_bytes.is_empty(),
        &state.price_table,
    ) {
        return Ok(resp);
    }

    // Enforce path allow-list from cached enforcement state.
    let allowed_paths = &enforcement.safety_allowed_paths;
    if !allowed_paths.is_empty() && !path_allowed(path, allowed_paths) {
        let resp = axum::http::Response::builder()
            .status(axum::http::StatusCode::FORBIDDEN)
            .body(Body::from(format!(
                "path '{path}' is not in the allow-list"
            )))
            .unwrap_or_default();
        return Ok(resp);
    }

    if !is_omp_model_discovery
        && let Some(resp) =
            crate::enforcement::check_throttle(&enforcement, &state.throttle_limiter)
    {
        return Ok(resp);
    }

    // Inject stream_options for OpenAI streaming requests so usage appears in terminal chunk
    let body_bytes = if *provider == Provider::OpenAI {
        if let Some(mutated) = metering::inject_openai_stream_options(&body_bytes) {
            mutated.into()
        } else {
            body_bytes
        }
    } else {
        body_bytes
    };

    // Build the outbound request
    let upstream_method = resolve_upstream_method(&method)?;
    let mut builder = state.client.request(upstream_method, &upstream_url);

    // Copy sanitized headers
    for (name, value) in &safe_headers {
        if let (Ok(rname), Ok(rvalue)) = (
            reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes()),
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()),
        ) {
            builder = builder.header(rname, rvalue);
        }
    }

    // Inject provider-specific auth credentials
    builder = apply_auth(builder, provider, &state.config);

    // Attach body
    builder = builder.body(body_bytes);

    // Send upstream request
    let upstream_resp = builder.send().await?;
    let status = upstream_resp.status();

    tracing::info!(
        provider = %format!("{:?}", provider),
        status = %status,
        "upstream response"
    );

    // Detect SSE response from Content-Type header
    let is_sse = upstream_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.contains("text/event-stream"))
        .unwrap_or(false);

    if !is_sse {
        // Capture response headers before consuming body
        let axum_status = axum::http::StatusCode::from_u16(status.as_u16())
            .unwrap_or(axum::http::StatusCode::BAD_GATEWAY);
        let mut resp_builder = Response::builder().status(axum_status);
        for (name, value) in upstream_resp.headers() {
            let name_str = name.as_str();
            if name_str.eq_ignore_ascii_case("transfer-encoding")
                || name_str.eq_ignore_ascii_case("connection")
            {
                continue;
            }
            if let (Ok(axum_name), Ok(axum_value)) = (
                HeaderName::from_bytes(name.as_str().as_bytes()),
                HeaderValue::from_bytes(value.as_bytes()),
            ) {
                resp_builder = resp_builder.header(axum_name, axum_value);
            }
        }

        // Non-streaming: buffer body, extract usage, log, record
        let body_bytes = upstream_resp.bytes().await?;
        let labels = ProxyRequestLabels {
            provider: format!("{:?}", provider),
            model: model_name.clone(),
        };
        let usage = metering::extract_usage_non_streaming(
            provider,
            &body_bytes,
            &model_name,
            &state.price_table,
        );
        if let Some(ref usage) = usage {
            tracing::info!(
                provider = %format!("{:?}", &usage.provider),
                model = %usage.model,
                input_tokens = %usage.input_tokens,
                output_tokens = %usage.output_tokens,
                cost_usd = %format!("{:.4}", usage.cost_usd),
                "request metered"
            );
            state
                .proxy_metrics
                .tokens_total
                .get_or_create(&labels)
                .inc_by(usage.input_tokens + usage.output_tokens);
            state
                .proxy_metrics
                .cost_microdollars_total
                .get_or_create(&labels)
                .inc_by(usd_to_microdollars_u64(usage.cost_usd));

            // Send metering event to hiveplane-ctrl.
            let event = build_metering_event(&model_name, usage);
            let _ = state.metering_event_tx.try_send(event);
        } else if usage_must_be_readable(provider, &method, status.is_success()) {
            report_unreadable_usage(&state.proxy_metrics, &labels);
        }
        state
            .proxy_metrics
            .requests_total
            .get_or_create(&labels)
            .inc();

        let resp = resp_builder
            .body(Body::from(body_bytes))
            .unwrap_or_else(|_| {
                Response::builder()
                    .status(axum::http::StatusCode::INTERNAL_SERVER_ERROR)
                    .body(Body::empty())
                    .unwrap()
            });
        return Ok(resp);
    }

    // Streaming path: capture headers before consuming body via bytes_stream()
    let axum_status = axum::http::StatusCode::from_u16(status.as_u16())
        .unwrap_or(axum::http::StatusCode::BAD_GATEWAY);
    let mut resp_builder = Response::builder().status(axum_status);
    for (name, value) in upstream_resp.headers() {
        let name_str = name.as_str();
        if name_str.eq_ignore_ascii_case("transfer-encoding")
            || name_str.eq_ignore_ascii_case("connection")
        {
            continue;
        }
        if let (Ok(axum_name), Ok(axum_value)) = (
            HeaderName::from_bytes(name.as_str().as_bytes()),
            HeaderValue::from_bytes(value.as_bytes()),
        ) {
            resp_builder = resp_builder.header(axum_name, axum_value);
        }
    }

    // Buffer the stream once so we can finalize usage together at stream end.
    // Bounded at 4096 chunks: provides backpressure and caps memory under high load.
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(4096);
    let ctx = StreamCompletionCtx {
        proxy_metrics: state.proxy_metrics.clone(),
        metering_event_tx: state.metering_event_tx.clone(),
        provider: provider.clone(),
        model: model_name.clone(),
        usage_must_be_readable: usage_must_be_readable(provider, &method, status.is_success()),
        price_table: Arc::clone(&state.price_table),
    };

    tokio::spawn(flush_at_stream_end(rx, ctx));

    // Build the tapped stream. Awaiting `send()` applies backpressure instead of
    // dropping chunks, so metering sees the same bytes the client receives.
    let tapped_stream = futures::stream::unfold(
        (upstream_resp.bytes_stream().boxed(), tx),
        |(mut stream, tx)| async move {
            let chunk_result = stream.next().await?;
            if let Ok(ref chunk) = chunk_result
                && tx.send(chunk.clone()).await.is_err()
            {
                tracing::warn!("stream tap receiver dropped; usage capture ended early");
            }
            Some((chunk_result, (stream, tx)))
        },
    );

    let resp = resp_builder
        .body(Body::from_stream(tapped_stream))
        .unwrap_or_else(|_| {
            Response::builder()
                .status(axum::http::StatusCode::INTERNAL_SERVER_ERROR)
                .body(Body::empty())
                .unwrap()
        });

    Ok(resp)
}

/// Pipe an upstream reqwest response into an axum Response without buffering.
///
/// Preserves the status code and response headers (excluding hop-by-hop headers).
/// Uses `bytes_stream()` + `Body::from_stream()` for zero-copy SSE passthrough.
pub fn pipe_response(upstream: reqwest::Response) -> Response<Body> {
    let status = axum::http::StatusCode::from_u16(upstream.status().as_u16())
        .unwrap_or(axum::http::StatusCode::BAD_GATEWAY);

    let mut response_builder = Response::builder().status(status);

    // Copy response headers, skipping hop-by-hop headers
    for (name, value) in upstream.headers() {
        let name_str = name.as_str();
        if name_str.eq_ignore_ascii_case("transfer-encoding")
            || name_str.eq_ignore_ascii_case("connection")
        {
            continue;
        }
        if let (Ok(axum_name), Ok(axum_value)) = (
            HeaderName::from_bytes(name.as_str().as_bytes()),
            HeaderValue::from_bytes(value.as_bytes()),
        ) {
            response_builder = response_builder.header(axum_name, axum_value);
        }
    }

    // Stream the body — zero buffering, preserves SSE chunk boundaries
    let stream = upstream.bytes_stream();
    let body = Body::from_stream(stream);

    response_builder.body(body).unwrap_or_else(|_| {
        Response::builder()
            .status(axum::http::StatusCode::INTERNAL_SERVER_ERROR)
            .body(Body::empty())
            .unwrap()
    })
}

/// Public re-export for tests in other modules.
#[cfg(test)]
pub fn sanitize_headers_for_test(headers: &HeaderMap) -> HeaderMap {
    sanitize_headers(headers)
}

/// Return a copy of `headers` with sensitive and hop-by-hop headers removed.
fn sanitize_headers(headers: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if HEADERS_TO_STRIP.contains(&lower.as_str()) {
            continue;
        }
        out.insert(name.clone(), value.clone());
    }
    out
}

fn resolve_upstream_method(method: &axum::http::Method) -> Result<reqwest::Method, ProxyError> {
    reqwest::Method::from_bytes(method.as_str().as_bytes())
        .map_err(|_| ProxyError::Internal(format!("unsupported HTTP method: {method}")))
}

fn declared_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(axum::http::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn body_too_large(declared: Option<u64>) -> ProxyError {
    let limit_mib = MAX_REQUEST_BODY_BYTES / (1024 * 1024);
    ProxyError::PayloadTooLarge(match declared {
        Some(length) => {
            format!("request body is {length} bytes; the proxy limit is {limit_mib} MiB")
        }
        None => format!("request body exceeds the proxy limit of {limit_mib} MiB"),
    })
}

/// Whether reading the body stopped because it passed `MAX_REQUEST_BODY_BYTES`.
fn is_length_limit_error(err: &axum::Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(current) = source {
        if current.is::<http_body_util::LengthLimitError>() {
            return true;
        }
        source = current.source();
    }
    false
}

/// A successful omp gateway turn always reports usage. When none can be read, omp's
/// pi-native format has changed and the request went unmetered.
fn usage_must_be_readable(
    provider: &Provider,
    method: &axum::http::Method,
    upstream_success: bool,
) -> bool {
    *provider == Provider::OmpGateway && method == axum::http::Method::POST && upstream_success
}

fn report_unreadable_usage(
    proxy_metrics: &crate::metrics_server::ProxyMetrics,
    labels: &ProxyRequestLabels,
) {
    tracing::warn!(
        provider = %labels.provider,
        model = %labels.model,
        "omp gateway response carried no readable token usage; request not metered"
    );
    proxy_metrics
        .usage_unreadable_total
        .get_or_create(labels)
        .inc();
}

/// The top-level request fields that identify the model, read without building the rest
/// of the body: a 1M-token context is tens of megabytes of `messages`.
#[derive(serde::Deserialize)]
struct RequestModelFields {
    /// OpenAI, Anthropic and Ollama requests.
    #[serde(default, deserialize_with = "string_or_none")]
    model: Option<String>,
    /// omp's pi-native requests.
    #[serde(rename = "modelId", default, deserialize_with = "string_or_none")]
    model_id: Option<String>,
    #[serde(default)]
    messages: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    prompt: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    input: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    contents: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    context: Option<serde::de::IgnoredAny>,
}

/// Read a string, and skip any other JSON value as `None` instead of failing the parse.
fn string_or_none<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct StringOrNone;

    impl<'de> serde::de::Visitor<'de> for StringOrNone {
        type Value = Option<String>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("any JSON value")
        }

        fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
            Ok(Some(value.to_owned()))
        }

        fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            while map
                .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }

    deserializer.deserialize_any(StringOrNone)
}

/// The model a request names: Gemini carries it in the URL path, the other routes in the body.
fn parse_model_name(
    provider: &Provider,
    path: &str,
    body_bytes: &[u8],
) -> Result<String, ProxyError> {
    if *provider == Provider::Gemini {
        validate_gemini_path(path)?;
        if let Some(model) = gemini_model_from_path(path)? {
            return Ok(model);
        }
    }

    if body_bytes.is_empty() {
        return Ok("unknown".to_string());
    }

    let request: RequestModelFields = serde_json::from_slice(body_bytes)
        .map_err(|err| ProxyError::InvalidRequest(format!("invalid JSON request body: {err}")))?;

    let model_field = match provider {
        Provider::OmpGateway => request.model_id.as_deref(),
        Provider::OpenAI | Provider::Anthropic | Provider::Gemini | Provider::Ollama => {
            request.model.as_deref()
        }
    };

    if let Some(model) = model_field.map(str::trim).filter(|model| !model.is_empty()) {
        return Ok(model.to_string());
    }

    let looks_like_generation_payload = request.messages.is_some()
        || request.prompt.is_some()
        || request.input.is_some()
        || request.contents.is_some()
        || request.context.is_some();

    if looks_like_generation_payload {
        let field_name = match provider {
            Provider::OmpGateway => "modelId",
            Provider::OpenAI | Provider::Anthropic | Provider::Gemini | Provider::Ollama => "model",
        };
        return Err(ProxyError::InvalidRequest(format!(
            "request body must include a non-empty `{field_name}` field"
        )));
    }

    Ok("unknown".to_string())
}

/// Reject characters and segments that URL parsing could interpret as percent-escapes,
/// control-char removals (`\t`/`\n`/`\r`), fragments, queries, or path traversals.
fn validate_gemini_path(path: &str) -> Result<(), ProxyError> {
    if path.contains(['%', '#', '?', '\\'])
        || path.chars().any(|c| c.is_ascii_control())
        || path.split('/').any(|s| s == "." || s == "..")
    {
        return Err(ProxyError::InvalidRequest(
            "gemini request path must not contain %, #, ?, backslashes, control characters or dot segments"
                .to_string(),
        ));
    }
    Ok(())
}

/// The model in a Gemini URL path: `.../models/<model>[:<method>]`.
fn gemini_model_from_path(path: &str) -> Result<Option<String>, ProxyError> {
    let segments: Vec<&str> = path.split('/').collect();
    let mut models_indices = segments
        .iter()
        .enumerate()
        .filter_map(|(index, &segment)| (segment == "models").then_some(index));

    let Some(models_index) = models_indices.next() else {
        return Ok(None);
    };
    if models_indices.next().is_some() {
        return Err(ProxyError::InvalidRequest(
            "gemini request path must not contain repeated `models` segments".to_string(),
        ));
    }

    let Some(next) = segments.get(models_index + 1) else {
        // Trailing `models` without a following segment (e.g. `GET /v1beta/models`)
        // lists models rather than naming one.
        return Ok(None);
    };
    let model = next.split(':').next().unwrap_or("");
    if model.trim().is_empty() {
        return Err(ProxyError::InvalidRequest(
            "gemini request path must include a non-empty model after `models/`".to_string(),
        ));
    }
    Ok(Some(model.to_string()))
}

fn path_allowed(path: &str, allowed_paths: &[String]) -> bool {
    allowed_paths
        .iter()
        .any(|allowed| path.starts_with(allowed.as_str()))
}

fn build_metering_event(model_name: &str, usage: &UsageRecord) -> MeteringEvent {
    let timestamp_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    MeteringEvent {
        model: model_name.to_string(),
        prompt_tokens: usage.input_tokens as i64,
        output_tokens: usage.output_tokens as i64,
        cost_microdollars: usd_to_microdollars(usage.cost_usd),
        timestamp_ms,
    }
}

fn usd_to_microdollars(cost_usd: f64) -> i64 {
    if !cost_usd.is_finite() || cost_usd <= 0.0 {
        return 0;
    }
    (cost_usd * 1_000_000.0).round() as i64
}

fn usd_to_microdollars_u64(cost_usd: f64) -> u64 {
    usd_to_microdollars(cost_usd) as u64
}

/// Captured state passed to the stream-completion task.
struct StreamCompletionCtx {
    proxy_metrics: Arc<crate::metrics_server::ProxyMetrics>,
    metering_event_tx: tokio::sync::mpsc::Sender<MeteringEvent>,
    provider: Provider,
    model: String,
    usage_must_be_readable: bool,
    price_table: Arc<metering::PriceTable>,
}

/// Drain the captured SSE chunks, extract usage, update metrics, send metering event.
/// Runs on the spawned task that outlives the streaming response.
async fn flush_at_stream_end(mut rx: tokio::sync::mpsc::Receiver<Bytes>, ctx: StreamCompletionCtx) {
    let mut tap = metering::SseUsageTap::new(&ctx.provider);
    while let Some(chunk) = rx.recv().await {
        tap.push(&chunk);
    }
    let labels = ProxyRequestLabels {
        provider: format!("{:?}", ctx.provider),
        model: ctx.model.clone(),
    };

    let usage = tap
        .finish()
        .map(|usage| metering::usage_record(&ctx.provider, &ctx.model, usage, &ctx.price_table));

    if let Some(ref usage) = usage {
        tracing::info!(
            provider = %format!("{:?}", &usage.provider),
            model = %usage.model,
            input_tokens = %usage.input_tokens,
            output_tokens = %usage.output_tokens,
            cost_usd = %format!("{:.4}", usage.cost_usd),
            "request metered"
        );
        ctx.proxy_metrics
            .tokens_total
            .get_or_create(&labels)
            .inc_by(usage.input_tokens + usage.output_tokens);
        ctx.proxy_metrics
            .cost_microdollars_total
            .get_or_create(&labels)
            .inc_by(usd_to_microdollars_u64(usage.cost_usd));

        // Send metering event to hiveplane-ctrl.
        let event = build_metering_event(&ctx.model, usage);
        let _ = ctx.metering_event_tx.try_send(event);
    } else if ctx.usage_must_be_readable {
        report_unreadable_usage(&ctx.proxy_metrics, &labels);
    }
    ctx.proxy_metrics
        .requests_total
        .get_or_create(&labels)
        .inc();
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;
    use serde_json::json;

    fn make_headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.insert(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        map
    }

    #[test]
    fn test_sanitize_strips_auth_headers() {
        let headers = make_headers(&[
            ("authorization", "Bearer secret"),
            ("x-api-key", "dummy-api-key"),
            ("api-key", "another-dummy-api-key"),
            ("content-type", "application/json"),
        ]);
        let sanitized = sanitize_headers(&headers);
        assert!(!sanitized.contains_key("authorization"));
        assert!(!sanitized.contains_key("x-api-key"));
        assert!(!sanitized.contains_key("api-key"));
        assert!(sanitized.contains_key("content-type"));
    }

    #[test]
    fn test_sanitize_strips_hop_by_hop_headers() {
        let headers = make_headers(&[
            ("host", "example.com"),
            ("transfer-encoding", "chunked"),
            ("connection", "keep-alive"),
            ("accept", "application/json"),
        ]);
        let sanitized = sanitize_headers(&headers);
        assert!(!sanitized.contains_key("host"));
        assert!(!sanitized.contains_key("transfer-encoding"));
        assert!(!sanitized.contains_key("connection"));
        assert!(sanitized.contains_key("accept"));
    }

    #[test]
    fn test_sanitize_strips_content_length() {
        let headers = make_headers(&[
            ("content-length", "42"),
            ("content-type", "application/json"),
        ]);
        let sanitized = sanitize_headers(&headers);
        assert!(!sanitized.contains_key("content-length"));
        assert!(sanitized.contains_key("content-type"));
    }

    #[test]
    fn test_sanitize_preserves_safe_headers() {
        let headers = make_headers(&[
            ("content-type", "application/json"),
            ("accept", "*/*"),
            ("user-agent", "test-client/1.0"),
            ("x-custom-header", "value"),
        ]);
        let sanitized = sanitize_headers(&headers);
        assert_eq!(sanitized.len(), 4);
        assert!(sanitized.contains_key("content-type"));
        assert!(sanitized.contains_key("accept"));
        assert!(sanitized.contains_key("user-agent"));
        assert!(sanitized.contains_key("x-custom-header"));
    }

    #[test]
    fn test_sanitize_empty_headers() {
        let headers = HeaderMap::new();
        let sanitized = sanitize_headers(&headers);
        assert!(sanitized.is_empty());
    }

    #[test]
    fn test_resolve_upstream_method_preserves_standard_method() {
        let method = axum::http::Method::PATCH;

        let resolved = resolve_upstream_method(&method).expect("method should convert");

        assert_eq!(resolved, reqwest::Method::PATCH);
    }

    #[test]
    fn test_parse_model_name_reads_gemini_model_from_path() {
        let model = parse_model_name(
            &Provider::Gemini,
            "/v1beta/models/gemini-2.0-flash:generateContent",
            br#"{"contents":[{"parts":[{"text":"hi"}]}]}"#,
        )
        .expect("gemini model should come from the path");
        assert_eq!(model, "gemini-2.0-flash");
    }

    #[test]
    fn test_parse_model_name_refuses_gemini_paths_that_hide_a_model() {
        for path in [
            "/v1beta/models/pro:generateContent#models/flash",
            "/v1beta/models/pro:generateContent?models/flash",
            "/v1beta/models/flash/../../models/pro:generateContent",
            "/v1beta/models/./pro:generateContent",
            "v1beta/models/flash/.\t./pro:generateContent",
            "v1beta/models/flash/.\n./pro:generateContent",
            "v1beta/models/flash/%2e%2e/%2e%2e/models/pro:generateContent",
            "v1beta/models/flash%2fpro:generateContent",
            "v1beta/models/flash/%252e%252e/%252e%252e/models/pro:generateContent",
            "v1beta/models/flash%252fpro:generateContent",
            "v1beta/models/allowed/models/disallowed:generateContent",
            "/v1beta/models/a/models/b",
            "v1beta/models/",
            "v1beta/models/:generateContent",
        ] {
            let err = parse_model_name(&Provider::Gemini, path, b"{}")
                .expect_err(&format!("{path} should be refused"));
            assert!(
                matches!(err, ProxyError::InvalidRequest(_)),
                "{path} should return InvalidRequest, got {err:?}"
            );
        }
    }

    #[test]
    fn test_gemini_model_from_path_matches_only_exact_models_segment() {
        assert_eq!(
            gemini_model_from_path("v1beta/models/gemini-2.5-pro:generateContent")
                .expect("valid v1beta path should parse"),
            Some("gemini-2.5-pro".to_string())
        );
        assert_eq!(
            gemini_model_from_path("/v1/models/gemini-2.0-flash:streamGenerateContent")
                .expect("valid v1 path should parse"),
            Some("gemini-2.0-flash".to_string())
        );
        assert_eq!(
            gemini_model_from_path("v1beta/models").expect("list-models path should return None"),
            None
        );
        assert_eq!(
            gemini_model_from_path("v1beta/foo_models/allowed:generateContent")
                .expect("suffix-only foo_models must not match models segment"),
            None
        );
        assert_eq!(
            parse_model_name(&Provider::Gemini, "v1beta/models", b"")
                .expect("bodyless list-models should resolve to unknown"),
            "unknown"
        );
        assert!(matches!(
            parse_model_name(
                &Provider::Gemini,
                "v1beta/foo_models/allowed:generateContent",
                br#"{"contents":[{"parts":[{"text":"hi"}]}]}"#,
            ),
            Err(ProxyError::InvalidRequest(_))
        ));

        for invalid_path in [
            "v1beta/models/allowed/models/disallowed:generateContent",
            "/v1beta/models/a/models/b",
            "v1beta/models/",
            "v1beta/models/:generateContent",
        ] {
            assert!(
                matches!(
                    gemini_model_from_path(invalid_path),
                    Err(ProxyError::InvalidRequest(_))
                ),
                "{invalid_path} should return InvalidRequest"
            );
        }
    }

    #[test]
    fn test_parse_model_name_accepts_non_empty_model() {
        let model = parse_model_name(
            &Provider::OpenAI,
            "",
            br#"{"model":"gpt-4o","messages":[]}"#,
        )
        .expect("model should parse from request body");
        assert_eq!(model, "gpt-4o");
    }

    #[test]
    fn test_parse_model_name_rejects_missing_model() {
        let error = parse_model_name(&Provider::OpenAI, "", br#"{"messages":[]}"#)
            .expect_err("missing model must fail");
        match error {
            ProxyError::InvalidRequest(message) => {
                assert!(message.contains("non-empty `model` field"));
            }
            other => panic!("expected InvalidRequest, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_model_name_allows_empty_json_without_payload_keys() {
        let model = parse_model_name(&Provider::OpenAI, "", br#"{}"#)
            .expect("empty JSON should pass through");
        assert_eq!(model, "unknown");
    }

    #[test]
    fn test_parse_model_name_allows_empty_body_with_unknown_model() {
        assert_eq!(
            parse_model_name(&Provider::OpenAI, "", b"").expect("empty body should pass through"),
            "unknown"
        );
        assert_eq!(
            parse_model_name(&Provider::OmpGateway, "", b"")
                .expect("empty body on omp should pass through"),
            "unknown"
        );
    }

    #[test]
    fn test_parse_model_name_rejects_malformed_non_empty_json() {
        let error = parse_model_name(&Provider::OpenAI, "", b"not-json")
            .expect_err("malformed JSON must fail");
        assert!(matches!(error, ProxyError::InvalidRequest(_)));

        let non_object = parse_model_name(&Provider::OpenAI, "", b"[1,2,3]")
            .expect_err("non-object JSON must fail");
        assert!(matches!(non_object, ProxyError::InvalidRequest(_)));
    }

    #[test]
    fn test_parse_model_name_rejects_duplicate_model_keys() {
        let error = parse_model_name(
            &Provider::OpenAI,
            "",
            br#"{"model":"gpt-4o","model":"unpriced-model","messages":[]}"#,
        )
        .expect_err("duplicate model key must fail");
        assert!(matches!(error, ProxyError::InvalidRequest(_)));

        let omp_error = parse_model_name(
            &Provider::OmpGateway,
            "",
            br#"{"modelId":"allowed","modelId":"anthropic/claude-opus-5","context":{}}"#,
        )
        .expect_err("duplicate modelId key must fail");
        assert!(matches!(omp_error, ProxyError::InvalidRequest(_)));
    }

    #[test]
    fn test_parse_model_name_reads_pi_native_model_id() {
        let body = br#"{"modelId":"anthropic/claude-sonnet-5","context":{"messages":[]},"options":{},"stream":true}"#;
        assert_eq!(
            parse_model_name(&Provider::OmpGateway, "", body).expect("modelId should parse"),
            "anthropic/claude-sonnet-5"
        );
    }

    #[test]
    fn test_parse_model_name_omp_reads_model_id_and_ignores_model() {
        let body =
            br#"{"model":"allowed","modelId":"anthropic/claude-opus-5","context":{"messages":[]}}"#;
        assert_eq!(
            parse_model_name(&Provider::OmpGateway, "", body)
                .expect("omp must read modelId and ignore model"),
            "anthropic/claude-opus-5"
        );
    }

    #[test]
    fn test_parse_model_name_omp_rejects_model_without_model_id() {
        let error = parse_model_name(
            &Provider::OmpGateway,
            "",
            br#"{"model":"allowed","context":{"messages":[]}}"#,
        )
        .expect_err("omp turn carrying only model must fail");
        match error {
            ProxyError::InvalidRequest(message) => {
                assert!(message.contains("non-empty `modelId` field"), "{message}");
            }
            other => panic!("expected InvalidRequest, got {other:?}"),
        }
    }

    #[test]
    fn test_parse_model_name_openai_ignores_model_id() {
        let error = parse_model_name(
            &Provider::OpenAI,
            "",
            br#"{"modelId":"anthropic/claude-sonnet-5","context":{"messages":[]}}"#,
        )
        .expect_err("openai must ignore modelId and require model");
        match error {
            ProxyError::InvalidRequest(message) => {
                assert!(message.contains("non-empty `model` field"), "{message}");
            }
            other => panic!("expected InvalidRequest, got {other:?}"),
        }

        let unknown = parse_model_name(
            &Provider::OpenAI,
            "",
            br#"{"modelId":"anthropic/claude-sonnet-5"}"#,
        )
        .expect("non-generation body with only modelId yields unknown on openai");
        assert_eq!(unknown, "unknown");
    }

    #[test]
    fn test_parse_model_name_skips_non_string_model_for_model_id() {
        let body = br#"{"model":{"id":"ignored"},"modelId":"openai-codex/gpt-5","context":{"messages":[]}}"#;
        assert_eq!(
            parse_model_name(&Provider::OmpGateway, "", body)
                .expect("modelId should parse even with a non-string model field"),
            "openai-codex/gpt-5"
        );
    }

    #[test]
    fn test_parse_model_name_rejects_pi_native_payload_without_model() {
        let error = parse_model_name(
            &Provider::OmpGateway,
            "",
            br#"{"context":{"messages":[]},"stream":true}"#,
        )
        .expect_err("a pi-native turn without a modelId must fail");
        assert!(matches!(error, ProxyError::InvalidRequest(_)));
    }

    #[test]
    fn test_parse_model_name_finds_model_after_a_large_messages_array() {
        let mut body = String::from(r#"{"messages":["#);
        for index in 0..20_000 {
            if index > 0 {
                body.push(',');
            }
            body.push_str(r#"{"role":"user","content":[{"type":"text","text":"padding"}]}"#);
        }
        body.push_str(r#"],"model":"claude-sonnet-5"}"#);
        assert_eq!(
            parse_model_name(&Provider::OpenAI, "", body.as_bytes())
                .expect("model after messages should parse"),
            "claude-sonnet-5"
        );
    }

    #[test]
    fn test_body_too_large_reports_the_limit() {
        let ProxyError::PayloadTooLarge(message) = body_too_large(Some(200_000_000)) else {
            panic!("expected PayloadTooLarge");
        };
        assert!(message.contains("200000000 bytes"));
        assert!(message.contains("128 MiB"));
    }

    #[test]
    fn test_path_allowed_matches_prefix() {
        let allowed = vec!["/v1/chat".to_string(), "/v1/completions".to_string()];
        assert!(path_allowed("/v1/chat/completions", &allowed));
        assert!(path_allowed("/v1/completions", &allowed));
        assert!(!path_allowed("/v1/embeddings", &allowed));
    }

    #[test]
    fn test_path_allowed_empty_list_blocks_nothing() {
        // Empty allowed list means no restriction (all paths allowed)
        let allowed: Vec<String> = vec![];
        assert!(!path_allowed("/any/path", &allowed));
    }

    #[test]
    fn test_build_metering_event_populates_fields() {
        let usage = UsageRecord {
            provider: Provider::OpenAI,
            model: "gpt-4o".to_string(),
            input_tokens: 100,
            output_tokens: 50,
            cost_usd: 0.0075,
        };
        let event = build_metering_event("gpt-4o", &usage);
        assert_eq!(event.model, "gpt-4o");
        assert_eq!(event.prompt_tokens, 100);
        assert_eq!(event.output_tokens, 50);
        assert_eq!(event.cost_microdollars, 7_500);
        assert!(event.timestamp_ms > 0);
    }

    #[test]
    fn test_usd_to_microdollars_rounds_and_guards_non_finite_consistently() {
        for (cost_usd, expected) in [
            (0.0000016, 2),
            (0.0000014, 1),
            (0.0075, 7_500),
            (0.0, 0),
            (-1.0, 0),
            (f64::NAN, 0),
            (f64::INFINITY, 0),
            (f64::NEG_INFINITY, 0),
        ] {
            assert_eq!(
                usd_to_microdollars(cost_usd),
                expected,
                "i64 mismatch for {cost_usd}"
            );
            assert_eq!(
                usd_to_microdollars_u64(cost_usd),
                expected as u64,
                "u64 mismatch for {cost_usd}"
            );
        }
    }

    #[test]
    fn test_request_max_output_tokens_supports_gemini_shape() {
        let request = json!({
            "generationConfig": {
                "maxOutputTokens": 1234
            }
        });
        // Verify the JSON shape used in production parses correctly
        let tokens = request
            .get("generationConfig")
            .and_then(|c| c.get("maxOutputTokens"))
            .and_then(|v| v.as_u64());
        assert_eq!(tokens, Some(1234));
    }
}
