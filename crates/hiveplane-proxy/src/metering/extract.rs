use crate::provider::Provider;

use super::{PriceTable, UsageRecord};

#[derive(Clone, Copy)]
struct UsagePaths {
    input: &'static [&'static str],
    output: &'static [&'static str],
}

#[derive(Clone, Copy)]
struct AnthropicSseSpec {
    start_event: &'static str,
    delta_event: &'static str,
    start_input: &'static [&'static str],
    delta_output: &'static [&'static str],
}

#[derive(Clone, Copy)]
struct NdjsonDoneSpec {
    done: &'static [&'static str],
    input: &'static [&'static str],
    output: &'static [&'static str],
}

#[derive(Clone, Copy)]
enum NonStreamingExtractor {
    JsonPaths(UsagePaths),
    NdjsonDone(NdjsonDoneSpec),
    PiMessage,
}

#[derive(Clone, Copy)]
enum SseExtractor {
    LastDataJson(UsagePaths),
    AnthropicEvents(AnthropicSseSpec),
    NdjsonDone(NdjsonDoneSpec),
    PiTerminalEvent,
}

/// One event of omp's pi-native stream, or its non-streaming `{"message": …}` body.
/// Only the fields metering needs are named; serde skips the rest without building them,
/// which matters because every streamed event repeats the whole message so far.
#[derive(serde::Deserialize)]
struct PiEvent {
    #[serde(rename = "type", default)]
    kind: Option<String>,
    /// Final message of a `done` event, and of a non-streaming response.
    #[serde(default)]
    message: Option<PiMessage>,
    /// Partial message of an `error` event: the tokens spent before the failure.
    #[serde(default)]
    error: Option<PiMessage>,
}

#[derive(serde::Deserialize)]
struct PiMessage {
    #[serde(default)]
    usage: Option<PiUsage>,
}

#[derive(serde::Deserialize)]
struct PiUsage {
    input: u64,
    output: u64,
    #[serde(rename = "cacheRead", default)]
    cache_read: u64,
    #[serde(rename = "cacheWrite", default)]
    cache_write: u64,
}

impl PiUsage {
    /// omp reports cached prompt tokens apart from `input`; a token budget counts both.
    fn tokens(&self) -> (u64, u64) {
        (self.input + self.cache_read + self.cache_write, self.output)
    }
}

#[derive(Clone, Copy)]
struct ProviderUsageConfig {
    non_streaming: NonStreamingExtractor,
    sse: SseExtractor,
}

const OPENAI_NON_STREAMING_PATHS: UsagePaths = UsagePaths {
    input: &["usage", "prompt_tokens"],
    output: &["usage", "completion_tokens"],
};
const ANTHROPIC_NON_STREAMING_PATHS: UsagePaths = UsagePaths {
    input: &["usage", "input_tokens"],
    output: &["usage", "output_tokens"],
};
const GEMINI_NON_STREAMING_PATHS: UsagePaths = UsagePaths {
    input: &["usageMetadata", "promptTokenCount"],
    output: &["usageMetadata", "candidatesTokenCount"],
};
const OLLAMA_NDJSON_SPEC: NdjsonDoneSpec = NdjsonDoneSpec {
    done: &["done"],
    input: &["prompt_eval_count"],
    output: &["eval_count"],
};
const ANTHROPIC_SSE_SPEC: AnthropicSseSpec = AnthropicSseSpec {
    start_event: "message_start",
    delta_event: "message_delta",
    start_input: &["message", "usage", "input_tokens"],
    delta_output: &["usage", "output_tokens"],
};

const OPENAI_CONFIG: ProviderUsageConfig = ProviderUsageConfig {
    non_streaming: NonStreamingExtractor::JsonPaths(OPENAI_NON_STREAMING_PATHS),
    sse: SseExtractor::LastDataJson(OPENAI_NON_STREAMING_PATHS),
};
const ANTHROPIC_CONFIG: ProviderUsageConfig = ProviderUsageConfig {
    non_streaming: NonStreamingExtractor::JsonPaths(ANTHROPIC_NON_STREAMING_PATHS),
    sse: SseExtractor::AnthropicEvents(ANTHROPIC_SSE_SPEC),
};
const GEMINI_CONFIG: ProviderUsageConfig = ProviderUsageConfig {
    non_streaming: NonStreamingExtractor::JsonPaths(GEMINI_NON_STREAMING_PATHS),
    sse: SseExtractor::LastDataJson(GEMINI_NON_STREAMING_PATHS),
};
const OLLAMA_CONFIG: ProviderUsageConfig = ProviderUsageConfig {
    non_streaming: NonStreamingExtractor::NdjsonDone(OLLAMA_NDJSON_SPEC),
    sse: SseExtractor::NdjsonDone(OLLAMA_NDJSON_SPEC),
};
const OMP_GATEWAY_CONFIG: ProviderUsageConfig = ProviderUsageConfig {
    non_streaming: NonStreamingExtractor::PiMessage,
    sse: SseExtractor::PiTerminalEvent,
};

/// Extract (input_tokens, output_tokens) from an OpenAI non-streaming response body.
pub fn extract_openai_usage(body: &[u8]) -> Option<(u64, u64)> {
    extract_json_usage(body, OPENAI_NON_STREAMING_PATHS)
}

/// Extract (input_tokens, output_tokens) from an Anthropic non-streaming response body.
pub fn extract_anthropic_usage(body: &[u8]) -> Option<(u64, u64)> {
    extract_json_usage(body, ANTHROPIC_NON_STREAMING_PATHS)
}

/// Extract (input_tokens, output_tokens) from a Gemini non-streaming response body.
pub fn extract_gemini_usage(body: &[u8]) -> Option<(u64, u64)> {
    extract_json_usage(body, GEMINI_NON_STREAMING_PATHS)
}

/// Extract (input_tokens, output_tokens) from an Ollama NDJSON response body.
pub fn extract_ollama_usage(body: &[u8]) -> Option<(u64, u64)> {
    extract_ndjson_done_usage(body, OLLAMA_NDJSON_SPEC)
}

/// Extract (input_tokens, output_tokens) from a non-streaming pi-native response body.
pub fn extract_pi_usage(body: &[u8]) -> Option<(u64, u64)> {
    let response: PiEvent = serde_json::from_slice(body).ok()?;
    Some(response.message?.usage?.tokens())
}

/// Usage carried by one line of a pi-native stream, when it is a terminal event.
fn pi_terminal_usage_from_line(line: &[u8]) -> Option<(u64, u64)> {
    let json = sse_data_json(std::str::from_utf8(line).ok()?)?;
    let event: PiEvent = serde_json::from_str(json).ok()?;
    let message = match event.kind.as_deref()? {
        "done" => event.message?,
        "error" => event.error?,
        _ => return None,
    };
    Some(message.usage?.tokens())
}

/// Collects token usage from a streamed response as its chunks pass through.
///
/// A pi-native stream repeats the whole message in every event, so it grows with the
/// square of the output length: 90 KB of text arrived as 92 MB of events in testing.
/// That stream is scanned one line at a time and never held; the other providers'
/// streams are linear and are buffered whole, as before.
pub struct SseUsageTap {
    provider: Provider,
    buffer: Vec<u8>,
    pi_usage: Option<(u64, u64)>,
}

impl SseUsageTap {
    pub fn new(provider: &Provider) -> Self {
        Self {
            provider: provider.clone(),
            buffer: Vec::new(),
            pi_usage: None,
        }
    }

    pub fn push(&mut self, chunk: &[u8]) {
        if !matches!(
            provider_usage_config(&self.provider).sse,
            SseExtractor::PiTerminalEvent
        ) {
            self.buffer.extend_from_slice(chunk);
            return;
        }
        for part in chunk.split_inclusive(|byte| *byte == b'\n') {
            self.buffer.extend_from_slice(part);
            if part.ends_with(b"\n") {
                self.take_pi_line();
            }
        }
    }

    pub fn finish(mut self) -> Option<(u64, u64)> {
        if matches!(
            provider_usage_config(&self.provider).sse,
            SseExtractor::PiTerminalEvent
        ) {
            self.take_pi_line();
            return self.pi_usage;
        }
        extract_usage_from_sse_chunks(&self.provider, &self.buffer)
    }

    fn take_pi_line(&mut self) {
        if let Some(usage) = pi_terminal_usage_from_line(&self.buffer) {
            self.pi_usage = Some(usage);
        }
        self.buffer.clear();
    }
}

/// Unified non-streaming extraction: dispatches to the provider strategy
/// and wraps the result in a `UsageRecord` with cost from the price table.
pub fn extract_usage_non_streaming(
    provider: &Provider,
    body: &[u8],
    model: &str,
    price_table: &PriceTable,
) -> Option<UsageRecord> {
    let config = provider_usage_config(provider);
    let (input_tokens, output_tokens) = match config.non_streaming {
        NonStreamingExtractor::JsonPaths(paths) => extract_json_usage(body, paths)?,
        NonStreamingExtractor::NdjsonDone(spec) => extract_ndjson_done_usage(body, spec)?,
        NonStreamingExtractor::PiMessage => extract_pi_usage(body)?,
    };

    Some(UsageRecord {
        provider: provider.clone(),
        model: model.to_string(),
        input_tokens,
        output_tokens,
        cost_usd: price_table.cost_usd(model, input_tokens, output_tokens),
    })
}

/// Extract (input_tokens, output_tokens) from accumulated SSE chunk bytes.
pub fn extract_usage_from_sse_chunks(provider: &Provider, chunks: &[u8]) -> Option<(u64, u64)> {
    match provider_usage_config(provider).sse {
        SseExtractor::LastDataJson(paths) => extract_last_sse_data_json_usage(chunks, paths),
        SseExtractor::AnthropicEvents(spec) => extract_anthropic_sse_usage(chunks, spec),
        SseExtractor::NdjsonDone(spec) => extract_ndjson_done_usage(chunks, spec),
        SseExtractor::PiTerminalEvent => chunks
            .split(|byte| *byte == b'\n')
            .filter_map(pi_terminal_usage_from_line)
            .next_back(),
    }
}

/// Inject `"stream_options": {"include_usage": true}` into an OpenAI request body
/// when `"stream": true` is present.
pub fn inject_openai_stream_options(body_bytes: &[u8]) -> Option<Vec<u8>> {
    let mut val: serde_json::Value = serde_json::from_slice(body_bytes).ok()?;
    if val["stream"].as_bool() != Some(true) {
        return None;
    }
    if let Some(obj) = val.as_object_mut() {
        obj.insert(
            "stream_options".to_string(),
            serde_json::json!({"include_usage": true}),
        );
    }
    serde_json::to_vec(&val).ok()
}

fn provider_usage_config(provider: &Provider) -> &'static ProviderUsageConfig {
    match provider {
        Provider::OpenAI => &OPENAI_CONFIG,
        Provider::Anthropic => &ANTHROPIC_CONFIG,
        Provider::Gemini => &GEMINI_CONFIG,
        Provider::Ollama => &OLLAMA_CONFIG,
        Provider::OmpGateway => &OMP_GATEWAY_CONFIG,
    }
}

fn extract_json_usage(body: &[u8], paths: UsagePaths) -> Option<(u64, u64)> {
    let value: serde_json::Value = serde_json::from_slice(body).ok()?;
    extract_usage_from_value(&value, paths)
}

fn extract_usage_from_value(value: &serde_json::Value, paths: UsagePaths) -> Option<(u64, u64)> {
    let input = u64_at_path(value, paths.input)?;
    let output = u64_at_path(value, paths.output)?;
    Some((input, output))
}

fn extract_last_sse_data_json_usage(chunks: &[u8], paths: UsagePaths) -> Option<(u64, u64)> {
    let text = std::str::from_utf8(chunks).ok()?;
    let mut result = None;

    for line in text.lines() {
        let Some(json_str) = sse_data_json(line) else {
            continue;
        };
        if json_str == "[DONE]" {
            continue;
        }

        let value: serde_json::Value = match serde_json::from_str(json_str) {
            Ok(value) => value,
            Err(_) => continue,
        };

        if let Some(tokens) = extract_usage_from_value(&value, paths) {
            result = Some(tokens);
        }
    }

    result
}

fn extract_anthropic_sse_usage(chunks: &[u8], spec: AnthropicSseSpec) -> Option<(u64, u64)> {
    let text = std::str::from_utf8(chunks).ok()?;
    let mut input_tokens = None;
    let mut output_tokens = None;

    for line in text.lines() {
        let Some(json_str) = sse_data_json(line) else {
            continue;
        };

        let value: serde_json::Value = match serde_json::from_str(json_str) {
            Ok(value) => value,
            Err(_) => continue,
        };

        match string_at_path(&value, &["type"]) {
            Some(event_type) if event_type == spec.start_event => {
                if let Some(tokens) = u64_at_path(&value, spec.start_input) {
                    input_tokens = Some(tokens);
                }
            }
            Some(event_type) if event_type == spec.delta_event => {
                if let Some(tokens) = u64_at_path(&value, spec.delta_output) {
                    output_tokens = Some(tokens);
                }
            }
            _ => {}
        }
    }

    Some((input_tokens?, output_tokens?))
}

fn extract_ndjson_done_usage(body: &[u8], spec: NdjsonDoneSpec) -> Option<(u64, u64)> {
    let text = std::str::from_utf8(body).ok()?;

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let value: serde_json::Value = match serde_json::from_str(line) {
            Ok(value) => value,
            Err(_) => continue,
        };

        if bool_at_path(&value, spec.done) == Some(true) {
            let input = u64_at_path(&value, spec.input)?;
            let output = u64_at_path(&value, spec.output)?;
            return Some((input, output));
        }
    }

    None
}

fn sse_data_json(line: &str) -> Option<&str> {
    let line = line.trim();
    line.strip_prefix("data:").map(str::trim)
}

fn u64_at_path(value: &serde_json::Value, path: &[&str]) -> Option<u64> {
    value_at_path(value, path)?.as_u64()
}

fn bool_at_path(value: &serde_json::Value, path: &[&str]) -> Option<bool> {
    value_at_path(value, path)?.as_bool()
}

fn string_at_path<'a>(value: &'a serde_json::Value, path: &[&str]) -> Option<&'a str> {
    value_at_path(value, path)?.as_str()
}

fn value_at_path<'a>(value: &'a serde_json::Value, path: &[&str]) -> Option<&'a serde_json::Value> {
    let mut current = value;
    for segment in path {
        current = current.get(*segment)?;
    }
    Some(current)
}
