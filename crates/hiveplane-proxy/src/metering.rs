use crate::provider::Provider;

mod extract;
mod pricing;

pub use extract::{
    SseUsageTap, TokenUsage, extract_anthropic_usage, extract_gemini_usage, extract_ollama_usage,
    extract_openai_usage, extract_pi_usage, extract_usage_from_sse_chunks,
    extract_usage_non_streaming, inject_openai_stream_options, usage_record,
};
pub use pricing::{ModelPrice, PriceTable};

/// Token usage and cost for a single LLM request.
pub struct UsageRecord {
    pub provider: Provider,
    pub model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cost_usd: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens(usage: Option<TokenUsage>) -> Option<(u64, u64)> {
        usage.map(|u| (u.input_tokens, u.output_tokens))
    }

    // === extract_openai_usage ===

    #[test]
    fn test_extract_openai_usage_parses_tokens() {
        let body = br#"{"usage":{"prompt_tokens":42,"completion_tokens":137,"total_tokens":179}}"#;
        assert_eq!(extract_openai_usage(body), Some((42, 137)));
    }

    #[test]
    fn test_extract_openai_usage_returns_none_for_missing_usage() {
        let body = br#"{"choices":[]}"#;
        assert_eq!(extract_openai_usage(body), None);
    }

    #[test]
    fn test_extract_openai_usage_returns_none_for_malformed_json() {
        let body = b"not json";
        assert_eq!(extract_openai_usage(body), None);
    }

    // === extract_anthropic_usage ===

    #[test]
    fn test_extract_anthropic_usage_parses_tokens() {
        let body = br#"{"usage":{"input_tokens":42,"output_tokens":137}}"#;
        assert_eq!(extract_anthropic_usage(body), Some((42, 137)));
    }

    #[test]
    fn test_extract_anthropic_usage_returns_none_for_missing_usage() {
        let body = br#"{"content":[]}"#;
        assert_eq!(extract_anthropic_usage(body), None);
    }

    // === extract_gemini_usage ===

    #[test]
    fn test_extract_gemini_usage_parses_tokens() {
        let body = br#"{"usageMetadata":{"promptTokenCount":42,"candidatesTokenCount":137,"totalTokenCount":179}}"#;
        assert_eq!(extract_gemini_usage(body), Some((42, 137)));
    }

    #[test]
    fn test_extract_gemini_usage_returns_none_for_missing_metadata() {
        let body = br#"{"candidates":[]}"#;
        assert_eq!(extract_gemini_usage(body), None);
    }

    // === extract_ollama_usage ===

    #[test]
    fn test_extract_ollama_usage_parses_done_line() {
        let body = b"{\"model\":\"llama3\",\"done\":false,\"response\":\"hello\"}\n{\"model\":\"llama3\",\"done\":true,\"prompt_eval_count\":42,\"eval_count\":137}";
        assert_eq!(extract_ollama_usage(body), Some((42, 137)));
    }

    #[test]
    fn test_extract_ollama_usage_ignores_intermediate_lines() {
        let body = b"{\"done\":false,\"prompt_eval_count\":99,\"eval_count\":99}\n{\"done\":true,\"prompt_eval_count\":42,\"eval_count\":137}";
        assert_eq!(extract_ollama_usage(body), Some((42, 137)));
    }

    #[test]
    fn test_extract_ollama_usage_returns_none_if_no_done_line() {
        let body = b"{\"done\":false,\"prompt_eval_count\":42,\"eval_count\":137}";
        assert_eq!(extract_ollama_usage(body), None);
    }

    // === extract_usage_from_sse_chunks - OpenAI ===

    #[test]
    fn test_extract_openai_sse_parses_terminal_chunk() {
        let chunks = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":42,\"completion_tokens\":137}}\n\ndata: [DONE]\n";
        assert_eq!(
            tokens(extract_usage_from_sse_chunks(&Provider::OpenAI, chunks)),
            Some((42, 137))
        );
    }

    #[test]
    fn test_extract_openai_sse_returns_none_when_no_usage() {
        let chunks = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n";
        assert_eq!(
            tokens(extract_usage_from_sse_chunks(&Provider::OpenAI, chunks)),
            None
        );
    }

    // === extract_usage_from_sse_chunks - Anthropic ===

    #[test]
    fn test_extract_anthropic_sse_captures_input_and_output_tokens() {
        let chunks = b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":42,\"output_tokens\":0}}}\n\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":137}}\n\ndata: {\"type\":\"message_stop\"}\n";
        assert_eq!(
            tokens(extract_usage_from_sse_chunks(&Provider::Anthropic, chunks)),
            Some((42, 137))
        );
    }

    #[test]
    fn test_extract_anthropic_sse_returns_none_when_missing_events() {
        // Only message_delta, no message_start -> input_tokens missing
        let chunks = b"data: {\"type\":\"message_delta\",\"usage\":{\"output_tokens\":137}}\n";
        assert_eq!(
            tokens(extract_usage_from_sse_chunks(&Provider::Anthropic, chunks)),
            None
        );
    }

    // === extract_usage_from_sse_chunks - Gemini ===

    #[test]
    fn test_extract_gemini_sse_parses_usage_metadata() {
        let chunks = b"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}]}\n\ndata: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"!\"}]}}],\"usageMetadata\":{\"promptTokenCount\":42,\"candidatesTokenCount\":137}}\n";
        assert_eq!(
            tokens(extract_usage_from_sse_chunks(&Provider::Gemini, chunks)),
            Some((42, 137))
        );
    }

    // === extract_usage_from_sse_chunks - Ollama ===

    #[test]
    fn test_extract_ollama_sse_delegates_to_ndjson_parser() {
        let chunks = b"{\"done\":false,\"response\":\"hi\"}\n{\"done\":true,\"prompt_eval_count\":42,\"eval_count\":137}";
        assert_eq!(
            tokens(extract_usage_from_sse_chunks(&Provider::Ollama, chunks)),
            Some((42, 137))
        );
    }

    // === PriceTable::cost_usd ===

    #[test]
    fn test_cost_usd_gpt4o_known_model() {
        let table = PriceTable::embedded();
        // gpt-4o: input=$2.50/1M, output=$10.00/1M
        // 1000 input + 500 output = (1000/1M * 2.50) + (500/1M * 10.00)
        // = 0.0025 + 0.005 = 0.0075
        let cost = table.cost_usd("gpt-4o", 1000, 500);
        assert!(
            (cost - 0.0075).abs() < 1e-10,
            "Expected 0.0075, got {}",
            cost
        );
    }

    #[test]
    fn test_cost_usd_unknown_model_returns_zero() {
        let table = PriceTable::embedded();
        let cost = table.cost_usd("unknown-model-xyz", 1_000_000, 1_000_000);
        assert_eq!(cost, 0.0);
    }

    #[test]
    fn test_cost_usd_ollama_llama3_returns_zero() {
        let table = PriceTable::embedded();
        let cost = table.cost_usd("llama3", 100_000, 50_000);
        assert_eq!(cost, 0.0);
    }

    // === omp pi-native ===

    /// Captured from `omp auth-gateway` 19.8.6 (`tests/fixtures/pi-native-stream.sse`).
    const PI_STREAM: &[u8] = include_bytes!("../tests/fixtures/pi-native-stream.sse");

    #[test]
    fn test_extract_pi_usage_counts_cached_tokens_as_input() {
        let body = br#"{"message":{"role":"assistant","content":[],"usage":{"input":81,"output":7,"cacheRead":30,"cacheWrite":5,"totalTokens":123}}}"#;
        assert_eq!(tokens(extract_pi_usage(body)), Some((116, 7)));
    }

    #[test]
    fn test_extract_pi_sse_reads_the_done_event_of_a_captured_stream() {
        assert_eq!(
            tokens(extract_usage_from_sse_chunks(
                &Provider::OmpGateway,
                PI_STREAM
            )),
            Some((111, 7))
        );
    }

    #[test]
    fn test_pi_done_event_reports_its_cost() {
        let line = b"data: {\"type\":\"done\",\"message\":{\"usage\":{\"input\":10,\"output\":2,\"cost\":{\"total\":0.0123}}}}\n\n";
        let usage = extract_usage_from_sse_chunks(&Provider::OmpGateway, line).unwrap();
        assert_eq!(usage.reported_cost_usd, Some(0.0123));
        let body = br#"{"message":{"usage":{"input":1,"output":1}}}"#;
        assert_eq!(extract_pi_usage(body).unwrap().reported_cost_usd, None);
        let empty_cost = br#"{"message":{"usage":{"input":1,"output":1,"cost":{}}}}"#;
        assert_eq!(
            extract_pi_usage(empty_cost).unwrap().reported_cost_usd,
            None
        );
    }

    #[test]
    fn test_usage_record_falls_back_for_missing_zero_or_invalid_omp_cost() {
        let table = PriceTable::embedded();
        // claude-sonnet-4-6: input=$3/1M, output=$15/1M -> 100k in + 20k out = $0.30 + $0.30 = $0.60
        let expected = 0.6;

        for reported_cost_usd in [
            None,
            Some(0.0),
            Some(-0.5),
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
        ] {
            let record = usage_record(
                &Provider::OmpGateway,
                "anthropic/claude-sonnet-4-6",
                TokenUsage {
                    input_tokens: 100_000,
                    output_tokens: 20_000,
                    reported_cost_usd,
                },
                &table,
            );
            assert!(
                (record.cost_usd - expected).abs() < 1e-10,
                "expected fallback {expected} for reported_cost_usd={reported_cost_usd:?}, got {}",
                record.cost_usd
            );
        }

        // Positive finite reported cost wins over the price table.
        let reported = usage_record(
            &Provider::OmpGateway,
            "anthropic/claude-sonnet-4-6",
            TokenUsage {
                input_tokens: 100_000,
                output_tokens: 20_000,
                reported_cost_usd: Some(0.42),
            },
            &table,
        );
        assert_eq!(reported.cost_usd, 0.42);

        // Zero reported cost with zero tokens stays $0.00.
        let zero_tokens = usage_record(
            &Provider::OmpGateway,
            "anthropic/claude-sonnet-4-6",
            TokenUsage {
                input_tokens: 0,
                output_tokens: 0,
                reported_cost_usd: Some(0.0),
            },
            &table,
        );
        assert_eq!(zero_tokens.cost_usd, 0.0);
    }

    #[test]
    fn test_sse_usage_tap_reads_pi_stream_split_at_every_byte() {
        let mut tap = SseUsageTap::new(&Provider::OmpGateway);
        for byte in PI_STREAM {
            tap.push(std::slice::from_ref(byte));
        }
        assert_eq!(tokens(tap.finish()), Some((111, 7)));
    }

    #[test]
    fn test_sse_usage_tap_reads_usage_from_a_pi_error_event() {
        let mut tap = SseUsageTap::new(&Provider::OmpGateway);
        tap.push(
            b"data: {\"type\":\"start\",\"partial\":{\"usage\":{\"input\":0,\"output\":0}}}\n\n",
        );
        tap.push(b"data: {\"type\":\"error\",\"reason\":\"aborted\",\"error\":{\"usage\":{\"input\":40,\"output\":3}}}\n\ndata: [DONE]\n\n");
        assert_eq!(tokens(tap.finish()), Some((40, 3)));
    }

    #[test]
    fn test_sse_usage_tap_ignores_usage_in_pi_partial_events() {
        let mut tap = SseUsageTap::new(&Provider::OmpGateway);
        tap.push(b"data: {\"type\":\"text_end\",\"partial\":{\"usage\":{\"input\":81,\"output\":7}}}\n\n");
        assert_eq!(tokens(tap.finish()), None);
    }

    #[test]
    fn test_sse_usage_tap_matches_buffered_extraction_for_openai() {
        let chunks = b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":42,\"completion_tokens\":137}}\n\ndata: [DONE]\n";
        let mut tap = SseUsageTap::new(&Provider::OpenAI);
        for part in chunks.chunks(7) {
            tap.push(part);
        }
        assert_eq!(tokens(tap.finish()), Some((42, 137)));
    }

    // === extract_usage_non_streaming ===

    #[test]
    fn test_extract_usage_non_streaming_openai_returns_usage_record() {
        let table = PriceTable::embedded();
        let body = br#"{"usage":{"prompt_tokens":1000,"completion_tokens":500}}"#;
        let record = extract_usage_non_streaming(&Provider::OpenAI, body, "gpt-4o", &table)
            .expect("should extract usage");
        assert_eq!(record.provider, Provider::OpenAI);
        assert_eq!(record.model, "gpt-4o");
        assert_eq!(record.input_tokens, 1000);
        assert_eq!(record.output_tokens, 500);
        assert!((record.cost_usd - 0.0075).abs() < 1e-10);
    }

    #[test]
    fn test_extract_usage_non_streaming_returns_none_on_missing_usage() {
        let table = PriceTable::embedded();
        let body = br#"{"choices":[]}"#;
        let record = extract_usage_non_streaming(&Provider::OpenAI, body, "gpt-4o", &table);
        assert!(record.is_none());
    }

    // === inject_openai_stream_options ===

    #[test]
    fn test_inject_stream_options_adds_field_when_stream_true() {
        let body = br#"{"model":"gpt-4o","stream":true,"messages":[]}"#;
        let result = inject_openai_stream_options(body).expect("should inject");
        let val: serde_json::Value = serde_json::from_slice(&result).unwrap();
        assert_eq!(
            val["stream_options"]["include_usage"],
            serde_json::json!(true)
        );
        assert_eq!(val["stream"], serde_json::json!(true));
    }

    #[test]
    fn test_inject_stream_options_returns_none_when_stream_false() {
        let body = br#"{"model":"gpt-4o","stream":false,"messages":[]}"#;
        assert!(inject_openai_stream_options(body).is_none());
    }

    #[test]
    fn test_inject_stream_options_returns_none_when_stream_missing() {
        let body = br#"{"model":"gpt-4o","messages":[]}"#;
        assert!(inject_openai_stream_options(body).is_none());
    }

    #[test]
    fn test_inject_stream_options_returns_none_for_invalid_json() {
        let body = b"not json";
        assert!(inject_openai_stream_options(body).is_none());
    }
}
