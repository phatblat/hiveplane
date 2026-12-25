//! Shared gRPC contract between `hiveplane-proxy` and `hiveplane-ctrl`.

pub mod agent_stream {
    pub mod v1 {
        tonic::include_proto!("agent_stream.v1");
    }
}

pub use agent_stream::v1 as agent_stream_v1;

#[cfg(test)]
mod agent_stream_tests {
    use super::agent_stream_v1::{
        CtrlMessage, EnforcementState, Handshake, MeteringEvent, SafetyConfig, SidecarMessage,
        UsageSnapshot, ctrl_message::Payload as CtrlPayload,
        sidecar_message::Payload as SidecarPayload,
    };
    use prost::Message;

    fn roundtrip<M: Message + Default + PartialEq + std::fmt::Debug>(msg: &M) {
        let bytes = msg.encode_to_vec();
        let decoded = M::decode(bytes.as_slice()).expect("decode");
        assert_eq!(msg, &decoded);
    }

    #[test]
    fn handshake_roundtrip() {
        roundtrip(&SidecarMessage {
            payload: Some(SidecarPayload::Handshake(Handshake {
                agent_id: "agent-a".into(),
                namespace: "default".into(),
                task_id: "task-1".into(),
                pod_name: "pod-1".into(),
            })),
        });
    }

    #[test]
    fn metering_event_roundtrip() {
        roundtrip(&SidecarMessage {
            payload: Some(SidecarPayload::Metering(MeteringEvent {
                model: "gpt-4o".into(),
                prompt_tokens: 100,
                output_tokens: 50,
                cost_microdollars: 3_000,
                timestamp_ms: 1_700_000_000_000,
            })),
        });
    }

    #[test]
    fn usage_snapshot_roundtrip() {
        roundtrip(&SidecarMessage {
            payload: Some(SidecarPayload::Snapshot(UsageSnapshot {
                total_tokens_this_hour: 1_500,
                total_cost_microdollars_today: 42_000,
                snapshot_timestamp_ms: 1_700_000_005_000,
                oldest_token_timestamp_ms: 1_700_000_001_000,
                oldest_cost_timestamp_ms: 1_699_990_000_000,
            })),
        });
    }

    #[test]
    fn enforcement_state_roundtrip() {
        roundtrip(&CtrlMessage {
            payload: Some(CtrlPayload::State(EnforcementState {
                allow_traffic: true,
                budget_remaining_tokens: 50_000,
                budget_remaining_cost_microdollars: 4_500_000,
                allowed_models: vec!["gpt-4o".into(), "claude-3-5-sonnet".into()],
                fail_mode: "open".into(),
                safety: Some(SafetyConfig {
                    redaction_mode: "monitor".into(),
                    injection_mode: "enforce".into(),
                    allowed_paths: vec!["/v1/chat/completions".into()],
                }),
                cost_limited: true,
                throttle_requests_per_minute: 5,
            })),
        });
    }
}
