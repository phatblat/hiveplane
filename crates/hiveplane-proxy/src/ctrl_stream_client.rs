//! gRPC stream client for hiveplane-ctrl.
//!
//! Streams `SidecarMessage`s (Handshake + UsageSnapshot + MeteringEvents) to
//! hiveplane-ctrl and applies received `EnforcementState` updates to the local
//! watch channel. Reconnects with exponential back-off on any transport error.

use std::{
    collections::VecDeque,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use hiveplane_grpc::agent_stream_v1::{
    CtrlMessage, Handshake, MeteringEvent, SidecarMessage, UsageSnapshot,
    agent_stream_service_client::AgentStreamServiceClient, ctrl_message::Payload as CtrlPayload,
    sidecar_message::Payload as SidecarPayload,
};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, metadata::MetadataValue};

/// Enforcement state cached from hiveplane-ctrl.
#[derive(Debug, Clone)]
pub struct CachedEnforcementState {
    pub allow_traffic: bool,
    pub budget_remaining_tokens: i64,
    pub budget_remaining_cost_microdollars: i64,
    pub allowed_models: Vec<String>,
    pub fail_mode: String,
    pub safety_allowed_paths: Vec<String>,
    /// A cost budget is set, so a model without a price cannot be metered.
    pub cost_limited: bool,
    /// Active throttle limit in requests per minute (`0` = not throttled).
    pub throttle_requests_per_minute: u32,
    pub ctrl_connected: bool,
    pub disconnected_since: Option<Instant>,
}

impl Default for CachedEnforcementState {
    fn default() -> Self {
        Self {
            allow_traffic: true,
            budget_remaining_tokens: i64::MAX,
            budget_remaining_cost_microdollars: i64::MAX,
            allowed_models: vec![],
            fail_mode: "open".into(),
            safety_allowed_paths: vec![],
            cost_limited: false,
            throttle_requests_per_minute: 0,
            ctrl_connected: false,
            disconnected_since: None,
        }
    }
}

impl CachedEnforcementState {
    /// Active throttle limit in requests per minute, or `0` when not throttled
    /// or when fail-open has lifted enforcement after the disconnect grace period.
    pub fn active_throttle_rpm(&self, grace_secs: u64) -> u32 {
        if !self.ctrl_connected
            && self
                .disconnected_since
                .is_none_or(|since| since.elapsed().as_secs() >= grace_secs)
            && self.fail_mode != "closed"
        {
            return 0;
        }
        self.throttle_requests_per_minute
    }

    /// Check if a request for `model` is allowed. Returns `None` to allow, or
    /// `Some(reason)` to block.
    pub fn check_allowed(&self, model: &str, grace_secs: u64) -> Option<String> {
        if !self.ctrl_connected
            && self
                .disconnected_since
                .is_none_or(|since| since.elapsed().as_secs() >= grace_secs)
        {
            return match self.fail_mode.as_str() {
                "closed" => Some("ctrl disconnected: fail-closed mode".into()),
                _ => None,
            };
        }

        if !self.allow_traffic {
            return Some("budget exceeded".into());
        }

        if !self.allowed_models.is_empty() && !self.allowed_models.iter().any(|m| m == model) {
            return Some(format!("model not allowed: {model}"));
        }

        None
    }
}

/// Default grace period: allow traffic for 30 s after ctrl disconnect before
/// applying `fail_mode`.
pub const GRACE_SECS: u64 = 30;

const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(60);
const TOKEN_WINDOW_MS: i64 = 60 * 60 * 1_000;
const COST_WINDOW_MS: i64 = 24 * 60 * 60 * 1_000;

#[derive(Debug, Clone)]
struct UsageSample {
    timestamp_ms: i64,
    tokens: i64,
    cost_microdollars: i64,
}

#[derive(Debug, Default)]
struct UsageAccumulator {
    token_events: VecDeque<UsageSample>,
    cost_events: VecDeque<UsageSample>,
}

impl UsageAccumulator {
    fn record_event(&mut self, event: MeteringEvent) {
        let sample = UsageSample {
            timestamp_ms: event.timestamp_ms,
            tokens: event
                .prompt_tokens
                .saturating_add(event.output_tokens)
                .max(0),
            cost_microdollars: event.cost_microdollars.max(0),
        };
        if sample.tokens > 0 {
            self.token_events.push_back(sample.clone());
        }
        if sample.cost_microdollars > 0 {
            self.cost_events.push_back(sample);
        }
        self.prune(event.timestamp_ms);
    }

    fn snapshot(&mut self, now_ms: i64) -> UsageSnapshot {
        self.prune(now_ms);
        UsageSnapshot {
            total_tokens_this_hour: self.token_events.iter().map(|sample| sample.tokens).sum(),
            total_cost_microdollars_today: self
                .cost_events
                .iter()
                .map(|sample| sample.cost_microdollars)
                .sum(),
            snapshot_timestamp_ms: now_ms,
            oldest_token_timestamp_ms: self
                .token_events
                .iter()
                .map(|sample| sample.timestamp_ms)
                .min()
                .unwrap_or(0),
            oldest_cost_timestamp_ms: self
                .cost_events
                .iter()
                .map(|sample| sample.timestamp_ms)
                .min()
                .unwrap_or(0),
        }
    }

    fn prune(&mut self, now_ms: i64) {
        prune_window(&mut self.token_events, now_ms, TOKEN_WINDOW_MS);
        prune_window(&mut self.cost_events, now_ms, COST_WINDOW_MS);
    }
}

fn prune_window(events: &mut VecDeque<UsageSample>, now_ms: i64, window_ms: i64) {
    let cutoff_ms = now_ms.saturating_sub(window_ms);
    events.retain(|sample| sample.timestamp_ms >= cutoff_ms);
}

fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as i64)
        .unwrap_or(0)
}

/// Read the projected workload identity token, trimmed; `None` when missing or empty.
fn read_workload_token(path: &str) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty())
}

/// Spawn the ctrl gRPC stream client as a background task.
///
/// - Sends `UsageSnapshot`s on connect and `MeteringEvent`s from `event_rx`.
/// - Pushes received `EnforcementState` updates to `enforcement_tx`.
/// - On disconnect, marks `ctrl_connected = false` with a `disconnected_since`
///   timestamp.
/// - Reconnects with exponential backoff.
#[allow(clippy::too_many_arguments)]
pub fn spawn(
    endpoint: String,
    agent_id: String,
    namespace: String,
    pod_name: String,
    task_id: String,
    shared_token: Option<String>,
    workload_token_path: String,
    event_rx: mpsc::Receiver<MeteringEvent>,
    enforcement_tx: watch::Sender<CachedEnforcementState>,
) {
    tokio::spawn(run(
        endpoint,
        agent_id,
        namespace,
        pod_name,
        task_id,
        shared_token,
        workload_token_path,
        event_rx,
        enforcement_tx,
    ));
}

#[allow(clippy::too_many_arguments)]
async fn run(
    endpoint: String,
    agent_id: String,
    namespace: String,
    pod_name: String,
    task_id: String,
    shared_token: Option<String>,
    workload_token_path: String,
    mut event_rx: mpsc::Receiver<MeteringEvent>,
    enforcement_tx: watch::Sender<CachedEnforcementState>,
) {
    let mut backoff = Duration::from_secs(2);
    let mut usage_accumulator = UsageAccumulator::default();
    loop {
        match connect_and_stream(
            &endpoint,
            &agent_id,
            &namespace,
            &pod_name,
            &task_id,
            shared_token.as_deref(),
            &workload_token_path,
            &mut event_rx,
            &enforcement_tx,
            &mut usage_accumulator,
        )
        .await
        {
            Ok(()) => tracing::info!(agent = %agent_id, "ctrl_stream: stream closed"),
            Err(e) => tracing::warn!(
                error = %e,
                agent = %agent_id,
                delay_secs = backoff.as_secs(),
                "ctrl_stream: error, reconnecting"
            ),
        }
        let was_connected = enforcement_tx.borrow().ctrl_connected;
        enforcement_tx.send_modify(|s| {
            if s.ctrl_connected {
                s.ctrl_connected = false;
                s.disconnected_since = Some(Instant::now());
            }
        });
        if was_connected {
            backoff = Duration::from_secs(2);
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(RECONNECT_MAX_DELAY);
    }
}

#[allow(clippy::too_many_arguments)]
async fn connect_and_stream(
    endpoint: &str,
    agent_id: &str,
    namespace: &str,
    pod_name: &str,
    task_id: &str,
    shared_token: Option<&str>,
    workload_token_path: &str,
    event_rx: &mut mpsc::Receiver<MeteringEvent>,
    enforcement_tx: &watch::Sender<CachedEnforcementState>,
    usage_accumulator: &mut UsageAccumulator,
) -> anyhow::Result<()> {
    let channel = tonic::transport::Endpoint::from_shared(endpoint.to_string())?
        .connect()
        .await?;
    let mut client = AgentStreamServiceClient::new(channel);
    let workload_token = read_workload_token(workload_token_path);

    let (sidecar_tx, sidecar_rx) = mpsc::channel::<SidecarMessage>(16);

    send_initial_stream_messages(
        &sidecar_tx,
        agent_id,
        namespace,
        pod_name,
        task_id,
        usage_accumulator,
        unix_millis(),
    )
    .await?;

    tracing::info!(agent = %agent_id, endpoint, "ctrl_stream: connected");

    let mut ctrl_stream = client
        .stream(build_stream_request(
            sidecar_rx,
            shared_token,
            workload_token.as_deref(),
        )?)
        .await?
        .into_inner();

    // Use tokio::select! to multiplex:
    //   - inbound MeteringEvents -> forward to sidecar_tx
    //   - inbound CtrlMessages  -> apply EnforcementState to enforcement_tx
    loop {
        tokio::select! {
            maybe_event = event_rx.recv() => {
                match maybe_event {
                    Some(event) => {
                        usage_accumulator.record_event(event.clone());
                        if sidecar_tx
                            .send(SidecarMessage {
                                payload: Some(SidecarPayload::Metering(event)),
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    None => break,
                }
            }
            maybe_msg = ctrl_stream.message() => {
                match maybe_msg? {
                    Some(CtrlMessage { payload: Some(CtrlPayload::State(s)) }) => {
                        // The fail mode comes from the operator (`HIVEPLANE_FAIL_MODE`, the
                        // same value it registers with ctrl). ctrl answers "open" for an agent
                        // it has no config for, which must not downgrade a closed proxy.
                        let fail_mode = enforcement_tx.borrow().fail_mode.clone();
                        let _ = enforcement_tx.send(CachedEnforcementState {
                            allow_traffic: s.allow_traffic,
                            budget_remaining_tokens: s.budget_remaining_tokens,
                            budget_remaining_cost_microdollars: s
                                .budget_remaining_cost_microdollars,
                            allowed_models: s.allowed_models,
                            fail_mode,
                            safety_allowed_paths: s.safety
                                .map(|sc| sc.allowed_paths)
                                .unwrap_or_default(),
                            cost_limited: s.cost_limited,
                            throttle_requests_per_minute: s.throttle_requests_per_minute,
                            ctrl_connected: true,
                            disconnected_since: None,
                        });
                    }
                    Some(_) => {} // unknown / future payload variants
                    None => break,
                }
            }
        }
    }

    Ok(())
}

async fn send_initial_stream_messages(
    sidecar_tx: &mpsc::Sender<SidecarMessage>,
    agent_id: &str,
    namespace: &str,
    pod_name: &str,
    task_id: &str,
    usage_accumulator: &mut UsageAccumulator,
    now_ms: i64,
) -> anyhow::Result<()> {
    sidecar_tx
        .send(SidecarMessage {
            payload: Some(SidecarPayload::Handshake(Handshake {
                agent_id: agent_id.to_string(),
                namespace: namespace.to_string(),
                task_id: task_id.to_string(),
                pod_name: pod_name.to_string(),
            })),
        })
        .await?;

    sidecar_tx
        .send(SidecarMessage {
            payload: Some(SidecarPayload::Snapshot(usage_accumulator.snapshot(now_ms))),
        })
        .await?;

    Ok(())
}

fn build_stream_request(
    sidecar_rx: mpsc::Receiver<SidecarMessage>,
    shared_token: Option<&str>,
    workload_token: Option<&str>,
) -> anyhow::Result<Request<ReceiverStream<SidecarMessage>>> {
    let mut request = Request::new(ReceiverStream::new(sidecar_rx));
    if let Some(token) = shared_token.filter(|token| !token.is_empty()) {
        let value = MetadataValue::try_from(format!("Bearer {token}"))?;
        request.metadata_mut().insert("authorization", value);
    }
    if let Some(token) = workload_token.filter(|token| !token.is_empty()) {
        let value = MetadataValue::try_from(token)?;
        request
            .metadata_mut()
            .insert("x-hiveplane-workload-token", value);
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_allowed_blocks_after_grace_period_in_fail_closed() {
        let state = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - Duration::from_secs(60)),
            fail_mode: "closed".into(),
            ..Default::default()
        };
        assert!(state.check_allowed("gpt-4o", 30).is_some());
    }

    #[test]
    fn check_allowed_passes_during_grace_period_in_fail_closed() {
        let state = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - Duration::from_secs(5)),
            fail_mode: "closed".into(),
            ..Default::default()
        };
        assert!(state.check_allowed("gpt-4o", 30).is_none());
    }

    #[test]
    fn check_allowed_refuses_before_first_connection_in_closed_mode() {
        let state = CachedEnforcementState {
            fail_mode: "closed".into(),
            ..Default::default()
        };
        assert_eq!(
            state.check_allowed("gpt-4o", 30).as_deref(),
            Some("ctrl disconnected: fail-closed mode")
        );
    }

    #[test]
    fn check_allowed_allows_before_first_connection_in_open_mode() {
        let state = CachedEnforcementState::default();
        assert!(state.check_allowed("gpt-4o", 30).is_none());
    }

    #[test]
    fn read_workload_token_trims_and_ignores_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("token");
        assert_eq!(read_workload_token(path.to_str().unwrap()), None);

        std::fs::write(&path, "  \n").unwrap();
        assert_eq!(read_workload_token(path.to_str().unwrap()), None);

        std::fs::write(&path, "projected-token\n").unwrap();
        assert_eq!(
            read_workload_token(path.to_str().unwrap()).as_deref(),
            Some("projected-token")
        );
    }

    #[test]
    fn check_allowed_passes_in_fail_open_even_after_grace() {
        let state = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - Duration::from_secs(60)),
            fail_mode: "open".into(),
            ..Default::default()
        };
        assert!(state.check_allowed("gpt-4o", 30).is_none());
    }

    #[test]
    fn check_allowed_blocks_when_budget_exceeded() {
        let state = CachedEnforcementState {
            allow_traffic: false,
            ctrl_connected: true,
            ..Default::default()
        };
        assert!(state.check_allowed("gpt-4o", 30).is_some());
    }

    #[test]
    fn check_allowed_blocks_disallowed_model() {
        let state = CachedEnforcementState {
            ctrl_connected: true,
            allowed_models: vec!["gpt-4o".into()],
            ..Default::default()
        };
        assert!(state.check_allowed("claude-3", 30).is_some());
    }

    #[test]
    fn check_allowed_passes_when_no_model_restriction() {
        let state = CachedEnforcementState {
            ctrl_connected: true,
            ..Default::default()
        };
        assert!(state.check_allowed("any-model", 30).is_none());
    }

    #[test]
    fn cached_enforcement_state_defaults_cost_budget_to_integer_max() {
        assert_eq!(
            CachedEnforcementState::default().budget_remaining_cost_microdollars,
            i64::MAX
        );
    }

    #[test]
    fn active_throttle_rpm_respects_connection_grace_and_fail_mode() {
        let connected = CachedEnforcementState {
            ctrl_connected: true,
            throttle_requests_per_minute: 3,
            ..Default::default()
        };
        assert_eq!(connected.active_throttle_rpm(30), 3);

        let within_grace = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - Duration::from_secs(5)),
            fail_mode: "open".into(),
            throttle_requests_per_minute: 3,
            ..Default::default()
        };
        assert_eq!(within_grace.active_throttle_rpm(30), 3);

        let after_grace_open = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - Duration::from_secs(60)),
            fail_mode: "open".into(),
            throttle_requests_per_minute: 3,
            ..Default::default()
        };
        assert_eq!(after_grace_open.active_throttle_rpm(30), 0);

        let after_grace_closed = CachedEnforcementState {
            ctrl_connected: false,
            disconnected_since: Some(Instant::now() - Duration::from_secs(60)),
            fail_mode: "closed".into(),
            throttle_requests_per_minute: 3,
            ..Default::default()
        };
        assert_eq!(after_grace_closed.active_throttle_rpm(30), 3);
    }

    #[test]
    fn build_stream_request_adds_bearer_auth_when_token_is_present() {
        let (_tx, rx) = mpsc::channel::<SidecarMessage>(1);

        let request =
            build_stream_request(rx, Some("shared-token"), None).expect("request should build");

        assert_eq!(
            request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
            Some("Bearer shared-token")
        );
    }

    #[test]
    fn build_stream_request_omits_bearer_auth_when_token_is_absent() {
        let (_tx, rx) = mpsc::channel::<SidecarMessage>(1);

        let request = build_stream_request(rx, None, None).expect("request should build");

        assert!(request.metadata().get("authorization").is_none());
    }

    #[test]
    fn build_stream_request_adds_workload_token_without_changing_shared_auth() {
        let (_tx, rx) = mpsc::channel::<SidecarMessage>(1);

        let request = build_stream_request(rx, Some("shared-token"), Some("workload-token"))
            .expect("request should build");

        assert_eq!(
            request
                .metadata()
                .get("authorization")
                .and_then(|value| value.to_str().ok()),
            Some("Bearer shared-token")
        );
        assert_eq!(
            request
                .metadata()
                .get("x-hiveplane-workload-token")
                .and_then(|value| value.to_str().ok()),
            Some("workload-token")
        );
    }

    #[test]
    fn usage_accumulator_builds_windowed_snapshot() {
        let mut accumulator = UsageAccumulator::default();

        accumulator.record_event(MeteringEvent {
            model: "old-token".into(),
            prompt_tokens: 10,
            output_tokens: 5,
            cost_microdollars: 250_000,
            timestamp_ms: 1_000,
        });
        accumulator.record_event(MeteringEvent {
            model: "recent-token".into(),
            prompt_tokens: 20,
            output_tokens: 7,
            cost_microdollars: 750_000,
            timestamp_ms: 3_605_000,
        });

        let snapshot = accumulator.snapshot(3_605_000);

        assert_eq!(snapshot.total_tokens_this_hour, 27);
        assert_eq!(snapshot.total_cost_microdollars_today, 1_000_000);
        assert_eq!(snapshot.snapshot_timestamp_ms, 3_605_000);
        assert_eq!(snapshot.oldest_token_timestamp_ms, 3_605_000);
        assert_eq!(snapshot.oldest_cost_timestamp_ms, 1_000);
    }

    #[test]
    fn usage_accumulator_empty_snapshot_reports_zero_oldest_timestamps() {
        let mut accumulator = UsageAccumulator::default();
        let snapshot = accumulator.snapshot(5_000);

        assert_eq!(snapshot.total_tokens_this_hour, 0);
        assert_eq!(snapshot.total_cost_microdollars_today, 0);
        assert_eq!(snapshot.snapshot_timestamp_ms, 5_000);
        assert_eq!(snapshot.oldest_token_timestamp_ms, 0);
        assert_eq!(snapshot.oldest_cost_timestamp_ms, 0);
    }

    #[test]
    fn usage_accumulator_ignores_zero_cost_or_zero_token_events_for_oldest_timestamps() {
        let mut accumulator = UsageAccumulator::default();
        accumulator.record_event(MeteringEvent {
            model: "ollama/llama3".into(),
            prompt_tokens: 50,
            output_tokens: 10,
            cost_microdollars: 0,
            timestamp_ms: 1_000,
        });
        accumulator.record_event(MeteringEvent {
            model: "gpt-4o".into(),
            prompt_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 500,
            timestamp_ms: 5_000,
        });

        let snapshot = accumulator.snapshot(10_000);
        assert_eq!(snapshot.total_tokens_this_hour, 60);
        assert_eq!(snapshot.total_cost_microdollars_today, 500);
        assert_eq!(snapshot.oldest_token_timestamp_ms, 1_000);
        assert_eq!(snapshot.oldest_cost_timestamp_ms, 5_000);
    }

    #[test]
    fn usage_accumulator_sums_sub_cent_events_exactly() {
        let mut accumulator = UsageAccumulator::default();

        for _ in 0..3 {
            accumulator.record_event(MeteringEvent {
                model: "gpt-4o-mini".into(),
                prompt_tokens: 1,
                output_tokens: 1,
                cost_microdollars: 333,
                timestamp_ms: 2_000,
            });
        }

        assert_eq!(
            accumulator.snapshot(2_500).total_cost_microdollars_today,
            999
        );
    }

    #[tokio::test]
    async fn initial_stream_messages_include_snapshot_after_handshake() {
        let mut accumulator = UsageAccumulator::default();
        accumulator.record_event(MeteringEvent {
            model: "gpt-4o".into(),
            prompt_tokens: 12,
            output_tokens: 8,
            cost_microdollars: 420_000,
            timestamp_ms: 2_000,
        });

        let (tx, mut rx) = mpsc::channel::<SidecarMessage>(2);
        send_initial_stream_messages(
            &tx,
            "agent-1",
            "default",
            "pod-1",
            "task-1",
            &mut accumulator,
            2_500,
        )
        .await
        .expect("initial stream messages should send");

        let handshake = rx.recv().await.expect("handshake message");
        assert!(matches!(
            handshake.payload,
            Some(SidecarPayload::Handshake(Handshake {
                agent_id,
                namespace,
                task_id,
                pod_name,
            })) if agent_id == "agent-1" && namespace == "default" && task_id == "task-1" && pod_name == "pod-1"
        ));

        let snapshot = rx.recv().await.expect("snapshot message");
        assert!(matches!(
            snapshot.payload,
            Some(SidecarPayload::Snapshot(UsageSnapshot {
                total_tokens_this_hour: 20,
                total_cost_microdollars_today,
                snapshot_timestamp_ms: 2_500,
                oldest_token_timestamp_ms: 2_000,
                oldest_cost_timestamp_ms: 2_000,
            })) if total_cost_microdollars_today == 420_000
        ));
    }
}
