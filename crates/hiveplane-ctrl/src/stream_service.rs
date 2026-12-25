use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::{Stream, StreamExt};
use hiveplane_grpc::agent_stream_v1::{
    Ack, CtrlMessage, EnforcementState, SafetyConfig as ProtoSafetyConfig, SidecarMessage,
    agent_stream_service_server::AgentStreamService, ctrl_message::Payload as CtrlPayload,
    sidecar_message::Payload as SidecarPayload,
};
use tokio::sync::{broadcast, mpsc};
use tokio::time::MissedTickBehavior;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};

use crate::agent_store::{AgentConfig, AgentKey, AgentStore, CtrlBudgetAction};
use crate::auth::SharedToken;
use crate::budget::BudgetLedger;
use crate::workload_identity::{
    WORKLOAD_TOKEN_METADATA_KEY, WorkloadIdentityError, WorkloadIdentityVerifier,
};

pub struct AgentStreamServiceImpl {
    pub store: Arc<AgentStore>,
    pub ledger: Arc<BudgetLedger>,
    pub shared_token: Option<SharedToken>,
    pub workload_identity_verifier: Option<Arc<dyn WorkloadIdentityVerifier>>,
    pub active_streams: Arc<ActiveAgentStreamRegistry>,
    state_refresh_interval: Duration,
}

/// How often ctrl recomputes and pushes each stream's enforcement state.
pub const STATE_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

impl AgentStreamServiceImpl {
    pub fn new(
        store: Arc<AgentStore>,
        ledger: Arc<BudgetLedger>,
        shared_token: Option<SharedToken>,
        workload_identity_verifier: Option<Arc<dyn WorkloadIdentityVerifier>>,
    ) -> Self {
        Self {
            store,
            ledger,
            shared_token,
            workload_identity_verifier,
            active_streams: Arc::new(ActiveAgentStreamRegistry::default()),
            state_refresh_interval: STATE_REFRESH_INTERVAL,
        }
    }

    pub fn with_state_refresh_interval(mut self, interval: Duration) -> Self {
        self.state_refresh_interval = interval;
        self
    }
}

#[derive(Default)]
pub struct ActiveAgentStreamRegistry {
    active_streams: std::sync::Mutex<HashSet<(AgentKey, String)>>,
}

impl ActiveAgentStreamRegistry {
    fn try_acquire(
        self: &Arc<Self>,
        key: &AgentKey,
        pod_name: &str,
    ) -> Option<ActiveAgentStreamLease> {
        let mut active_streams = self
            .active_streams
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let lease_key = (key.clone(), pod_name.to_string());
        if active_streams.insert(lease_key.clone()) {
            Some(ActiveAgentStreamLease {
                registry: Arc::clone(self),
                lease_key,
            })
        } else {
            None
        }
    }
}

struct ActiveAgentStreamLease {
    registry: Arc<ActiveAgentStreamRegistry>,
    lease_key: (AgentKey, String),
}

impl Drop for ActiveAgentStreamLease {
    fn drop(&mut self) {
        let mut active_streams = self
            .registry
            .active_streams
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        active_streams.remove(&self.lease_key);
    }
}

#[tonic::async_trait]
impl AgentStreamService for AgentStreamServiceImpl {
    type StreamStream = Pin<Box<dyn Stream<Item = Result<CtrlMessage, Status>> + Send + 'static>>;

    async fn stream(
        &self,
        request: Request<Streaming<SidecarMessage>>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        if let Some(shared_token) = &self.shared_token {
            if !shared_token.validate_grpc_metadata(request.metadata()) {
                tracing::warn!("ctrl: rejected unauthenticated agent stream");
                return Err(Status::unauthenticated("authentication required"));
            }
        }

        let workload_token = if self.workload_identity_verifier.is_some() {
            Some(
                request
                    .metadata()
                    .get(WORKLOAD_TOKEN_METADATA_KEY)
                    .and_then(|value| value.to_str().ok())
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| {
                        tracing::warn!("ctrl: rejected agent stream without workload token");
                        Status::unauthenticated("workload identity token required")
                    })?
                    .to_string(),
            )
        } else {
            None
        };

        let inbound = request.into_inner();
        let (tx, rx) = mpsc::channel::<Result<CtrlMessage, Status>>(16);

        let store = Arc::clone(&self.store);
        let ledger = Arc::clone(&self.ledger);
        let active_streams = Arc::clone(&self.active_streams);
        let workload_identity_verifier = self.workload_identity_verifier.clone();
        let state_refresh_interval = self.state_refresh_interval;

        tokio::spawn(async move {
            handle_stream(
                inbound,
                tx,
                store,
                ledger,
                active_streams,
                workload_token,
                workload_identity_verifier,
                state_refresh_interval,
            )
            .await;
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_stream(
    mut inbound: Streaming<SidecarMessage>,
    tx: mpsc::Sender<Result<CtrlMessage, Status>>,
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    active_streams: Arc<ActiveAgentStreamRegistry>,
    workload_token: Option<String>,
    workload_identity_verifier: Option<Arc<dyn WorkloadIdentityVerifier>>,
    state_refresh_interval: Duration,
) {
    let mut agent_key: Option<AgentKey> = None;
    let mut pod_name: String = String::new();
    let mut active_stream_lease: Option<ActiveAgentStreamLease> = None;
    let mut config_rx: Option<broadcast::Receiver<Arc<AgentConfig>>> = None;
    let mut refresh = tokio::time::interval(state_refresh_interval);
    refresh.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // The first tick completes at once; the handshake already sends a state.
    refresh.reset();

    loop {
        let msg = tokio::select! {
            msg = inbound.next() => match msg {
                None | Some(Err(_)) => break,
                Some(Ok(m)) => m,
            },
            cfg = recv_config(&mut config_rx) => {
                let Some(key) = &agent_key else {
                    continue;
                };
                if !send_state(&tx, &ledger, key, &cfg).await {
                    break;
                }
                continue;
            }
            _ = refresh.tick(), if agent_key.is_some() => {
                let Some(key) = &agent_key else {
                    continue;
                };
                let cfg = store
                    .get(key)
                    .await
                    .unwrap_or_else(|| Arc::new(AgentConfig::default()));
                if !send_state(&tx, &ledger, key, &cfg).await {
                    break;
                }
                continue;
            }
        };

        match msg.payload {
            Some(SidecarPayload::Handshake(h)) => {
                tracing::info!(agent_id = %h.agent_id, ns = %h.namespace, pod = %h.pod_name, "ctrl: stream handshake");
                if agent_key.is_some() {
                    tracing::warn!("ctrl: rejected repeated handshake on active stream");
                    let _ = tx
                        .send(Err(Status::failed_precondition(
                            "stream handshake already completed",
                        )))
                        .await;
                    break;
                }
                let key = match AgentKey::try_new(h.namespace.clone(), h.agent_id.clone()) {
                    Ok(key) => key,
                    Err(reason) => {
                        tracing::warn!(
                            agent_id = %h.agent_id,
                            ns = %h.namespace,
                            "ctrl: rejected handshake with invalid namespace or agent_id"
                        );
                        let _ = tx.send(Err(Status::invalid_argument(reason))).await;
                        break;
                    }
                };
                if let (Some(verifier), Some(token)) =
                    (&workload_identity_verifier, workload_token.as_deref())
                {
                    if let Err(err) = verifier.verify(token, &h.namespace, &h.agent_id).await {
                        tracing::warn!(agent_id = %h.agent_id, ns = %h.namespace, error = %err, "ctrl: rejected mismatched workload identity");
                        let status = match err {
                            WorkloadIdentityError::Unauthenticated
                            | WorkloadIdentityError::AudienceMismatch => {
                                Status::unauthenticated("workload identity rejected")
                            }
                            WorkloadIdentityError::IdentityMismatch { .. } => {
                                Status::permission_denied("workload identity mismatch")
                            }
                            WorkloadIdentityError::ReviewFailed(_) => {
                                Status::unavailable("workload identity verification unavailable")
                            }
                        };
                        let _ = tx.send(Err(status)).await;
                        break;
                    }
                }
                let Some(lease) = active_streams.try_acquire(&key, &h.pod_name) else {
                    tracing::warn!(
                        agent_id = %key.agent_id,
                        ns = %key.namespace,
                        pod = %h.pod_name,
                        "ctrl: rejected duplicate active agent stream"
                    );
                    let _ = tx
                        .send(Err(Status::already_exists("agent stream already active")))
                        .await;
                    break;
                };
                agent_key = Some(key.clone());
                pod_name = h.pod_name.clone();
                active_stream_lease = Some(lease);
                config_rx = Some(store.subscribe(&key).await);

                let cfg = store
                    .get(&key)
                    .await
                    .unwrap_or_else(|| Arc::new(AgentConfig::default()));
                if !send_state(&tx, &ledger, &key, &cfg).await {
                    break;
                }
            }
            Some(SidecarPayload::Metering(event)) => {
                let key = match &agent_key {
                    Some(key) => key.clone(),
                    None => continue,
                };
                let tokens = (event.prompt_tokens + event.output_tokens) as u64;
                ledger
                    .record_for_pod(
                        &key,
                        &pod_name,
                        tokens,
                        event.cost_microdollars.max(0) as u64,
                    )
                    .await;

                let cfg = store
                    .get(&key)
                    .await
                    .unwrap_or_else(|| Arc::new(AgentConfig::default()));
                if !send_state(&tx, &ledger, &key, &cfg).await {
                    break;
                }
                let _ = tx
                    .send(Ok(CtrlMessage {
                        payload: Some(CtrlPayload::Ack(Ack {
                            event_timestamp_ms: event.timestamp_ms,
                        })),
                    }))
                    .await;
            }
            Some(SidecarPayload::Snapshot(snapshot)) => {
                let key = match &agent_key {
                    Some(key) => key.clone(),
                    None => {
                        tracing::debug!("ctrl: ignored usage snapshot before handshake");
                        continue;
                    }
                };
                let tokens = snapshot.total_tokens_this_hour.max(0) as u64;
                let cost = snapshot.total_cost_microdollars_today.max(0) as u64;
                let token_age = snapshot_age(
                    snapshot.snapshot_timestamp_ms,
                    snapshot.oldest_token_timestamp_ms,
                );
                let cost_age = snapshot_age(
                    snapshot.snapshot_timestamp_ms,
                    snapshot.oldest_cost_timestamp_ms,
                );
                ledger
                    .ingest_snapshot_for_pod(&key, &pod_name, tokens, cost, token_age, cost_age)
                    .await;

                let cfg = store
                    .get(&key)
                    .await
                    .unwrap_or_else(|| Arc::new(AgentConfig::default()));
                if !send_state(&tx, &ledger, &key, &cfg).await {
                    break;
                }
            }
            None => {}
        }
    }

    if let Some(key) = &agent_key {
        tracing::info!(agent = %key, "ctrl: stream closed");
    }
    drop(active_stream_lease);
}

fn snapshot_age(snapshot_ms: i64, oldest_ms: i64) -> Duration {
    if snapshot_ms > 0 && oldest_ms > 0 && snapshot_ms >= oldest_ms {
        Duration::from_millis((snapshot_ms - oldest_ms) as u64)
    } else {
        Duration::ZERO
    }
}

/// Wait for the next config broadcast for this stream's agent. Pends forever
/// without a subscription or once the channel is closed.
async fn recv_config(rx: &mut Option<broadcast::Receiver<Arc<AgentConfig>>>) -> Arc<AgentConfig> {
    loop {
        let Some(receiver) = rx.as_mut() else {
            return std::future::pending().await;
        };
        match receiver.recv().await {
            Ok(cfg) => return cfg,
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => *rx = None,
        }
    }
}

/// Compute the agent's enforcement state from the ledger and push it.
/// Returns `false` when the stream's receiver is gone.
async fn send_state(
    tx: &mpsc::Sender<Result<CtrlMessage, Status>>,
    ledger: &BudgetLedger,
    key: &AgentKey,
    cfg: &AgentConfig,
) -> bool {
    let (rem_tokens, rem_cost) = ledger
        .remaining(
            key,
            cfg.max_tokens_per_hour,
            cfg.max_cost_per_day_microdollars,
        )
        .await;
    let state = build_enforcement_state(cfg, rem_tokens, rem_cost);
    tx.send(Ok(CtrlMessage {
        payload: Some(CtrlPayload::State(state)),
    }))
    .await
    .is_ok()
}

fn build_enforcement_state(
    cfg: &AgentConfig,
    remaining_tokens: i64,
    remaining_cost_microdollars: i64,
) -> EnforcementState {
    let budget_exceeded = remaining_tokens <= 0 || remaining_cost_microdollars <= 0;
    let (allow_traffic, throttle_requests_per_minute) = match (cfg.budget_action, budget_exceeded) {
        (CtrlBudgetAction::Pause, true) => (false, 0),
        (CtrlBudgetAction::Throttle, true) => (true, cfg.effective_throttle_rpm()),
        _ => (true, 0),
    };
    EnforcementState {
        allow_traffic,
        budget_remaining_tokens: remaining_tokens,
        budget_remaining_cost_microdollars: remaining_cost_microdollars,
        allowed_models: cfg.allowed_models.clone(),
        fail_mode: cfg.fail_mode.clone(),
        safety: Some(ProtoSafetyConfig {
            redaction_mode: cfg.safety_mode.clone(),
            injection_mode: cfg.safety_mode.clone(),
            allowed_paths: vec![],
        }),
        cost_limited: cfg.enforces_cost_pricing(),
        throttle_requests_per_minute,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_store::AgentConfig;
    use crate::workload_identity::WorkloadIdentityVerifier;
    use async_trait::async_trait;
    use hiveplane_grpc::agent_stream_v1::{
        Handshake, MeteringEvent, SidecarMessage, UsageSnapshot,
        agent_stream_service_client::AgentStreamServiceClient,
        agent_stream_service_server::AgentStreamServiceServer, sidecar_message::Payload as SP,
    };
    use tokio_stream::wrappers::ReceiverStream;
    use tonic::transport::{Channel, Server};

    struct FakeWorkloadIdentityVerifier {
        result: Result<(), WorkloadIdentityError>,
    }

    #[async_trait]
    impl WorkloadIdentityVerifier for FakeWorkloadIdentityVerifier {
        async fn verify(
            &self,
            _token: &str,
            _namespace: &str,
            _agent_id: &str,
        ) -> Result<(), WorkloadIdentityError> {
            match &self.result {
                Ok(()) => Ok(()),
                Err(WorkloadIdentityError::Unauthenticated) => {
                    Err(WorkloadIdentityError::Unauthenticated)
                }
                Err(WorkloadIdentityError::AudienceMismatch) => {
                    Err(WorkloadIdentityError::AudienceMismatch)
                }
                Err(WorkloadIdentityError::IdentityMismatch { expected, actual }) => {
                    Err(WorkloadIdentityError::IdentityMismatch {
                        expected: expected.clone(),
                        actual: actual.clone(),
                    })
                }
                Err(WorkloadIdentityError::ReviewFailed(message)) => {
                    Err(WorkloadIdentityError::ReviewFailed(message.clone()))
                }
            }
        }
    }

    async fn spawn_test_server() -> (
        AgentStreamServiceClient<Channel>,
        Arc<crate::agent_store::AgentStore>,
        Arc<crate::budget::BudgetLedger>,
    ) {
        spawn_test_server_with_refresh(STATE_REFRESH_INTERVAL).await
    }

    async fn spawn_test_server_with_refresh(
        interval: Duration,
    ) -> (
        AgentStreamServiceClient<Channel>,
        Arc<crate::agent_store::AgentStore>,
        Arc<crate::budget::BudgetLedger>,
    ) {
        let store = crate::agent_store::AgentStore::new();
        let ledger = crate::budget::BudgetLedger::new();
        let svc = AgentStreamServiceImpl::new(Arc::clone(&store), Arc::clone(&ledger), None, None)
            .with_state_refresh_interval(interval);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            Server::builder()
                .add_service(AgentStreamServiceServer::new(svc))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let channel = Channel::from_shared(format!("http://{local_addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        (AgentStreamServiceClient::new(channel), store, ledger)
    }

    async fn spawn_test_server_with_identity(
        verifier: Arc<dyn WorkloadIdentityVerifier>,
    ) -> (
        AgentStreamServiceClient<Channel>,
        Arc<crate::agent_store::AgentStore>,
        Arc<crate::budget::BudgetLedger>,
    ) {
        let store = crate::agent_store::AgentStore::new();
        let ledger = crate::budget::BudgetLedger::new();
        let svc = AgentStreamServiceImpl::new(
            Arc::clone(&store),
            Arc::clone(&ledger),
            None,
            Some(verifier),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local_addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            Server::builder()
                .add_service(AgentStreamServiceServer::new(svc))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        let channel = Channel::from_shared(format!("http://{local_addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        (AgentStreamServiceClient::new(channel), store, ledger)
    }

    fn stream_request(
        rx: tokio::sync::mpsc::Receiver<SidecarMessage>,
        workload_token: Option<&str>,
    ) -> tonic::Request<ReceiverStream<SidecarMessage>> {
        let mut request = tonic::Request::new(ReceiverStream::new(rx));
        if let Some(workload_token) = workload_token {
            request.metadata_mut().insert(
                WORKLOAD_TOKEN_METADATA_KEY,
                workload_token.parse().expect("valid metadata value"),
            );
        }
        request
    }

    #[tokio::test]
    async fn handshake_triggers_enforcement_state_push() {
        let (mut client, store, _ledger): (
            AgentStreamServiceClient<Channel>,
            Arc<crate::agent_store::AgentStore>,
            Arc<crate::budget::BudgetLedger>,
        ) = spawn_test_server().await;

        store
            .upsert(
                &AgentKey::new("default", "agent-a"),
                AgentConfig {
                    max_tokens_per_hour: Some(10_000),
                    fail_mode: "open".into(),
                    ..Default::default()
                },
            )
            .await;

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-a".into(),
                namespace: "default".into(),
                task_id: "task-1".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        drop(tx);

        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();

        let msg = stream
            .message()
            .await
            .unwrap()
            .expect("should receive EnforcementState");
        let enforcement_state = match msg.payload.expect("payload") {
            hiveplane_grpc::agent_stream_v1::ctrl_message::Payload::State(s) => s,
            other => panic!("unexpected: {other:?}"),
        };
        assert!(enforcement_state.allow_traffic);
        assert_eq!(enforcement_state.budget_remaining_tokens, 10_000);
        assert_eq!(enforcement_state.fail_mode, "open");
    }

    #[tokio::test]
    async fn workload_identity_matching_handshake_is_accepted() {
        let verifier = Arc::new(FakeWorkloadIdentityVerifier { result: Ok(()) });
        let (mut client, _store, _ledger) = spawn_test_server_with_identity(verifier).await;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-a".into(),
                namespace: "default".into(),
                task_id: "task-1".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        drop(tx);

        let mut stream = client
            .stream(stream_request(rx, Some("workload-token")))
            .await
            .unwrap()
            .into_inner();

        assert!(stream.message().await.unwrap().is_some());
    }

    #[tokio::test]
    async fn workload_identity_missing_token_is_rejected_before_stream_acceptance() {
        let verifier = Arc::new(FakeWorkloadIdentityVerifier { result: Ok(()) });
        let (mut client, _store, _ledger) = spawn_test_server_with_identity(verifier).await;
        let (_tx, rx) = tokio::sync::mpsc::channel(8);

        let err = client
            .stream(stream_request(rx, None))
            .await
            .expect_err("missing workload token should fail");

        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    #[tokio::test]
    async fn workload_identity_mismatch_rejects_handshake() {
        let verifier = Arc::new(FakeWorkloadIdentityVerifier {
            result: Err(WorkloadIdentityError::IdentityMismatch {
                expected: "system:serviceaccount:default:hiveplane-agent-agent-a".into(),
                actual: "system:serviceaccount:default:hiveplane-agent-agent-b".into(),
            }),
        });
        let (mut client, _store, _ledger) = spawn_test_server_with_identity(verifier).await;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-a".into(),
                namespace: "default".into(),
                task_id: "task-1".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        drop(tx);

        let mut stream = client
            .stream(stream_request(rx, Some("workload-token")))
            .await
            .unwrap()
            .into_inner();

        let err = stream
            .message()
            .await
            .expect_err("mismatched workload identity should fail");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
    }

    #[tokio::test]
    async fn duplicate_active_agent_stream_is_rejected() {
        let (mut client, store, _ledger): (
            AgentStreamServiceClient<Channel>,
            Arc<crate::agent_store::AgentStore>,
            Arc<crate::budget::BudgetLedger>,
        ) = spawn_test_server().await;

        store
            .upsert(
                &AgentKey::new("default", "agent-a"),
                AgentConfig {
                    max_tokens_per_hour: Some(10_000),
                    fail_mode: "open".into(),
                    ..Default::default()
                },
            )
            .await;

        let (first_tx, first_rx) = tokio::sync::mpsc::channel(8);
        first_tx
            .send(SidecarMessage {
                payload: Some(SP::Handshake(Handshake {
                    agent_id: "agent-a".into(),
                    namespace: "default".into(),
                    task_id: "task-1".into(),
                    pod_name: "pod-1".into(),
                })),
            })
            .await
            .unwrap();

        let mut first_stream = client
            .stream(ReceiverStream::new(first_rx))
            .await
            .unwrap()
            .into_inner();
        first_stream
            .message()
            .await
            .unwrap()
            .expect("first stream should receive initial state");

        let (second_tx, second_rx) = tokio::sync::mpsc::channel(8);
        second_tx
            .send(SidecarMessage {
                payload: Some(SP::Handshake(Handshake {
                    agent_id: "agent-a".into(),
                    namespace: "default".into(),
                    task_id: "task-2".into(),
                    pod_name: "pod-1".into(),
                })),
            })
            .await
            .unwrap();
        drop(second_tx);

        let mut second_stream = client
            .stream(ReceiverStream::new(second_rx))
            .await
            .unwrap()
            .into_inner();
        let err = second_stream
            .message()
            .await
            .expect_err("duplicate active stream should fail");
        assert_eq!(err.code(), tonic::Code::AlreadyExists);

        drop(first_tx);
    }

    #[tokio::test]
    async fn repeated_handshake_on_same_stream_is_rejected() {
        let (mut client, _store, _ledger): (
            AgentStreamServiceClient<Channel>,
            Arc<crate::agent_store::AgentStore>,
            Arc<crate::budget::BudgetLedger>,
        ) = spawn_test_server().await;

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-a".into(),
                namespace: "default".into(),
                task_id: "task-1".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-b".into(),
                namespace: "default".into(),
                task_id: "task-2".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        drop(tx);

        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();

        stream
            .message()
            .await
            .unwrap()
            .expect("first handshake should receive initial state");
        let err = stream
            .message()
            .await
            .expect_err("second handshake should fail");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }

    #[tokio::test]
    async fn metering_event_updates_enforcement_state() {
        let (mut client, store, _ledger): (
            AgentStreamServiceClient<Channel>,
            Arc<crate::agent_store::AgentStore>,
            Arc<crate::budget::BudgetLedger>,
        ) = spawn_test_server().await;

        store
            .upsert(
                &AgentKey::new("default", "agent-b"),
                AgentConfig {
                    max_tokens_per_hour: Some(1_000),
                    fail_mode: "open".into(),
                    ..Default::default()
                },
            )
            .await;

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-b".into(),
                namespace: "default".into(),
                task_id: "".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        tx.send(SidecarMessage {
            payload: Some(SP::Metering(MeteringEvent {
                model: "gpt-4o".into(),
                prompt_tokens: 700,
                output_tokens: 200,
                cost_microdollars: 5_000,
                timestamp_ms: 0,
            })),
        })
        .await
        .unwrap();
        drop(tx);

        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();

        // First message: initial state after handshake
        let _ = stream.message().await.unwrap().unwrap();
        // Second message: updated state after metering event
        let msg2 = stream.message().await.unwrap().expect("updated state");
        let updated = match msg2.payload.unwrap() {
            hiveplane_grpc::agent_stream_v1::ctrl_message::Payload::State(s) => s,
            other => panic!("unexpected: {other:?}"),
        };
        // 1000 - 900 = 100 remaining
        assert_eq!(updated.budget_remaining_tokens, 100);
        assert!(updated.allow_traffic);
    }

    #[tokio::test]
    async fn usage_snapshot_updates_enforcement_state() {
        let (mut client, store, _ledger): (
            AgentStreamServiceClient<Channel>,
            Arc<crate::agent_store::AgentStore>,
            Arc<crate::budget::BudgetLedger>,
        ) = spawn_test_server().await;

        store
            .upsert(
                &AgentKey::new("default", "agent-snapshot"),
                AgentConfig {
                    max_tokens_per_hour: Some(5_000),
                    fail_mode: "open".into(),
                    ..Default::default()
                },
            )
            .await;

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-snapshot".into(),
                namespace: "default".into(),
                task_id: "".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        tx.send(SidecarMessage {
            payload: Some(SP::Snapshot(UsageSnapshot {
                total_tokens_this_hour: 1200,
                total_cost_microdollars_today: 0,
                snapshot_timestamp_ms: 0,
                oldest_token_timestamp_ms: 0,
                oldest_cost_timestamp_ms: 0,
            })),
        })
        .await
        .unwrap();
        drop(tx);

        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();

        let _ = stream.message().await.unwrap().unwrap();
        let msg = stream.message().await.unwrap().expect("updated state");
        let updated = match msg.payload.unwrap() {
            hiveplane_grpc::agent_stream_v1::ctrl_message::Payload::State(s) => s,
            other => panic!("unexpected: {other:?}"),
        };
        assert_eq!(updated.budget_remaining_tokens, 3_800);
        assert!(updated.allow_traffic);
    }

    #[tokio::test]
    async fn usage_snapshot_clamps_negative_cost() {
        let (mut client, store, _ledger): (
            AgentStreamServiceClient<Channel>,
            Arc<crate::agent_store::AgentStore>,
            Arc<crate::budget::BudgetLedger>,
        ) = spawn_test_server().await;

        store
            .upsert(
                &AgentKey::new("default", "agent-negative-cost"),
                AgentConfig {
                    max_cost_per_day_microdollars: Some(5_000_000),
                    fail_mode: "open".into(),
                    ..Default::default()
                },
            )
            .await;

        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: "agent-negative-cost".into(),
                namespace: "default".into(),
                task_id: "".into(),
                pod_name: "pod-1".into(),
            })),
        })
        .await
        .unwrap();
        tx.send(SidecarMessage {
            payload: Some(SP::Snapshot(UsageSnapshot {
                total_tokens_this_hour: 0,
                total_cost_microdollars_today: -2_000_000,
                snapshot_timestamp_ms: 0,
                oldest_token_timestamp_ms: 0,
                oldest_cost_timestamp_ms: 0,
            })),
        })
        .await
        .unwrap();
        drop(tx);

        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();

        let _ = stream.message().await.unwrap().unwrap();
        let msg = stream.message().await.unwrap().expect("updated state");
        let updated = match msg.payload.unwrap() {
            hiveplane_grpc::agent_stream_v1::ctrl_message::Payload::State(s) => s,
            other => panic!("unexpected: {other:?}"),
        };
        assert_eq!(updated.budget_remaining_cost_microdollars, 5_000_000);
    }

    fn handshake_message(agent: &str, pod: &str) -> SidecarMessage {
        SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: agent.into(),
                namespace: "default".into(),
                task_id: "".into(),
                pod_name: pod.into(),
            })),
        }
    }

    fn metering_message(tokens: i64) -> SidecarMessage {
        SidecarMessage {
            payload: Some(SP::Metering(MeteringEvent {
                model: "gpt-4o".into(),
                prompt_tokens: tokens,
                output_tokens: 0,
                cost_microdollars: 0,
                timestamp_ms: 0,
            })),
        }
    }

    /// Read messages until a `State` arrives, or fail after `within`.
    async fn next_state(
        stream: &mut tonic::Streaming<CtrlMessage>,
        within: Duration,
    ) -> EnforcementState {
        tokio::time::timeout(within, async {
            loop {
                let msg = stream.message().await.unwrap().expect("stream ended");
                if let Some(CtrlPayload::State(state)) = msg.payload {
                    return state;
                }
            }
        })
        .await
        .expect("no state arrived in time")
    }

    #[tokio::test]
    async fn two_pods_of_one_agent_stream_at_once_and_share_the_ledger() {
        let (mut client, _store, ledger) = spawn_test_server().await;

        let (tx1, rx1) = tokio::sync::mpsc::channel(8);
        let (tx2, rx2) = tokio::sync::mpsc::channel(8);
        tx1.send(handshake_message("agent", "p1")).await.unwrap();
        tx2.send(handshake_message("agent", "p2")).await.unwrap();
        let mut s1 = client
            .stream(ReceiverStream::new(rx1))
            .await
            .unwrap()
            .into_inner();
        let mut s2 = client
            .stream(ReceiverStream::new(rx2))
            .await
            .unwrap()
            .into_inner();
        next_state(&mut s1, Duration::from_secs(2)).await;
        next_state(&mut s2, Duration::from_secs(2)).await;

        tx1.send(metering_message(10)).await.unwrap();
        tx2.send(metering_message(10)).await.unwrap();
        // Each metering event is answered with a state, so both are recorded by then.
        next_state(&mut s1, Duration::from_secs(2)).await;
        next_state(&mut s2, Duration::from_secs(2)).await;

        assert_eq!(
            ledger.snapshot(&AgentKey::new("default", "agent")).await.0,
            20
        );
    }

    #[tokio::test]
    async fn two_pods_sending_usage_snapshots_sum_in_ledger() {
        let (mut client, _store, ledger) = spawn_test_server().await;

        let (tx1, rx1) = tokio::sync::mpsc::channel(8);
        let (tx2, rx2) = tokio::sync::mpsc::channel(8);
        tx1.send(handshake_message("agent-snap", "pod-1"))
            .await
            .unwrap();
        tx2.send(handshake_message("agent-snap", "pod-2"))
            .await
            .unwrap();

        let mut s1 = client
            .stream(ReceiverStream::new(rx1))
            .await
            .unwrap()
            .into_inner();
        let mut s2 = client
            .stream(ReceiverStream::new(rx2))
            .await
            .unwrap()
            .into_inner();
        next_state(&mut s1, Duration::from_secs(2)).await;
        next_state(&mut s2, Duration::from_secs(2)).await;

        let snapshot = |tokens| SidecarMessage {
            payload: Some(SP::Snapshot(UsageSnapshot {
                total_tokens_this_hour: tokens,
                total_cost_microdollars_today: 0,
                snapshot_timestamp_ms: 10_000,
                oldest_token_timestamp_ms: 9_000,
                oldest_cost_timestamp_ms: 0,
            })),
        };
        tx1.send(snapshot(100)).await.unwrap();
        tx2.send(snapshot(100)).await.unwrap();
        next_state(&mut s1, Duration::from_secs(2)).await;
        next_state(&mut s2, Duration::from_secs(2)).await;

        assert_eq!(
            ledger
                .snapshot(&AgentKey::new("default", "agent-snap"))
                .await
                .0,
            200
        );
        drop(tx1);
        drop(tx2);
    }

    #[tokio::test]
    async fn config_change_reaches_an_idle_stream() {
        let (mut client, store, _ledger) = spawn_test_server().await;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(handshake_message("agent", "p1")).await.unwrap();
        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        next_state(&mut stream, Duration::from_secs(2)).await;

        store
            .upsert(
                &AgentKey::new("default", "agent"),
                AgentConfig {
                    allowed_models: vec!["gpt-4o".into()],
                    ..Default::default()
                },
            )
            .await;

        let state = next_state(&mut stream, Duration::from_secs(1)).await;
        assert_eq!(state.allowed_models, vec!["gpt-4o".to_string()]);
        drop(tx);
    }

    #[tokio::test]
    async fn refresh_pushes_state_when_usage_changes_elsewhere() {
        let (mut client, store, ledger) =
            spawn_test_server_with_refresh(Duration::from_millis(100)).await;
        store
            .upsert(
                &AgentKey::new("default", "agent"),
                AgentConfig {
                    max_tokens_per_hour: Some(5),
                    ..Default::default()
                },
            )
            .await;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(handshake_message("agent", "p1")).await.unwrap();
        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        assert!(
            next_state(&mut stream, Duration::from_secs(2))
                .await
                .allow_traffic
        );

        ledger
            .record(&AgentKey::new("default", "agent"), 10, 0)
            .await;

        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let state = next_state(&mut stream, remaining).await;
            if !state.allow_traffic {
                break;
            }
        }
        drop(tx);
    }

    #[tokio::test]
    async fn alert_action_never_blocks() {
        let (mut client, store, ledger) = spawn_test_server().await;
        store
            .upsert(
                &AgentKey::new("default", "agent"),
                AgentConfig {
                    max_tokens_per_hour: Some(5),
                    budget_action: CtrlBudgetAction::Alert,
                    ..Default::default()
                },
            )
            .await;
        ledger
            .record(&AgentKey::new("default", "agent"), 10, 0)
            .await;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(handshake_message("agent", "p1")).await.unwrap();
        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();

        let state = next_state(&mut stream, Duration::from_secs(2)).await;

        assert!(state.allow_traffic);
        assert_eq!(state.throttle_requests_per_minute, 0);
        assert!(state.budget_remaining_tokens < 0);
        drop(tx);
    }

    #[test]
    fn throttle_action_emits_rate_limit_when_exceeded_and_zero_when_within_budget() {
        let default_throttle = AgentConfig {
            budget_action: CtrlBudgetAction::Throttle,
            ..Default::default()
        };
        let within = build_enforcement_state(&default_throttle, 100, 1_000);
        assert!(within.allow_traffic);
        assert_eq!(within.throttle_requests_per_minute, 0);

        let exceeded_tokens = build_enforcement_state(&default_throttle, 0, 1_000);
        assert!(exceeded_tokens.allow_traffic);
        assert_eq!(exceeded_tokens.throttle_requests_per_minute, 1);

        let exceeded_cost = build_enforcement_state(&default_throttle, 100, -5);
        assert!(exceeded_cost.allow_traffic);
        assert_eq!(exceeded_cost.throttle_requests_per_minute, 1);

        let custom_throttle = AgentConfig {
            budget_action: CtrlBudgetAction::Throttle,
            throttle_requests_per_minute: Some(5),
            ..Default::default()
        };
        let custom_exceeded = build_enforcement_state(&custom_throttle, 0, 1_000);
        assert!(custom_exceeded.allow_traffic);
        assert_eq!(custom_exceeded.throttle_requests_per_minute, 5);

        let zero_clamped = AgentConfig {
            budget_action: CtrlBudgetAction::Throttle,
            throttle_requests_per_minute: Some(0),
            ..Default::default()
        };
        assert_eq!(
            build_enforcement_state(&zero_clamped, 0, 1_000).throttle_requests_per_minute,
            1
        );

        let paused = AgentConfig {
            budget_action: CtrlBudgetAction::Pause,
            throttle_requests_per_minute: Some(5),
            ..Default::default()
        };
        let paused_exceeded = build_enforcement_state(&paused, 0, 1_000);
        assert!(!paused_exceeded.allow_traffic);
        assert_eq!(paused_exceeded.throttle_requests_per_minute, 0);
    }

    #[test]
    fn cost_limited_reflects_max_cost_per_day() {
        let limited = AgentConfig {
            max_cost_per_day_microdollars: Some(1_000),
            ..Default::default()
        };
        assert!(build_enforcement_state(&limited, 1, 1).cost_limited);
        let throttle_limited = AgentConfig {
            max_cost_per_day_microdollars: Some(1_000),
            budget_action: CtrlBudgetAction::Throttle,
            ..Default::default()
        };
        assert!(build_enforcement_state(&throttle_limited, 1, 1).cost_limited);
        let alert_only = AgentConfig {
            max_cost_per_day_microdollars: Some(1_000),
            budget_action: CtrlBudgetAction::Alert,
            ..Default::default()
        };
        assert!(!build_enforcement_state(&alert_only, 1, 1).cost_limited);
        assert!(!build_enforcement_state(&AgentConfig::default(), 1, 1).cost_limited);
    }

    #[test]
    fn snapshot_age_handles_missing_negative_and_skewed_timestamps() {
        assert_eq!(snapshot_age(10_000, 7_500), Duration::from_millis(2_500));
        assert_eq!(snapshot_age(10_000, 0), Duration::ZERO);
        assert_eq!(snapshot_age(0, 5_000), Duration::ZERO);
        assert_eq!(snapshot_age(-100, -200), Duration::ZERO);
        assert_eq!(snapshot_age(5_000, 9_000), Duration::ZERO);
    }

    #[tokio::test]
    async fn expired_usage_snapshot_over_grpc_is_discarded() {
        let (mut client, _store, ledger) = spawn_test_server().await;
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(handshake_message("agent-expired", "pod-1"))
            .await
            .unwrap();
        let mut stream = client
            .stream(ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        let _ = next_state(&mut stream, Duration::from_secs(2)).await;

        let now_ms = 100_000_000i64;
        tx.send(SidecarMessage {
            payload: Some(SP::Snapshot(UsageSnapshot {
                total_tokens_this_hour: 500,
                total_cost_microdollars_today: 10_000,
                snapshot_timestamp_ms: now_ms,
                oldest_token_timestamp_ms: now_ms - 3_600_000,
                oldest_cost_timestamp_ms: now_ms - 86_400_000,
            })),
        })
        .await
        .unwrap();
        let _ = next_state(&mut stream, Duration::from_secs(2)).await;

        assert_eq!(
            ledger
                .snapshot(&AgentKey::new("default", "agent-expired"))
                .await,
            (0, 0)
        );
        drop(tx);
    }

    fn namespaced_handshake_message(namespace: &str, agent: &str, pod: &str) -> SidecarMessage {
        SidecarMessage {
            payload: Some(SP::Handshake(Handshake {
                agent_id: agent.into(),
                namespace: namespace.into(),
                task_id: "".into(),
                pod_name: pod.into(),
            })),
        }
    }

    #[tokio::test]
    async fn same_agent_and_pod_in_different_namespaces_stream_independently() {
        let (mut client, store, ledger) = spawn_test_server().await;
        let key_a = AgentKey::new("ns-a", "agent-a");
        let key_b = AgentKey::new("ns-b", "agent-a");

        store
            .upsert(
                &key_a,
                AgentConfig {
                    max_tokens_per_hour: Some(1_000),
                    allowed_models: vec!["gpt-4o".into()],
                    ..Default::default()
                },
            )
            .await;
        store
            .upsert(
                &key_b,
                AgentConfig {
                    max_tokens_per_hour: Some(5_000),
                    allowed_models: vec!["claude-sonnet-4".into()],
                    ..Default::default()
                },
            )
            .await;

        let (tx_a, rx_a) = tokio::sync::mpsc::channel(8);
        let (tx_b, rx_b) = tokio::sync::mpsc::channel(8);
        tx_a.send(namespaced_handshake_message("ns-a", "agent-a", "pod-1"))
            .await
            .unwrap();
        tx_b.send(namespaced_handshake_message("ns-b", "agent-a", "pod-1"))
            .await
            .unwrap();

        let mut stream_a = client
            .stream(ReceiverStream::new(rx_a))
            .await
            .unwrap()
            .into_inner();
        let mut stream_b = client
            .stream(ReceiverStream::new(rx_b))
            .await
            .unwrap()
            .into_inner();

        let initial_a = next_state(&mut stream_a, Duration::from_secs(2)).await;
        let initial_b = next_state(&mut stream_b, Duration::from_secs(2)).await;
        assert_eq!(initial_a.allowed_models, vec!["gpt-4o".to_string()]);
        assert_eq!(initial_a.budget_remaining_tokens, 1_000);
        assert_eq!(
            initial_b.allowed_models,
            vec!["claude-sonnet-4".to_string()]
        );
        assert_eq!(initial_b.budget_remaining_tokens, 5_000);

        tx_a.send(metering_message(400)).await.unwrap();
        let updated_a = next_state(&mut stream_a, Duration::from_secs(2)).await;
        assert_eq!(updated_a.budget_remaining_tokens, 600);
        assert_eq!(ledger.snapshot(&key_a).await, (400, 0));
        assert_eq!(ledger.snapshot(&key_b).await, (0, 0));

        tx_b.send(metering_message(50)).await.unwrap();
        let updated_b = next_state(&mut stream_b, Duration::from_secs(2)).await;
        assert_eq!(updated_b.budget_remaining_tokens, 4_950);
        assert_eq!(ledger.snapshot(&key_a).await, (400, 0));
        assert_eq!(ledger.snapshot(&key_b).await, (50, 0));

        drop(tx_a);
        drop(tx_b);
    }

    #[tokio::test]
    async fn blank_namespace_or_agent_id_in_handshake_is_rejected() {
        let (mut client, _store, _ledger) = spawn_test_server().await;

        for (namespace, agent_id) in [
            ("", "agent-a"),
            ("   ", "agent-a"),
            (" default ", "agent-a"),
            ("ns/a", "agent-a"),
            ("ns\n", "agent-a"),
            ("default", ""),
            ("default", "   "),
            ("default", "agent-a "),
            ("default", "agent/a"),
            ("default", "agent\x00a"),
        ] {
            let (tx, rx) = tokio::sync::mpsc::channel(8);
            tx.send(namespaced_handshake_message(namespace, agent_id, "pod-1"))
                .await
                .unwrap();
            drop(tx);

            let mut stream = client
                .stream(ReceiverStream::new(rx))
                .await
                .unwrap()
                .into_inner();
            let err = stream
                .message()
                .await
                .expect_err("blank handshake identity should fail");
            assert_eq!(
                err.code(),
                tonic::Code::InvalidArgument,
                "for namespace={namespace:?} agent_id={agent_id:?}"
            );
        }
    }
}
