use hiveplane_ctrl::AgentKey;
use hiveplane_grpc::agent_stream_v1::{
    Handshake, MeteringEvent, SidecarMessage,
    agent_stream_service_client::AgentStreamServiceClient, ctrl_message::Payload as CtrlPayload,
    sidecar_message::Payload as SP,
};
use tokio_stream::wrappers::ReceiverStream;

async fn spawn_ctrl() -> (
    String,
    String,
    std::sync::Arc<hiveplane_ctrl::agent_store::AgentStore>,
    std::sync::Arc<hiveplane_ctrl::budget::BudgetLedger>,
) {
    spawn_ctrl_with_token(None).await
}

async fn spawn_ctrl_with_token(
    shared_token: Option<&str>,
) -> (
    String,
    String,
    std::sync::Arc<hiveplane_ctrl::agent_store::AgentStore>,
    std::sync::Arc<hiveplane_ctrl::budget::BudgetLedger>,
) {
    let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    let http_addr = http_listener.local_addr().unwrap();

    let store = hiveplane_ctrl::agent_store::AgentStore::new();
    let ledger = hiveplane_ctrl::budget::BudgetLedger::new();

    let store_clone = std::sync::Arc::clone(&store);
    let ledger_clone = std::sync::Arc::clone(&ledger);

    tokio::spawn(hiveplane_ctrl::serve_with_auth(
        grpc_listener,
        http_listener,
        std::sync::Arc::clone(&store),
        std::sync::Arc::clone(&ledger),
        shared_token.map(str::to_string),
    ));

    // Give server a moment to bind
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    (
        format!("http://{grpc_addr}"),
        format!("http://{http_addr}"),
        store_clone,
        ledger_clone,
    )
}

#[tokio::test]
async fn ctrl_http_rejects_missing_shared_token_when_configured() {
    let (_grpc_url, http_url, _store, _ledger) = spawn_ctrl_with_token(Some("secret-token")).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_url}/internal/agents/default/agent-z/config"))
        .json(&serde_json::json!({
            "budget": {"max_tokens_per_hour": 5000},
            "fail_mode": "open"
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn ctrl_http_rejects_missing_shared_token_before_parsing_body() {
    let (_grpc_url, http_url, _store, _ledger) = spawn_ctrl_with_token(Some("secret-token")).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_url}/internal/agents/default/agent-z/config"))
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn ctrl_http_rejects_wrong_shared_token_when_configured() {
    let (_grpc_url, http_url, _store, _ledger) = spawn_ctrl_with_token(Some("secret-token")).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_url}/internal/agents/default/agent-z/config"))
        .bearer_auth("wrong-token")
        .json(&serde_json::json!({
            "budget": {"max_tokens_per_hour": 5000},
            "fail_mode": "open"
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), reqwest::StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn ctrl_http_accepts_matching_shared_token_when_configured() {
    let (_grpc_url, http_url, store, _ledger) = spawn_ctrl_with_token(Some("secret-token")).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_url}/internal/agents/default/agent-z/config"))
        .bearer_auth("secret-token")
        .json(&serde_json::json!({
            "budget": {"max_tokens_per_hour": 5000},
            "fail_mode": "open"
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        store
            .get(&AgentKey::new("default", "agent-z"))
            .await
            .expect("config should be stored")
            .max_tokens_per_hour,
        Some(5000)
    );
}

#[tokio::test]
async fn ctrl_grpc_rejects_missing_shared_token_when_configured() {
    let (grpc_url, _http_url, _store, _ledger) = spawn_ctrl_with_token(Some("secret-token")).await;

    let channel = tonic::transport::Channel::from_shared(grpc_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut grpc_client = AgentStreamServiceClient::new(channel);

    let (_tx, rx) = tokio::sync::mpsc::channel::<SidecarMessage>(4);
    let result = grpc_client.stream(ReceiverStream::new(rx)).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Unauthenticated);
}

#[tokio::test]
async fn ctrl_grpc_rejects_wrong_shared_token_when_configured() {
    let (grpc_url, _http_url, _store, _ledger) = spawn_ctrl_with_token(Some("secret-token")).await;

    let channel = tonic::transport::Channel::from_shared(grpc_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut grpc_client =
        AgentStreamServiceClient::with_interceptor(channel, |mut req: tonic::Request<()>| {
            req.metadata_mut().insert(
                "authorization",
                "Bearer wrong-token".parse().expect("valid metadata value"),
            );
            Ok(req)
        });

    let (_tx, rx) = tokio::sync::mpsc::channel::<SidecarMessage>(4);
    let result = grpc_client.stream(ReceiverStream::new(rx)).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().code(), tonic::Code::Unauthenticated);
}

#[tokio::test]
async fn ctrl_grpc_accepts_matching_shared_token_when_configured() {
    let (grpc_url, http_url, _store, _ledger) = spawn_ctrl_with_token(Some("secret-token")).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_url}/internal/agents/default/agent-z/config"))
        .bearer_auth("secret-token")
        .json(&serde_json::json!({
            "budget": {"max_tokens_per_hour": 5000},
            "fail_mode": "open"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let channel = tonic::transport::Channel::from_shared(grpc_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut grpc_client =
        AgentStreamServiceClient::with_interceptor(channel, |mut req: tonic::Request<()>| {
            req.metadata_mut().insert(
                "authorization",
                "Bearer secret-token".parse().expect("valid metadata value"),
            );
            Ok(req)
        });

    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(SidecarMessage {
        payload: Some(SP::Handshake(Handshake {
            agent_id: "agent-z".into(),
            namespace: "default".into(),
            task_id: "".into(),
            pod_name: "pod-1".into(),
        })),
    })
    .await
    .unwrap();
    drop(tx);

    let mut stream = grpc_client
        .stream(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();

    let msg = stream
        .message()
        .await
        .unwrap()
        .expect("initial enforcement state");
    let state = match msg.payload.unwrap() {
        hiveplane_grpc::agent_stream_v1::ctrl_message::Payload::State(s) => s,
        other => panic!("unexpected payload: {other:?}"),
    };
    assert_eq!(state.budget_remaining_tokens, 5000);
}

#[tokio::test]
async fn ctrl_grpc_rejects_duplicate_active_agent_stream() {
    let (grpc_url, http_url, _store, _ledger) = spawn_ctrl().await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_url}/internal/agents/default/agent-a/config"))
        .json(&serde_json::json!({
            "budget": {"max_tokens_per_hour": 5000},
            "fail_mode": "open"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    let channel = tonic::transport::Channel::from_shared(grpc_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut first_client = AgentStreamServiceClient::new(channel.clone());
    let mut second_client = AgentStreamServiceClient::new(channel);

    let (first_tx, first_rx) = tokio::sync::mpsc::channel(4);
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

    let mut first_stream = first_client
        .stream(ReceiverStream::new(first_rx))
        .await
        .unwrap()
        .into_inner();
    first_stream
        .message()
        .await
        .unwrap()
        .expect("first stream should receive initial enforcement state");

    let (second_tx, second_rx) = tokio::sync::mpsc::channel(4);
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

    let mut second_stream = second_client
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
async fn operator_push_then_stream_receives_enforcement_state() {
    let (grpc_url, http_url, _store, _ledger) = spawn_ctrl().await;

    // 1. Operator pushes config via HTTP
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{http_url}/internal/agents/default/agent-z/config"))
        .bearer_auth("secret-token")
        .json(&serde_json::json!({
            "budget": {"max_tokens_per_hour": 5000},
            "fail_mode": "open"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // 2. Sidecar connects and should receive EnforcementState
    let channel = tonic::transport::Channel::from_shared(grpc_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut grpc_client =
        AgentStreamServiceClient::with_interceptor(channel, |mut req: tonic::Request<()>| {
            req.metadata_mut().insert(
                "authorization",
                "Bearer secret-token".parse().expect("valid metadata value"),
            );
            Ok(req)
        });

    let (tx, rx) = tokio::sync::mpsc::channel(4);
    tx.send(SidecarMessage {
        payload: Some(SP::Handshake(Handshake {
            agent_id: "agent-z".into(),
            namespace: "default".into(),
            task_id: "".into(),
            pod_name: "pod-1".into(),
        })),
    })
    .await
    .unwrap();
    drop(tx);

    let mut stream = grpc_client
        .stream(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();

    let msg = stream
        .message()
        .await
        .unwrap()
        .expect("initial enforcement state");
    let state = match msg.payload.unwrap() {
        hiveplane_grpc::agent_stream_v1::ctrl_message::Payload::State(s) => s,
        other => panic!("unexpected payload: {other:?}"),
    };
    assert!(state.allow_traffic);
    assert_eq!(state.budget_remaining_tokens, 5000);
    assert_eq!(state.fail_mode, "open");
}

/// Start a proxy stream client against `url` and return its enforcement state channel.
fn spawn_proxy_stream(
    url: String,
    fail_mode: &str,
) -> (
    tokio::sync::watch::Receiver<hiveplane_proxy::ctrl_stream_client::CachedEnforcementState>,
    tokio::sync::mpsc::Sender<hiveplane_grpc::agent_stream_v1::MeteringEvent>,
) {
    let (enforcement_tx, enforcement_rx) = tokio::sync::watch::channel(
        hiveplane_proxy::ctrl_stream_client::CachedEnforcementState {
            fail_mode: fail_mode.into(),
            ..Default::default()
        },
    );
    let (event_tx, event_rx) = tokio::sync::mpsc::channel(8);
    hiveplane_proxy::ctrl_stream_client::spawn(
        url,
        "agent-a".into(),
        "ns".into(),
        "pod-1".into(),
        String::new(),
        None,
        "/nonexistent".into(),
        event_rx,
        enforcement_tx,
    );
    (enforcement_rx, event_tx)
}

#[tokio::test]
async fn proxy_stream_connects_to_ctrls_grpc_url() {
    let (grpc_url, _http_url, store, _ledger) = spawn_ctrl().await;
    store
        .upsert(
            &AgentKey::new("ns", "agent-a"),
            hiveplane_ctrl::agent_store::AgentConfig {
                allowed_models: vec!["gpt-4o".into()],
                ..Default::default()
            },
        )
        .await;

    let (rx, _event_tx) = spawn_proxy_stream(grpc_url, "open");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        {
            let state = rx.borrow();
            if state.ctrl_connected && state.allowed_models == ["gpt-4o"] {
                break;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "proxy never received ctrl state over the gRPC URL"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn proxy_stream_does_not_connect_to_ctrls_http_url() {
    let (_grpc_url, http_url, _store, _ledger) = spawn_ctrl().await;

    let (rx, _event_tx) = spawn_proxy_stream(http_url, "open");

    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    assert!(!rx.borrow().ctrl_connected);
}

#[tokio::test]
async fn closed_proxy_stays_closed_when_ctrl_has_no_config_for_the_agent() {
    // ctrl has no config for `agent-a` and answers with its default ("open").
    let (grpc_url, _http_url, _store, _ledger) = spawn_ctrl().await;

    let (rx, _event_tx) = spawn_proxy_stream(grpc_url, "closed");

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !rx.borrow().ctrl_connected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "proxy never received ctrl state"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(rx.borrow().fail_mode, "closed");
}

#[tokio::test]
async fn same_named_agents_in_different_namespaces_stay_isolated_end_to_end() {
    let (grpc_url, http_url, _store, _ledger) = spawn_ctrl().await;
    let http = reqwest::Client::new();

    for (namespace, max_tokens, model) in [
        ("tenant-a", 1_000_u64, "gpt-4o"),
        ("tenant-b", 5_000_u64, "claude-sonnet-4"),
    ] {
        let resp = http
            .post(format!(
                "{http_url}/internal/agents/{namespace}/agent-shared/config"
            ))
            .json(&serde_json::json!({
                "budget": {"max_tokens_per_hour": max_tokens},
                "allowed_models": [model],
                "fail_mode": "open"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
    }

    let channel = tonic::transport::Channel::from_shared(grpc_url)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client_a = AgentStreamServiceClient::new(channel.clone());
    let mut client_b = AgentStreamServiceClient::new(channel);

    let (tx_a, rx_a) = tokio::sync::mpsc::channel(8);
    let (tx_b, rx_b) = tokio::sync::mpsc::channel(8);
    tx_a.send(SidecarMessage {
        payload: Some(SP::Handshake(Handshake {
            agent_id: "agent-shared".into(),
            namespace: "tenant-a".into(),
            task_id: String::new(),
            pod_name: "pod-1".into(),
        })),
    })
    .await
    .unwrap();
    tx_b.send(SidecarMessage {
        payload: Some(SP::Handshake(Handshake {
            agent_id: "agent-shared".into(),
            namespace: "tenant-b".into(),
            task_id: String::new(),
            pod_name: "pod-1".into(),
        })),
    })
    .await
    .unwrap();

    let mut stream_a = client_a
        .stream(ReceiverStream::new(rx_a))
        .await
        .unwrap()
        .into_inner();
    let mut stream_b = client_b
        .stream(ReceiverStream::new(rx_b))
        .await
        .unwrap()
        .into_inner();

    let initial_a = match stream_a.message().await.unwrap().unwrap().payload.unwrap() {
        CtrlPayload::State(s) => s,
        other => panic!("unexpected payload: {other:?}"),
    };
    let initial_b = match stream_b.message().await.unwrap().unwrap().payload.unwrap() {
        CtrlPayload::State(s) => s,
        other => panic!("unexpected payload: {other:?}"),
    };
    assert_eq!(initial_a.allowed_models, vec!["gpt-4o".to_string()]);
    assert_eq!(initial_a.budget_remaining_tokens, 1_000);
    assert_eq!(
        initial_b.allowed_models,
        vec!["claude-sonnet-4".to_string()]
    );
    assert_eq!(initial_b.budget_remaining_tokens, 5_000);

    tx_a.send(SidecarMessage {
        payload: Some(SP::Metering(MeteringEvent {
            model: "gpt-4o".into(),
            prompt_tokens: 450,
            output_tokens: 150,
            cost_microdollars: 12_500,
            timestamp_ms: 1,
        })),
    })
    .await
    .unwrap();

    let updated_a = match stream_a.message().await.unwrap().unwrap().payload.unwrap() {
        CtrlPayload::State(s) => s,
        other => panic!("unexpected payload: {other:?}"),
    };
    assert_eq!(updated_a.budget_remaining_tokens, 400);

    let usage_a: serde_json::Value = http
        .get(format!(
            "{http_url}/internal/agents/tenant-a/agent-shared/usage"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        usage_a,
        serde_json::json!({
            "tokensThisHour": 600,
            "costMicrodollarsToday": 12_500,
        })
    );

    let usage_b: serde_json::Value = http
        .get(format!(
            "{http_url}/internal/agents/tenant-b/agent-shared/usage"
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        usage_b,
        serde_json::json!({
            "tokensThisHour": 0,
            "costMicrodollarsToday": 0,
        })
    );

    // Send a metering event on tenant-b and verify it only deducts from tenant-b's budget.
    tx_b.send(SidecarMessage {
        payload: Some(SP::Metering(MeteringEvent {
            model: "claude-sonnet-4".into(),
            prompt_tokens: 100,
            output_tokens: 0,
            cost_microdollars: 2_000,
            timestamp_ms: 2,
        })),
    })
    .await
    .unwrap();

    let updated_b = match stream_b.message().await.unwrap().unwrap().payload.unwrap() {
        CtrlPayload::State(s) => s,
        other => panic!("unexpected payload: {other:?}"),
    };
    assert_eq!(updated_b.budget_remaining_tokens, 4_900);

    drop(tx_a);
    drop(tx_b);
}
