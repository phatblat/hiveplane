pub mod agent_store;
pub mod auth;
pub mod budget;
pub mod checkpoint;
pub mod config;
pub mod http_handler;
pub mod stream_service;
pub mod workload_identity;

use std::sync::Arc;
use tokio::net::TcpListener;

use hiveplane_grpc::agent_stream_v1::agent_stream_service_server::AgentStreamServiceServer;

use agent_store::AgentStore;
pub use agent_store::{AgentKey, CtrlBudgetAction};
use auth::SharedToken;
use budget::BudgetLedger;
use checkpoint::CheckpointManager;
use stream_service::AgentStreamServiceImpl;
use workload_identity::WorkloadIdentityVerifier;

/// Start gRPC and HTTP servers on the provided listeners.
/// Public so integration tests can bind their own ports.
pub async fn serve(
    grpc_listener: TcpListener,
    http_listener: TcpListener,
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
) -> anyhow::Result<()> {
    serve_with_security(grpc_listener, http_listener, store, ledger, None, None).await
}

pub async fn serve_with_auth(
    grpc_listener: TcpListener,
    http_listener: TcpListener,
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    shared_token: Option<String>,
) -> anyhow::Result<()> {
    serve_with_security(
        grpc_listener,
        http_listener,
        store,
        ledger,
        shared_token,
        None,
    )
    .await
}

pub async fn serve_with_security(
    grpc_listener: TcpListener,
    http_listener: TcpListener,
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    shared_token: Option<String>,
    workload_identity_verifier: Option<Arc<dyn WorkloadIdentityVerifier>>,
) -> anyhow::Result<()> {
    serve_with_checkpoint(
        grpc_listener,
        http_listener,
        store,
        ledger,
        shared_token,
        workload_identity_verifier,
        None,
    )
    .await
}

pub async fn serve_with_checkpoint(
    grpc_listener: TcpListener,
    http_listener: TcpListener,
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    shared_token: Option<String>,
    workload_identity_verifier: Option<Arc<dyn WorkloadIdentityVerifier>>,
    checkpoint: Option<Arc<CheckpointManager>>,
) -> anyhow::Result<()> {
    let grpc_addr = grpc_listener.local_addr()?;
    let http_addr = http_listener.local_addr()?;
    let shared_token = shared_token.map(SharedToken::new).transpose()?;

    let svc = AgentStreamServiceImpl::new(
        Arc::clone(&store),
        Arc::clone(&ledger),
        shared_token.clone(),
        workload_identity_verifier,
    );

    let http_router = http_handler::router_with_checkpoint(
        Arc::clone(&store),
        Arc::clone(&ledger),
        shared_token,
        checkpoint,
    );

    let grpc_server = tonic::transport::Server::builder()
        .add_service(AgentStreamServiceServer::new(svc))
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
            grpc_listener,
        ));

    let http_server = axum::serve(http_listener, http_router);

    tracing::info!(%grpc_addr, "ctrl gRPC listening");
    tracing::info!(%http_addr, "ctrl HTTP listening");

    tokio::select! {
        res = grpc_server => res.map_err(Into::into),
        res = http_server => res.map_err(Into::into),
    }
}
