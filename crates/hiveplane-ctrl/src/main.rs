#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cfg = hiveplane_ctrl::config::Config::from_env()?;
    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        "starting hiveplane-ctrl"
    );

    let store = hiveplane_ctrl::agent_store::AgentStore::new();
    let ledger = hiveplane_ctrl::budget::BudgetLedger::new();
    let checkpoint = if let (Some(namespace), Some(configmap)) = (
        cfg.checkpoint_namespace.as_deref(),
        cfg.checkpoint_configmap.as_deref(),
    ) {
        let checkpoint_store = hiveplane_ctrl::checkpoint::KubernetesCheckpointStore::new(
            kube::Client::try_default().await?,
            namespace,
            configmap,
        );
        let manager = hiveplane_ctrl::checkpoint::CheckpointManager::new(
            std::sync::Arc::new(checkpoint_store),
            std::sync::Arc::clone(&store),
            std::sync::Arc::clone(&ledger),
        );
        manager.restore_all().await?;
        hiveplane_ctrl::checkpoint::spawn_periodic_flush(
            std::sync::Arc::clone(&manager),
            std::time::Duration::from_secs(30),
        );
        Some(manager)
    } else {
        None
    };

    let grpc_listener = tokio::net::TcpListener::bind(cfg.grpc_addr).await?;
    let http_listener = tokio::net::TcpListener::bind(cfg.http_addr).await?;
    let workload_identity_verifier = if cfg.require_workload_identity {
        Some(std::sync::Arc::new(
            hiveplane_ctrl::workload_identity::KubernetesTokenReviewVerifier::new(
                kube::Client::try_default().await?,
            ),
        )
            as std::sync::Arc<
                dyn hiveplane_ctrl::workload_identity::WorkloadIdentityVerifier,
            >)
    } else {
        None
    };

    hiveplane_ctrl::serve_with_checkpoint(
        grpc_listener,
        http_listener,
        store,
        ledger,
        cfg.shared_token,
        workload_identity_verifier,
        checkpoint,
    )
    .await
}
