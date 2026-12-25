use std::sync::Arc;

use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use hiveplane_proxy::{
    config::Config,
    ctrl_stream_client::{self, CachedEnforcementState},
    enforcement::ThrottleLimiter,
    metering::PriceTable,
    metrics_server::ProxyMetrics,
    router::{AppState, build_router},
    task_runtime::TaskRuntime,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let config = Config::from_env();
    let port = config.port;

    let client = reqwest::Client::builder().build()?;
    let proxy_metrics = Arc::new(ProxyMetrics::new());
    let task_runtime = Arc::new(TaskRuntime::from_config(config.clone())?);

    let (enforcement_tx, enforcement_rx) = tokio::sync::watch::channel(CachedEnforcementState {
        fail_mode: config.fail_mode.clone(),
        ..Default::default()
    });
    let (metering_event_tx, metering_event_rx) = tokio::sync::mpsc::channel(256);

    let app_state = Arc::new(AppState {
        config: config.clone(),
        client,
        proxy_metrics,
        enforcement: enforcement_rx,
        metering_event_tx,
        task_runtime: Arc::clone(&task_runtime),
        price_table: Arc::new(PriceTable::from_env()?),
        throttle_limiter: Arc::new(ThrottleLimiter::new()),
    });

    let app = build_router(Arc::clone(&app_state));

    if let (Some(agent_name), Some(namespace)) = (&config.agent_name, &config.namespace) {
        if let Some(ctrl_address) = &config.ctrl_address {
            let task_id = config.task_name.clone().unwrap_or_default();
            ctrl_stream_client::spawn(
                ctrl_address.clone(),
                agent_name.clone(),
                namespace.clone(),
                config.pod_name.clone().unwrap_or_default(),
                task_id,
                config.ctrl_shared_token.clone(),
                config.ctrl_workload_token_path.clone(),
                metering_event_rx,
                enforcement_tx,
            );
            tracing::info!("ctrl stream client started");
        } else {
            drop(metering_event_rx);
            tracing::warn!("HIVEPLANE_CTRL_ADDRESS not set; running without enforcement sync");
        }
    } else {
        drop(metering_event_rx);
        tracing::info!("ctrl client disabled (HIVEPLANE_AGENT_NAME/NAMESPACE not set)");
    }

    let listener = TcpListener::bind(format!("0.0.0.0:{port}")).await?;
    tracing::info!(port = %port, "hiveplane-proxy listening");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    task_runtime.finalize_active_record().await;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install CTRL+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }

    tracing::info!("shutdown signal received");
}
