use hiveplane_operator::config;
use hiveplane_operator::control_plane;
use hiveplane_operator::controllers;
use hiveplane_operator::metrics;
use hiveplane_operator::server;
use hiveplane_operator::ttl_cleanup;
use hiveplane_operator::webhook;

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use anyhow::Result;
use base64::Engine as _;
use futures::future;
use hiveplane_core::types::agent::FailMode;
use k8s_openapi::api::admissionregistration::v1::ValidatingWebhookConfiguration;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,kube=warn")),
        )
        .json()
        .init();

    info!(
        version = env!("CARGO_PKG_VERSION"),
        "starting hiveplane-operator"
    );

    let args: Vec<String> = std::env::args().collect();
    let mode = args
        .iter()
        .find_map(|a| a.strip_prefix("--mode="))
        .unwrap_or("operator")
        .to_string();

    if mode == "history-cleanup" {
        let agent_name = args
            .iter()
            .find_map(|a| a.strip_prefix("--agent="))
            .ok_or_else(|| anyhow::anyhow!("--mode=history-cleanup requires --agent=<name>"))?
            .to_string();
        info!(agent = %agent_name, "running history-cleanup mode");
        return run_history_cleanup_mode(&agent_name).await;
    }

    let control_plane_config = config::ControlPlaneConfig::from_env()?;
    let pricing_json = match std::env::var(hiveplane_operator::context::PROXY_PRICING_JSON_ENV) {
        Ok(raw) => hiveplane_operator::context::parse_proxy_pricing_json(Some(&raw))?,
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(_)) => {
            anyhow::bail!(
                "{} must be valid UTF-8",
                hiveplane_operator::context::PROXY_PRICING_JSON_ENV
            );
        }
    };
    let apiserver_egress_targets_raw =
        match std::env::var(hiveplane_operator::context::APISERVER_EGRESS_TARGETS_ENV) {
            Ok(raw) => Some(raw),
            Err(std::env::VarError::NotPresent) => None,
            Err(std::env::VarError::NotUnicode(_)) => {
                anyhow::bail!(
                    "{} must be valid UTF-8",
                    hiveplane_operator::context::APISERVER_EGRESS_TARGETS_ENV
                );
            }
        };
    let k8s_service_host = std::env::var("KUBERNETES_SERVICE_HOST").ok();
    let k8s_service_port = std::env::var("KUBERNETES_SERVICE_PORT").ok();
    let apiserver_egress_targets = hiveplane_operator::context::parse_apiserver_egress_targets(
        apiserver_egress_targets_raw.as_deref(),
        k8s_service_host.as_deref(),
        k8s_service_port.as_deref(),
    )?;
    let client = Client::try_default().await?;

    let watch_namespaces_raw = std::env::var("WATCH_NAMESPACES")
        .map_err(|_| anyhow::anyhow!(
            "WATCH_NAMESPACES env is required; declare watched tenant namespaces \
             via values.yaml watchNamespaces and helm upgrade"
        ))?;
    let watch_namespaces = hiveplane_operator::watch_namespaces::parse_watch_namespaces(
        &watch_namespaces_raw,
    )?;
    info!(namespaces = ?watch_namespaces, "watching namespaces");

    // Verify cluster connectivity
    let version = client.apiserver_version().await?;
    let kubernetes_version = format!("v{}.{}", version.major, version.minor);
    info!(
        k8s_version = %kubernetes_version,
        "connected to Kubernetes cluster"
    );

    let metrics = Arc::new(metrics::Metrics::new());
    let ready = Arc::new(AtomicBool::new(false));

    let server_state = Arc::new(server::ServerState {
        metrics: metrics.clone(),
        ready: ready.clone(),
    });

    // Generate self-signed TLS cert for the admission webhook and patch the
    // ValidatingWebhookConfiguration's caBundle so Kubernetes trusts it.
    let webhook_dns = format!(
        "hiveplane-operator.{operator_namespace}.svc",
        operator_namespace = std::env::var("HIVEPLANE_OPERATOR_NAMESPACE")
            .unwrap_or_else(|_| "hiveplane".to_string())
    );
    let webhook_self_manage_cabundle = std::env::var("HIVEPLANE_WEBHOOK_CABUNDLE_SELF_MANAGED")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);

    let webhook_server = match webhook::cert::generate(&webhook_dns) {
        Ok(cert) => {
            if webhook_self_manage_cabundle {
                patch_webhook_ca_bundle(&client, &cert.cert_pem).await;
            } else {
                info!("webhook caBundle self-management disabled; expecting external mechanism (cert-manager / manual)");
            }
            match webhook::cert::build_tls_config(&cert) {
                Ok(tls_config) => Some(webhook::server::run_webhook_tls_server(tls_config)),
                Err(e) => {
                    warn!("failed to build webhook TLS config: {e}; webhook disabled");
                    None
                }
            }
        }
        Err(e) => {
            warn!("failed to generate webhook cert: {e}; webhook disabled");
            None
        }
    };

    // Start HTTP servers
    let health_server = server::run_health_server(server_state.clone());
    let metrics_server = server::run_metrics_server(server_state);

    // Hosted control-plane: register and spawn reporting loop.
    let control_plane_runtime = match control_plane_config {
        Some(control_plane_config) => Some(
            control_plane::register_and_spawn_control_plane(
                control_plane_config,
                client.clone(),
                control_plane::client::RuntimeMetadata {
                    kubernetes_version: Some(kubernetes_version),
                    operator_version: Some(env!("CARGO_PKG_VERSION").to_string()),
                },
            )
            .await?,
        ),
        None => {
            info!("hosted control-plane connectivity disabled");
            None
        }
    };

    // Build the ctrl HTTP client for pushing agent config to hiveplane-ctrl.
    // HIVEPLANE_OPERATOR_NAMESPACE is set by Helm to {{ .Release.Namespace }}.
    let operator_namespace = std::env::var("HIVEPLANE_OPERATOR_NAMESPACE")
        .ok()
        .map(|ns| ns.trim().to_string())
        .filter(|ns| !ns.is_empty())
        .unwrap_or_else(|| "hiveplane".to_string());
    let ctrl_base_url = std::env::var("HIVEPLANE_CTRL_ADDRESS").unwrap_or_else(|_| {
        format!(
            "http://hiveplane-ctrl.{operator_namespace}.svc.cluster.local:{}",
            hiveplane_core::ctrl::HTTP_PORT
        )
    });
    let ctrl_grpc_url = std::env::var("HIVEPLANE_CTRL_GRPC_ADDRESS").unwrap_or_else(|_| {
        format!(
            "http://hiveplane-ctrl.{operator_namespace}.svc.cluster.local:{}",
            hiveplane_core::ctrl::GRPC_PORT
        )
    });
    let default_fail_mode = match std::env::var("HIVEPLANE_DEFAULT_FAIL_MODE") {
        Ok(raw) => raw
            .parse::<FailMode>()
            .map_err(|err| anyhow::anyhow!("HIVEPLANE_DEFAULT_FAIL_MODE: {err}"))?,
        Err(_) => FailMode::Open,
    };
    let proxy_settings = hiveplane_operator::context::ProxySettings {
        ctrl_grpc_url,
        ctrl_namespace: operator_namespace,
        default_fail_mode,
        pricing_json,
        apiserver_egress_targets,
    };
    let ctrl_shared_token = std::env::var("HIVEPLANE_CTRL_SHARED_TOKEN").ok();
    let ctrl_client = Arc::new(
        hiveplane_operator::ctrl_client::CtrlClient::with_shared_token(
            ctrl_base_url,
            ctrl_shared_token,
        ),
    );

    // Start all controllers concurrently
    let agent_ctrl = controllers::agent::run(
        client.clone(),
        metrics.clone(),
        Arc::clone(&ctrl_client),
        proxy_settings,
        watch_namespaces.clone(),
    );
    let task_ctrl = controllers::task::run(
        client.clone(),
        metrics.clone(),
        watch_namespaces.clone(),
    );

    // Mark as ready
    ready.store(true, std::sync::atomic::Ordering::Release);

    info!("all controllers started");

    // Spawn TTL cleanup loop (STOR-05)
    let ttl_client = client.clone();
    let ttl_metrics = metrics.clone();
    let ttl_watch_namespaces = watch_namespaces.clone();
    let ttl_handle = tokio::spawn(async move {
        ttl_cleanup::run(ttl_client, ttl_metrics, ttl_watch_namespaces).await;
    });

    let control_plane_watch = async move {
        match control_plane_runtime {
            Some(handle) => {
                let _ = handle.await;
            }
            None => future::pending::<()>().await,
        }
    };

    if let Some(ws) = webhook_server {
        tokio::select! {
            res = health_server => { res?; }
            res = metrics_server => { res?; }
            res = agent_ctrl => { res?; }
            res = task_ctrl => { res?; }
            res = ws => { res?; }
            _ = ttl_handle => { warn!("TTL cleanup loop exited unexpectedly"); }
            _ = control_plane_watch => { warn!("control-plane runtime loop exited unexpectedly"); }
        }
    } else {
        tokio::select! {
            res = health_server => { res?; }
            res = metrics_server => { res?; }
            res = agent_ctrl => { res?; }
            res = task_ctrl => { res?; }
            _ = ttl_handle => { warn!("TTL cleanup loop exited unexpectedly"); }
            _ = control_plane_watch => { warn!("control-plane runtime loop exited unexpectedly"); }
        }
    }

    Ok(())
}

/// History-cleanup subcommand entrypoint. Invoked when the operator binary is
/// launched as a tenant-namespace Job pod with `--mode=history-cleanup`.
async fn run_history_cleanup_mode(agent_name: &str) -> Result<()> {
    let namespace = std::env::var("HIVEPLANE_AGENT_NAMESPACE")
        .or_else(|_| std::env::var("POD_NAMESPACE"))
        .map_err(|_| anyhow::anyhow!(
            "HIVEPLANE_AGENT_NAMESPACE / POD_NAMESPACE required for history-cleanup"
        ))?;
    hiveplane_operator::ttl_cleanup::run_history_cleanup_for_agent(
        &namespace,
        agent_name,
    )
    .await
}

/// Patch the caBundle field of the `hiveplane-operator` ValidatingWebhookConfiguration
/// with the PEM cert so Kubernetes trusts the self-signed cert.
/// Best-effort — logs a warning on failure rather than aborting startup.
async fn patch_webhook_ca_bundle(client: &Client, cert_pem: &[u8]) {
    let ca_b64 = base64::engine::general_purpose::STANDARD.encode(cert_pem);
    let api: Api<ValidatingWebhookConfiguration> = Api::all(client.clone());

    let patch = serde_json::json!({
        "apiVersion": "admissionregistration.k8s.io/v1",
        "kind": "ValidatingWebhookConfiguration",
        "metadata": {"name": "hiveplane-operator"},
        "webhooks": [
            {"name": "agents.hiveplane.dev",      "clientConfig": {"caBundle": ca_b64}},
            {"name": "agenttasks.hiveplane.dev",   "clientConfig": {"caBundle": ca_b64}},
        ]
    });

    match api
        .patch(
            "hiveplane-operator",
            &PatchParams::apply("hiveplane-operator").force(),
            &Patch::Apply(&patch),
        )
        .await
    {
        Ok(_) => info!("webhook caBundle patched"),
        Err(e) => warn!("failed to patch webhook caBundle (webhook may not exist yet): {e}"),
    }
}
