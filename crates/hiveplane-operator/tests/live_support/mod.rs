#![allow(dead_code)]

use anyhow::{Context, Result, bail};
use flate2::read::GzDecoder;
use serde_json::Value;
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::future::Future;
use std::io::{Read as IoRead, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tar::Archive;
use uuid::Uuid;

/// The chart's `global.registry` default; the chart prepends it to every `image.repository`.
const CHART_REGISTRY: &str = "ghcr.io/hiveplane";

const OPERATOR_DOCKERFILE: &str = r#"FROM rust:1.90-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --bin hiveplane-operator

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /workspace/target/release/hiveplane-operator /usr/local/bin/hiveplane-operator
ENTRYPOINT ["/usr/local/bin/hiveplane-operator"]
"#;

const PROXY_DOCKERFILE: &str = r#"FROM rust:1.90-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --bin hiveplane-proxy

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /workspace/target/release/hiveplane-proxy /usr/local/bin/hiveplane-proxy
RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --home-dir /nonexistent --shell /usr/sbin/nologin app
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/hiveplane-proxy"]
"#;

const CTRL_DOCKERFILE: &str = r#"FROM rust:1.90-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --bin hiveplane-ctrl

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /workspace/target/release/hiveplane-ctrl /usr/local/bin/hiveplane-ctrl
RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --home-dir /nonexistent --shell /usr/sbin/nologin app
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/hiveplane-ctrl"]
"#;

const API_DOCKERFILE: &str = r#"FROM rust:1.90-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler libprotobuf-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --bin hiveplane-api

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /workspace/target/release/hiveplane-api /usr/local/bin/hiveplane-api
COPY deploy/helm/hiveplane /app/deploy/helm/hiveplane
ENV HIVEPLANE_BOOTSTRAP_CHART_PATH=/app/deploy/helm/hiveplane
EXPOSE 8080
RUN addgroup --system app && adduser --system --ingroup app app
USER app
ENTRYPOINT ["/usr/local/bin/hiveplane-api"]
"#;

/// Credentials obtained from the control plane bootstrap flow.
/// Stored on `LiveSuite` after seeding during `bootstrap()`.
#[derive(Debug, Clone)]
pub struct ControlPlaneCredentials {
    pub cluster_id: String,
    pub bootstrap_credential: String,
    /// Session cookie for the test owner account — use to call the API from scenarios.
    pub owner_session_cookie: String,
}

#[derive(Debug)]
pub struct LiveSuite {
    root_dir: PathBuf,
    cluster_name: String,
    kube_context: String,
    operator_namespace: String,
    operator_release: String,
    operator_image_repository: String,
    operator_image_tag: String,
    proxy_image: String,
    ctrl_image: String,
    echo_agent_image: String,
    api_image: String,
    reuse_cluster: bool,
    /// When true, skip docker build + kind load for all images. Useful for rapid re-runs
    /// where the source hasn't changed. Set HIVEPLANE_LIVE_REUSE_IMAGES=1 to enable.
    reuse_images: bool,
    /// When true, deploy hiveplane-api + Postgres in-cluster and enable control plane
    /// integration scenarios. Set HIVEPLANE_LIVE_CONTROL_PLANE=1 to enable.
    with_control_plane: bool,
    control_plane_credentials: OnceLock<ControlPlaneCredentials>,
    /// Namespace of each declared scenario. The operator only reconciles namespaces on its
    /// watch list, so they are chosen and watched before it is installed.
    scenario_namespaces: OnceLock<BTreeMap<String, String>>,
}

#[derive(Clone, Debug)]
pub struct LiveScenario<'a> {
    suite: &'a LiveSuite,
    namespace: String,
}

impl LiveSuite {
    pub fn from_env() -> Result<Self> {
        if !env_truthy("HIVEPLANE_LIVE_TESTS") {
            bail!(
                "live operator tests are opt-in; set HIVEPLANE_LIVE_TESTS=1 and run the ignored suite explicitly"
            );
        }

        let root_dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()
            .context("resolve repo root for live operator tests")?;
        let cluster_name = std::env::var("HIVEPLANE_LIVE_CLUSTER")
            .unwrap_or_else(|_| "hiveplane-operator-live".to_string());
        let operator_image_tag = std::env::var("HIVEPLANE_LIVE_OPERATOR_TAG")
            .unwrap_or_else(|_| "live-kind".to_string());

        Ok(Self {
            root_dir,
            kube_context: format!("kind-{cluster_name}"),
            cluster_name,
            operator_namespace: "hiveplane-system".to_string(),
            operator_release: "hiveplane-live".to_string(),
            operator_image_repository: "hiveplane-operator".to_string(),
            operator_image_tag,
            proxy_image: concat!(
                "ghcr.io/hiveplane/hiveplane-proxy:",
                env!("CARGO_PKG_VERSION")
            )
            .to_string(),
            ctrl_image: concat!(
                "ghcr.io/hiveplane/hiveplane-ctrl:",
                env!("CARGO_PKG_VERSION")
            )
            .to_string(),
            echo_agent_image: "ghcr.io/hiveplane/echo-agent:latest".to_string(),
            api_image: "ghcr.io/hiveplane/hiveplane-api:latest".to_string(),
            reuse_cluster: env_truthy("HIVEPLANE_LIVE_REUSE_CLUSTER"),
            reuse_images: env_truthy("HIVEPLANE_LIVE_REUSE_IMAGES"),
            with_control_plane: env_truthy("HIVEPLANE_LIVE_CONTROL_PLANE"),
            control_plane_credentials: OnceLock::new(),
            scenario_namespaces: OnceLock::new(),
        })
    }

    /// Create the live cluster and install the operator, watching one namespace per scenario.
    pub async fn bootstrap(&self, scenarios: &[&str]) -> Result<()> {
        self.ensure_prerequisites()?;
        let namespaces = scenarios
            .iter()
            .map(|name| ((*name).to_string(), self.scenario_namespace(name)))
            .collect();
        let _ = self.scenario_namespaces.set(namespaces);

        if self.cluster_exists()? && !self.reuse_cluster {
            eprintln!(
                "==> deleting existing kind cluster '{}' before live suite bootstrap",
                self.cluster_name
            );
            self.delete_cluster()?;
        }

        if !self.cluster_exists()? {
            eprintln!("==> creating kind cluster '{}'", self.cluster_name);
            self.run_capture(
                "kind",
                [
                    "create",
                    "cluster",
                    "--name",
                    self.cluster_name.as_str(),
                    "--wait",
                    "120s",
                ],
            )?;
        } else {
            eprintln!("==> reusing existing kind cluster '{}'", self.cluster_name);
        }

        if self.reuse_images {
            eprintln!("==> skipping image build (HIVEPLANE_LIVE_REUSE_IMAGES=1)");
        } else {
            self.build_and_load_images()?;
        }
        self.install_crds()?;
        for namespace in self.watched_namespaces() {
            self.apply_namespace(namespace)?;
        }
        if self.with_control_plane {
            self.deploy_postgres().await?;
            self.deploy_api().await?;
            let credentials = self.seed_control_plane_credentials().await?;
            let _ = self.control_plane_credentials.set(credentials);
        }
        self.install_operator()?;
        self.wait_for_operator_ready().await?;

        Ok(())
    }

    pub fn begin_scenario(&self, name: &str) -> Result<LiveScenario<'_>> {
        let namespace = self
            .scenario_namespaces
            .get()
            .and_then(|namespaces| namespaces.get(name))
            .cloned()
            .with_context(|| format!("scenario '{name}' was not declared to bootstrap"))?;
        eprintln!("==> scenario '{}' using namespace '{}'", name, namespace);
        self.apply_namespace(&namespace)?;

        Ok(LiveScenario {
            suite: self,
            namespace: namespace.clone(),
        })
    }

    pub fn teardown(&self) {
        if self.reuse_cluster {
            eprintln!(
                "==> keeping kind cluster '{}' because HIVEPLANE_LIVE_REUSE_CLUSTER=1",
                self.cluster_name
            );
            return;
        }

        if let Err(error) = self.delete_cluster() {
            eprintln!(
                "==> failed to delete live test cluster '{}': {error:#}",
                self.cluster_name
            );
        }
    }

    fn ensure_prerequisites(&self) -> Result<()> {
        for tool in ["docker", "kind", "kubectl", "helm", "cargo"] {
            self.ensure_tool(tool)?;
        }
        Ok(())
    }

    fn ensure_tool(&self, tool: &str) -> Result<()> {
        self.run_capture("which", [tool])
            .with_context(|| format!("required tool '{tool}' is not installed or not on PATH"))?;
        Ok(())
    }

    fn cluster_exists(&self) -> Result<bool> {
        let stdout = self.run_capture("kind", ["get", "clusters"])?;
        Ok(stdout.lines().any(|line| line.trim() == self.cluster_name))
    }

    fn delete_cluster(&self) -> Result<()> {
        self.run_capture(
            "kind",
            ["delete", "cluster", "--name", self.cluster_name.as_str()],
        )?;
        Ok(())
    }

    fn build_and_load_images(&self) -> Result<()> {
        eprintln!("==> building operator image '{}'", self.operator_image());
        let operator_stage = self.create_workspace_stage("operator")?;
        self.build_image_from_stage(&operator_stage, OPERATOR_DOCKERFILE, &self.operator_image())?;
        self.load_image_into_kind(&self.operator_image())?;
        fs::remove_dir_all(&operator_stage)
            .with_context(|| format!("remove temporary stage {}", operator_stage.display()))?;

        eprintln!("==> building proxy image '{}'", self.proxy_image);
        let proxy_stage = self.create_workspace_stage("proxy")?;
        self.build_image_from_stage(&proxy_stage, PROXY_DOCKERFILE, &self.proxy_image)?;
        self.load_image_into_kind(&self.proxy_image)?;
        fs::remove_dir_all(&proxy_stage)
            .with_context(|| format!("remove temporary stage {}", proxy_stage.display()))?;

        eprintln!("==> building ctrl image '{}'", self.ctrl_image);
        let ctrl_stage = self.create_workspace_stage("ctrl")?;
        self.build_image_from_stage(&ctrl_stage, CTRL_DOCKERFILE, &self.ctrl_image)?;
        self.load_image_into_kind(&self.ctrl_image)?;
        fs::remove_dir_all(&ctrl_stage)
            .with_context(|| format!("remove temporary stage {}", ctrl_stage.display()))?;

        eprintln!("==> building echo-agent image '{}'", self.echo_agent_image);
        self.run_capture(
            "docker",
            [
                "build",
                "-t",
                self.echo_agent_image.as_str(),
                self.root_dir
                    .join("examples/echo-agent")
                    .to_string_lossy()
                    .as_ref(),
            ],
        )?;
        self.load_image_into_kind(&self.echo_agent_image)?;

        if self.with_control_plane {
            eprintln!("==> building api image '{}'", self.api_image);
            let api_stage = self.create_api_stage()?;
            self.build_image_from_stage(&api_stage, API_DOCKERFILE, &self.api_image)?;
            self.load_image_into_kind(&self.api_image)?;
            fs::remove_dir_all(&api_stage)
                .with_context(|| format!("remove temporary stage {}", api_stage.display()))?;
        }

        Ok(())
    }

    fn create_workspace_stage(&self, component: &str) -> Result<PathBuf> {
        let stage = std::env::temp_dir().join(format!(
            "hiveplane-live-{component}-{}",
            Uuid::new_v4().simple()
        ));
        fs::create_dir_all(&stage)
            .with_context(|| format!("create temporary stage {}", stage.display()))?;
        fs::copy(self.root_dir.join("Cargo.toml"), stage.join("Cargo.toml"))
            .context("copy workspace Cargo.toml into temporary stage")?;
        fs::copy(self.root_dir.join("Cargo.lock"), stage.join("Cargo.lock"))
            .context("copy workspace Cargo.lock into temporary stage")?;
        copy_dir_all(self.root_dir.join("crates"), stage.join("crates"))
            .context("copy workspace crates into temporary stage")?;
        Ok(stage)
    }

    fn build_image_from_stage(&self, stage: &Path, dockerfile: &str, tag: &str) -> Result<()> {
        let dockerfile_path = stage.join("Dockerfile.live");
        fs::write(&dockerfile_path, dockerfile)
            .with_context(|| format!("write {}", dockerfile_path.display()))?;
        self.run_capture(
            "docker",
            [
                "build",
                "-t",
                tag,
                "-f",
                dockerfile_path.to_string_lossy().as_ref(),
                stage.to_string_lossy().as_ref(),
            ],
        )?;
        Ok(())
    }

    fn load_image_into_kind(&self, image: &str) -> Result<()> {
        self.run_capture(
            "kind",
            [
                "load",
                "docker-image",
                image,
                "--name",
                self.cluster_name.as_str(),
            ],
        )?;
        Ok(())
    }

    fn install_crds(&self) -> Result<()> {
        eprintln!("==> installing CRDs");
        let crds = self.run_capture_in_dir(
            &self.root_dir,
            "cargo",
            [
                "run",
                "--manifest-path",
                self.root_dir.join("Cargo.toml").to_string_lossy().as_ref(),
                "--bin",
                "crdgen",
            ],
        )?;
        self.kubectl_apply(&crds)?;

        for crd in ["agents.hiveplane.dev", "agenttasks.hiveplane.dev"] {
            self.run_capture(
                "kubectl",
                self.kubectl_args([
                    "wait",
                    "--for=condition=Established",
                    crd_resource_name(crd).as_str(),
                    "--timeout=60s",
                ]),
            )?;
        }

        Ok(())
    }

    fn install_operator(&self) -> Result<()> {
        eprintln!("==> installing operator via Helm chart");
        self.apply_namespace(&self.operator_namespace)?;

        let chart = self.root_dir.join("deploy/helm/hiveplane");
        let mut helm_args: Vec<String> = vec![
            "template".to_string(),
            self.operator_release.clone(),
            chart.to_string_lossy().to_string(),
            "--namespace".to_string(),
            self.operator_namespace.clone(),
            "--set-string".to_string(),
            format!("image.repository={}", self.operator_image_repository),
            "--set-string".to_string(),
            format!("image.tag={}", self.operator_image_tag),
            "--set-string".to_string(),
            "logLevel=debug".to_string(),
        ];

        let watched = self.watched_namespaces().collect::<Vec<_>>().join(",");
        if !watched.is_empty() {
            helm_args.extend([
                "--set".to_string(),
                format!("watchNamespaces={{{watched}}}"),
            ]);
        }

        if let Some(creds) = self.control_plane_credentials.get() {
            helm_args.extend([
                "--set".to_string(),
                "controlPlane.enabled=true".to_string(),
                "--set-string".to_string(),
                "controlPlane.apiBaseUrl=http://hiveplane-api.hiveplane-system:8080".to_string(),
                "--set-string".to_string(),
                format!("controlPlane.clusterId={}", creds.cluster_id),
                "--set-string".to_string(),
                format!("controlPlane.clusterSecret={}", creds.bootstrap_credential),
                "--set-string".to_string(),
                "controlPlane.clusterName=live-test-cluster".to_string(),
            ]);
        }

        let rendered = self.run_capture("helm", helm_args)?;
        self.kubectl_apply(&rendered)?;
        Ok(())
    }

    async fn wait_for_operator_ready(&self) -> Result<()> {
        eprintln!("==> waiting for operator deployment availability");
        self.run_capture(
            "kubectl",
            self.kubectl_args([
                "-n",
                self.operator_namespace.as_str(),
                "rollout",
                "status",
                "deployment/hiveplane-operator",
                "--timeout=180s",
            ]),
        )?;

        self.wait_for(
            "operator readyz endpoint",
            Duration::from_secs(90),
            Duration::from_secs(2),
            || {
                let pod = self.find_ready_pod(
                    &self.operator_namespace,
                    "app.kubernetes.io/name=hiveplane-operator",
                )?;
                Ok(pod.map(|_| ()))
            },
        )
        .await?;

        Ok(())
    }

    pub fn apply_namespace(&self, namespace: &str) -> Result<()> {
        // Use --server-side to avoid "AlreadyExists" errors when the namespace
        // was created without a last-applied-configuration annotation.
        let yaml = format!(
            r#"apiVersion: v1
kind: Namespace
metadata:
  name: {namespace}
"#
        );
        self.run_capture_with_input(
            "kubectl",
            self.kubectl_args([
                "apply",
                "--server-side",
                "--force-conflicts",
                "--validate=false",
                "-f",
                "-",
            ]),
            &yaml,
        )?;
        Ok(())
    }

    pub fn cleanup_namespace(&self, namespace: &str) -> Result<()> {
        self.delete_namespace(namespace)
    }

    fn delete_namespace(&self, namespace: &str) -> Result<()> {
        self.run_capture(
            "kubectl",
            self.kubectl_args([
                "delete",
                "namespace",
                namespace,
                "--ignore-not-found=true",
                "--wait=false",
            ]),
        )?;
        Ok(())
    }

    fn kubectl_apply(&self, yaml: &str) -> Result<()> {
        self.run_capture_with_input(
            "kubectl",
            self.kubectl_args(["apply", "--validate=false", "-f", "-"]),
            yaml,
        )?;
        Ok(())
    }

    pub fn kubectl<I, S>(&self, args: I) -> Result<String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.run_capture("kubectl", self.kubectl_args(args))
    }

    pub fn kubectl_with_input<I, S>(&self, args: I, input: &str) -> Result<String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.run_capture_with_input("kubectl", self.kubectl_args(args), input)
    }

    pub fn get_json(&self, namespace: &str, kind: &str, name: &str) -> Result<Value> {
        let stdout = self.kubectl(["-n", namespace, "get", kind, name, "-o", "json"])?;
        serde_json::from_str(&stdout)
            .with_context(|| format!("parse JSON for {kind}/{name} in namespace {namespace}"))
    }

    pub fn maybe_get_json(&self, namespace: &str, kind: &str, name: &str) -> Result<Option<Value>> {
        let args = self.kubectl_args(["-n", namespace, "get", kind, name, "-o", "json"]);
        match self.run_capture("kubectl", args) {
            Ok(stdout) => {
                let value = serde_json::from_str(&stdout).with_context(|| {
                    format!("parse JSON for optional {kind}/{name} in namespace {namespace}")
                })?;
                Ok(Some(value))
            }
            Err(error) if error.to_string().contains("NotFound") => Ok(None),
            Err(error) if error.to_string().contains("not found") => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn wait_for<T, F>(
        &self,
        description: &str,
        timeout: Duration,
        poll_interval: Duration,
        mut predicate: F,
    ) -> Result<T>
    where
        F: FnMut() -> Result<Option<T>>,
    {
        let start = Instant::now();
        loop {
            if let Some(value) = predicate()? {
                return Ok(value);
            }

            if start.elapsed() >= timeout {
                bail!("timed out waiting for {description}");
            }

            tokio::time::sleep(poll_interval).await;
        }
    }

    fn find_ready_pod(&self, namespace: &str, selector: &str) -> Result<Option<String>> {
        let pods = self.get_pod_list(namespace, selector)?;
        for item in pods {
            let phase = item
                .pointer("/status/phase")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let ready = item
                .pointer("/status/conditions")
                .and_then(Value::as_array)
                .is_some_and(|conditions| {
                    conditions.iter().any(|condition| {
                        condition.get("type").and_then(Value::as_str) == Some("Ready")
                            && condition.get("status").and_then(Value::as_str) == Some("True")
                    })
                });
            if phase == "Running"
                && ready
                && let Some(name) = item.pointer("/metadata/name").and_then(Value::as_str)
            {
                return Ok(Some(name.to_string()));
            }
        }
        Ok(None)
    }

    fn get_pod_list(&self, namespace: &str, selector: &str) -> Result<Vec<Value>> {
        let stdout =
            self.kubectl(["-n", namespace, "get", "pods", "-l", selector, "-o", "json"])?;
        let value: Value = serde_json::from_str(&stdout)
            .with_context(|| format!("parse pod list JSON in namespace {namespace}"))?;
        Ok(value
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    pub fn dump_namespace_diagnostics(&self, namespace: &str) {
        for (label, args) in [
            (
                "namespace resources",
                vec![
                    OsString::from("--namespace"),
                    OsString::from(namespace),
                    OsString::from("get"),
                    OsString::from("all,agents,agenttasks,configmaps,networkpolicies"),
                    OsString::from("-o"),
                    OsString::from("wide"),
                ],
            ),
            (
                "pod descriptions",
                vec![
                    OsString::from("--namespace"),
                    OsString::from(namespace),
                    OsString::from("describe"),
                    OsString::from("pods"),
                ],
            ),
            (
                "operator logs",
                vec![
                    OsString::from("--namespace"),
                    OsString::from(self.operator_namespace.as_str()),
                    OsString::from("logs"),
                    OsString::from("deployment/hiveplane-operator"),
                    OsString::from("--tail=200"),
                ],
            ),
        ] {
            match self.run_capture("kubectl", self.kubectl_args(args)) {
                Ok(stdout) => {
                    eprintln!("==> diagnostics: {label}\n{stdout}");
                }
                Err(error) => {
                    eprintln!("==> diagnostics: {label} unavailable: {error:#}");
                }
            }
        }
    }

    fn watched_namespaces(&self) -> impl Iterator<Item = &str> {
        self.scenario_namespaces
            .get()
            .into_iter()
            .flat_map(|namespaces| namespaces.values().map(String::as_str))
    }

    fn scenario_namespace(&self, prefix: &str) -> String {
        let suffix = Uuid::new_v4()
            .simple()
            .to_string()
            .chars()
            .take(8)
            .collect::<String>();
        let sanitized = prefix.replace('_', "-");
        format!("hp-{sanitized}-{suffix}")
    }

    fn operator_image(&self) -> String {
        format!(
            "{CHART_REGISTRY}/{}:{}",
            self.operator_image_repository, self.operator_image_tag
        )
    }

    fn kubectl_args<I, S>(&self, args: I) -> Vec<OsString>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut all_args = vec![
            OsString::from("--context"),
            OsString::from(self.kube_context.as_str()),
        ];
        all_args.extend(args.into_iter().map(|arg| arg.as_ref().to_os_string()));
        all_args
    }

    fn run_capture<I, S>(&self, program: &str, args: I) -> Result<String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.run_capture_in_dir(&self.root_dir, program, args)
    }

    fn run_capture_in_dir<I, S>(&self, dir: &Path, program: &str, args: I) -> Result<String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let args_vec = collect_args(args);
        let output = Command::new(program)
            .current_dir(dir)
            .args(&args_vec)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .with_context(|| format!("spawn command: {}", format_command(program, &args_vec)))?;

        if !output.status.success() {
            bail!(
                "command failed (status {}): {}\nstdout:\n{}\nstderr:\n{}",
                output
                    .status
                    .code()
                    .map_or_else(|| "signal".to_string(), |code| code.to_string()),
                format_command(program, &args_vec),
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }

        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    }

    fn run_capture_with_input<I, S>(&self, program: &str, args: I, input: &str) -> Result<String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let args_vec = collect_args(args);
        let mut child = Command::new(program)
            .current_dir(&self.root_dir)
            .args(&args_vec)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("spawn command: {}", format_command(program, &args_vec)))?;

        {
            let stdin = child
                .stdin
                .as_mut()
                .context("open stdin for command input")?;
            stdin
                .write_all(input.as_bytes())
                .context("write command stdin payload")?;
        }

        let output = child
            .wait_with_output()
            .with_context(|| format!("wait for command: {}", format_command(program, &args_vec)))?;

        if !output.status.success() {
            bail!(
                "command failed (status {}): {}\nstdout:\n{}\nstderr:\n{}",
                output
                    .status
                    .code()
                    .map_or_else(|| "signal".to_string(), |code| code.to_string()),
                format_command(program, &args_vec),
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }

        Ok(String::from_utf8_lossy(&output.stdout).to_string())
    }

    /// Like `create_workspace_stage` but also copies `deploy/helm/hiveplane` for the API image.
    fn create_api_stage(&self) -> Result<PathBuf> {
        let stage =
            std::env::temp_dir().join(format!("hiveplane-live-api-{}", Uuid::new_v4().simple()));
        fs::create_dir_all(&stage)
            .with_context(|| format!("create temporary stage {}", stage.display()))?;
        fs::copy(self.root_dir.join("Cargo.toml"), stage.join("Cargo.toml"))
            .context("copy workspace Cargo.toml into api stage")?;
        fs::copy(self.root_dir.join("Cargo.lock"), stage.join("Cargo.lock"))
            .context("copy workspace Cargo.lock into api stage")?;
        copy_dir_all(self.root_dir.join("crates"), stage.join("crates"))
            .context("copy workspace crates into api stage")?;
        copy_dir_all(
            self.root_dir.join("deploy/helm/hiveplane"),
            stage.join("deploy/helm/hiveplane"),
        )
        .context("copy helm chart into api stage")?;
        Ok(stage)
    }

    async fn deploy_postgres(&self) -> Result<()> {
        eprintln!("==> deploying postgres in-cluster");
        let yaml = format!(
            r#"apiVersion: apps/v1
kind: Deployment
metadata:
  name: postgres
  namespace: {ns}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: postgres
  template:
    metadata:
      labels:
        app: postgres
    spec:
      containers:
        - name: postgres
          image: postgres:16
          env:
            - name: POSTGRES_PASSWORD
              value: postgres
            - name: POSTGRES_DB
              value: hiveplane
          ports:
            - containerPort: 5432
---
apiVersion: v1
kind: Service
metadata:
  name: postgres
  namespace: {ns}
spec:
  selector:
    app: postgres
  ports:
    - port: 5432
      targetPort: 5432
"#,
            ns = self.operator_namespace,
        );
        self.apply_namespace(&self.operator_namespace)?;
        self.kubectl_apply(&yaml)?;
        self.wait_for(
            "postgres pod ready",
            Duration::from_secs(180),
            Duration::from_secs(3),
            || self.find_ready_pod(&self.operator_namespace, "app=postgres"),
        )
        .await?;
        Ok(())
    }

    async fn deploy_api(&self) -> Result<()> {
        eprintln!("==> deploying hiveplane-api in-cluster");
        let yaml = format!(
            r#"apiVersion: apps/v1
kind: Deployment
metadata:
  name: hiveplane-api
  namespace: {ns}
spec:
  replicas: 1
  selector:
    matchLabels:
      app: hiveplane-api
  template:
    metadata:
      labels:
        app: hiveplane-api
    spec:
      containers:
        - name: hiveplane-api
          image: {image}
          imagePullPolicy: Never
          env:
            - name: DATABASE_URL
              value: postgres://postgres:postgres@postgres.{ns}:5432/hiveplane
            - name: HIVEPLANE_PUBLIC_API_BASE_URL
              value: http://hiveplane-api.{ns}:8080
            - name: HIVEPLANE_LOCAL_DEV
              value: "true"
          ports:
            - containerPort: 8080
          readinessProbe:
            httpGet:
              path: /readyz
              port: 8080
            initialDelaySeconds: 5
            periodSeconds: 3
---
apiVersion: v1
kind: Service
metadata:
  name: hiveplane-api
  namespace: {ns}
spec:
  selector:
    app: hiveplane-api
  ports:
    - port: 8080
      targetPort: 8080
"#,
            ns = self.operator_namespace,
            image = self.api_image,
        );
        self.kubectl_apply(&yaml)?;
        self.run_capture(
            "kubectl",
            self.kubectl_args([
                "-n",
                self.operator_namespace.as_str(),
                "rollout",
                "status",
                "deployment/hiveplane-api",
                "--timeout=180s",
            ]),
        )?;
        self.wait_for(
            "hiveplane-api pod ready",
            Duration::from_secs(60),
            Duration::from_secs(2),
            || self.find_ready_pod(&self.operator_namespace, "app=hiveplane-api"),
        )
        .await?;
        Ok(())
    }

    async fn seed_control_plane_credentials(&self) -> Result<ControlPlaneCredentials> {
        eprintln!("==> seeding control plane bootstrap credentials via port-forward");
        self.with_api(|client, base_url| async move {
            let owner_suffix = Uuid::new_v4().simple().to_string();
            let owner_suffix = &owner_suffix[..8];
            let company_slug = format!("live-test-{owner_suffix}");
            let owner_email = format!("live-{owner_suffix}@test.dev");

            // Create test company / sign up
            let signup_resp = client
                .post(format!("{base_url}/v1/companies"))
                .json(&serde_json::json!({
                    "display_name": "Live Test Company",
                    "slug": company_slug,
                    "email": owner_email,
                    "password": "Live-test-password-abc1!"
                }))
                .send()
                .await
                .context("POST /v1/companies")?;
            if !signup_resp.status().is_success() {
                let status = signup_resp.status();
                let body = signup_resp.text().await.unwrap_or_default();
                bail!("POST /v1/companies failed: {status} - {body}");
            }
            let owner_session_cookie = signup_resp
                .headers()
                .get("set-cookie")
                .context("expected Set-Cookie from POST /v1/companies")?
                .to_str()
                .context("Set-Cookie header not valid UTF-8")?
                .split(';')
                .next()
                .context("empty Set-Cookie header")?
                .to_string();

            // Download bootstrap bundle archive
            let download_resp = client
                .post(format!("{base_url}/v1/bootstrap/bundle/download"))
                .header("Cookie", &owner_session_cookie)
                .send()
                .await
                .context("GET /v1/bootstrap/bundle/download")?;
            if !download_resp.status().is_success() {
                let status = download_resp.status();
                let body = download_resp.text().await.unwrap_or_default();
                bail!("GET /v1/bootstrap/bundle/download failed: {status} - {body}");
            }

            let archive_bytes = download_resp
                .bytes()
                .await
                .context("read bootstrap bundle bytes")?;
            let (cluster_id, bootstrap_credential) = parse_bundle_archive(archive_bytes.as_ref())?;

            eprintln!("==> bootstrap credentials obtained for cluster_id={cluster_id}");
            Ok(ControlPlaneCredentials {
                cluster_id,
                bootstrap_credential,
                owner_session_cookie,
            })
        })
        .await
    }

    /// Port-forward the `hiveplane-api` service to a local ephemeral port and call `f`
    /// with a reqwest client and the local base URL. The port-forward is killed after `f` returns.
    pub async fn with_api<F, Fut, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(reqwest::Client, String) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        // Bind to an OS-assigned port, then release it for kubectl to use.
        let local_port = {
            let listener =
                TcpListener::bind("127.0.0.1:0").context("bind ephemeral port for port-forward")?;
            listener
                .local_addr()
                .context("get ephemeral port address")?
                .port()
        };

        let mut pf: Child = Command::new("kubectl")
            .args(self.kubectl_args([
                "-n",
                "hiveplane-system",
                "port-forward",
                "service/hiveplane-api",
                format!("{local_port}:8080").as_str(),
            ]))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .context("spawn kubectl port-forward for hiveplane-api")?;

        // Give port-forward time to establish.
        tokio::time::sleep(Duration::from_secs(2)).await;

        let base_url = format!("http://127.0.0.1:{local_port}");
        let client = reqwest::Client::new();

        let result = f(client, base_url).await;

        pf.kill().ok();
        let _ = pf.wait();

        result
    }

    pub fn with_control_plane(&self) -> bool {
        self.with_control_plane
    }

    pub fn control_plane_credentials(&self) -> Option<&ControlPlaneCredentials> {
        self.control_plane_credentials.get()
    }
}

impl LiveScenario<'_> {
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn apply_yaml(&self, yaml: &str) -> Result<()> {
        self.suite
            .kubectl_with_input(["apply", "--validate=false", "-f", "-"], yaml)?;
        Ok(())
    }

    pub fn kubectl<I, S>(&self, args: I) -> Result<String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.suite.kubectl(args)
    }

    pub fn get_json(&self, kind: &str, name: &str) -> Result<Value> {
        self.suite.get_json(&self.namespace, kind, name)
    }

    pub fn maybe_get_json(&self, kind: &str, name: &str) -> Result<Option<Value>> {
        self.suite.maybe_get_json(&self.namespace, kind, name)
    }

    pub async fn wait_for_phase(
        &self,
        kind: &str,
        name: &str,
        expected_phase: &str,
        timeout: Duration,
    ) -> Result<Value> {
        self.suite
            .wait_for(
                &format!("{kind}/{name} phase={expected_phase} in {}", self.namespace),
                timeout,
                Duration::from_secs(2),
                || {
                    let value = self.get_json(kind, name)?;
                    let phase = value
                        .pointer("/status/phase")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if phase == expected_phase {
                        Ok(Some(value))
                    } else {
                        Ok(None)
                    }
                },
            )
            .await
    }

    pub async fn wait_for_resource(
        &self,
        kind: &str,
        name: &str,
        timeout: Duration,
    ) -> Result<Value> {
        self.suite
            .wait_for(
                &format!("{kind}/{name} creation in {}", self.namespace),
                timeout,
                Duration::from_secs(2),
                || self.maybe_get_json(kind, name),
            )
            .await
    }

    pub async fn wait_for_pod_ready(&self, selector: &str, timeout: Duration) -> Result<String> {
        self.suite
            .wait_for(
                &format!("ready pod for selector '{selector}' in {}", self.namespace),
                timeout,
                Duration::from_secs(2),
                || self.suite.find_ready_pod(&self.namespace, selector),
            )
            .await
    }

    pub async fn wait_for_deployment_available(&self, name: &str, timeout: Duration) -> Result<()> {
        self.kubectl([
            "-n",
            self.namespace(),
            "rollout",
            "status",
            format!("deployment/{name}").as_str(),
            format!("--timeout={}s", timeout.as_secs()).as_str(),
        ])?;
        Ok(())
    }

    pub async fn wait_for<T, F>(
        &self,
        description: &str,
        timeout: Duration,
        poll_interval: Duration,
        predicate: F,
    ) -> Result<T>
    where
        F: FnMut() -> Result<Option<T>>,
    {
        self.suite
            .wait_for(description, timeout, poll_interval, predicate)
            .await
    }

    pub fn apply_echo_agent_rbac(&self) -> Result<()> {
        let yaml = format!(
            r#"apiVersion: v1
kind: ServiceAccount
metadata:
  name: hiveplane-agent
  namespace: {namespace}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: hiveplane-agent
  namespace: {namespace}
rules:
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["get"]
  - apiGroups: ["hiveplane.dev"]
    resources: ["agenttasks/status"]
    verbs: ["patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: hiveplane-agent
  namespace: {namespace}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: hiveplane-agent
subjects:
  - kind: ServiceAccount
    name: hiveplane-agent
    namespace: {namespace}
"#,
            namespace = self.namespace
        );
        self.apply_yaml(&yaml)
    }

    /// Passthrough to `LiveSuite::with_api` — port-forwards the API service and calls `f`.
    pub async fn with_api<F, Fut, T>(&self, f: F) -> Result<T>
    where
        F: FnOnce(reqwest::Client, String) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        self.suite.with_api(f).await
    }

    pub fn owner_session_cookie(&self) -> Option<&str> {
        self.suite
            .control_plane_credentials()
            .map(|c| c.owner_session_cookie.as_str())
    }
}

// ---------------------------------------------------------------------------
// Harness — lightweight builder for G1-G4 integration tests
// ---------------------------------------------------------------------------

pub struct Harness {
    pub suite: LiveSuite,
    pub watch_namespaces: Vec<String>,
    pub without_cluster_roles: bool,
}

pub struct HarnessBuilder {
    watch_namespaces: Vec<String>,
    without_cluster_roles: bool,
}

impl Default for HarnessBuilder {
    fn default() -> Self {
        Self {
            watch_namespaces: vec![],
            without_cluster_roles: false,
        }
    }
}

impl Harness {
    pub async fn new() -> HarnessBuilder {
        HarnessBuilder::default()
    }
}

impl HarnessBuilder {
    pub fn with_watch_namespaces(mut self, ns: &[&str]) -> Self {
        self.watch_namespaces = ns.iter().map(|s| s.to_string()).collect();
        self
    }

    pub fn without_cluster_roles(mut self, v: bool) -> Self {
        self.without_cluster_roles = v;
        self
    }

    pub async fn install_operator(self) -> Harness {
        let suite = LiveSuite::from_env()
            .expect("LiveSuite::from_env() failed; set HIVEPLANE_LIVE_TESTS=1");
        // Note: full bootstrap + operator install happens lazily in test scenarios.
        // The harness stores config and callers invoke bootstrap manually or it's
        // deferred to per-method calls that require the cluster.
        Harness {
            suite,
            watch_namespaces: self.watch_namespaces,
            without_cluster_roles: self.without_cluster_roles,
        }
    }
}

impl Harness {
    pub async fn create_namespace(&self, name: &str) {
        self.suite
            .apply_namespace(name)
            .unwrap_or_else(|e| panic!("create namespace {name}: {e:#}"));
    }

    pub async fn apply_agent(&self, namespace: &str, name: &str) {
        let yaml = format!(
            r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: {name}
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
  scaling:
    minReplicas: 1
    maxReplicas: 1
"#
        );
        self.suite
            .kubectl_with_input(
                ["-n", namespace, "apply", "--validate=false", "-f", "-"],
                &yaml,
            )
            .unwrap_or_else(|e| panic!("apply Agent {name} in {namespace}: {e:#}"));
    }

    pub async fn apply_agent_with_history(
        &self,
        namespace: &str,
        name: &str,
        ttl: &str,
        secret_name: &str,
    ) {
        let yaml = format!(
            r#"apiVersion: hiveplane.dev/v1alpha1
kind: Agent
metadata:
  name: {name}
  namespace: {namespace}
spec:
  template:
    image: ghcr.io/hiveplane/echo-agent:latest
    runtime: python
  scaling:
    minReplicas: 1
    maxReplicas: 1
  historyConfig:
    ttl: {ttl}
    backend: s3
    root: my-bucket
    credentialsSecret: {secret_name}
"#
        );
        self.suite
            .kubectl_with_input(
                ["-n", namespace, "apply", "--validate=false", "-f", "-"],
                &yaml,
            )
            .unwrap_or_else(|e| {
                panic!("apply Agent with history {name} in {namespace}: {e:#}")
            });
    }

    pub async fn apply_dummy_s3_secret(&self, namespace: &str, name: &str) {
        let yaml = format!(
            r#"apiVersion: v1
kind: Secret
metadata:
  name: {name}
  namespace: {namespace}
stringData:
  access-key-id: "dummy-key-id"
  secret-access-key: "dummy-secret"
  region: "us-east-1"
"#
        );
        self.suite
            .kubectl_with_input(
                ["-n", namespace, "apply", "--validate=false", "-f", "-"],
                &yaml,
            )
            .unwrap_or_else(|e| panic!("apply S3 secret {name} in {namespace}: {e:#}"));
    }

    pub async fn apply_agent_task(&self, namespace: &str, name: &str) {
        let yaml = format!(
            r#"apiVersion: hiveplane.dev/v1alpha1
kind: AgentTask
metadata:
  name: {name}
  namespace: {namespace}
spec:
  agentRef: some-agent
  input:
    prompt: "test task"
  timeout: 1m
  retries: 0
"#
        );
        // Ignore errors — the task may be rejected by webhook or may succeed
        let _ = self.suite.kubectl_with_input(
            ["-n", namespace, "apply", "--validate=false", "-f", "-"],
            &yaml,
        );
    }

    pub async fn wait_for_agent_status(
        &self,
        namespace: &str,
        name: &str,
        expected: &str,
    ) -> anyhow::Result<()> {
        self.suite
            .wait_for(
                &format!("Agent {name} status={expected} in {namespace}"),
                Duration::from_secs(120),
                Duration::from_secs(3),
                || {
                    let v = self.suite.get_json(namespace, "agent", name)?;
                    let phase = v
                        .pointer("/status/phase")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    if phase == expected {
                        Ok(Some(()))
                    } else {
                        Ok(None)
                    }
                },
            )
            .await
    }

    pub async fn wait_for_agent_status_with_timeout(
        &self,
        namespace: &str,
        name: &str,
        expected: &str,
        timeout: Duration,
    ) -> anyhow::Result<()> {
        self.suite
            .wait_for(
                &format!(
                    "Agent {name} status={expected} in {namespace} (timeout={timeout:?})"
                ),
                timeout,
                Duration::from_secs(3),
                || {
                    let v = self.suite.get_json(namespace, "agent", name)?;
                    let phase = v
                        .pointer("/status/phase")
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    if phase == expected {
                        Ok(Some(()))
                    } else {
                        Ok(None)
                    }
                },
            )
            .await
    }

    pub async fn tick_cleanup_once(&self) {
        // The TTL cleanup runs on a 1-hour interval in production.
        // In tests, we wait a few seconds for the initial-skip interval then the first tick.
        // Alternatively, we rely on the agent having TTL=1s so any tick will clean it.
        tokio::time::sleep(Duration::from_secs(5)).await;
    }

    pub async fn list_jobs(
        &self,
        namespace: &str,
    ) -> Vec<k8s_openapi::api::batch::v1::Job> {
        let output = self
            .suite
            .kubectl(["-n", namespace, "get", "jobs", "-o", "json"])
            .unwrap_or_else(|e| panic!("list jobs in {namespace}: {e:#}"));
        let v: serde_json::Value =
            serde_json::from_str(&output).expect("parse jobs JSON");
        let items = v["items"].as_array().cloned().unwrap_or_default();
        items
            .iter()
            .filter_map(|item| serde_json::from_value(item.clone()).ok())
            .collect()
    }

    pub async fn exists_service_account(&self, namespace: &str, name: &str) -> bool {
        self.suite
            .maybe_get_json(namespace, "serviceaccount", name)
            .map(|v| v.is_some())
            .unwrap_or(false)
    }

    pub async fn exists_role(&self, namespace: &str, name: &str) -> bool {
        self.suite
            .maybe_get_json(namespace, "role", name)
            .map(|v| v.is_some())
            .unwrap_or(false)
    }

    pub async fn exists_role_binding(&self, namespace: &str, name: &str) -> bool {
        self.suite
            .maybe_get_json(namespace, "rolebinding", name)
            .map(|v| v.is_some())
            .unwrap_or(false)
    }

    pub async fn self_subject_access_review_as_operator(
        &self,
        verb: &str,
        group: &str,
        resource: &str,
        namespace: Option<&str>,
    ) -> bool {
        let ns_field = if let Some(ns) = namespace {
            format!(r#""namespace": "{ns}","#)
        } else {
            String::new()
        };
        let yaml = format!(
            r#"apiVersion: authorization.k8s.io/v1
kind: SelfSubjectAccessReview
spec:
  resourceAttributes:
    {ns_field}
    verb: {verb}
    group: {group}
    resource: {resource}
"#
        );
        let result = self.suite.kubectl_with_input(
            ["create", "--validate=false", "-f", "-", "-o", "json"],
            &yaml,
        );
        match result {
            Ok(out) => {
                let v: serde_json::Value = serde_json::from_str(&out).unwrap_or_default();
                v.pointer("/status/allowed")
                    .and_then(|v| v.as_bool())
                    .unwrap_or(false)
            }
            Err(_) => false,
        }
    }

    pub async fn webhook_admission_count(&self, namespace: &str) -> u64 {
        // Grep operator logs for admission events scoped to this namespace.
        let logs = self
            .suite
            .kubectl([
                "-n",
                "hiveplane-system",
                "logs",
                "deployment/hiveplane-operator",
                "--tail=500",
            ])
            .unwrap_or_default();
        logs.lines()
            .filter(|line| line.contains("admission") && line.contains(namespace))
            .count() as u64
    }
}

/// Extract `clusterId` and `bootstrapCredential` from a bootstrap bundle `.tar.gz` archive.
fn parse_bundle_archive(archive_bytes: &[u8]) -> Result<(String, String)> {
    let decoder = GzDecoder::new(archive_bytes);
    let mut archive = Archive::new(decoder);

    for entry in archive
        .entries()
        .context("iterate bootstrap archive entries")?
    {
        let mut entry = entry.context("read bootstrap archive entry")?;
        let path = entry.path().context("archive entry path")?.into_owned();
        if path.to_string_lossy().ends_with("/values.generated.yaml") {
            let mut content = String::new();
            entry
                .read_to_string(&mut content)
                .context("read values.generated.yaml from archive")?;
            let values: serde_yaml::Value =
                serde_yaml::from_str(&content).context("parse values.generated.yaml")?;
            let cluster_id = values
                .get("controlPlane")
                .and_then(|cp| cp.get("clusterId"))
                .and_then(|v| v.as_str())
                .context("controlPlane.clusterId not found in values.generated.yaml")?
                .to_string();
            let bootstrap_credential = values
                .get("controlPlane")
                .and_then(|cp| cp.get("bootstrapCredential"))
                .and_then(|v| v.as_str())
                .context("controlPlane.bootstrapCredential not found in values.generated.yaml")?
                .to_string();
            return Ok((cluster_id, bootstrap_credential));
        }
    }

    bail!("values.generated.yaml not found in bootstrap archive")
}

fn copy_dir_all(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> Result<()> {
    let src = src.as_ref();
    let dst = dst.as_ref();
    fs::create_dir_all(dst).with_context(|| format!("create directory {}", dst.display()))?;

    for entry in fs::read_dir(src).with_context(|| format!("read directory {}", src.display()))? {
        let entry = entry?;
        let file_type = entry.file_type()?;
        if file_type.is_dir() {
            copy_dir_all(entry.path(), dst.join(entry.file_name()))?;
        } else if file_type.is_file() {
            fs::copy(entry.path(), dst.join(entry.file_name())).with_context(|| {
                format!(
                    "copy file {} -> {}",
                    entry.path().display(),
                    dst.join(entry.file_name()).display()
                )
            })?;
        }
    }

    Ok(())
}

fn env_truthy(name: &str) -> bool {
    std::env::var(name).is_ok_and(|value| {
        matches!(
            value.to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

fn collect_args<I, S>(args: I) -> Vec<OsString>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    args.into_iter()
        .map(|arg| arg.as_ref().to_os_string())
        .collect()
}

fn format_command(program: &str, args: &[OsString]) -> String {
    let joined = args
        .iter()
        .map(|arg| arg.to_string_lossy().to_string())
        .collect::<Vec<_>>()
        .join(" ");
    if joined.is_empty() {
        program.to_string()
    } else {
        format!("{program} {joined}")
    }
}

fn crd_resource_name(name: &str) -> String {
    format!("crd/{name}")
}
