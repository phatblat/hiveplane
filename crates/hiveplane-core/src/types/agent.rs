use std::collections::BTreeMap;
use std::fmt;

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// History storage backend selector.
#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum HistoryBackend {
    #[default]
    Local,
    S3,
}

impl fmt::Display for HistoryBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HistoryBackend::Local => write!(f, "local"),
            HistoryBackend::S3 => write!(f, "s3"),
        }
    }
}

/// Recovery mode for agent pod restarts.
#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum RecoveryMode {
    FreshStart,
    Resume,
}

impl fmt::Display for RecoveryMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RecoveryMode::FreshStart => write!(f, "fresh-start"),
            RecoveryMode::Resume => write!(f, "resume"),
        }
    }
}

/// History storage and retention configuration. STOR-04
#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct HistoryConfig {
    /// Retention TTL (e.g., "7d", "24h", "30d").
    pub ttl: String,
    /// Storage backend: local or s3.
    #[serde(default)]
    pub backend: Option<HistoryBackend>,
    /// Root path or bucket prefix for history storage.
    #[serde(default)]
    pub root: Option<String>,
    /// Name of the Kubernetes Secret containing S3 credentials.
    /// Expected keys: access-key-id, secret-access-key, region, endpoint-url (all optional except first two for S3).
    #[serde(default)]
    pub credentials_secret: Option<String>,
    /// Recovery mode: fresh-start or resume. Injected as HIVEPLANE_RECOVERY_MODE. Consumed in Phase 8.
    #[serde(default)]
    pub recovery_mode: Option<RecoveryMode>,
}

/// Runtime pod template managed by an agent.
#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentTemplateSpec {
    /// Container image for the agent.
    pub image: String,

    /// Agent runtime environment.
    #[serde(default)]
    pub runtime: AgentRuntime,

    /// LLM configuration.
    #[serde(default)]
    pub model: Option<ModelConfig>,

    /// Kubernetes resource limits and requests.
    #[serde(default)]
    pub resources: Option<AgentResources>,

    /// Security and sandboxing configuration.
    #[serde(default)]
    pub security_context: Option<AgentSecurityContext>,
}

#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum AgentRuntime {
    #[default]
    Python,
    Node,
    Rust,
    Custom,
}

impl fmt::Display for AgentRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AgentRuntime::Python => write!(f, "python"),
            AgentRuntime::Node => write!(f, "node"),
            AgentRuntime::Rust => write!(f, "rust"),
            AgentRuntime::Custom => write!(f, "custom"),
        }
    }
}

/// Known LLM providers. Unknown values are captured in `Custom` for forward-compat.
#[derive(Clone, Debug, PartialEq)]
pub enum Provider {
    OpenAI,
    Anthropic,
    Google,
    Ollama,
    /// An `omp auth-gateway`, reached over omp's pi-native transport.
    Omp,
    Custom(String),
}

impl fmt::Display for Provider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Provider::OpenAI => write!(f, "openai"),
            Provider::Anthropic => write!(f, "anthropic"),
            Provider::Google => write!(f, "google"),
            Provider::Ollama => write!(f, "ollama"),
            Provider::Omp => write!(f, "omp"),
            Provider::Custom(v) => write!(f, "{v}"),
        }
    }
}

impl Serialize for Provider {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Provider {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(d)?;
        Ok(match raw.as_str() {
            "openai" => Provider::OpenAI,
            "anthropic" => Provider::Anthropic,
            "google" => Provider::Google,
            "ollama" => Provider::Ollama,
            "omp" => Provider::Omp,
            other => Provider::Custom(other.to_string()),
        })
    }
}

impl schemars::JsonSchema for Provider {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Provider".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::Provider").into()
    }

    fn json_schema(_gen: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "enum": ["openai", "anthropic", "google", "ollama", "omp"]
        })
    }
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ModelConfig {
    /// Reference to a hosted model profile selected in the control plane UI.
    #[serde(default)]
    pub profile_ref: Option<String>,

    /// LLM provider: openai, anthropic, google, ollama, or a custom value.
    pub provider: Provider,

    /// Model name (e.g., gpt-4o, claude-sonnet-4-20250514).
    pub name: String,

    /// Reference to a Kubernetes Secret containing API credentials.
    #[serde(default)]
    pub secret_ref: Option<String>,

    /// Upstream base URL the proxy forwards to instead of the provider's public API
    /// (an OpenAI-compatible server or a gateway). Used for openai, anthropic and
    /// google; required for omp, where it is the gateway URL; rejected for ollama and custom.
    #[serde(default)]
    pub base_url: Option<String>,
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentResources {
    #[serde(default)]
    pub limits: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub requests: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct AgentSecurityContext {
    /// Sandbox isolation level.
    #[serde(default)]
    pub sandbox_level: SandboxLevel,

    /// Allowed external endpoints for network egress.
    #[serde(default)]
    pub allowed_endpoints: Vec<String>,

    /// Optional container runtime class name (e.g. "gvisor", "kata-containers").
    /// When set, applied as `spec.runtimeClassName` on the agent pod.
    #[serde(default)]
    pub runtime_class: Option<String>,

    /// Optional path to a seccomp profile on each node's file system, relative
    /// to `/var/lib/kubelet/seccomp/`. When set, `seccompProfile.type` is
    /// `Localhost`; otherwise `RuntimeDefault` is used.
    #[serde(default)]
    pub seccomp_profile_localhost_path: Option<String>,
}

#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum SandboxLevel {
    None,
    #[default]
    Basic,
    Strict,
}

/// Safety mode for redaction and prompt-injection detection.
#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum SafetyMode {
    Off,
    #[default]
    Monitor,
    Enforce,
}

/// Proxy-side safety controls for an Agent.
#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SafetyConfig {
    /// PII / secret redaction mode for outbound prompts and inbound completions.
    /// `monitor` (default) logs detections; `enforce` rejects on detected secrets.
    #[serde(default)]
    pub redaction_mode: SafetyMode,

    /// Prompt injection detection mode.
    /// `monitor` (default) logs detections; `enforce` rejects matched requests.
    #[serde(default)]
    pub injection_mode: SafetyMode,

    /// Allow-list of upstream API path prefixes. When non-empty, any path not
    /// matching a prefix is blocked (403). E.g. `["v1/chat/completions"]`
    /// prevents file-upload abuse via `/v1/files`.
    #[serde(default)]
    pub allowed_paths: Vec<String>,
}

/// Long-lived agent worker managing a fleet of agent instances with autoscaling.
#[derive(CustomResource, Deserialize, Serialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "hiveplane.dev",
    version = "v1alpha1",
    kind = "Agent",
    namespaced
)]
#[kube(status = "AgentStatus")]
#[kube(shortname = "ag")]
#[kube(
    printcolumn = r#"{"name":"Desired", "type":"integer", "jsonPath":".status.desiredReplicas"}"#,
    printcolumn = r#"{"name":"Ready", "type":"integer", "jsonPath":".status.readyReplicas"}"#,
    printcolumn = r#"{"name":"Phase", "type":"string", "jsonPath":".status.phase"}"#,
    printcolumn = r#"{"name":"Age", "type":"date", "jsonPath":".metadata.creationTimestamp"}"#
)]
#[serde(rename_all = "camelCase")]
pub struct AgentSpec {
    /// Pod template executed by this agent.
    pub template: AgentTemplateSpec,

    /// Scaling configuration.
    #[serde(default)]
    pub scaling: Option<ScalingConfig>,

    /// Scheduling constraints.
    #[serde(default)]
    pub scheduling: Option<SchedulingConfig>,

    /// Budget controls.
    #[serde(default)]
    pub budget: Option<BudgetConfig>,

    /// History storage and retention configuration. STOR-04
    #[serde(default)]
    pub history_config: Option<HistoryConfig>,

    /// Proxy-side safety controls: PII redaction, prompt injection, egress path allow-list.
    #[serde(default)]
    pub safety: Option<SafetyConfig>,
}

/// Cumulative token usage and cost for an agent, written back to CRD status by the proxy.
#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct TokenUsageStatus {
    /// Total tokens consumed (input + output) in the current window.
    #[serde(default)]
    pub total_tokens: u64,

    /// Total cost in microdollars (USD × 10⁶) accumulated in the current window.
    /// Stored as u64 to preserve precision from the proxy's internal accounting.
    #[serde(default)]
    pub total_cost_microdollars: u64,
}

#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentStatus {
    /// Current phase: Pending, Scaling, Running, Error.
    #[serde(default)]
    pub phase: Option<AgentPhase>,

    /// Desired number of agent replicas.
    #[serde(default)]
    pub desired_replicas: i32,

    /// Number of ready agent replicas.
    #[serde(default)]
    pub ready_replicas: i32,

    /// Human-readable status message.
    #[serde(default)]
    pub message: Option<String>,

    /// Last observed generation.
    #[serde(default)]
    pub observed_generation: Option<i64>,

    /// Token usage snapshot written by the sidecar proxy.
    #[serde(default)]
    pub token_usage: Option<TokenUsageStatus>,

    /// Budget status written by the sidecar proxy.
    #[serde(default)]
    pub budget_status: Option<BudgetStatusValue>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "lowercase")]
pub enum BudgetStatusValue {
    #[default]
    Ok,
    Exceeded,
}

impl fmt::Display for BudgetStatusValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BudgetStatusValue::Ok => write!(f, "ok"),
            BudgetStatusValue::Exceeded => write!(f, "exceeded"),
        }
    }
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
pub enum AgentPhase {
    Pending,
    Scaling,
    Running,
    Error,
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ScalingConfig {
    /// Minimum number of agent replicas.
    #[serde(default = "default_min_replicas")]
    pub min_replicas: i32,

    /// Maximum number of agent replicas.
    #[serde(default = "default_max_replicas")]
    pub max_replicas: i32,

    /// Metrics to drive autoscaling decisions.
    #[serde(default)]
    pub metrics: Vec<ScalingMetric>,
}

fn default_min_replicas() -> i32 {
    1
}

fn default_max_replicas() -> i32 {
    10
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ScalingMetric {
    /// Metric type: QueueDepth, AverageTaskDuration.
    #[serde(rename = "type")]
    pub type_: ScalingMetricType,

    /// Target value for the metric.
    pub target: String,
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
pub enum ScalingMetricType {
    QueueDepth,
    AverageTaskDuration,
}

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct SchedulingConfig {
    /// Node selector labels.
    #[serde(default)]
    pub node_selector: Option<BTreeMap<String, String>>,
}

/// Upper bound on `spec.budget.throttleRequestsPerMinute`, matching the proxy's
/// sliding-window tracking capacity.
pub const MAX_THROTTLE_REQUESTS_PER_MINUTE: u32 = 10_000;

#[derive(Deserialize, Serialize, Clone, Debug, JsonSchema, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct BudgetConfig {
    /// Maximum tokens per hour across the agent.
    #[serde(default)]
    pub max_tokens_per_hour: Option<i64>,

    /// Maximum cost per day in USD (e.g., 100.0 for $100).
    #[serde(default)]
    pub max_cost_per_day: Option<f64>,

    /// Action when budget is exceeded:
    /// - `pause`: blocks all LLM traffic and scales replicas to `0` once exceeded.
    /// - `alert`: logs warnings and never blocks traffic or scales down.
    /// - `throttle`: keeps replicas running and rate-limits LLM requests in the proxy to
    ///   `throttleRequestsPerMinute` (default `1`) per 60-second sliding window
    ///   (`429 Too Many Requests` + `Retry-After`) while exceeded.
    #[serde(default)]
    pub action: Option<BudgetAction>,

    /// Maximum LLM requests per minute enforced by the proxy once the budget is exceeded
    /// when `action: throttle` is configured. Defaults to `1` when unset.
    #[serde(default)]
    pub throttle_requests_per_minute: Option<u32>,

    /// Allowlist of model names permitted for this agent. If None, all models are allowed.
    #[serde(default)]
    pub allowed_models: Option<Vec<String>>,

    /// What the proxy does without a ctrl connection: `open` serves requests, `closed` refuses them. Unset uses the operator's default.
    #[serde(default)]
    pub fail_mode: Option<FailMode>,
}

/// Proxy behaviour while hiveplane-ctrl is unreachable.
#[derive(Deserialize, Serialize, Clone, Copy, Debug, Default, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum FailMode {
    #[default]
    Open,
    Closed,
}

impl fmt::Display for FailMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FailMode::Open => write!(f, "open"),
            FailMode::Closed => write!(f, "closed"),
        }
    }
}

impl std::str::FromStr for FailMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "open" => Ok(FailMode::Open),
            "closed" => Ok(FailMode::Closed),
            other => Err(format!(
                "unknown fail mode `{other}`; expected open or closed"
            )),
        }
    }
}

#[derive(Deserialize, Serialize, Clone, Debug, Default, JsonSchema, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum BudgetAction {
    /// Blocks all LLM traffic and scales replicas to `0` once exceeded.
    #[default]
    Pause,
    /// Logs warnings and never blocks traffic or scales down.
    Alert,
    /// Keeps replicas running and rate-limits LLM requests in the proxy to
    /// `throttleRequestsPerMinute` (default `1`) per 60-second sliding window
    /// (`429 Too Many Requests` + `Retry-After`) while exceeded.
    Throttle,
}

#[cfg(test)]
#[path = "agent_test.rs"]
mod tests;
