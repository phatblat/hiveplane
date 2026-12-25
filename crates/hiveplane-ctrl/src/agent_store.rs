use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentKey {
    pub namespace: String,
    pub agent_id: String,
}

impl AgentKey {
    pub fn new(namespace: impl Into<String>, agent_id: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            agent_id: agent_id.into(),
        }
    }

    /// Construct an `AgentKey` after rejecting empty, dot, whitespace, control, or `/` values.
    pub fn try_new(
        namespace: impl Into<String>,
        agent_id: impl Into<String>,
    ) -> Result<Self, &'static str> {
        let namespace = namespace.into();
        let agent_id = agent_id.into();
        if !is_valid_identifier(&namespace) || !is_valid_identifier(&agent_id) {
            return Err(
                "namespace and agent_id must be non-empty without whitespace, control characters, or '/'",
            );
        }
        Ok(Self {
            namespace,
            agent_id,
        })
    }
}

fn is_valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && !value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/')
}

impl fmt::Display for AgentKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.agent_id)
    }
}

pub const DEFAULT_THROTTLE_REQUESTS_PER_MINUTE: u32 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CtrlBudgetAction {
    #[default]
    Pause,
    Alert,
    Throttle,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct AgentConfig {
    pub max_tokens_per_hour: Option<u64>,
    pub max_cost_per_day_microdollars: Option<u64>,
    pub allowed_models: Vec<String>,
    pub safety_mode: String,
    pub fail_mode: String,
    /// Action enforced once the hourly token or daily cost budget is spent.
    pub budget_action: CtrlBudgetAction,
    /// Maximum LLM requests per minute while throttled (`None` defaults to `1`).
    pub throttle_requests_per_minute: Option<u32>,
}

impl AgentConfig {
    pub fn effective_throttle_rpm(&self) -> u32 {
        self.throttle_requests_per_minute
            .filter(|&v| v > 0)
            .unwrap_or(DEFAULT_THROTTLE_REQUESTS_PER_MINUTE)
            .min(hiveplane_core::types::agent::MAX_THROTTLE_REQUESTS_PER_MINUTE)
    }

    pub fn enforces_cost_pricing(&self) -> bool {
        self.budget_action != CtrlBudgetAction::Alert
            && self.max_cost_per_day_microdollars.is_some()
    }
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            max_tokens_per_hour: None,
            max_cost_per_day_microdollars: None,
            allowed_models: vec![],
            safety_mode: "monitor".into(),
            fail_mode: "open".into(),
            budget_action: CtrlBudgetAction::Pause,
            throttle_requests_per_minute: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentConfigCheckpointEntry {
    pub namespace: String,
    pub agent_id: String,
    #[serde(flatten)]
    pub config: AgentConfig,
}

struct Inner {
    configs: HashMap<AgentKey, Arc<AgentConfig>>,
    senders: HashMap<AgentKey, broadcast::Sender<Arc<AgentConfig>>>,
}

pub struct AgentStore {
    inner: RwLock<Inner>,
}

impl AgentStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(Inner {
                configs: HashMap::new(),
                senders: HashMap::new(),
            }),
        })
    }

    /// Upsert config for key, notify any active subscribers.
    pub async fn upsert(&self, key: &AgentKey, config: AgentConfig) -> Arc<AgentConfig> {
        let cfg = Arc::new(config);
        let mut g = self.inner.write().await;
        g.configs.insert(key.clone(), Arc::clone(&cfg));
        if let Some(tx) = g.senders.get(key) {
            let _ = tx.send(Arc::clone(&cfg));
        }
        cfg
    }

    pub async fn get(&self, key: &AgentKey) -> Option<Arc<AgentConfig>> {
        self.inner.read().await.configs.get(key).cloned()
    }

    /// Subscribe to config updates. Returns a receiver for future updates.
    /// Caller should read current config via get() if needed.
    pub async fn subscribe(&self, key: &AgentKey) -> broadcast::Receiver<Arc<AgentConfig>> {
        let mut g = self.inner.write().await;
        let tx = g
            .senders
            .entry(key.clone())
            .or_insert_with(|| broadcast::channel(8).0);
        tx.subscribe()
    }

    /// Export all stored agent configs for durable checkpointing, sorted deterministically
    /// by `(namespace, agent_id)`.
    pub async fn export_checkpoint(&self) -> Vec<AgentConfigCheckpointEntry> {
        let g = self.inner.read().await;
        let mut entries: Vec<AgentConfigCheckpointEntry> = g
            .configs
            .iter()
            .map(|(key, cfg)| AgentConfigCheckpointEntry {
                namespace: key.namespace.clone(),
                agent_id: key.agent_id.clone(),
                config: (**cfg).clone(),
            })
            .collect();
        entries.sort_by(|left, right| {
            (&left.namespace, &left.agent_id).cmp(&(&right.namespace, &right.agent_id))
        });
        entries
    }

    /// Replace stored agent configs from a durable checkpoint, skipping malformed keys
    /// and notifying any active subscribers for restored keys.
    pub async fn restore_checkpoint(&self, entries: Vec<AgentConfigCheckpointEntry>) {
        let mut g = self.inner.write().await;
        g.configs.clear();
        for entry in entries {
            let Ok(key) = AgentKey::try_new(&entry.namespace, &entry.agent_id) else {
                tracing::warn!(
                    namespace = %entry.namespace,
                    agent_id = %entry.agent_id,
                    "ctrl: skipping malformed agent config checkpoint entry"
                );
                continue;
            };
            let cfg = Arc::new(entry.config);
            g.configs.insert(key.clone(), Arc::clone(&cfg));
            if let Some(tx) = g.senders.get(&key) {
                let _ = tx.send(cfg);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn upsert_stores_and_retrieves_config() {
        let store = AgentStore::new();
        let key = AgentKey::new("default", "agent-a");
        let cfg = AgentConfig {
            max_tokens_per_hour: Some(10_000),
            fail_mode: "closed".into(),
            ..Default::default()
        };
        store.upsert(&key, cfg.clone()).await;
        let retrieved = store.get(&key).await.expect("should exist");
        assert_eq!(*retrieved, cfg);
    }

    #[tokio::test]
    async fn upsert_notifies_subscriber() {
        let store = AgentStore::new();
        let key = AgentKey::new("default", "agent-a");
        let mut rx = store.subscribe(&key).await;

        let cfg = AgentConfig {
            max_tokens_per_hour: Some(5_000),
            ..Default::default()
        };
        store.upsert(&key, cfg.clone()).await;

        let received = rx.recv().await.expect("should receive update");
        assert_eq!(received.max_tokens_per_hour, Some(5_000));
    }

    #[tokio::test]
    async fn get_returns_none_for_unknown_agent() {
        let store = AgentStore::new();
        assert!(
            store
                .get(&AgentKey::new("default", "unknown"))
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn multiple_upserts_deliver_latest_to_subscriber() {
        let store = AgentStore::new();
        let key = AgentKey::new("default", "agent-b");
        let mut rx = store.subscribe(&key).await;

        store
            .upsert(
                &key,
                AgentConfig {
                    fail_mode: "open".into(),
                    ..Default::default()
                },
            )
            .await;
        store
            .upsert(
                &key,
                AgentConfig {
                    fail_mode: "closed".into(),
                    ..Default::default()
                },
            )
            .await;

        let first = rx.recv().await.unwrap();
        let second = rx.recv().await.unwrap();
        assert_eq!(first.fail_mode, "open");
        assert_eq!(second.fail_mode, "closed");
    }

    #[tokio::test]
    async fn same_agent_name_in_different_namespaces_are_isolated() {
        let store = AgentStore::new();
        let key_a = AgentKey::new("ns-a", "agent-a");
        let key_b = AgentKey::new("ns-b", "agent-a");
        assert_eq!(key_a.to_string(), "ns-a/agent-a");

        let mut rx_a = store.subscribe(&key_a).await;
        let mut rx_b = store.subscribe(&key_b).await;

        let cfg_a = AgentConfig {
            max_tokens_per_hour: Some(1_000),
            allowed_models: vec!["gpt-4o".into()],
            ..Default::default()
        };
        let cfg_b = AgentConfig {
            max_tokens_per_hour: Some(9_000),
            allowed_models: vec!["claude-sonnet-4".into()],
            ..Default::default()
        };

        store.upsert(&key_a, cfg_a.clone()).await;
        assert_eq!(*rx_a.recv().await.unwrap(), cfg_a);
        assert!(matches!(
            rx_b.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        store.upsert(&key_b, cfg_b.clone()).await;
        assert_eq!(*rx_b.recv().await.unwrap(), cfg_b);
        assert!(matches!(
            rx_a.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        assert_eq!(*store.get(&key_a).await.unwrap(), cfg_a);
        assert_eq!(*store.get(&key_b).await.unwrap(), cfg_b);
    }

    #[tokio::test]
    async fn checkpoint_round_trip_preserves_configs_and_skips_invalid_keys() {
        let store = AgentStore::new();
        let key_b = AgentKey::new("team-b", "agent-a");
        let key_a_2 = AgentKey::new("team-a", "agent-b");
        let key_a_1 = AgentKey::new("team-a", "agent-a");

        let cfg_b = AgentConfig {
            max_tokens_per_hour: Some(1_000),
            max_cost_per_day_microdollars: Some(500_000),
            allowed_models: vec!["gpt-4o".into(), "claude-sonnet-4".into()],
            safety_mode: "enforce".into(),
            fail_mode: "closed".into(),
            budget_action: CtrlBudgetAction::Throttle,
            throttle_requests_per_minute: Some(7),
        };
        let cfg_a_2 = AgentConfig {
            max_tokens_per_hour: None,
            max_cost_per_day_microdollars: Some(250_000),
            allowed_models: vec!["gpt-4o-mini".into()],
            safety_mode: "monitor".into(),
            fail_mode: "open".into(),
            budget_action: CtrlBudgetAction::Alert,
            throttle_requests_per_minute: None,
        };
        let cfg_a_1 = AgentConfig {
            max_tokens_per_hour: Some(50_000),
            max_cost_per_day_microdollars: None,
            allowed_models: vec![],
            safety_mode: "monitor".into(),
            fail_mode: "closed".into(),
            budget_action: CtrlBudgetAction::Pause,
            throttle_requests_per_minute: None,
        };

        store.upsert(&key_b, cfg_b.clone()).await;
        store.upsert(&key_a_2, cfg_a_2.clone()).await;
        store.upsert(&key_a_1, cfg_a_1.clone()).await;

        let mut exported = store.export_checkpoint().await;
        assert_eq!(
            exported
                .iter()
                .map(|e| (e.namespace.as_str(), e.agent_id.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("team-a", "agent-a"),
                ("team-a", "agent-b"),
                ("team-b", "agent-a"),
            ]
        );

        exported.push(AgentConfigCheckpointEntry {
            namespace: String::new(),
            agent_id: "bad-empty-ns".into(),
            config: AgentConfig::default(),
        });
        exported.push(AgentConfigCheckpointEntry {
            namespace: "bad/ns".into(),
            agent_id: "agent-bad".into(),
            config: AgentConfig::default(),
        });

        let restored = AgentStore::new();
        let mut rx_b = restored.subscribe(&key_b).await;
        restored
            .upsert(&AgentKey::new("stale", "old-agent"), AgentConfig::default())
            .await;

        restored.restore_checkpoint(exported).await;

        assert_eq!(*restored.get(&key_a_1).await.unwrap(), cfg_a_1);
        assert_eq!(*restored.get(&key_a_2).await.unwrap(), cfg_a_2);
        assert_eq!(*restored.get(&key_b).await.unwrap(), cfg_b);
        assert_eq!(*rx_b.recv().await.unwrap(), cfg_b);
        assert!(
            restored
                .get(&AgentKey::new("stale", "old-agent"))
                .await
                .is_none()
        );
        assert!(
            restored
                .get(&AgentKey::new("", "bad-empty-ns"))
                .await
                .is_none()
        );
        assert!(
            restored
                .get(&AgentKey::new("bad/ns", "agent-bad"))
                .await
                .is_none()
        );
    }

    #[test]
    fn checkpoint_entry_serializes_flattened_camel_case_and_defaults_missing_fields() {
        let entry = AgentConfigCheckpointEntry {
            namespace: "team-a".into(),
            agent_id: "agent-1".into(),
            config: AgentConfig {
                max_tokens_per_hour: Some(100),
                max_cost_per_day_microdollars: Some(50_000),
                allowed_models: vec!["gpt-4o".into()],
                safety_mode: "enforce".into(),
                fail_mode: "closed".into(),
                budget_action: CtrlBudgetAction::Throttle,
                throttle_requests_per_minute: Some(3),
            },
        };

        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "namespace": "team-a",
                "agentId": "agent-1",
                "maxTokensPerHour": 100,
                "maxCostPerDayMicrodollars": 50_000,
                "allowedModels": ["gpt-4o"],
                "safetyMode": "enforce",
                "failMode": "closed",
                "budgetAction": "throttle",
                "throttleRequestsPerMinute": 3
            })
        );
        let round_tripped: AgentConfigCheckpointEntry = serde_json::from_value(value).unwrap();
        assert_eq!(round_tripped, entry);

        let minimal: AgentConfigCheckpointEntry = serde_json::from_value(serde_json::json!({
            "namespace": "team-a",
            "agentId": "agent-minimal"
        }))
        .unwrap();
        assert_eq!(minimal.namespace, "team-a");
        assert_eq!(minimal.agent_id, "agent-minimal");
        assert_eq!(minimal.config, AgentConfig::default());
    }
}
