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

#[derive(Debug, Clone, PartialEq)]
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
}
