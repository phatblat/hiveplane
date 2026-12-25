use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast};

#[derive(Debug, Clone, PartialEq)]
pub struct AgentConfig {
    pub max_tokens_per_hour: Option<u64>,
    pub max_cost_per_day_microdollars: Option<u64>,
    pub allowed_models: Vec<String>,
    pub safety_mode: String,
    pub fail_mode: String,
    /// Whether a spent budget blocks traffic; `false` for `action: alert`.
    pub budget_blocks: bool,
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            max_tokens_per_hour: None,
            max_cost_per_day_microdollars: None,
            allowed_models: vec![],
            safety_mode: "monitor".into(),
            fail_mode: "open".into(),
            budget_blocks: true,
        }
    }
}

struct Inner {
    configs: HashMap<String, Arc<AgentConfig>>,
    senders: HashMap<String, broadcast::Sender<Arc<AgentConfig>>>,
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

    /// Upsert config for agent_id, notify any active subscribers.
    pub async fn upsert(&self, agent_id: &str, config: AgentConfig) -> Arc<AgentConfig> {
        let cfg = Arc::new(config);
        let mut g = self.inner.write().await;
        g.configs.insert(agent_id.to_string(), Arc::clone(&cfg));
        if let Some(tx) = g.senders.get(agent_id) {
            let _ = tx.send(Arc::clone(&cfg));
        }
        cfg
    }

    pub async fn get(&self, agent_id: &str) -> Option<Arc<AgentConfig>> {
        self.inner.read().await.configs.get(agent_id).cloned()
    }

    /// Subscribe to config updates. Returns a receiver for future updates.
    /// Caller should read current config via get() if needed.
    pub async fn subscribe(&self, agent_id: &str) -> broadcast::Receiver<Arc<AgentConfig>> {
        let mut g = self.inner.write().await;
        let tx = g
            .senders
            .entry(agent_id.to_string())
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
        let cfg = AgentConfig {
            max_tokens_per_hour: Some(10_000),
            fail_mode: "closed".into(),
            ..Default::default()
        };
        store.upsert("agent-a", cfg.clone()).await;
        let retrieved = store.get("agent-a").await.expect("should exist");
        assert_eq!(*retrieved, cfg);
    }

    #[tokio::test]
    async fn upsert_notifies_subscriber() {
        let store = AgentStore::new();
        let mut rx = store.subscribe("agent-a").await;

        let cfg = AgentConfig {
            max_tokens_per_hour: Some(5_000),
            ..Default::default()
        };
        store.upsert("agent-a", cfg.clone()).await;

        let received = rx.recv().await.expect("should receive update");
        assert_eq!(received.max_tokens_per_hour, Some(5_000));
    }

    #[tokio::test]
    async fn get_returns_none_for_unknown_agent() {
        let store = AgentStore::new();
        assert!(store.get("unknown").await.is_none());
    }

    #[tokio::test]
    async fn multiple_upserts_deliver_latest_to_subscriber() {
        let store = AgentStore::new();
        let mut rx = store.subscribe("agent-b").await;

        store
            .upsert(
                "agent-b",
                AgentConfig {
                    fail_mode: "open".into(),
                    ..Default::default()
                },
            )
            .await;
        store
            .upsert(
                "agent-b",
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
}
