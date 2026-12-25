use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::agent_store::{AgentConfigCheckpointEntry, AgentStore};
use crate::budget::{BudgetCheckpointEntry, BudgetLedger};

const CHECKPOINT_DATA_KEY: &str = "budget-checkpoint.json";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CtrlCheckpointDocument {
    #[serde(default)]
    entries: Vec<BudgetCheckpointEntry>,
    #[serde(default)]
    configs: Vec<AgentConfigCheckpointEntry>,
}

#[async_trait]
pub trait CheckpointBackend: Send + Sync {
    async fn load(&self) -> anyhow::Result<Option<String>>;
    async fn save(&self, payload: &str) -> anyhow::Result<()>;
}

#[derive(Clone)]
pub struct KubernetesCheckpointStore {
    configmaps: Api<ConfigMap>,
    name: String,
}

impl KubernetesCheckpointStore {
    pub fn new(client: Client, namespace: &str, name: impl Into<String>) -> Self {
        Self {
            configmaps: Api::namespaced(client, namespace),
            name: name.into(),
        }
    }
}

#[async_trait]
impl CheckpointBackend for KubernetesCheckpointStore {
    async fn load(&self) -> anyhow::Result<Option<String>> {
        let Some(configmap) = self.configmaps.get_opt(&self.name).await? else {
            return Ok(None);
        };
        Ok(configmap
            .data
            .as_ref()
            .and_then(|data| data.get(CHECKPOINT_DATA_KEY))
            .cloned())
    }

    async fn save(&self, payload: &str) -> anyhow::Result<()> {
        let patch = build_configmap_patch(&self.name, payload);
        self.configmaps
            .patch(
                &self.name,
                &checkpoint_patch_params(),
                &Patch::Apply(&patch),
            )
            .await?;
        Ok(())
    }
}

fn checkpoint_patch_params() -> PatchParams {
    PatchParams::apply("hiveplane-ctrl").force()
}

fn build_configmap_patch(name: &str, payload: &str) -> serde_json::Value {
    let mut data = serde_json::Map::new();
    data.insert(
        CHECKPOINT_DATA_KEY.to_string(),
        serde_json::Value::String(payload.to_string()),
    );
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {
            "name": name,
        },
        "data": data,
    })
}

#[derive(Default)]
pub struct MemoryCheckpointBackend {
    data: Mutex<Option<String>>,
    fail_saves: AtomicBool,
}

impl MemoryCheckpointBackend {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub async fn raw(&self) -> Option<String> {
        self.data.lock().await.clone()
    }

    pub fn set_fail_saves(&self, fail: bool) {
        self.fail_saves.store(fail, Ordering::SeqCst);
    }
}

#[async_trait]
impl CheckpointBackend for MemoryCheckpointBackend {
    async fn load(&self) -> anyhow::Result<Option<String>> {
        Ok(self.data.lock().await.clone())
    }

    async fn save(&self, payload: &str) -> anyhow::Result<()> {
        if self.fail_saves.load(Ordering::SeqCst) {
            anyhow::bail!("simulated checkpoint backend save failure");
        }
        *self.data.lock().await = Some(payload.to_string());
        Ok(())
    }
}

pub struct CheckpointManager {
    backend: Arc<dyn CheckpointBackend>,
    store: Arc<AgentStore>,
    ledger: Arc<BudgetLedger>,
    flush_lock: Mutex<()>,
}

impl CheckpointManager {
    pub fn new(
        backend: Arc<dyn CheckpointBackend>,
        store: Arc<AgentStore>,
        ledger: Arc<BudgetLedger>,
    ) -> Arc<Self> {
        Arc::new(Self {
            backend,
            store,
            ledger,
            flush_lock: Mutex::new(()),
        })
    }

    pub async fn restore_all(&self) -> anyhow::Result<()> {
        let Some(raw) = self.backend.load().await? else {
            return Ok(());
        };
        if raw.trim().is_empty() {
            return Ok(());
        }
        let document: CtrlCheckpointDocument = serde_json::from_str(&raw)?;
        self.ledger.restore_checkpoint(document.entries).await;
        self.store.restore_checkpoint(document.configs).await;
        Ok(())
    }

    pub async fn flush(&self) -> anyhow::Result<()> {
        let _guard = self.flush_lock.lock().await;
        let document = CtrlCheckpointDocument {
            entries: self.ledger.export_checkpoint().await,
            configs: self.store.export_checkpoint().await,
        };
        let payload = serde_json::to_string(&document)?;
        self.backend.save(&payload).await
    }
}

pub fn spawn_periodic_flush(manager: Arc<CheckpointManager>, interval: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            if let Err(error) = manager.flush().await {
                tracing::warn!(error = %error, "failed to flush ctrl checkpoint");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_store::{AgentConfig, AgentKey, CtrlBudgetAction};

    #[test]
    fn configmap_patch_uses_budget_checkpoint_json_key() {
        let patch = build_configmap_patch("hiveplane-ctrl-budget-checkpoint", r#"{"entries":[]}"#);
        assert_eq!(
            patch,
            serde_json::json!({
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {
                    "name": "hiveplane-ctrl-budget-checkpoint",
                },
                "data": {
                    "budget-checkpoint.json": r#"{"entries":[]}"#,
                },
            })
        );
    }

    #[test]
    fn checkpoint_document_serializes_camel_case_shape() {
        let document = CtrlCheckpointDocument {
            entries: vec![BudgetCheckpointEntry {
                namespace: "default".to_string(),
                agent_id: "agent-a".to_string(),
                tokens_this_hour: 42,
                cost_microdollars_today: 123,
            }],
            configs: vec![AgentConfigCheckpointEntry {
                namespace: "default".to_string(),
                agent_id: "agent-a".to_string(),
                config: AgentConfig {
                    max_tokens_per_hour: Some(1_000),
                    max_cost_per_day_microdollars: Some(50_000),
                    allowed_models: vec!["gpt-4o".to_string()],
                    safety_mode: "monitor".to_string(),
                    fail_mode: "closed".to_string(),
                    budget_action: CtrlBudgetAction::Throttle,
                    throttle_requests_per_minute: Some(4),
                },
            }],
        };

        assert_eq!(
            serde_json::to_value(document).unwrap(),
            serde_json::json!({
                "entries": [{
                    "namespace": "default",
                    "agentId": "agent-a",
                    "tokensThisHour": 42,
                    "costMicrodollarsToday": 123
                }],
                "configs": [{
                    "namespace": "default",
                    "agentId": "agent-a",
                    "maxTokensPerHour": 1_000,
                    "maxCostPerDayMicrodollars": 50_000,
                    "allowedModels": ["gpt-4o"],
                    "safetyMode": "monitor",
                    "failMode": "closed",
                    "budgetAction": "throttle",
                    "throttleRequestsPerMinute": 4
                }]
            })
        );
    }

    #[test]
    fn checkpoint_document_deserializes_legacy_entries_without_namespace_or_configs() {
        let document: CtrlCheckpointDocument = serde_json::from_value(serde_json::json!({
            "entries": [{
                "agentId": "agent-a",
                "tokensThisHour": 42,
                "costMicrodollarsToday": 123
            }]
        }))
        .expect("legacy document should deserialize");

        assert_eq!(
            document.entries,
            vec![BudgetCheckpointEntry {
                namespace: String::new(),
                agent_id: "agent-a".to_string(),
                tokens_this_hour: 42,
                cost_microdollars_today: 123,
            }]
        );
        assert!(document.configs.is_empty());
    }

    #[tokio::test]
    async fn checkpoint_manager_round_trips_ledger_and_store_via_memory_backend() {
        let backend = MemoryCheckpointBackend::new();
        let store1 = AgentStore::new();
        let ledger1 = BudgetLedger::new();
        let manager1 = CheckpointManager::new(
            Arc::clone(&backend) as Arc<dyn CheckpointBackend>,
            Arc::clone(&store1),
            Arc::clone(&ledger1),
        );

        let key_a = AgentKey::new("team-a", "agent-a");
        let key_b = AgentKey::new("team-b", "agent-b");
        let cfg_a = AgentConfig {
            max_tokens_per_hour: Some(500),
            max_cost_per_day_microdollars: Some(100_000),
            allowed_models: vec!["gpt-4o".into()],
            safety_mode: "enforce".into(),
            fail_mode: "closed".into(),
            budget_action: CtrlBudgetAction::Throttle,
            throttle_requests_per_minute: Some(3),
        };
        let cfg_b = AgentConfig {
            max_tokens_per_hour: Some(2_000),
            max_cost_per_day_microdollars: None,
            allowed_models: vec!["claude-sonnet-4".into()],
            safety_mode: "monitor".into(),
            fail_mode: "open".into(),
            budget_action: CtrlBudgetAction::Alert,
            throttle_requests_per_minute: None,
        };

        store1.upsert(&key_a, cfg_a.clone()).await;
        store1.upsert(&key_b, cfg_b.clone()).await;
        ledger1.record(&key_a, 150, 25_000).await;
        ledger1.record(&key_b, 80, 10_000).await;

        manager1.flush().await.expect("flush should succeed");
        assert!(backend.raw().await.is_some());

        let store2 = AgentStore::new();
        let ledger2 = BudgetLedger::new();
        let manager2 = CheckpointManager::new(
            Arc::clone(&backend) as Arc<dyn CheckpointBackend>,
            Arc::clone(&store2),
            Arc::clone(&ledger2),
        );
        manager2
            .restore_all()
            .await
            .expect("restore_all should succeed");

        assert_eq!(*store2.get(&key_a).await.unwrap(), cfg_a);
        assert_eq!(*store2.get(&key_b).await.unwrap(), cfg_b);
        assert_eq!(ledger2.snapshot(&key_a).await, (150, 25_000));
        assert_eq!(ledger2.snapshot(&key_b).await, (80, 10_000));
    }

    #[test]
    fn checkpoint_patch_params_forces_server_side_apply_ownership() {
        let params = checkpoint_patch_params();
        assert!(params.force);
        assert_eq!(params.field_manager.as_deref(), Some("hiveplane-ctrl"));
    }

    #[tokio::test]
    async fn restore_all_treats_empty_or_whitespace_payload_as_empty() {
        for raw in ["", "   \n\t  "] {
            let backend = MemoryCheckpointBackend::new();
            backend.save(raw).await.unwrap();
            let store = AgentStore::new();
            let ledger = BudgetLedger::new();
            let manager = CheckpointManager::new(
                Arc::clone(&backend) as Arc<dyn CheckpointBackend>,
                Arc::clone(&store),
                Arc::clone(&ledger),
            );
            manager
                .restore_all()
                .await
                .expect("empty or whitespace checkpoint should not fail startup");
            assert!(store.export_checkpoint().await.is_empty());
            assert!(ledger.export_checkpoint().await.is_empty());
        }
    }
}
