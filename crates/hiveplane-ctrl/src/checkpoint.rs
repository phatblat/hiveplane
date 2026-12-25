use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::ConfigMap;
use kube::api::{Patch, PatchParams};
use kube::{Api, Client};
use serde::{Deserialize, Serialize};

use crate::budget::{BudgetCheckpointEntry, BudgetLedger};

const CHECKPOINT_DATA_KEY: &str = "budget-checkpoint.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BudgetCheckpointDocument {
    entries: Vec<BudgetCheckpointEntry>,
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

    pub async fn restore_into(&self, ledger: &BudgetLedger) -> anyhow::Result<()> {
        let Some(configmap) = self.configmaps.get_opt(&self.name).await? else {
            return Ok(());
        };
        let Some(raw) = configmap
            .data
            .as_ref()
            .and_then(|data| data.get(CHECKPOINT_DATA_KEY))
        else {
            return Ok(());
        };
        let document: BudgetCheckpointDocument = serde_json::from_str(raw)?;
        ledger.restore_checkpoint(document.entries).await;
        Ok(())
    }

    pub async fn flush_from(&self, ledger: &BudgetLedger) -> anyhow::Result<()> {
        let document = BudgetCheckpointDocument {
            entries: ledger.export_checkpoint().await,
        };
        let patch = serde_json::json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": self.name,
            },
            "data": {
                "budget-checkpoint.json": serde_json::to_string(&document)?,
            }
        });
        self.configmaps
            .patch(
                &self.name,
                &PatchParams::apply("hiveplane-ctrl"),
                &Patch::Apply(&patch),
            )
            .await?;
        Ok(())
    }
}

pub fn spawn_periodic_flush(
    store: KubernetesCheckpointStore,
    ledger: Arc<BudgetLedger>,
    interval: Duration,
) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            ticker.tick().await;
            if let Err(error) = store.flush_from(&ledger).await {
                tracing::warn!(error = %error, "failed to flush ctrl budget checkpoint");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_document_serializes_camel_case_shape() {
        let document = BudgetCheckpointDocument {
            entries: vec![BudgetCheckpointEntry {
                namespace: "default".to_string(),
                agent_id: "agent-a".to_string(),
                tokens_this_hour: 42,
                cost_microdollars_today: 123,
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
                }]
            })
        );
    }

    #[test]
    fn checkpoint_document_deserializes_legacy_entries_without_namespace() {
        let document: BudgetCheckpointDocument = serde_json::from_value(serde_json::json!({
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
    }
}
