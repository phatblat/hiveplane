use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetCheckpointEntry {
    pub agent_id: String,
    pub tokens_this_hour: u64,
    pub cost_microdollars_today: u64,
}

struct Window {
    events: Vec<(Instant, u64)>,
    window: Duration,
}

impl Window {
    fn new(window: Duration) -> Self {
        Self {
            events: Vec::new(),
            window,
        }
    }

    fn add(&mut self, amount: u64) {
        self.prune();
        self.events.push((Instant::now(), amount));
    }

    fn replace(&mut self, amount: u64) {
        self.events.clear();
        self.events.push((Instant::now(), amount));
    }

    /// Raise the window total to at least `amount`; never lowers it.
    fn raise_to(&mut self, amount: u64) {
        let current = self.total();
        if amount > current {
            self.events.push((Instant::now(), amount - current));
        }
    }

    fn total(&mut self) -> u64 {
        self.prune();
        self.events.iter().map(|(_, v)| v).sum()
    }

    fn prune(&mut self) {
        let cutoff = Instant::now() - self.window;
        self.events.retain(|(t, _)| *t >= cutoff);
    }
}

struct AgentBudget {
    tokens_window: Window,
    cost_window: Window,
}

impl AgentBudget {
    fn new() -> Self {
        Self {
            tokens_window: Window::new(Duration::from_secs(3600)),
            cost_window: Window::new(Duration::from_secs(86400)),
        }
    }

    fn record(&mut self, tokens: u64, cost_microdollars: u64) {
        self.tokens_window.add(tokens);
        self.cost_window.add(cost_microdollars);
    }

    fn replace_snapshot(&mut self, tokens: u64, cost_microdollars: u64) {
        self.tokens_window.replace(tokens);
        self.cost_window.replace(cost_microdollars);
    }

    fn raise_to(&mut self, tokens: u64, cost_microdollars: u64) {
        self.tokens_window.raise_to(tokens);
        self.cost_window.raise_to(cost_microdollars);
    }

    fn tokens_this_hour(&mut self) -> u64 {
        self.tokens_window.total()
    }

    fn cost_today_microdollars(&mut self) -> u64 {
        self.cost_window.total()
    }
}

pub struct BudgetLedger {
    inner: RwLock<HashMap<String, AgentBudget>>,
}

impl BudgetLedger {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(HashMap::new()),
        })
    }

    /// Record a metering event. Returns (tokens_this_hour, cost_today_microdollars) after recording.
    pub async fn record(&self, agent_id: &str, tokens: u64, cost_microdollars: u64) -> (u64, u64) {
        let mut g = self.inner.write().await;
        let entry = g
            .entry(agent_id.to_string())
            .or_insert_with(AgentBudget::new);
        entry.record(tokens, cost_microdollars);
        (entry.tokens_this_hour(), entry.cost_today_microdollars())
    }

    /// Raise an agent's totals to at least a sidecar snapshot; never lowers them.
    pub async fn ingest_snapshot(
        &self,
        agent_id: &str,
        tokens: u64,
        cost_microdollars: u64,
    ) -> (u64, u64) {
        let mut g = self.inner.write().await;
        let entry = g
            .entry(agent_id.to_string())
            .or_insert_with(AgentBudget::new);
        entry.raise_to(tokens, cost_microdollars);
        (entry.tokens_this_hour(), entry.cost_today_microdollars())
    }

    /// Read current usage without recording new events.
    pub async fn snapshot(&self, agent_id: &str) -> (u64, u64) {
        let mut g = self.inner.write().await;
        match g.get_mut(agent_id) {
            Some(b) => (b.tokens_this_hour(), b.cost_today_microdollars()),
            None => (0, 0),
        }
    }

    /// Export the current aggregate totals for durable checkpointing.
    pub async fn export_checkpoint(&self) -> Vec<BudgetCheckpointEntry> {
        let mut g = self.inner.write().await;
        let mut entries = g
            .iter_mut()
            .map(|(agent_id, budget)| BudgetCheckpointEntry {
                agent_id: agent_id.clone(),
                tokens_this_hour: budget.tokens_this_hour(),
                cost_microdollars_today: budget.cost_today_microdollars(),
            })
            .collect::<Vec<_>>();
        entries.sort_by(|left, right| left.agent_id.cmp(&right.agent_id));
        entries
    }

    /// Restore aggregate totals from a durable checkpoint.
    pub async fn restore_checkpoint(&self, entries: Vec<BudgetCheckpointEntry>) {
        let mut g = self.inner.write().await;
        g.clear();
        for entry in entries {
            let mut budget = AgentBudget::new();
            budget.replace_snapshot(entry.tokens_this_hour, entry.cost_microdollars_today);
            g.insert(entry.agent_id, budget);
        }
    }

    /// Compute remaining budget. Returns (remaining_tokens, remaining_cost_microdollars).
    /// None limit means unlimited (i64::MAX).
    pub async fn remaining(
        &self,
        agent_id: &str,
        max_tokens_per_hour: Option<u64>,
        max_cost_per_day_microdollars: Option<u64>,
    ) -> (i64, i64) {
        let (used_tokens, used_cost) = self.snapshot(agent_id).await;
        let remaining_tokens = match max_tokens_per_hour {
            Some(max) => (max as i64) - (used_tokens as i64),
            None => i64::MAX,
        };
        let remaining_cost = match max_cost_per_day_microdollars {
            Some(max) => (max as i64) - (used_cost as i64),
            None => i64::MAX,
        };
        (remaining_tokens, remaining_cost)
    }
}

pub fn usd_to_microdollars(cost_usd: f64) -> u64 {
    if !cost_usd.is_finite() || cost_usd <= 0.0 {
        return 0;
    }
    (cost_usd * 1_000_000.0).round() as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn record_accumulates_tokens() {
        let ledger = BudgetLedger::new();
        ledger.record("agent-a", 100, 10_000).await;
        ledger.record("agent-a", 200, 20_000).await;
        let (tokens, cost) = ledger.snapshot("agent-a").await;
        assert_eq!(tokens, 300);
        assert_eq!(cost, 30_000);
    }

    #[tokio::test]
    async fn snapshot_returns_zero_for_unknown_agent() {
        let ledger = BudgetLedger::new();
        let (tokens, cost) = ledger.snapshot("nobody").await;
        assert_eq!(tokens, 0);
        assert_eq!(cost, 0);
    }

    #[tokio::test]
    async fn remaining_respects_token_limit() {
        let ledger = BudgetLedger::new();
        ledger.record("agent-b", 800, 0).await;
        let (rem_tokens, _) = ledger.remaining("agent-b", Some(1000), None).await;
        assert_eq!(rem_tokens, 200);
    }

    #[tokio::test]
    async fn snapshot_never_lowers_recorded_usage() {
        let ledger = BudgetLedger::new();
        ledger.record("agent-snapshot", 100, 5_000).await;

        ledger.ingest_snapshot("agent-snapshot", 0, 0).await;

        assert_eq!(ledger.snapshot("agent-snapshot").await, (100, 5_000));
    }

    #[tokio::test]
    async fn snapshot_raises_usage_to_the_snapshot() {
        let ledger = BudgetLedger::new();
        ledger.record("agent-snapshot", 100, 5_000).await;

        ledger.ingest_snapshot("agent-snapshot", 150, 7_000).await;

        assert_eq!(ledger.snapshot("agent-snapshot").await, (150, 7_000));
    }

    #[tokio::test]
    async fn remaining_negative_when_exceeded() {
        let ledger = BudgetLedger::new();
        ledger.record("agent-c", 1500, 0).await;
        let (rem_tokens, _) = ledger.remaining("agent-c", Some(1000), None).await;
        assert_eq!(rem_tokens, -500);
    }

    #[tokio::test]
    async fn remaining_unlimited_returns_max() {
        let ledger = BudgetLedger::new();
        let (rem_tokens, rem_cost) = ledger.remaining("agent-d", None, None).await;
        assert_eq!(rem_tokens, i64::MAX);
        assert_eq!(rem_cost, i64::MAX);
    }

    #[tokio::test]
    async fn record_accumulates_sub_cent_costs_exactly() {
        let ledger = BudgetLedger::new();
        ledger.record("agent-e", 0, 333).await;
        ledger.record("agent-e", 0, 333).await;
        ledger.record("agent-e", 0, 334).await;

        let (_, cost) = ledger.snapshot("agent-e").await;
        assert_eq!(cost, 1_000);
    }

    #[tokio::test]
    async fn checkpoint_round_trip_restores_aggregate_totals() {
        let ledger = BudgetLedger::new();
        ledger.record("agent-b", 200, 75_000).await;
        ledger.record("agent-a", 100, 25_000).await;

        let checkpoint = ledger.export_checkpoint().await;
        assert_eq!(
            checkpoint,
            vec![
                BudgetCheckpointEntry {
                    agent_id: "agent-a".to_string(),
                    tokens_this_hour: 100,
                    cost_microdollars_today: 25_000,
                },
                BudgetCheckpointEntry {
                    agent_id: "agent-b".to_string(),
                    tokens_this_hour: 200,
                    cost_microdollars_today: 75_000,
                },
            ]
        );

        let restored = BudgetLedger::new();
        restored.restore_checkpoint(checkpoint).await;

        assert_eq!(restored.snapshot("agent-a").await, (100, 25_000));
        assert_eq!(restored.snapshot("agent-b").await, (200, 75_000));
    }
}
