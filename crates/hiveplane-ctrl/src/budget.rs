use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;

use crate::agent_store::AgentKey;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BudgetCheckpointEntry {
    #[serde(default)]
    pub namespace: String,
    pub agent_id: String,
    pub tokens_this_hour: u64,
    pub cost_microdollars_today: u64,
}

struct Window {
    /// `(expires_at, amount)` pairs so pruning and age-preserving raises never depend on
    /// `Instant::checked_sub` against host uptime.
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
        let now = Instant::now();
        self.prune_at(now);
        if amount > 0 {
            self.events.push((now + self.window, amount));
        }
    }

    fn replace(&mut self, amount: u64) {
        self.events.clear();
        if amount > 0 {
            self.events.push((Instant::now() + self.window, amount));
        }
    }

    /// Raise the window total to at least `amount`, backdating expiry by `age`.
    /// Returns the delta added to this window.
    fn raise_to_with_age(&mut self, amount: u64, age: Duration) -> u64 {
        self.raise_to_at(amount, Instant::now(), age)
    }

    fn raise_to_at(&mut self, amount: u64, now: Instant, age: Duration) -> u64 {
        let current = self.total_at(now);
        if amount <= current || age >= self.window {
            return 0;
        }
        let delta = amount - current;
        let remaining = self.window - age;
        self.events.push((now + remaining, delta));
        delta
    }

    /// Deduct up to `amount` from existing events (oldest first), saturating at zero.
    fn deduct(&mut self, mut amount: u64) {
        if amount == 0 {
            return;
        }
        self.prune_at(Instant::now());
        let mut kept = Vec::with_capacity(self.events.len());
        for (expires_at, value) in self.events.drain(..) {
            if amount == 0 {
                kept.push((expires_at, value));
            } else if value <= amount {
                amount -= value;
            } else {
                kept.push((expires_at, value - amount));
                amount = 0;
            }
        }
        self.events = kept;
    }

    fn total(&mut self) -> u64 {
        self.total_at(Instant::now())
    }

    fn total_at(&mut self, now: Instant) -> u64 {
        self.prune_at(now);
        self.events.iter().map(|(_, v)| v).sum()
    }

    fn prune_at(&mut self, now: Instant) {
        self.events.retain(|(expires_at, _)| *expires_at > now);
    }

    fn is_empty(&self) -> bool {
        self.events.is_empty()
    }
}

struct PodBudget {
    tokens_window: Window,
    cost_window: Window,
}

impl PodBudget {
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

    fn replace(&mut self, tokens: u64, cost_microdollars: u64) {
        self.tokens_window.replace(tokens);
        self.cost_window.replace(cost_microdollars);
    }

    fn raise_to_with_age(
        &mut self,
        tokens: u64,
        cost_microdollars: u64,
        token_age: Duration,
        cost_age: Duration,
    ) -> (u64, u64) {
        let delta_tokens = self.tokens_window.raise_to_with_age(tokens, token_age);
        let delta_cost = self
            .cost_window
            .raise_to_with_age(cost_microdollars, cost_age);
        (delta_tokens, delta_cost)
    }

    fn deduct(&mut self, tokens: u64, cost_microdollars: u64) {
        self.tokens_window.deduct(tokens);
        self.cost_window.deduct(cost_microdollars);
    }

    fn tokens_this_hour(&mut self) -> u64 {
        self.tokens_window.total()
    }

    fn cost_today_microdollars(&mut self) -> u64 {
        self.cost_window.total()
    }

    fn is_empty(&self) -> bool {
        self.tokens_window.is_empty() && self.cost_window.is_empty()
    }
}

struct AgentBudget {
    checkpoint_baseline: PodBudget,
    pod_windows: HashMap<String, PodBudget>,
}

impl AgentBudget {
    fn new() -> Self {
        Self {
            checkpoint_baseline: PodBudget::new(),
            pod_windows: HashMap::new(),
        }
    }

    fn record_for_pod(&mut self, pod_name: &str, tokens: u64, cost_microdollars: u64) {
        let pod = self
            .pod_windows
            .entry(pod_name.to_string())
            .or_insert_with(PodBudget::new);
        pod.record(tokens, cost_microdollars);
        if pod.is_empty() {
            self.pod_windows.remove(pod_name);
        }
    }

    fn ingest_snapshot_for_pod(
        &mut self,
        pod_name: &str,
        tokens: u64,
        cost_microdollars: u64,
        token_age: Duration,
        cost_age: Duration,
    ) {
        let pod = self
            .pod_windows
            .entry(pod_name.to_string())
            .or_insert_with(PodBudget::new);
        let (delta_tokens, delta_cost) =
            pod.raise_to_with_age(tokens, cost_microdollars, token_age, cost_age);
        if pod.is_empty() {
            self.pod_windows.remove(pod_name);
        }
        // Reconcile against any restored checkpoint aggregate so reconnecting pods
        // do not double-count usage that was already captured in `checkpoint_baseline`.
        self.checkpoint_baseline.deduct(delta_tokens, delta_cost);
    }

    fn replace_checkpoint(&mut self, tokens: u64, cost_microdollars: u64) {
        self.pod_windows.clear();
        self.checkpoint_baseline.replace(tokens, cost_microdollars);
    }

    fn tokens_this_hour(&mut self) -> u64 {
        let mut total = self.checkpoint_baseline.tokens_this_hour();
        self.pod_windows.retain(|_, pod| {
            total = total.saturating_add(pod.tokens_this_hour());
            let _ = pod.cost_today_microdollars();
            !pod.is_empty()
        });
        total
    }

    fn cost_today_microdollars(&mut self) -> u64 {
        let mut total = self.checkpoint_baseline.cost_today_microdollars();
        self.pod_windows.retain(|_, pod| {
            total = total.saturating_add(pod.cost_today_microdollars());
            let _ = pod.tokens_this_hour();
            !pod.is_empty()
        });
        total
    }
}

pub struct BudgetLedger {
    inner: RwLock<HashMap<AgentKey, AgentBudget>>,
}

impl BudgetLedger {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(HashMap::new()),
        })
    }

    /// Record a metering event. Returns (tokens_this_hour, cost_today_microdollars) after recording.
    pub async fn record(&self, key: &AgentKey, tokens: u64, cost_microdollars: u64) -> (u64, u64) {
        self.record_for_pod(key, "", tokens, cost_microdollars)
            .await
    }

    /// Record a metering event attributed to `pod_name`.
    /// Returns (tokens_this_hour, cost_today_microdollars) after recording.
    pub async fn record_for_pod(
        &self,
        key: &AgentKey,
        pod_name: &str,
        tokens: u64,
        cost_microdollars: u64,
    ) -> (u64, u64) {
        let mut g = self.inner.write().await;
        let entry = g.entry(key.clone()).or_insert_with(AgentBudget::new);
        entry.record_for_pod(pod_name, tokens, cost_microdollars);
        (entry.tokens_this_hour(), entry.cost_today_microdollars())
    }

    /// Raise an agent's totals to at least a sidecar snapshot; never lowers them.
    pub async fn ingest_snapshot(
        &self,
        key: &AgentKey,
        tokens: u64,
        cost_microdollars: u64,
    ) -> (u64, u64) {
        self.ingest_snapshot_for_pod(
            key,
            "",
            tokens,
            cost_microdollars,
            Duration::ZERO,
            Duration::ZERO,
        )
        .await
    }

    /// Raise a pod's totals to at least a sidecar snapshot, preserving window age;
    /// never lowers any pod's totals.
    pub async fn ingest_snapshot_for_pod(
        &self,
        key: &AgentKey,
        pod_name: &str,
        tokens: u64,
        cost_microdollars: u64,
        token_age: Duration,
        cost_age: Duration,
    ) -> (u64, u64) {
        let mut g = self.inner.write().await;
        let entry = g.entry(key.clone()).or_insert_with(AgentBudget::new);
        entry.ingest_snapshot_for_pod(pod_name, tokens, cost_microdollars, token_age, cost_age);
        (entry.tokens_this_hour(), entry.cost_today_microdollars())
    }

    /// Read current usage without recording new events.
    pub async fn snapshot(&self, key: &AgentKey) -> (u64, u64) {
        let mut g = self.inner.write().await;
        match g.get_mut(key) {
            Some(b) => (b.tokens_this_hour(), b.cost_today_microdollars()),
            None => (0, 0),
        }
    }

    /// Export the current aggregate totals for durable checkpointing, pruning entries whose
    /// rolling windows have expired to zero.
    pub async fn export_checkpoint(&self) -> Vec<BudgetCheckpointEntry> {
        let mut g = self.inner.write().await;
        let mut entries = Vec::new();
        g.retain(|key, budget| {
            let tokens_this_hour = budget.tokens_this_hour();
            let cost_microdollars_today = budget.cost_today_microdollars();
            if tokens_this_hour == 0 && cost_microdollars_today == 0 {
                return false;
            }
            entries.push(BudgetCheckpointEntry {
                namespace: key.namespace.clone(),
                agent_id: key.agent_id.clone(),
                tokens_this_hour,
                cost_microdollars_today,
            });
            true
        });
        entries.sort_by(|left, right| {
            (&left.namespace, &left.agent_id).cmp(&(&right.namespace, &right.agent_id))
        });
        entries
    }

    /// Restore aggregate totals from a durable checkpoint, skipping zero-usage entries.
    pub async fn restore_checkpoint(&self, entries: Vec<BudgetCheckpointEntry>) {
        let mut g = self.inner.write().await;
        g.clear();
        for entry in entries {
            if entry.tokens_this_hour == 0 && entry.cost_microdollars_today == 0 {
                continue;
            }
            let mut budget = AgentBudget::new();
            budget.replace_checkpoint(entry.tokens_this_hour, entry.cost_microdollars_today);
            g.insert(AgentKey::new(entry.namespace, entry.agent_id), budget);
        }
    }

    /// Compute remaining budget. Returns (remaining_tokens, remaining_cost_microdollars).
    /// None limit means unlimited (i64::MAX).
    pub async fn remaining(
        &self,
        key: &AgentKey,
        max_tokens_per_hour: Option<u64>,
        max_cost_per_day_microdollars: Option<u64>,
    ) -> (i64, i64) {
        let (used_tokens, used_cost) = self.snapshot(key).await;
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

    fn key(agent_id: &str) -> AgentKey {
        AgentKey::new("default", agent_id)
    }

    #[tokio::test]
    async fn record_accumulates_tokens() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-a");
        ledger.record(&agent, 100, 10_000).await;
        ledger.record(&agent, 200, 20_000).await;
        let (tokens, cost) = ledger.snapshot(&agent).await;
        assert_eq!(tokens, 300);
        assert_eq!(cost, 30_000);
    }

    #[tokio::test]
    async fn snapshot_returns_zero_for_unknown_agent() {
        let ledger = BudgetLedger::new();
        let (tokens, cost) = ledger.snapshot(&key("nobody")).await;
        assert_eq!(tokens, 0);
        assert_eq!(cost, 0);
    }

    #[tokio::test]
    async fn remaining_respects_token_limit() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-b");
        ledger.record(&agent, 800, 0).await;
        let (rem_tokens, _) = ledger.remaining(&agent, Some(1000), None).await;
        assert_eq!(rem_tokens, 200);
    }

    #[tokio::test]
    async fn snapshot_never_lowers_recorded_usage() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-snapshot");
        ledger.record(&agent, 100, 5_000).await;

        ledger.ingest_snapshot(&agent, 0, 0).await;

        assert_eq!(ledger.snapshot(&agent).await, (100, 5_000));
    }

    #[tokio::test]
    async fn snapshot_raises_usage_to_the_snapshot() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-snapshot");
        ledger.record(&agent, 100, 5_000).await;

        ledger.ingest_snapshot(&agent, 150, 7_000).await;

        assert_eq!(ledger.snapshot(&agent).await, (150, 7_000));
    }

    #[tokio::test]
    async fn remaining_negative_when_exceeded() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-c");
        ledger.record(&agent, 1500, 0).await;
        let (rem_tokens, _) = ledger.remaining(&agent, Some(1000), None).await;
        assert_eq!(rem_tokens, -500);
    }

    #[tokio::test]
    async fn remaining_unlimited_returns_max() {
        let ledger = BudgetLedger::new();
        let (rem_tokens, rem_cost) = ledger.remaining(&key("agent-d"), None, None).await;
        assert_eq!(rem_tokens, i64::MAX);
        assert_eq!(rem_cost, i64::MAX);
    }

    #[tokio::test]
    async fn record_accumulates_sub_cent_costs_exactly() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-e");
        ledger.record(&agent, 0, 333).await;
        ledger.record(&agent, 0, 333).await;
        ledger.record(&agent, 0, 334).await;

        let (_, cost) = ledger.snapshot(&agent).await;
        assert_eq!(cost, 1_000);
    }

    #[tokio::test]
    async fn same_agent_name_in_different_namespaces_keeps_isolated_budgets() {
        let ledger = BudgetLedger::new();
        let ns_a = AgentKey::new("ns-a", "agent-a");
        let ns_b = AgentKey::new("ns-b", "agent-a");

        ledger.record(&ns_a, 300, 15_000).await;
        ledger.record(&ns_b, 900, 45_000).await;

        assert_eq!(ledger.snapshot(&ns_a).await, (300, 15_000));
        assert_eq!(ledger.snapshot(&ns_b).await, (900, 45_000));
        assert_eq!(
            ledger.remaining(&ns_a, Some(1_000), Some(50_000)).await,
            (700, 35_000)
        );
        assert_eq!(
            ledger.remaining(&ns_b, Some(1_000), Some(50_000)).await,
            (100, 5_000)
        );
    }

    #[tokio::test]
    async fn checkpoint_round_trip_restores_aggregate_totals() {
        let ledger = BudgetLedger::new();
        let ns_b_agent = AgentKey::new("ns-b", "agent-a");
        let ns_a_agent_b = AgentKey::new("ns-a", "agent-b");
        let ns_a_agent_a = AgentKey::new("ns-a", "agent-a");
        ledger.record(&ns_b_agent, 300, 95_000).await;
        ledger.record(&ns_a_agent_b, 200, 75_000).await;
        ledger.record(&ns_a_agent_a, 100, 25_000).await;

        let checkpoint = ledger.export_checkpoint().await;
        assert_eq!(
            checkpoint,
            vec![
                BudgetCheckpointEntry {
                    namespace: "ns-a".to_string(),
                    agent_id: "agent-a".to_string(),
                    tokens_this_hour: 100,
                    cost_microdollars_today: 25_000,
                },
                BudgetCheckpointEntry {
                    namespace: "ns-a".to_string(),
                    agent_id: "agent-b".to_string(),
                    tokens_this_hour: 200,
                    cost_microdollars_today: 75_000,
                },
                BudgetCheckpointEntry {
                    namespace: "ns-b".to_string(),
                    agent_id: "agent-a".to_string(),
                    tokens_this_hour: 300,
                    cost_microdollars_today: 95_000,
                },
            ]
        );

        let restored = BudgetLedger::new();
        restored.restore_checkpoint(checkpoint).await;

        assert_eq!(restored.snapshot(&ns_a_agent_a).await, (100, 25_000));
        assert_eq!(restored.snapshot(&ns_a_agent_b).await, (200, 75_000));
        assert_eq!(restored.snapshot(&ns_b_agent).await, (300, 95_000));
    }

    #[tokio::test]
    async fn legacy_checkpoint_entry_without_namespace_deserializes_cleanly() {
        let entry: BudgetCheckpointEntry = serde_json::from_str(
            r#"{"agentId":"agent-legacy","tokensThisHour":123,"costMicrodollarsToday":456}"#,
        )
        .expect("legacy entry should deserialize");
        assert_eq!(entry.namespace, "");
        assert_eq!(entry.agent_id, "agent-legacy");

        let ledger = BudgetLedger::new();
        ledger.restore_checkpoint(vec![entry]).await;
        assert_eq!(
            ledger.snapshot(&AgentKey::new("", "agent-legacy")).await,
            (123, 456)
        );
        assert_eq!(
            ledger
                .snapshot(&AgentKey::new("default", "agent-legacy"))
                .await,
            (0, 0)
        );
    }

    #[tokio::test]
    async fn multi_replica_snapshots_sum_across_pods() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-multi");
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-a", 100, 5_000, Duration::ZERO, Duration::ZERO)
            .await;
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-b", 100, 7_000, Duration::ZERO, Duration::ZERO)
            .await;

        assert_eq!(ledger.snapshot(&agent).await, (200, 12_000));
    }

    #[tokio::test]
    async fn restarted_replica_zero_snapshot_preserves_other_pod_usage() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-multi");
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-b", 100, 5_000, Duration::ZERO, Duration::ZERO)
            .await;
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-a", 0, 0, Duration::ZERO, Duration::ZERO)
            .await;

        assert_eq!(ledger.snapshot(&agent).await, (100, 5_000));
    }

    #[tokio::test]
    async fn same_replica_reconnecting_twice_does_not_double_count() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-multi");
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-a", 100, 5_000, Duration::ZERO, Duration::ZERO)
            .await;
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-a", 100, 5_000, Duration::ZERO, Duration::ZERO)
            .await;

        assert_eq!(ledger.snapshot(&agent).await, (100, 5_000));
    }

    #[test]
    fn raise_to_at_preserves_window_age_and_ignores_expired_deltas() {
        let mut window = Window::new(Duration::from_secs(3600));
        let now = Instant::now();

        assert_eq!(window.raise_to_at(100, now, Duration::from_secs(3590)), 100);
        assert_eq!(window.total_at(now), 100);
        assert_eq!(window.total_at(now + Duration::from_secs(9)), 100);
        assert_eq!(window.total_at(now + Duration::from_secs(10)), 0);

        assert_eq!(window.raise_to_at(50, now, Duration::from_secs(3600)), 0);
        assert_eq!(window.total_at(now), 0);

        assert_eq!(window.raise_to_at(50, now, Duration::from_secs(3601)), 0);
        assert_eq!(window.total_at(now), 0);
    }

    #[tokio::test]
    async fn checkpoint_restore_plus_reconnecting_replicas_does_not_double_count() {
        let ledger = BudgetLedger::new();
        let agent = key("agent-cp");
        ledger
            .restore_checkpoint(vec![BudgetCheckpointEntry {
                namespace: "default".to_string(),
                agent_id: "agent-cp".to_string(),
                tokens_this_hour: 200,
                cost_microdollars_today: 12_000,
            }])
            .await;

        // Pod A reconnects with its 100 tokens + 30 spent while ctrl was restarting.
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-a", 130, 6_000, Duration::ZERO, Duration::ZERO)
            .await;
        assert_eq!(ledger.snapshot(&agent).await, (200, 12_000));

        // Pod B reconnects with its 100 tokens; total reflects the 30 new tokens without doubling.
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-b", 100, 7_000, Duration::ZERO, Duration::ZERO)
            .await;
        assert_eq!(ledger.snapshot(&agent).await, (230, 13_000));

        // Re-sending the same snapshot is idempotent.
        ledger
            .ingest_snapshot_for_pod(&agent, "pod-a", 130, 6_000, Duration::ZERO, Duration::ZERO)
            .await;
        assert_eq!(ledger.snapshot(&agent).await, (230, 13_000));
    }

    #[tokio::test]
    async fn checkpoint_prunes_zero_usage_entries_on_export_and_restore() {
        let ledger = BudgetLedger::new();
        ledger
            .restore_checkpoint(vec![
                BudgetCheckpointEntry {
                    namespace: String::new(),
                    agent_id: "legacy-expired".to_string(),
                    tokens_this_hour: 0,
                    cost_microdollars_today: 0,
                },
                BudgetCheckpointEntry {
                    namespace: "team-a".to_string(),
                    agent_id: "active".to_string(),
                    tokens_this_hour: 50,
                    cost_microdollars_today: 0,
                },
            ])
            .await;
        // Recording a zero-usage event creates no durable entry on export.
        ledger.record(&AgentKey::new("team-b", "idle"), 0, 0).await;

        let exported = ledger.export_checkpoint().await;
        assert_eq!(
            exported,
            vec![BudgetCheckpointEntry {
                namespace: "team-a".to_string(),
                agent_id: "active".to_string(),
                tokens_this_hour: 50,
                cost_microdollars_today: 0,
            }]
        );
    }
}
