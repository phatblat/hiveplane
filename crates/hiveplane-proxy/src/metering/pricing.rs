use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use serde::Deserialize;

/// Per-model pricing: cost per 1 million tokens.
#[derive(Clone, Deserialize)]
pub struct ModelPrice {
    pub input_per_million: f64,
    pub output_per_million: f64,
}

/// Static map of model name -> pricing.
#[derive(Clone)]
pub struct PriceTable {
    prices: HashMap<String, ModelPrice>,
    /// Per-model last warn time. Re-warns once per `MISSING_MODEL_WARN_INTERVAL`.
    warned_missing_models: Arc<Mutex<HashMap<String, Instant>>>,
}

const MISSING_MODEL_WARN_INTERVAL: Duration = Duration::from_secs(300);
/// JSON object of `model -> {input_per_million, output_per_million}` that is
/// overlaid on the embedded table.
pub const PRICING_JSON_ENV: &str = "HIVEPLANE_PRICING_JSON";
const EMBEDDED_PRICING_ASSET: &str = include_str!("../../pricing/models.json");

impl PriceTable {
    fn from_prices(prices: HashMap<String, ModelPrice>) -> Self {
        PriceTable {
            prices,
            warned_missing_models: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// The price table embedded in the binary.
    pub fn embedded() -> Self {
        Self::from_prices(embedded_prices())
    }

    /// The embedded table with every entry of `raw` (a JSON price map) added or replaced.
    pub fn with_overrides(raw: &str) -> Result<Self, serde_json::Error> {
        let overrides: HashMap<String, ModelPrice> = serde_json::from_str(raw)?;
        let mut prices = embedded_prices();
        prices.extend(overrides);
        Ok(Self::from_prices(prices))
    }

    /// The embedded table, overlaid with `HIVEPLANE_PRICING_JSON` when it is set and not blank.
    pub fn from_env() -> anyhow::Result<Self> {
        match std::env::var(PRICING_JSON_ENV) {
            Ok(raw) if !raw.trim().is_empty() => Self::with_overrides(&raw)
                .with_context(|| format!("{PRICING_JSON_ENV} is not a valid price map")),
            Ok(_) | Err(std::env::VarError::NotPresent) => Ok(Self::embedded()),
            Err(std::env::VarError::NotUnicode(_)) => {
                anyhow::bail!("{PRICING_JSON_ENV} must be valid UTF-8")
            }
        }
    }

    /// Calculate the cost in USD for the given model and token counts.
    /// Returns 0.0 for a model with no price.
    pub fn cost_usd(&self, model: &str, input_tokens: u64, output_tokens: u64) -> f64 {
        match self.prices.get(model) {
            Some(price) => {
                (input_tokens as f64 / 1_000_000.0) * price.input_per_million
                    + (output_tokens as f64 / 1_000_000.0) * price.output_per_million
            }
            None => {
                self.warn_missing_model_once(model);
                0.0
            }
        }
    }

    pub fn has_model(&self, model: &str) -> bool {
        self.prices.contains_key(model)
    }

    fn warn_missing_model_once(&self, model: &str) {
        let mut warned = self
            .warned_missing_models
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        let should_warn = match warned.get(model) {
            Some(last) => now.duration_since(*last) >= MISSING_MODEL_WARN_INTERVAL,
            None => true,
        };
        if should_warn {
            warned.insert(model.to_string(), now);
            tracing::warn!(
                model = %model,
                "metering price lookup missing model; defaulting usage cost to $0.00"
            );
        }
    }
}

fn embedded_prices() -> HashMap<String, ModelPrice> {
    serde_json::from_str(EMBEDDED_PRICING_ASSET).expect("pricing/models.json is a valid price map")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overrides_replace_and_extend_the_embedded_table() {
        let table = PriceTable::with_overrides(
            r#"{"gpt-4o":{"input_per_million":1.0,"output_per_million":2.0},
                "m1":{"input_per_million":3.0,"output_per_million":4.0}}"#,
        )
        .unwrap();
        assert_eq!(table.cost_usd("gpt-4o", 1_000_000, 1_000_000), 3.0);
        assert_eq!(table.cost_usd("m1", 1_000_000, 0), 3.0);
        assert!(table.has_model("gpt-4o-mini"), "embedded entries are kept");
    }

    #[test]
    fn invalid_override_is_an_error() {
        assert!(PriceTable::with_overrides("not json").is_err());
        assert!(PriceTable::with_overrides(r#"{"m":{"input_per_million":1.0}}"#).is_err());
    }
}
