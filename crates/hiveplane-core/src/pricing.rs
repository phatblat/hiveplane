use std::collections::HashMap;

/// Per-model pricing: cost per 1 million tokens.
#[derive(Clone, Debug, PartialEq, serde::Deserialize)]
pub struct ModelPrice {
    pub input_per_million: f64,
    pub output_per_million: f64,
}

impl ModelPrice {
    /// Reject negative or non-finite (`NaN`, `Infinity`, `-Infinity`) token prices.
    pub fn validate(&self) -> Result<(), String> {
        if !self.input_per_million.is_finite() || self.input_per_million < 0.0 {
            return Err(format!(
                "input_per_million must be a finite non-negative number, got {}",
                self.input_per_million
            ));
        }
        if !self.output_per_million.is_finite() || self.output_per_million < 0.0 {
            return Err(format!(
                "output_per_million must be a finite non-negative number, got {}",
                self.output_per_million
            ));
        }
        Ok(())
    }
}

/// Parse and validate a JSON price map (`model -> {input_per_million, output_per_million}`).
pub fn parse_price_map(raw: &str) -> Result<HashMap<String, ModelPrice>, String> {
    let prices: HashMap<String, ModelPrice> =
        serde_json::from_str(raw).map_err(|err| format!("invalid price map JSON: {err}"))?;
    for (model, price) in &prices {
        if model.trim().is_empty() {
            return Err("price map contains a blank model key".to_string());
        }
        price
            .validate()
            .map_err(|err| format!("invalid price for model '{model}': {err}"))?;
    }
    Ok(prices)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_price_map() {
        let map = parse_price_map(
            r#"{"gpt-4o":{"input_per_million":2.5,"output_per_million":10.0},
                "llama3":{"input_per_million":0.0,"output_per_million":0.0}}"#,
        )
        .unwrap();
        assert_eq!(
            map.get("gpt-4o"),
            Some(&ModelPrice {
                input_per_million: 2.5,
                output_per_million: 10.0,
            })
        );
        assert_eq!(
            map.get("llama3"),
            Some(&ModelPrice {
                input_per_million: 0.0,
                output_per_million: 0.0,
            })
        );
    }

    #[test]
    fn rejects_malformed_json() {
        assert!(parse_price_map("not json").is_err());
        assert!(parse_price_map(r#"{"m":{"input_per_million":1.0}}"#).is_err());
        assert!(parse_price_map(r#"[]"#).is_err());
    }

    #[test]
    fn rejects_blank_model_keys() {
        assert!(
            parse_price_map(r#"{"":{"input_per_million":1.0,"output_per_million":2.0}}"#).is_err()
        );
        assert!(
            parse_price_map(r#"{"   ":{"input_per_million":1.0,"output_per_million":2.0}}"#)
                .is_err()
        );
    }

    #[test]
    fn rejects_negative_prices() {
        assert!(
            parse_price_map(r#"{"m":{"input_per_million":-0.01,"output_per_million":1.0}}"#)
                .is_err()
        );
        assert!(
            parse_price_map(r#"{"m":{"input_per_million":1.0,"output_per_million":-0.01}}"#)
                .is_err()
        );
    }

    #[test]
    fn model_price_validate_rejects_non_finite_and_negative_values() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01] {
            let bad_input = ModelPrice {
                input_per_million: bad,
                output_per_million: 1.0,
            };
            assert!(bad_input.validate().is_err(), "expected error for {bad}");

            let bad_output = ModelPrice {
                input_per_million: 1.0,
                output_per_million: bad,
            };
            assert!(bad_output.validate().is_err(), "expected error for {bad}");
        }

        let zero = ModelPrice {
            input_per_million: 0.0,
            output_per_million: 0.0,
        };
        assert!(zero.validate().is_ok());
    }
}
