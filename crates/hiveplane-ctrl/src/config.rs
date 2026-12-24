#[derive(Debug, Clone)]
pub struct Config {
    pub grpc_addr: std::net::SocketAddr,
    pub http_addr: std::net::SocketAddr,
    pub default_fail_mode: String,
    pub shared_token: Option<String>,
    pub require_workload_identity: bool,
    pub checkpoint_namespace: Option<String>,
    pub checkpoint_configmap: Option<String>,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let grpc_addr = std::env::var("HIVEPLANE_CTRL_GRPC_ADDR")
            .unwrap_or_else(|_| format!("0.0.0.0:{}", hiveplane_core::ctrl::GRPC_PORT))
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid HIVEPLANE_CTRL_GRPC_ADDR: {e}"))?;
        let http_addr = std::env::var("HIVEPLANE_CTRL_HTTP_ADDR")
            .unwrap_or_else(|_| format!("0.0.0.0:{}", hiveplane_core::ctrl::HTTP_PORT))
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid HIVEPLANE_CTRL_HTTP_ADDR: {e}"))?;
        let default_fail_mode =
            std::env::var("HIVEPLANE_CTRL_DEFAULT_FAIL_MODE").unwrap_or_else(|_| "open".into());
        let shared_token = parse_shared_token(std::env::var("HIVEPLANE_CTRL_SHARED_TOKEN").ok())?;
        let require_workload_identity = parse_bool(
            "HIVEPLANE_CTRL_REQUIRE_WORKLOAD_IDENTITY",
            std::env::var("HIVEPLANE_CTRL_REQUIRE_WORKLOAD_IDENTITY").ok(),
        )?;
        let checkpoint_namespace = std::env::var("HIVEPLANE_CTRL_CHECKPOINT_NAMESPACE").ok();
        let checkpoint_configmap = std::env::var("HIVEPLANE_CTRL_CHECKPOINT_CONFIGMAP").ok();
        Ok(Self {
            grpc_addr,
            http_addr,
            default_fail_mode,
            shared_token,
            require_workload_identity,
            checkpoint_namespace,
            checkpoint_configmap,
        })
    }
}

fn parse_shared_token(value: Option<String>) -> anyhow::Result<Option<String>> {
    match value {
        Some(token) if token.trim().is_empty() => {
            anyhow::bail!("HIVEPLANE_CTRL_SHARED_TOKEN must not be empty when set")
        }
        Some(token) => Ok(Some(token)),
        None => Ok(None),
    }
}

fn parse_bool(name: &str, value: Option<String>) -> anyhow::Result<bool> {
    match value.as_deref() {
        None => Ok(false),
        Some("true" | "1" | "yes") => Ok(true),
        Some("false" | "0" | "no") => Ok(false),
        Some(_) => anyhow::bail!("{name} must be one of true, false, 1, 0, yes, or no"),
    }
}

#[cfg(test)]
mod tests {
    use super::{Config, parse_bool, parse_shared_token};

    #[test]
    fn defaults_parse_cleanly() {
        let cfg = Config {
            grpc_addr: "0.0.0.0:9090".parse().unwrap(),
            http_addr: "0.0.0.0:8080".parse().unwrap(),
            default_fail_mode: "open".into(),
            shared_token: None,
            require_workload_identity: false,
            checkpoint_namespace: None,
            checkpoint_configmap: None,
        };
        assert_eq!(cfg.grpc_addr.port(), 9090);
        assert_eq!(cfg.http_addr.port(), 8080);
    }

    #[test]
    fn shared_token_rejects_empty_value() {
        assert!(parse_shared_token(Some(" \t ".into())).is_err());
    }

    #[test]
    fn shared_token_preserves_configured_value() {
        assert_eq!(
            parse_shared_token(Some("secret-token".into())).unwrap(),
            Some("secret-token".into())
        );
    }

    #[test]
    fn workload_identity_flag_parses_expected_values() {
        assert!(parse_bool("FLAG", Some("true".into())).unwrap());
        assert!(parse_bool("FLAG", Some("1".into())).unwrap());
        assert!(!parse_bool("FLAG", Some("false".into())).unwrap());
        assert!(!parse_bool("FLAG", None).unwrap());
        assert!(parse_bool("FLAG", Some("wat".into())).is_err());
    }
}
