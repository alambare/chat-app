use std::env;
use tokio::time::Duration;

// Configuration constants
const DEFAULT_SERVER_HOST: &str = "127.0.0.1";
const DEFAULT_SERVER_PORT: u16 = 8080;
const HEARTBEAT_CHECK_INTERVAL_SECS: u64 = 10;
const HEARTBEAT_TIMEOUT_SECS: u64 = 15;
const RECONNECT_DELAY_SECS: u64 = 10;

pub struct ClientConfig {
    pub server_host: String,
    pub server_port: u16,
    pub heartbeat_check_interval: Duration,
    pub heartbeat_timeout: Duration,
    pub reconnect_delay: Duration,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            server_host: DEFAULT_SERVER_HOST.to_string(),
            server_port: DEFAULT_SERVER_PORT,
            heartbeat_check_interval: Duration::from_secs(HEARTBEAT_CHECK_INTERVAL_SECS),
            heartbeat_timeout: Duration::from_secs(HEARTBEAT_TIMEOUT_SECS),
            reconnect_delay: Duration::from_secs(RECONNECT_DELAY_SECS),
        }
    }
}

impl ClientConfig {
    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Ok(host) = env::var("CHAT_SERVER_HOST") {
            config.server_host = host;
        }

        if let Ok(port_str) = env::var("CHAT_SERVER_PORT")
            && let Ok(port) = port_str.parse::<u16>()
        {
            config.server_port = port;
        }

        config
    }

    pub fn server_address(&self) -> String {
        format!("{}:{}", self.server_host, self.server_port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = ClientConfig::default();
        assert_eq!(config.server_host, "127.0.0.1");
        assert_eq!(config.server_port, 8080);
        assert_eq!(config.heartbeat_check_interval.as_secs(), 10);
        assert_eq!(config.heartbeat_timeout.as_secs(), 15);
        assert_eq!(config.reconnect_delay.as_secs(), 10);
    }

    #[test]
    fn test_server_address_formatting() {
        let config = ClientConfig::default();
        assert_eq!(config.server_address(), "127.0.0.1:8080");

        let custom_config = ClientConfig {
            server_host: "192.168.1.100".to_string(),
            server_port: 9000,
            heartbeat_check_interval: tokio::time::Duration::from_secs(10),
            heartbeat_timeout: tokio::time::Duration::from_secs(15),
            reconnect_delay: tokio::time::Duration::from_secs(5),
        };
        assert_eq!(custom_config.server_address(), "192.168.1.100:9000");
    }

    #[test]
    fn test_from_env_defaults() {
        // Test that from_env returns valid defaults when no env vars are set
        let config = ClientConfig::from_env();

        // Should have valid host and port
        assert!(!config.server_host.is_empty());
        assert!(config.server_port > 0);
        assert!(config.reconnect_delay.as_secs() > 0);

        // Should produce valid address
        let addr = config.server_address();
        assert!(addr.contains(':'));
        assert!(!addr.is_empty());
    }

    #[test]
    fn test_config_constants() {
        assert_eq!(DEFAULT_SERVER_HOST, "127.0.0.1");
        assert_eq!(DEFAULT_SERVER_PORT, 8080);
        assert_eq!(HEARTBEAT_CHECK_INTERVAL_SECS, 10);
        assert_eq!(HEARTBEAT_TIMEOUT_SECS, 15);
        assert_eq!(RECONNECT_DELAY_SECS, 10);
    }
}
