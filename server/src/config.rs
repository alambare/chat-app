//! # Server Configuration
//!
//! This module provides configuration management for the chat server,
//! with support for environment variable overrides and sensible defaults.

use std::env;

/// Default server bind address if not specified via environment
const DEFAULT_BIND_ADDRESS: &str = "0.0.0.0:8080";
/// Default heartbeat interval in seconds
const HEARTBEAT_INTERVAL_SECS: u64 = 10;

/// Server configuration structure.
///
/// Holds all configurable parameters for the chat server, including
/// network binding and heartbeat timing settings.
pub struct ServerConfig {
    /// The address and port to bind the TCP listener to
    pub bind_address: String,
    /// Interval between heartbeat PING messages
    pub heartbeat_interval: tokio::time::Duration,
}

impl Default for ServerConfig {
    /// Creates a new `ServerConfig` with default values.
    ///
    /// # Defaults
    ///
    /// - `bind_address`: "0.0.0.0:8080"
    /// - `heartbeat_interval`: 10 seconds
    fn default() -> Self {
        Self {
            bind_address: DEFAULT_BIND_ADDRESS.to_string(),
            heartbeat_interval: tokio::time::Duration::from_secs(HEARTBEAT_INTERVAL_SECS),
        }
    }
}

impl ServerConfig {
    /// Creates a new `ServerConfig` by loading values from environment variables.
    ///
    /// Uses default values for any environment variables that are not set.
    ///
    /// # Environment Variables
    ///
    /// - `CHAT_BIND_ADDRESS`: Server bind address (default: "0.0.0.0:8080")
    ///
    /// # Example
    ///
    /// ```rust
    /// use server::config::ServerConfig;
    ///
    /// let config = ServerConfig::from_env();
    /// assert!(!config.bind_address.is_empty());
    /// assert!(config.heartbeat_interval.as_secs() > 0);
    /// ```
    ///
    /// # Returns
    ///
    /// A new `ServerConfig` instance with values from environment or defaults.
    pub fn from_env() -> Self {
        let mut config = Self::default();

        if let Ok(addr) = env::var("CHAT_BIND_ADDRESS") {
            config.bind_address = addr;
        }

        config
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::env;

    #[test]
    fn test_default_config() {
        let config = ServerConfig::default();
        assert_eq!(config.bind_address, "0.0.0.0:8080");
        assert_eq!(config.heartbeat_interval.as_secs(), 10);
    }

    #[test]
    fn test_from_env_uses_defaults_when_no_env_vars() {
        // This test relies on the env var not being set
        // (we can't safely remove it in tests due to threading)
        let config = ServerConfig::from_env();

        // Should use default bind address if CHAT_BIND_ADDRESS is not set
        // or should respect the environment if it is set
        assert!(!config.bind_address.is_empty());
        assert_eq!(config.heartbeat_interval.as_secs(), 10);
    }

    #[test]
    fn test_from_env_respects_bind_address() {
        // Set environment variable (in tests, this is safer than remove_var)
        unsafe {
            env::set_var("CHAT_BIND_ADDRESS", "192.168.1.100:9000");
        }

        let config = ServerConfig::from_env();
        assert_eq!(config.bind_address, "192.168.1.100:9000");
        assert_eq!(config.heartbeat_interval.as_secs(), 10);

        // Clean up
        unsafe {
            env::remove_var("CHAT_BIND_ADDRESS");
        }
    }

    #[test]
    fn test_config_constants() {
        assert_eq!(DEFAULT_BIND_ADDRESS, "0.0.0.0:8080");
        assert_eq!(HEARTBEAT_INTERVAL_SECS, 10);
    }
}
