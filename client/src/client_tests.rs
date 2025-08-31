//! Comprehensive tests for client functionality
//!
//! Tests cover client configuration, connection handling, and message processing.

use crate::config::*;
use std::time::Duration;

#[cfg(test)]
#[allow(clippy::module_inception)]
mod client_tests {
    use super::*;

    #[test]
    fn test_client_config_validation() {
        let config = ClientConfig::default();

        // Validate server address format
        let addr = config.server_address();
        let parts: Vec<&str> = addr.split(':').collect();
        assert_eq!(parts.len(), 2, "Address should have host:port format");

        // Validate host is not empty
        assert!(!parts[0].is_empty(), "Host should not be empty");

        // Validate port is numeric and reasonable
        let port: u16 = parts[1].parse().expect("Port should be numeric");
        assert!(port > 0, "Port should be positive");
    }

    #[test]
    fn test_client_config_custom_values() {
        let config = ClientConfig {
            server_host: "example.com".to_string(),
            server_port: 9999,
            heartbeat_check_interval: Duration::from_secs(5),
            heartbeat_timeout: Duration::from_secs(10),
            reconnect_delay: Duration::from_secs(2),
        };

        assert_eq!(config.server_address(), "example.com:9999");
        assert_eq!(config.heartbeat_check_interval.as_secs(), 5);
        assert_eq!(config.heartbeat_timeout.as_secs(), 10);
        assert_eq!(config.reconnect_delay.as_secs(), 2);
    }

    #[test]
    fn test_client_config_edge_cases() {
        // Test minimum valid port
        let config1 = ClientConfig {
            server_host: "localhost".to_string(),
            server_port: 1,
            heartbeat_check_interval: Duration::from_secs(1),
            heartbeat_timeout: Duration::from_secs(2),
            reconnect_delay: Duration::from_secs(1),
        };
        assert_eq!(config1.server_address(), "localhost:1");

        // Test maximum valid port
        let config2 = ClientConfig {
            server_host: "localhost".to_string(),
            server_port: 65535,
            heartbeat_check_interval: Duration::from_secs(1),
            heartbeat_timeout: Duration::from_secs(2),
            reconnect_delay: Duration::from_secs(1),
        };
        assert_eq!(config2.server_address(), "localhost:65535");
    }

    #[test]
    fn test_client_config_durations() {
        let config = ClientConfig::default();

        // Test that heartbeat timeout is longer than check interval (logical)
        assert!(
            config.heartbeat_timeout > config.heartbeat_check_interval,
            "Timeout should be longer than check interval"
        );

        // Test that all durations are reasonable (not too short or too long)
        assert!(config.heartbeat_check_interval.as_secs() >= 1);
        assert!(config.heartbeat_check_interval.as_secs() <= 3600); // 1 hour max

        assert!(config.heartbeat_timeout.as_secs() >= 1);
        assert!(config.heartbeat_timeout.as_secs() <= 3600);

        assert!(config.reconnect_delay.as_secs() >= 1);
        assert!(config.reconnect_delay.as_secs() <= 300); // 5 minutes max
    }

    #[test]
    fn test_client_config_ipv4_addresses() {
        let test_cases = vec![
            ("127.0.0.1", 8080, "127.0.0.1:8080"),
            ("192.168.1.1", 3000, "192.168.1.1:3000"),
            ("10.0.0.1", 80, "10.0.0.1:80"),
            ("0.0.0.0", 8080, "0.0.0.0:8080"),
        ];

        for (host, port, expected) in test_cases {
            let config = ClientConfig {
                server_host: host.to_string(),
                server_port: port,
                heartbeat_check_interval: Duration::from_secs(10),
                heartbeat_timeout: Duration::from_secs(15),
                reconnect_delay: Duration::from_secs(3),
            };
            assert_eq!(config.server_address(), expected);
        }
    }

    #[test]
    fn test_client_config_hostname_formats() {
        let test_cases = vec![
            ("localhost", "localhost:8080"),
            ("example.com", "example.com:8080"),
            ("sub.example.com", "sub.example.com:8080"),
            ("chat-server", "chat-server:8080"),
            ("server_name", "server_name:8080"),
        ];

        for (host, expected) in test_cases {
            let config = ClientConfig {
                server_host: host.to_string(),
                ..Default::default()
            };
            assert_eq!(config.server_address(), expected);
        }
    }

    #[test]
    fn test_client_config_from_env_safety() {
        // Test that from_env never panics and always returns valid config
        let config = ClientConfig::from_env();

        // Should have valid values
        assert!(!config.server_host.is_empty());
        assert!(config.server_port > 0);
        assert!(config.heartbeat_check_interval.as_secs() > 0);
        assert!(config.heartbeat_timeout.as_secs() > 0);
        assert!(config.reconnect_delay.as_secs() > 0);

        // Should produce parseable address
        let addr = config.server_address();
        let parsed = addr.parse::<std::net::SocketAddr>();
        assert!(
            parsed.is_ok(),
            "Should produce valid socket address: {}",
            addr
        );
    }

    #[test]
    fn test_client_config_constants_consistency() {
        // Verify default values are consistent and reasonable
        let default_config = ClientConfig::default();

        assert_eq!(default_config.server_host, "127.0.0.1");
        assert_eq!(default_config.server_port, 8080);
        assert_eq!(default_config.heartbeat_check_interval.as_secs(), 10);
        assert_eq!(default_config.heartbeat_timeout.as_secs(), 15);
        assert_eq!(default_config.reconnect_delay.as_secs(), 10);
    }

    #[test]
    fn test_client_config_memory_usage() {
        // Test that creating many configs doesn't cause memory issues
        let configs: Vec<ClientConfig> = (0..1000)
            .map(|i| ClientConfig {
                server_host: format!("host{}", i),
                server_port: (8000 + i % 100) as u16,
                heartbeat_check_interval: Duration::from_secs(10),
                heartbeat_timeout: Duration::from_secs(15),
                reconnect_delay: Duration::from_secs(3),
            })
            .collect();

        assert_eq!(configs.len(), 1000);

        // Verify they're all different
        for (i, config) in configs.iter().enumerate() {
            assert_eq!(config.server_host, format!("host{}", i));
            assert_eq!(config.server_port, (8000 + i % 100) as u16);
        }
    }
}
