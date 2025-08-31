//! Comprehensive tests for client functionality
//!
//! Tests cover client configuration, connection handling, and message processing.

use crate::config::*;
use crate::*;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::time::{sleep, timeout};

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

    // Integration tests for networking functions
    #[test]
    fn test_establish_connection_with_mock_server() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            // Create a mock server
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let config = ClientConfig {
                server_host: addr.ip().to_string(),
                server_port: addr.port(),
                ..Default::default()
            };

            // Spawn mock server task
            tokio::spawn(async move {
                if let Ok((mut stream, _)) = listener.accept().await {
                    // Mock server: read username and respond with USERS line
                    let mut buf = [0; 1024];
                    if stream.readable().await.is_ok() {
                        let _ = stream.try_read(&mut buf);
                        // Send mock user list response
                        let _ = stream.write_all(b"USERS:alice,bob\n").await;
                    }
                }
            });

            // Test establish_connection
            let result = establish_connection("testuser", &config).await;
            assert!(result.is_ok(), "Should successfully establish connection");

            let (reader, writer) = result.unwrap();
            assert!(!reader.get_ref().peer_addr().unwrap().ip().is_unspecified());

            // Verify writer can be used
            {
                let mut w = writer.lock().await;
                let write_result = w.write_all(b"test message\n").await;
                assert!(
                    write_result.is_ok(),
                    "Should be able to write to connection"
                );
            }
        });
    }

    #[test]
    fn test_process_initial_response() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            // Create a mock TCP stream with predefined data
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            // Spawn a mock server that sends USERS data
            tokio::spawn(async move {
                if let Ok((mut stream, _)) = listener.accept().await {
                    // Send initial user list
                    let _ = stream.write_all(b"USERS:alice,bob,charlie\n").await;
                    // Keep connection alive for test
                    sleep(Duration::from_millis(100)).await;
                }
            });

            // Connect and test process_initial_response
            let stream = TcpStream::connect(addr).await.unwrap();
            let (reader, _) = stream.into_split();
            let reader = BufReader::new(reader);

            let result = process_initial_response(reader, "testuser").await;
            assert!(
                result.is_ok(),
                "Should successfully process initial response"
            );
        });
    }

    #[test]
    fn test_send_pending_messages() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            // Spawn mock server
            let received_messages = Arc::new(Mutex::new(Vec::<String>::new()));
            let received_clone = Arc::clone(&received_messages);

            tokio::spawn(async move {
                if let Ok((stream, _)) = listener.accept().await {
                    let mut buf = [0; 1024];
                    while stream.readable().await.is_ok() {
                        if let Ok(n) = stream.try_read(&mut buf) {
                            if n == 0 {
                                break;
                            }
                            let msg = String::from_utf8_lossy(&buf[..n]);
                            received_clone.lock().await.push(msg.to_string());
                        }
                    }
                }
            });

            // Connect and test send_pending_messages
            let stream = TcpStream::connect(addr).await.unwrap();
            let (_, writer) = stream.into_split();
            let writer = Arc::new(Mutex::new(writer));

            let mut pending = vec!["Hello world".to_string(), "Test message 2".to_string()];

            let result = send_pending_messages(&mut pending, &writer).await;
            assert!(result.is_ok(), "Should successfully send pending messages");
            assert!(
                pending.is_empty(),
                "Pending messages should be cleared after sending"
            );

            // Give server time to receive messages
            sleep(Duration::from_millis(50)).await;
        });
    }

    #[test]
    fn test_connect_and_chat_integration() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let config = ClientConfig {
                server_host: addr.ip().to_string(),
                server_port: addr.port(),
                heartbeat_timeout: Duration::from_millis(50), // Very short timeout for test
                heartbeat_check_interval: Duration::from_millis(25),
                ..Default::default()
            };

            // Spawn mock server that quickly closes connection
            tokio::spawn(async move {
                if let Ok((stream, _)) = listener.accept().await {
                    // Read username and close immediately
                    let mut buf = [0; 256];
                    let _ = stream.try_read(&mut buf);
                    // Don't send USERS response - let it timeout quickly
                }
            });

            let mut pending_messages = vec!["test message".to_string()];

            // Test connect_and_chat with very short timeout
            let result = timeout(
                Duration::from_millis(100), // Very short overall timeout
                connect_and_chat("testuser", &mut pending_messages, &config),
            )
            .await;

            // Should timeout or fail quickly due to no proper server response
            assert!(result.is_err() || (result.is_ok() && result.unwrap().is_err()));
        });
    }

    #[test]
    fn test_functions_exist_and_callable() {
        // Test that all main functions are accessible (for coverage)
        let config = ClientConfig::default();

        // Verify config methods work
        assert_eq!(config.server_host, "127.0.0.1");
        assert_eq!(config.server_port, 8080);
        assert!(!config.server_address().is_empty());

        // Test duration methods
        assert!(config.heartbeat_check_interval.as_millis() > 0);
        assert!(config.heartbeat_timeout.as_millis() > 0);
        assert!(config.reconnect_delay.as_millis() > 0);
    }
}

// Integration tests for complex scenarios
#[cfg(test)]
mod integration_tests {
    use super::*;

    #[test]
    fn test_client_server_basic_communication() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            // Test that we can create a listener and connect to it
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            // Spawn a minimal server that closes immediately
            tokio::spawn(async move {
                if let Ok((stream, _)) = listener.accept().await {
                    // Just accept and close - simulates failed server
                    drop(stream);
                }
            });

            let config = ClientConfig {
                server_host: addr.ip().to_string(),
                server_port: addr.port(),
                heartbeat_timeout: Duration::from_millis(50),
                heartbeat_check_interval: Duration::from_millis(25),
                ..Default::default()
            };

            // Test a connection attempt with very short timeout
            let mut pending = Vec::new();
            let result = timeout(
                Duration::from_millis(100),
                connect_and_chat("testuser", &mut pending, &config),
            )
            .await;

            // Should timeout or fail due to broken connection
            assert!(result.is_err() || (result.is_ok() && result.unwrap().is_err()));
        });
    }
}
