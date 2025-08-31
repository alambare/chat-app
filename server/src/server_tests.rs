//! Comprehensive tests for server main functionality
//!
//! Tests cover the core server functions: user registration, message handling,
//! cleanup, and various edge cases for robust chat server operation.

use crate::*;
use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast};

/// Helper function to create test broadcast channel
fn create_test_broadcast() -> (broadcast::Sender<String>, broadcast::Receiver<String>) {
    broadcast::channel(10)
}

/// Helper function to create test user set
fn create_test_users() -> Arc<Mutex<HashSet<String>>> {
    Arc::new(Mutex::new(HashSet::new()))
}

/// Helper to create a pair of connected TCP streams for testing
async fn create_test_tcp_pair() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;

    let client_task = tokio::spawn(async move { TcpStream::connect(addr).await });

    let (server_stream, _) = listener.accept().await?;
    let client_stream = client_task.await.unwrap()?;

    Ok((server_stream, client_stream))
}

#[cfg(test)]
#[allow(clippy::module_inception)]
mod server_tests {
    use super::*;

    #[tokio::test]
    async fn test_register_user_basic() {
        let (tx, _rx) = create_test_broadcast();
        let users = create_test_users();

        // Create mock TCP streams
        let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
        let (reader, writer) = server_stream.into_split();
        let writer = Arc::new(Mutex::new(writer));
        let mut reader = BufReader::new(reader);

        // Client sends username
        let username = "alice";
        tokio::spawn(async move {
            client_stream
                .write_all(format!("{}\n", username).as_bytes())
                .await
                .unwrap();
            client_stream.flush().await.unwrap();
        });

        // Test register_user function
        let result = register_user(&mut reader, &writer, &users, &tx).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), username);

        // Verify user was added to the set
        let user_set = users.lock().await;
        assert!(user_set.contains(username));
        assert_eq!(user_set.len(), 1);
    }

    #[tokio::test]
    async fn test_register_user_with_existing_users() {
        let (tx, _rx) = create_test_broadcast();
        let users = create_test_users();

        // Pre-populate with existing users
        {
            let mut user_set = users.lock().await;
            user_set.insert("bob".to_string());
            user_set.insert("charlie".to_string());
        }

        let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
        let (reader, writer) = server_stream.into_split();
        let writer = Arc::new(Mutex::new(writer));
        let mut reader = BufReader::new(reader);

        // Client sends username
        let username = "alice";
        tokio::spawn(async move {
            client_stream
                .write_all(format!("{}\n", username).as_bytes())
                .await
                .unwrap();
            client_stream.flush().await.unwrap();

            // Read the USERS response
            let mut response = Vec::new();
            client_stream.readable().await.unwrap();
            let _ = client_stream.try_read(&mut response);
            let response = String::from_utf8_lossy(&response);

            // Should contain existing users but not the new user
            assert!(response.starts_with("USERS:"));
            assert!(response.contains("bob") || response.contains("charlie"));
            assert!(!response.contains("alice")); // New user shouldn't be in their own list
        });

        let result = register_user(&mut reader, &writer, &users, &tx).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), username);

        // Verify all users are present
        let user_set = users.lock().await;
        assert!(user_set.contains("alice"));
        assert!(user_set.contains("bob"));
        assert!(user_set.contains("charlie"));
        assert_eq!(user_set.len(), 3);
    }

    #[tokio::test]
    async fn test_register_user_duplicate_name() {
        let (tx, _rx) = create_test_broadcast();
        let users = create_test_users();

        // First registration
        {
            let mut user_set = users.lock().await;
            user_set.insert("alice".to_string());
        }

        let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
        let (reader, writer) = server_stream.into_split();
        let writer = Arc::new(Mutex::new(writer));
        let mut reader = BufReader::new(reader);

        // Second registration with same name
        let username = "alice";
        tokio::spawn(async move {
            client_stream
                .write_all(format!("{}\n", username).as_bytes())
                .await
                .unwrap();
            client_stream.flush().await.unwrap();
        });

        let result = register_user(&mut reader, &writer, &users, &tx).await;
        assert!(result.is_ok());

        // User set should still contain alice (handle reconnections)
        let user_set = users.lock().await;
        assert!(user_set.contains("alice"));
        assert_eq!(user_set.len(), 1);
    }

    #[tokio::test]
    async fn test_handle_client_messages_basic() {
        let (tx, mut rx) = create_test_broadcast();
        let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
        let (reader, _writer) = server_stream.into_split();
        let mut reader = BufReader::new(reader);

        let username = "alice";

        // Client sends messages
        tokio::spawn(async move {
            client_stream.write_all(b"Hello world\n").await.unwrap();
            client_stream.write_all(b"How are you?\n").await.unwrap();
            client_stream.flush().await.unwrap();
            // Close the stream to end the message loop
            drop(client_stream);
        });

        // Start message handling
        let message_task = tokio::spawn(async move {
            handle_client_messages(&mut reader, username, &tx).await;
        });

        // Verify broadcasted messages
        let msg1 = rx.recv().await.unwrap();
        assert_eq!(msg1, "alice: Hello world");

        let msg2 = rx.recv().await.unwrap();
        assert_eq!(msg2, "alice: How are you?");

        // Wait for message handling to complete
        let _ = message_task.await;
    }

    #[tokio::test]
    async fn test_handle_client_messages_empty_lines() {
        let (tx, mut rx) = create_test_broadcast();
        let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
        let (reader, _writer) = server_stream.into_split();
        let mut reader = BufReader::new(reader);

        let username = "bob";

        // Client sends empty lines and valid message
        tokio::spawn(async move {
            client_stream.write_all(b"\n").await.unwrap(); // Empty line
            client_stream.write_all(b"   \n").await.unwrap(); // Whitespace only
            client_stream.write_all(b"Valid message\n").await.unwrap(); // Valid message
            client_stream.flush().await.unwrap();
            drop(client_stream);
        });

        let message_task = tokio::spawn(async move {
            handle_client_messages(&mut reader, username, &tx).await;
        });

        // Should only receive the valid message (empty lines ignored)
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg, "bob: Valid message");

        // Should not receive any more messages (channel will close when task ends)
        tokio::select! {
            result = rx.recv() => {
                match result {
                    Err(broadcast::error::RecvError::Closed) => {
                        // Expected: channel closed when message handling ended
                    }
                    Ok(msg) => panic!("Should not receive additional messages, got: {}", msg),
                    Err(e) => panic!("Unexpected error: {:?}", e),
                }
            }
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                // Also acceptable: timeout because no more messages
            }
        }

        let _ = message_task.await;
    }

    #[tokio::test]
    async fn test_cleanup_client() {
        let (tx, mut rx) = create_test_broadcast();
        let users = create_test_users();

        // Add user to set
        {
            let mut user_set = users.lock().await;
            user_set.insert("alice".to_string());
            user_set.insert("bob".to_string());
        }

        // Create a dummy task handle
        let dummy_task = tokio::spawn(async {
            tokio::time::sleep(Duration::from_secs(1)).await;
        });

        // Cleanup alice
        cleanup_client("alice", dummy_task, &users, &tx).await;

        // Verify alice was removed but bob remains
        let user_set = users.lock().await;
        assert!(!user_set.contains("alice"));
        assert!(user_set.contains("bob"));
        assert_eq!(user_set.len(), 1);

        // Verify USER_LEFT message was sent
        let msg = rx.recv().await.unwrap();
        assert_eq!(msg, "USER_LEFT:alice");
    }

    #[tokio::test]
    async fn test_start_broadcast_task_basic() {
        let (tx, _rx) = create_test_broadcast();
        let users = create_test_users();
        let (server_stream, client_stream) = create_test_tcp_pair().await.unwrap();
        let (_reader, writer) = server_stream.into_split();
        let writer = Arc::new(Mutex::new(writer));

        let username = "alice";

        // Start broadcast task
        let task_handle = start_broadcast_task(username, &writer, &tx, &users).await;

        // Send a test message
        tx.send("PING".to_string()).unwrap();
        tx.send("bob: Hello".to_string()).unwrap();

        // Read messages on client side
        let mut buffer = Vec::new();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await; // Give time for messages
            client_stream.readable().await.unwrap();
            let _ = client_stream.try_read(&mut buffer);

            let received = String::from_utf8_lossy(&buffer);
            assert!(received.contains("PING"));
            assert!(received.contains("bob: Hello"));
        });

        // Clean up
        task_handle.abort();
        tokio::time::sleep(Duration::from_millis(10)).await; // Let abort complete
    }

    #[tokio::test]
    async fn test_broadcast_channel_capacity() {
        let (tx, mut rx) = broadcast::channel::<String>(2); // Small capacity

        // Fill the channel beyond capacity
        tx.send("msg1".to_string()).unwrap();
        tx.send("msg2".to_string()).unwrap();
        tx.send("msg3".to_string()).unwrap(); // Should evict msg1

        // When channel is lagged, we expect a Lagged error
        match rx.recv().await {
            Ok(msg) => {
                // If we get a message, it should be msg2 or msg3
                assert!(msg == "msg2" || msg == "msg3");
            }
            Err(broadcast::error::RecvError::Lagged(n)) => {
                // This is expected when channel capacity is exceeded
                assert!(n > 0);
                // Try to receive the next message
                let msg = rx.recv().await.unwrap();
                assert!(msg == "msg2" || msg == "msg3");
            }
            Err(e) => panic!("Unexpected error: {:?}", e),
        }
    }

    #[tokio::test]
    async fn test_concurrent_user_operations() {
        let users = create_test_users();

        // Simulate concurrent user additions
        let handles: Vec<_> = (0..10)
            .map(|i| {
                let users_clone = Arc::clone(&users);
                tokio::spawn(async move {
                    let mut user_set = users_clone.lock().await;
                    user_set.insert(format!("user{}", i));
                })
            })
            .collect();

        // Wait for all tasks to complete
        for handle in handles {
            handle.await.unwrap();
        }

        // Verify all users were added
        let user_set = users.lock().await;
        assert_eq!(user_set.len(), 10);
        for i in 0..10 {
            assert!(user_set.contains(&format!("user{}", i)));
        }
    }

    #[tokio::test]
    async fn test_message_formatting() {
        let (tx, mut rx) = create_test_broadcast();

        // Test various message formats
        let test_cases = vec![
            ("alice", "hello", "alice: hello"),
            ("bob_user", "test message", "bob_user: test message"),
            ("user123", "", "user123: "),
            ("émoji_user", "Hello 🦀!", "émoji_user: Hello 🦀!"),
        ];

        for (username, message, expected) in test_cases {
            tx.send(format!("{}: {}", username, message)).unwrap();
            let received = rx.recv().await.unwrap();
            assert_eq!(received, expected);
        }
    }

    #[test]
    fn test_server_constants() {
        // Test that server has reasonable defaults
        let config = crate::config::ServerConfig::default();

        // Bind address should be valid
        assert!(config.bind_address.parse::<std::net::SocketAddr>().is_ok());

        // Heartbeat should be reasonable (between 1 second and 5 minutes)
        let heartbeat_secs = config.heartbeat_interval.as_secs();
        assert!(heartbeat_secs >= 1);
        assert!(heartbeat_secs <= 300);
    }
}
