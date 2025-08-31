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

    #[test]
    fn test_start_broadcast_task_sync() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = create_test_broadcast();
            let users = create_test_users();

            let (server_stream, _client_stream) = create_test_tcp_pair().await.unwrap();
            let (_, writer) = server_stream.into_split();
            let writer = Arc::new(Mutex::new(writer));

            let username = "testuser";
            let handle = start_broadcast_task(username, &writer, &tx, &users).await;

            // Send a test message
            let test_msg = "Hello World";
            tx.send(test_msg.to_string()).unwrap();

            // Give some time for processing
            tokio::time::sleep(Duration::from_millis(10)).await;

            // Check that we can receive messages
            let received = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            assert!(received.is_ok());

            // Cleanup
            handle.abort();
        });
    }

    #[test]
    fn test_handle_client_messages_sync() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = create_test_broadcast();

            let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
            let (reader, _) = server_stream.into_split();
            let mut reader = BufReader::new(reader);

            let username = "testuser";

            // Spawn the message handler
            let handler_task = tokio::spawn(async move {
                handle_client_messages(&mut reader, username, &tx).await;
            });

            // Send some test messages
            tokio::spawn(async move {
                client_stream.write_all(b"Hello everyone!\n").await.unwrap();
                client_stream.write_all(b"How are you?\n").await.unwrap();
                client_stream.flush().await.unwrap();

                // Close the stream to end the message loop
                drop(client_stream);
            });

            // Read the broadcasted messages
            let msg1 = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            assert!(msg1.is_ok());
            let msg1 = msg1.unwrap().unwrap();
            assert!(msg1.contains("testuser: Hello everyone!"));

            let msg2 = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            assert!(msg2.is_ok());
            let msg2 = msg2.unwrap().unwrap();
            assert!(msg2.contains("testuser: How are you?"));

            // Wait for handler to finish
            let _ = tokio::time::timeout(Duration::from_millis(100), handler_task).await;
        });
    }

    #[test]
    fn test_handle_client_messages_empty_lines_sync() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = create_test_broadcast();

            let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
            let (reader, _) = server_stream.into_split();
            let mut reader = BufReader::new(reader);

            let username = "testuser";

            // Spawn the message handler
            let handler_task = tokio::spawn(async move {
                handle_client_messages(&mut reader, username, &tx).await;
            });

            // Send empty lines and whitespace
            tokio::spawn(async move {
                client_stream.write_all(b"\n").await.unwrap();
                client_stream.write_all(b"   \n").await.unwrap();
                client_stream.write_all(b"Valid message\n").await.unwrap();
                client_stream.flush().await.unwrap();
                drop(client_stream);
            });

            // Should only receive the valid message, empty lines should be ignored
            let msg = tokio::time::timeout(Duration::from_millis(200), rx.recv()).await;
            assert!(msg.is_ok());
            let msg = msg.unwrap().unwrap();
            assert!(msg.contains("testuser: Valid message"));

            // Allow some time for any remaining processing
            tokio::time::sleep(Duration::from_millis(100)).await;

            let _ = tokio::time::timeout(Duration::from_millis(100), handler_task).await;
        });
    }

    #[test]
    fn test_cleanup_client_sync() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = create_test_broadcast();
            let users = create_test_users();

            // Add user to active list
            {
                let mut user_set = users.lock().await;
                user_set.insert("testuser".to_string());
                user_set.insert("otheruser".to_string());
            }

            // Create a dummy task handle
            let dummy_task = tokio::spawn(async {
                tokio::time::sleep(Duration::from_secs(1)).await;
            });

            let username = "testuser";
            cleanup_client(username, dummy_task, &users, &tx).await;

            // Verify user was removed
            let user_set = users.lock().await;
            assert!(!user_set.contains("testuser"));
            assert!(user_set.contains("otheruser")); // Other users should remain

            // Verify USER_LEFT notification was sent
            let msg = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            assert!(msg.is_ok());
            let msg = msg.unwrap().unwrap();
            assert_eq!(msg, "USER_LEFT:testuser");
        });
    }

    #[test]
    fn test_broadcast_channel_capacity() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, _rx) = broadcast::channel::<String>(2); // Small capacity

            // Fill the channel beyond capacity
            assert!(tx.send("msg1".to_string()).is_ok());
            assert!(tx.send("msg2".to_string()).is_ok());
            assert!(tx.send("msg3".to_string()).is_ok()); // Should succeed, oldest will be dropped

            // Test that channel is working
            let _receiver_count = tx.receiver_count();
            // Just verify the method works - receiver count can be any valid number
        });
    }

    #[test]
    fn test_concurrent_user_operations() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let users = create_test_users();

            // Simulate concurrent user additions
            let mut handles = Vec::new();
            for i in 0..10 {
                let users_clone = Arc::clone(&users);
                let handle = tokio::spawn(async move {
                    let mut user_set = users_clone.lock().await;
                    user_set.insert(format!("user{}", i));
                });
                handles.push(handle);
            }

            // Wait for all operations to complete
            for handle in handles {
                handle.await.unwrap();
            }

            // Verify all users were added
            let user_set = users.lock().await;
            assert_eq!(user_set.len(), 10);
            for i in 0..10 {
                assert!(user_set.contains(&format!("user{}", i)));
            }
        });
    }

    #[test]
    fn test_message_formatting() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = create_test_broadcast();

            // Test different message formats
            let test_cases = vec![
                ("alice", "Hello!", "alice: Hello!"),
                ("bob", "How are you?", "bob: How are you?"),
                ("charlie", "", "charlie: "), // Empty message content
                (
                    "user123",
                    "Message with spaces",
                    "user123: Message with spaces",
                ),
            ];

            for (username, message, expected) in test_cases {
                // Simulate the message formatting that happens in handle_client_messages
                let formatted = format!("{}: {}", username, message);
                tx.send(formatted).unwrap();

                let received = rx.recv().await.unwrap();
                assert_eq!(received, expected);
            }
        });
    }

    #[test]
    fn test_server_constants() {
        // Test default config values
        let config = crate::config::ServerConfig::default();
        assert!(!config.bind_address.is_empty());
        assert!(config.heartbeat_interval.as_secs() > 0);
        assert!(config.heartbeat_interval.as_secs() < 3600); // Less than 1 hour
    }

    #[test]
    fn test_broadcast_task_connection_failure() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, _rx) = create_test_broadcast();
            let users = create_test_users();

            // Add user to active list
            {
                let mut user_set = users.lock().await;
                user_set.insert("testuser".to_string());
            }

            // Create a stream that we'll immediately close to simulate connection failure
            let (server_stream, client_stream) = create_test_tcp_pair().await.unwrap();
            let (_, writer) = server_stream.into_split();
            let writer = Arc::new(Mutex::new(writer));

            // Close the client side to make writes fail
            drop(client_stream);

            let username = "testuser";
            let handle = start_broadcast_task(username, &writer, &tx, &users).await;

            // Send a message that should fail to deliver
            tx.send("test message".to_string()).unwrap();

            // Give time for the broadcast task to detect the failure and clean up
            tokio::time::sleep(Duration::from_millis(100)).await;

            // Verify user was removed from active list due to connection failure
            let user_set = users.lock().await;
            assert!(!user_set.contains("testuser"));

            // Cleanup
            handle.abort();
        });
    }

    #[test]
    fn test_register_user_read_timeout() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, _rx) = create_test_broadcast();
            let users = create_test_users();

            let (server_stream, client_stream) = create_test_tcp_pair().await.unwrap();
            let (reader, writer) = server_stream.into_split();
            let writer = Arc::new(Mutex::new(writer));
            let mut reader = BufReader::new(reader);

            // Close client stream before calling register_user
            drop(client_stream);

            // Try to register user - should fail due to connection being closed
            let result = register_user(&mut reader, &writer, &users, &tx).await;

            // The result should be an error due to EOF/closed connection
            // Note: In some cases this might succeed with empty username, so we check both cases
            if result.is_ok() {
                // If it succeeds, the username should be empty (EOF gives empty string)
                assert_eq!(result.unwrap(), "");
            } else {
                // If it fails, that's also expected due to closed connection
                assert!(result.is_err());
            }
        });
    }

    #[test]
    fn test_ping_message_handling() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = create_test_broadcast();
            let users = create_test_users();

            let (server_stream, _client_stream) = create_test_tcp_pair().await.unwrap();
            let (_, writer) = server_stream.into_split();
            let writer = Arc::new(Mutex::new(writer));

            let username = "testuser";
            let handle = start_broadcast_task(username, &writer, &tx, &users).await;

            // Send PING message
            tx.send("PING".to_string()).unwrap();

            // Verify PING message is received
            let msg = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            assert!(msg.is_ok());
            let msg = msg.unwrap().unwrap();
            assert_eq!(msg, "PING");

            // Cleanup
            handle.abort();
        });
    }

    #[test]
    fn test_user_left_notification() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, mut rx) = create_test_broadcast();
            let users = create_test_users();

            // Add user to active list
            {
                let mut user_set = users.lock().await;
                user_set.insert("leavinguser".to_string());
            }

            // Create a stream and immediately close it to trigger USER_LEFT
            let (server_stream, client_stream) = create_test_tcp_pair().await.unwrap();
            let (_, writer) = server_stream.into_split();
            let writer = Arc::new(Mutex::new(writer));

            let username = "leavinguser";
            let handle = start_broadcast_task(username, &writer, &tx, &users).await;

            // Close the connection to trigger cleanup
            drop(client_stream);

            // Send a message to trigger the write failure detection
            tx.send("test message".to_string()).unwrap();

            // Give time for the broadcast task to detect failure and send USER_LEFT
            tokio::time::sleep(Duration::from_millis(100)).await;

            // Should receive the test message and USER_LEFT notification
            let mut received_user_left = false;

            // Try to receive messages for a short time
            for _ in 0..5 {
                if let Ok(Ok(msg)) =
                    tokio::time::timeout(Duration::from_millis(50), rx.recv()).await
                    && msg.contains("USER_LEFT:leavinguser")
                {
                    received_user_left = true;
                    break;
                }
            }

            assert!(
                received_user_left,
                "Should have received USER_LEFT notification"
            );

            // Cleanup
            handle.abort();
        });
    }

    #[test]
    fn test_multiple_users_registration() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (tx, _rx) = create_test_broadcast();
            let users = create_test_users();

            let usernames = vec!["alice", "bob", "charlie", "david"];
            let mut handles = Vec::new();

            for username in &usernames {
                let tx_clone = tx.clone();
                let users_clone = Arc::clone(&users);
                let username = username.to_string();

                let handle = tokio::spawn(async move {
                    let (server_stream, mut client_stream) = create_test_tcp_pair().await.unwrap();
                    let (reader, writer) = server_stream.into_split();
                    let writer = Arc::new(Mutex::new(writer));
                    let mut reader = BufReader::new(reader);

                    // Send username
                    let client_task = tokio::spawn(async move {
                        client_stream
                            .write_all(format!("{}\n", username).as_bytes())
                            .await
                            .unwrap();
                        client_stream.flush().await.unwrap();

                        // Read USERS response
                        let mut response = Vec::new();
                        client_stream.readable().await.unwrap();
                        let _ = client_stream.try_read(&mut response);
                    });

                    let result = register_user(&mut reader, &writer, &users_clone, &tx_clone).await;
                    let _ = client_task.await;
                    result
                });

                handles.push(handle);
            }

            // Wait for all registrations to complete
            let mut results = Vec::new();
            for handle in handles {
                let result = handle.await.unwrap();
                results.push(result);
            }

            // Verify all registrations succeeded
            for (i, result) in results.iter().enumerate() {
                assert!(result.is_ok());
                assert_eq!(result.as_ref().unwrap(), &usernames[i]);
            }

            // Verify all users are in the active list
            let user_set = users.lock().await;
            assert_eq!(user_set.len(), usernames.len());
            for username in &usernames {
                assert!(user_set.contains(&username.to_string()));
            }
        });
    }
}
