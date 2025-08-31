//! Integration tests for the chat application
//!
//! These tests verify end-to-end functionality by testing actual 
//! TCP connections and message flows between multiple clients.

use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, Mutex};
use tokio::time::{sleep, timeout};
use std::collections::HashSet;

/// A simplified test server that mimics the main server behavior
async fn start_test_server() -> u16 {
    // Find a free port
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    
    // Start server in background
    tokio::spawn(async move {
        let (tx, _) = broadcast::channel::<String>(100);
        let active_users = Arc::new(Mutex::new(HashSet::<String>::new()));

        loop {
            if let Ok((socket, _)) = listener.accept().await {
                let tx = tx.clone();
                let users = Arc::clone(&active_users);
                
                tokio::spawn(async move {
                    let (reader, writer) = socket.into_split();
                    let writer = Arc::new(Mutex::new(writer));
                    let mut reader = BufReader::new(reader);
                    
                    // Read username
                    let mut username = String::new();
                    if reader.read_line(&mut username).await.is_ok() {
                        let username = username.trim().to_string();
                        
                        // Add to users
                        {
                            let mut users_guard = users.lock().await;
                            users_guard.insert(username.clone());
                        }
                        
                        // Send user list
                        {
                            let users_guard = users.lock().await;
                            let user_list = users_guard
                                .iter()
                                .filter(|u| *u != &username)
                                .cloned()
                                .collect::<Vec<String>>()
                                .join(",");
                            
                            let mut w = writer.lock().await;
                            let _ = w.write_all(format!("USERS:{}\n", user_list).as_bytes()).await;
                        }
                        
                        // Broadcast join
                        let _ = tx.send(format!("USER_JOINED:{}", username));
                        
                        // Handle messages
                        let mut rx = tx.subscribe();
                        let writer_clone = Arc::clone(&writer);
                        
                        // Start broadcast task
                        let broadcast_task = tokio::spawn(async move {
                            while let Ok(msg) = rx.recv().await {
                                let mut w = writer_clone.lock().await;
                                if w.write_all(format!("{}\n", msg).as_bytes()).await.is_err() {
                                    break;
                                }
                                let _ = w.flush().await;
                            }
                        });
                        
                        // Read client messages
                        let mut line = String::new();
                        while reader.read_line(&mut line).await.is_ok() && !line.trim().is_empty() {
                            let message = format!("{}: {}", username, line.trim());
                            let _ = tx.send(message);
                            line.clear();
                        }
                        
                        broadcast_task.abort();
                        
                        // Clean up user
                        {
                            let mut users_guard = users.lock().await;
                            users_guard.remove(&username);
                        }
                        let _ = tx.send(format!("USER_LEFT:{}", username));
                    }
                });
            } else {
                break;
            }
        }
    });

    // Give server time to start
    sleep(Duration::from_millis(50)).await;
    port
}

/// Helper to connect a test client
async fn connect_test_client(port: u16, username: &str) -> Result<(BufReader<tokio::net::tcp::OwnedReadHalf>, Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>), Box<dyn std::error::Error>> {
    let stream = TcpStream::connect(format!("127.0.0.1:{}", port)).await?;
    let (reader, writer) = stream.into_split();
    let writer = Arc::new(Mutex::new(writer));
    let mut reader = BufReader::new(reader);
    
    // Send username
    {
        let mut w = writer.lock().await;
        w.write_all(format!("{}\n", username).as_bytes()).await?;
    }
    
    Ok((reader, writer))
}

#[cfg(test)]
mod integration_tests {
    use super::*;

    #[tokio::test]
    async fn test_single_client_connection() {
        let port = start_test_server().await;
        
        let (mut reader, _writer) = connect_test_client(port, "alice")
            .await
            .expect("Failed to connect");
        
        // Should receive user list (empty for first user)
        let mut response = String::new();
        let result = timeout(Duration::from_secs(2), reader.read_line(&mut response)).await;
        
        assert!(result.is_ok(), "Should receive user list");
        assert!(response.starts_with("USERS:"), "Should start with USERS:");
        assert_eq!(response.trim(), "USERS:", "Should be empty user list for first user");
    }

    #[tokio::test]
    async fn test_multiple_clients_see_each_other() {
        let port = start_test_server().await;
        
        // Connect first client
        let (mut reader1, _writer1) = connect_test_client(port, "alice")
            .await
            .expect("Failed to connect alice");
        
        // Read initial user list for alice
        let mut response = String::new();
        timeout(Duration::from_secs(2), reader1.read_line(&mut response))
            .await
            .expect("Alice should receive user list");
        
        // Connect second client
        let (mut reader2, _writer2) = connect_test_client(port, "bob")
            .await
            .expect("Failed to connect bob");
        
        // Bob should see alice in user list
        let mut bob_users = String::new();
        timeout(Duration::from_secs(2), reader2.read_line(&mut bob_users))
            .await
            .expect("Bob should receive user list");
        
        assert!(bob_users.contains("alice"), "Bob should see alice in user list: {}", bob_users);
        
        // Alice should receive USER_JOINED:bob notification
        let mut alice_notification = String::new();
        timeout(Duration::from_secs(2), reader1.read_line(&mut alice_notification))
            .await
            .expect("Alice should receive join notification");
        
        assert!(alice_notification.contains("USER_JOINED:bob"), "Alice should get bob join notification: {}", alice_notification);
    }

    #[tokio::test]
    async fn test_message_broadcasting() {
        let port = start_test_server().await;
        
        // Connect two clients
        let (mut reader1, _writer1) = connect_test_client(port, "alice").await.unwrap();
        let (mut reader2, writer2) = connect_test_client(port, "bob").await.unwrap();
        
        // Read initial messages (user lists and join notifications)
        for _ in 0..2 {
            let mut line = String::new();
            let _ = timeout(Duration::from_secs(1), reader1.read_line(&mut line)).await;
        }
        for _ in 0..1 {
            let mut line = String::new();
            let _ = timeout(Duration::from_secs(1), reader2.read_line(&mut line)).await;
        }
        
        // Bob sends a message
        {
            let mut w = writer2.lock().await;
            w.write_all(b"Hello everyone!\n").await.unwrap();
        }
        
        // Alice should receive the message
        let mut message = String::new();
        let result = timeout(Duration::from_secs(2), reader1.read_line(&mut message)).await;
        
        assert!(result.is_ok(), "Alice should receive message");
        assert!(message.contains("bob: Hello everyone!"), "Message should be from bob: {}", message);
    }

    #[tokio::test] 
    async fn test_client_disconnect_notification() {
        let port = start_test_server().await;
        
        // Connect two clients
        let (mut reader1, _writer1) = connect_test_client(port, "alice").await.unwrap();
        let (reader2, writer2) = connect_test_client(port, "bob").await.unwrap();
        
        // Read initial messages
        for _ in 0..2 {
            let mut line = String::new();
            let _ = timeout(Duration::from_secs(1), reader1.read_line(&mut line)).await;
        }
        
        // Bob disconnects
        drop(reader2);
        drop(writer2);
        
        // Give time for server to detect disconnect
        sleep(Duration::from_millis(100)).await;
        
        // Alice should eventually receive USER_LEFT notification
        let mut found_leave = false;
        for _ in 0..5 {
            let mut message = String::new();
            if let Ok(Ok(_)) = timeout(Duration::from_millis(500), reader1.read_line(&mut message)).await {
                if message.contains("USER_LEFT:bob") {
                    found_leave = true;
                    break;
                }
            }
        }
        
        assert!(found_leave, "Alice should receive USER_LEFT notification for bob");
    }

    #[tokio::test]
    async fn test_concurrent_connections() {
        let port = start_test_server().await;
        
        // Connect multiple clients concurrently
        let mut handles = Vec::new();
        
        for i in 0..5 {
            let username = format!("user{}", i);
            let handle = tokio::spawn(async move {
                let result = connect_test_client(port, &username).await;
                assert!(result.is_ok(), "User {} should connect successfully", username);
                
                let (mut reader, _writer) = result.unwrap();
                
                // Read user list
                let mut response = String::new();
                timeout(Duration::from_secs(3), reader.read_line(&mut response))
                    .await
                    .expect("Should receive user list");
                
                assert!(response.starts_with("USERS:"), "Should receive user list");
                
                // Count other users in the list
                let users_part = response.trim_start_matches("USERS:").trim();
                let user_count = if users_part.is_empty() { 0 } else { users_part.split(',').count() };
                
                // Should see some other users (depending on connection order)
                user_count
            });
            
            handles.push(handle);
            // Small delay between connections
            sleep(Duration::from_millis(50)).await;
        }
        
        // Wait for all connections to complete
        let mut results = Vec::new();
        for handle in handles {
            let user_count = handle.await.unwrap();
            results.push(user_count);
        }
        
        // Each subsequent user should see more users
        // (though exact order may vary due to concurrency)
        assert!(results.len() == 5, "All 5 users should connect");
        
        // At least some users should see other users
        let total_users_seen: usize = results.iter().sum();
        assert!(total_users_seen >= 6, "Users should see each other, total seen: {}", total_users_seen);
    }
}
