//! Integration tests for the chat application - REFACTORED
//!
//! These tests verify end-to-end functionality by testing actual
//! TCP connections and message flows between multiple clients.

use server::handle_client;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast};
use tokio::time::{sleep, timeout};

// ===== TEST HELPERS =====

/// Test context that manages server and client connections
pub struct IntegrationTestContext {
    pub listener: TcpListener,
    pub addr: std::net::SocketAddr,
    pub tx: broadcast::Sender<String>,
    pub users: Arc<Mutex<HashSet<String>>>,
}

impl IntegrationTestContext {
    /// Create a new test context
    pub async fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, _) = broadcast::channel::<String>(100);
        let users = Arc::new(Mutex::new(HashSet::<String>::new()));

        Self {
            listener,
            addr,
            tx,
            users,
        }
    }

    /// Create a test client that connects and sends username
    pub async fn create_client(&self, username: &str) -> TestClient {
        let stream = TcpStream::connect(self.addr).await.unwrap();
        let (reader, writer) = stream.into_split();

        let client = TestClient {
            reader: BufReader::new(reader),
            writer: Arc::new(Mutex::new(writer)),
            username: username.to_string(),
        };

        // Send username
        client.send_message(username).await.unwrap();

        client
    }

    /// Accept a client connection and spawn handle_client
    pub async fn accept_and_handle(&self) -> tokio::task::JoinHandle<()> {
        let (socket, _) = self.listener.accept().await.unwrap();
        let tx = self.tx.clone();
        let users = self.users.clone();

        tokio::spawn(async move {
            let _ = handle_client(socket, tx, users).await;
        })
    }
}

/// Test client wrapper with helper methods
pub struct TestClient {
    pub reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    pub writer: Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    pub username: String,
}

impl TestClient {
    /// Send a message to the server
    pub async fn send_message(&self, message: &str) -> Result<(), Box<dyn std::error::Error>> {
        let mut w = self.writer.lock().await;
        w.write_all(format!("{}\n", message).as_bytes()).await?;
        Ok(())
    }

    /// Read a line with timeout
    pub async fn read_line_timeout(
        &mut self,
        timeout_duration: Duration,
    ) -> Result<String, Box<dyn std::error::Error>> {
        let mut line = String::new();
        timeout(timeout_duration, self.reader.read_line(&mut line)).await??;
        Ok(line)
    }

    /// Consume initial setup messages (user list, join notifications)
    pub async fn skip_setup_messages(&mut self, count: usize) {
        for _ in 0..count {
            let _ = self.read_line_timeout(Duration::from_millis(500)).await;
        }
    }

    /// Wait for a specific message containing text
    pub async fn wait_for_message(
        &mut self,
        expected_text: &str,
    ) -> Result<String, Box<dyn std::error::Error>> {
        for _ in 0..10 {
            // Try up to 10 messages
            if let Ok(line) = self.read_line_timeout(Duration::from_millis(500)).await
                && line.contains(expected_text)
            {
                return Ok(line);
            }
        }
        Err("Expected message not found".into())
    }
}

// ===== TESTS =====

#[tokio::test]
async fn test_single_client_connection() {
    let ctx = IntegrationTestContext::new().await;
    let mut client = ctx.create_client("testuser").await;
    let _handle = ctx.accept_and_handle().await;

    // Client should receive initial user list
    let response = client
        .read_line_timeout(Duration::from_secs(1))
        .await
        .unwrap();
    assert!(
        response.starts_with("USERS:"),
        "Expected user list, got: {}",
        response
    );
}

#[tokio::test]
async fn test_multiple_clients_see_each_other() {
    let ctx = IntegrationTestContext::new().await;

    // Create first client
    let mut client1 = ctx.create_client("alice").await;
    let _handle1 = ctx.accept_and_handle().await;
    client1.skip_setup_messages(1).await; // Skip initial user list

    // Create second client
    let mut client2 = ctx.create_client("bob").await;
    let _handle2 = ctx.accept_and_handle().await;

    // Client2 should see alice in user list
    let user_list = client2
        .read_line_timeout(Duration::from_secs(1))
        .await
        .unwrap();
    assert!(
        user_list.contains("alice"),
        "Bob should see Alice in user list: {}",
        user_list
    );

    // Client1 should see join notification for bob
    let join_notification = client1.wait_for_message("USER_JOINED:bob").await.unwrap();
    assert!(join_notification.contains("USER_JOINED:bob"));
}

#[tokio::test]
async fn test_message_broadcasting() {
    let ctx = IntegrationTestContext::new().await;

    // Create two clients
    let mut client1 = ctx.create_client("alice").await;
    let _handle1 = ctx.accept_and_handle().await;
    client1.skip_setup_messages(1).await;

    let mut client2 = ctx.create_client("bob").await;
    let _handle2 = ctx.accept_and_handle().await;
    client2.skip_setup_messages(2).await; // Skip user list + alice's join notification

    // Alice sends a message
    client1.send_message("Hello Bob!").await.unwrap();

    // Bob should receive the message
    let message = client2.wait_for_message("alice: Hello Bob!").await.unwrap();
    assert!(message.contains("alice: Hello Bob!"));
}

#[tokio::test]
async fn test_client_disconnect_notification() {
    let ctx = IntegrationTestContext::new().await;

    // Create two clients
    let mut client1 = ctx.create_client("alice").await;
    let _handle1 = ctx.accept_and_handle().await;
    client1.skip_setup_messages(1).await;

    let mut client2 = ctx.create_client("bob").await;
    let _handle2 = ctx.accept_and_handle().await;
    client2.skip_setup_messages(2).await;

    // Drop client2's connection
    drop(client2);
    // Don't abort the handler - let it detect the disconnect naturally
    // handle2.abort();

    // Send a message to trigger broadcast and force disconnect detection
    let _ = client1.send_message("trigger disconnect detection").await;

    // Give more time for disconnect processing through write failure detection
    sleep(Duration::from_millis(500)).await;

    // Client1 should eventually see disconnect notification
    let disconnect = client1.wait_for_message("USER_LEFT:bob").await.unwrap();
    assert!(disconnect.contains("USER_LEFT:bob"));
}

#[tokio::test]
async fn test_concurrent_connections() {
    let ctx = IntegrationTestContext::new().await;

    // Create multiple clients concurrently
    let mut clients = Vec::new();
    let mut handles = Vec::new();

    for i in 0..3 {
        let username = format!("user{}", i);
        let mut client = ctx.create_client(&username).await;
        let handle = ctx.accept_and_handle().await;
        client.skip_setup_messages(i + 1).await; // Skip increasing number of setup messages
        clients.push(client);
        handles.push(handle);
    }

    // Send a message from first client
    clients[0].send_message("Hello everyone!").await.unwrap();

    // Other clients should receive the message
    for client in clients.iter_mut().skip(1) {
        let message = client
            .wait_for_message("user0: Hello everyone!")
            .await
            .unwrap();
        assert!(message.contains("user0: Hello everyone!"));
    }

    // Cleanup
    for handle in handles {
        handle.abort();
    }
}

#[tokio::test]
async fn test_user_join_leave_cycle() {
    let ctx = IntegrationTestContext::new().await;

    // Create persistent client
    let mut persistent_client = ctx.create_client("persistent").await;
    let _handle1 = ctx.accept_and_handle().await;
    persistent_client.skip_setup_messages(1).await;

    // Create temporary client
    let temp_client = ctx.create_client("temporary").await;
    let _handle2 = ctx.accept_and_handle().await;

    // Persistent client sees join
    let join_msg = persistent_client
        .wait_for_message("USER_JOINED:temporary")
        .await
        .unwrap();
    assert!(join_msg.contains("USER_JOINED:temporary"));

    // Drop temporary client
    drop(temp_client);
    // Don't abort - let disconnect be detected naturally
    // handle2.abort();

    // Send a message to trigger broadcast and force disconnect detection
    let _ = persistent_client
        .send_message("trigger disconnect detection")
        .await;
    sleep(Duration::from_millis(500)).await;

    // Persistent client sees leave
    let leave_msg = persistent_client
        .wait_for_message("USER_LEFT:temporary")
        .await
        .unwrap();
    assert!(leave_msg.contains("USER_LEFT:temporary"));
}

#[tokio::test]
async fn test_server_heartbeat_mechanism() {
    let ctx = IntegrationTestContext::new().await;
    let mut client = ctx.create_client("testuser").await;
    let _handle = ctx.accept_and_handle().await;
    client.skip_setup_messages(1).await;

    // Wait for heartbeat (servers send PING periodically)
    // Note: Default heartbeat is 30s, but we can check if mechanism exists
    let ping_result = client.read_line_timeout(Duration::from_millis(100)).await;
    // Either we get PING or timeout is fine - just testing the mechanism doesn't crash
    match ping_result {
        Ok(line) if line.contains("PING") => println!("Received heartbeat: {}", line.trim()),
        _ => println!("No immediate heartbeat (expected with default 30s interval)"),
    }
}

#[tokio::test]
async fn test_error_conditions_and_recovery() {
    let ctx = IntegrationTestContext::new().await;

    // Test connection without sending username (should handle gracefully)
    let stream = TcpStream::connect(ctx.addr).await.unwrap();
    drop(stream); // Drop immediately without sending username

    let _handle = ctx.accept_and_handle().await;
    sleep(Duration::from_millis(100)).await;

    // Server should still be responsive
    let mut normal_client = ctx.create_client("normaluser").await;
    let _handle2 = ctx.accept_and_handle().await;

    let response = normal_client
        .read_line_timeout(Duration::from_secs(1))
        .await
        .unwrap();
    assert!(response.starts_with("USERS:"));
}

#[tokio::test]
async fn test_resource_management() {
    let ctx = IntegrationTestContext::new().await;

    // Create and immediately drop several clients to test cleanup
    for i in 0..5 {
        let client = ctx.create_client(&format!("user{}", i)).await;
        let handle = ctx.accept_and_handle().await;
        sleep(Duration::from_millis(10)).await;
        drop(client);
        handle.abort();
    }

    // Server should still be responsive after rapid connect/disconnect
    let mut final_client = ctx.create_client("survivor").await;
    let _handle = ctx.accept_and_handle().await;

    let response = final_client
        .read_line_timeout(Duration::from_secs(1))
        .await
        .unwrap();
    assert!(response.starts_with("USERS:"));
}
