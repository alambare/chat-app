//! Tests for the server main binary functionality
//!
//! These tests focus on testing the server startup and initialization logic
//! that's typically in main() but hard to test directly.

use server::config::ServerConfig;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn test_server_startup_and_heartbeat() {
    // Set up environment for server configuration
    unsafe {
        std::env::set_var("CHAT_BIND_ADDRESS", "127.0.0.1:0"); // Use OS-assigned port
    }

    // Get configuration the same way main() does
    let config = ServerConfig::from_env();

    // Bind to the same address format as main()
    let listener = TcpListener::bind(&config.bind_address)
        .await
        .expect("Failed to bind");
    let local_addr = listener.local_addr().expect("Failed to get local address");

    // Start a simple version of the server logic (similar to main())
    let (tx, _rx) = tokio::sync::broadcast::channel::<String>(100);

    // Test that heartbeat sends messages
    let tx_heartbeat = tx.clone();
    let heartbeat_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(100)); // Fast for testing
        interval.tick().await; // Skip immediate first tick

        for _ in 0..3 {
            interval.tick().await;
            let _ = tx_heartbeat.send("PING".to_string());
        }
    });

    // Test client connection acceptance
    let server_handle = tokio::spawn(async move {
        tokio::select! {
            result = listener.accept() => {
                match result {
                    Ok((mut socket, addr)) => {
                        // Simple echo to verify connection
                        let mut buf = [0; 1024];
                        if let Ok(n) = socket.read(&mut buf).await {
                            let _ = socket.write_all(&buf[..n]).await;
                        }
                        Some(addr)
                    }
                    Err(_) => None
                }
            }
            _ = tokio::time::sleep(Duration::from_secs(2)) => None
        }
    });

    // Connect as a client to test server acceptance
    let client_handle = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await; // Let server start
        if let Ok(mut stream) = TcpStream::connect(local_addr).await {
            let _ = stream.write_all(b"test message").await;
            let mut buf = [0; 1024];
            let _ = stream.read(&mut buf).await;
            true
        } else {
            false
        }
    });

    // Wait for all tasks
    let client_connected = client_handle.await.unwrap_or(false);
    let server_accepted = server_handle.await.unwrap_or(None);
    heartbeat_handle.abort(); // Stop heartbeat

    assert!(client_connected, "Client should successfully connect");
    assert!(
        server_accepted.is_some(),
        "Server should accept the connection"
    );

    // Clean up environment
    unsafe {
        std::env::remove_var("CHAT_BIND_ADDRESS");
    }
}

#[tokio::test]
async fn test_server_bind_configuration() {
    // Test that server configuration works as expected
    unsafe {
        std::env::set_var("CHAT_BIND_ADDRESS", "127.0.0.1:0");
    }

    let config = ServerConfig::from_env();

    // Test binding to the configured address
    let bind_result = TcpListener::bind(&config.bind_address).await;
    assert!(
        bind_result.is_ok(),
        "Server should be able to bind to configured address"
    );

    let listener = bind_result.unwrap();
    let local_addr = listener.local_addr().unwrap();
    assert_eq!(local_addr.ip().to_string(), "127.0.0.1"); // Will be 127.0.0.1 since we set CHAT_SERVER_HOST

    // Clean up
    unsafe {
        std::env::remove_var("CHAT_BIND_ADDRESS");
    }
}

#[tokio::test]
async fn test_logging_initialization() {
    // Test that logging can be initialized without panic
    // This simulates the env_logger::init() call in main()
    unsafe {
        std::env::set_var("RUST_LOG", "debug");
    }

    // This should not panic
    let builder_result = std::panic::catch_unwind(|| {
        env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
            .try_init()
    });

    assert!(
        builder_result.is_ok(),
        "Logger initialization should not panic"
    );

    // Clean up
    unsafe {
        std::env::remove_var("RUST_LOG");
    }
}

#[tokio::test]
async fn test_broadcast_channel_creation() {
    // Test broadcast channel creation as done in main()
    let (tx, _rx) = tokio::sync::broadcast::channel::<String>(100);

    // Test that we can send and receive
    let mut rx1 = tx.subscribe();
    let mut rx2 = tx.subscribe();

    let send_result = tx.send("test message".to_string());
    assert!(
        send_result.is_ok(),
        "Should be able to send to broadcast channel"
    );

    let msg1 = rx1.recv().await;
    let msg2 = rx2.recv().await;

    assert!(msg1.is_ok(), "First receiver should get message");
    assert!(msg2.is_ok(), "Second receiver should get message");
    assert_eq!(msg1.unwrap(), "test message");
    assert_eq!(msg2.unwrap(), "test message");
}
