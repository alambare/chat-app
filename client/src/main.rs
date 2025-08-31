//! # Chat Client
//!
//! Copyright (c) 2025 Aubin Lambaré
//! Licensed under the MIT License
//!
//! A robust async chat client with automatic reconnection and message persistence.
//!
//! ## Features
//!
//! - **Automatic reconnection**: Seamlessly reconnects to the server if connection is lost
//! - **Message persistence**: Queues messages during disconnection and sends them upon reconnect
//! - **Real-time messaging**: Concurrent handling of user input and incoming messages
//! - **User notifications**: Shows when users join and leave the chat
//! - **Heartbeat handling**: Responds to server heartbeats to maintain connection
//!
//! ## Usage
//!
//! ```bash
//! cargo run --bin client
//! ```
//!
//! The client will prompt for a username and then connect to the chat server.
//! Type messages and press Enter to send them. The client will automatically
//! handle reconnections and retry failed messages.

mod config;

// Include comprehensive client tests
#[cfg(test)]
mod client_tests;

use config::ClientConfig;
use std::io::{self as std_io, Write};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

/// Main client entry point.
///
/// Prompts for username, establishes connection to chat server, and handles
/// the main chat loop with automatic reconnection and message persistence.
#[tokio::main]
async fn main() -> io::Result<()> {
    let config = ClientConfig::from_env();

    println!("Chat Client starting...");
    println!("Server: {}", config.server_address());

    // Ask for username once
    print!("Enter Aubin Lambaré: ");
    std_io::stdout().flush().unwrap();

    let mut username = String::new();
    std_io::stdin().read_line(&mut username).unwrap();
    let username = username.trim().to_string();

    // Queue for messages that couldn't be sent
    let mut pending_messages: Vec<String> = Vec::new();

    // Main reconnection loop
    loop {
        match connect_and_chat(&username, &mut pending_messages, &config).await {
            Ok(_) => {
                println!("Disconnected from server.");
                break;
            }
            Err(_) => {
                // Connection failed - try to reconnect
                if !pending_messages.is_empty() {
                    println!(
                        "📝 {} message(s) waiting to be sent...",
                        pending_messages.len()
                    );
                }
                println!(
                    "🔄 Reconnecting in {}s...",
                    config.reconnect_delay.as_secs()
                );
                tokio::time::sleep(config.reconnect_delay).await;
                println!("🔗 Attempting to reconnect...");
            }
        }
    }

    Ok(())
}

/// Main chat connection handler.
///
/// Orchestrates the four main phases of chat connection:
/// 1. Establishing connection and sending username
/// 2. Processing initial server response (user list)
/// 3. Sending any pending messages from previous disconnections
/// 4. Running the main chat loop with message handling
///
/// # Arguments
///
/// * `username` - The username for this chat session
/// * `pending_messages` - Queue of messages that failed to send previously
/// * `config` - Client configuration (server address, timeouts, etc.)
///
/// # Returns
///
/// `io::Result<()>` - Returns `Ok(())` on normal disconnection,
/// or an error if connection fails or other I/O errors occur.
async fn connect_and_chat(
    username: &str,
    pending_messages: &mut Vec<String>,
    config: &ClientConfig,
) -> io::Result<()> {
    // Step 1: Establish connection and authenticate
    let (reader, writer) = establish_connection(username, config).await?;

    // Step 2: Process initial server response (user list)
    let reader = process_initial_response(reader, username).await?;

    // Step 3: Send any pending messages from previous sessions
    send_pending_messages(pending_messages, &writer).await?;

    // Step 4: Run the main chat loop
    run_chat_loop(reader, &writer, pending_messages, config).await
}

/// Establishes connection to the server and sends the username.
///
/// # Arguments
///
/// * `username` - The username to send to the server
/// * `config` - Client configuration containing server address
///
/// # Returns
///
/// A tuple containing (`BufReader` for reading, `Arc<Mutex<writer>>` for writing)
async fn establish_connection(
    username: &str,
    config: &ClientConfig,
) -> io::Result<(
    BufReader<tokio::net::tcp::OwnedReadHalf>,
    Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
)> {
    // Connect to server
    let stream = TcpStream::connect(&config.server_address()).await?;
    println!("✅ Connected to server {}", config.server_address());

    let (reader, writer) = stream.into_split();
    let writer = Arc::new(Mutex::new(writer));
    let reader = BufReader::new(reader);

    // Send username
    {
        let mut w = writer.lock().await;
        w.write_all(format!("{}\n", username).as_bytes()).await?;
    }

    Ok((reader, writer))
}

/// Processes the initial server response containing the user list.
///
/// # Arguments
///
/// * `reader` - Buffered reader for receiving server response
/// * `username` - The username of this client (for welcome message)
///
/// # Returns
///
/// The same reader for continued use in chat loop
async fn process_initial_response(
    mut reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    username: &str,
) -> io::Result<BufReader<tokio::net::tcp::OwnedReadHalf>> {
    // Read user list
    let mut response = String::new();
    reader.read_line(&mut response).await?;

    if response.starts_with("USERS:") {
        let users = response.trim_start_matches("USERS:").trim();
        println!("👋 Welcome to the chat, {}!", username);

        if users.is_empty() {
            println!("🎉 You are the first user here.");
        } else {
            println!("👥 Currently online: {}", users);
        }
    }

    Ok(reader)
}

/// Sends any pending messages that failed to send in previous connections.
///
/// # Arguments
///
/// * `pending_messages` - Mutable vector of messages waiting to be sent
/// * `writer` - Shared writer for sending messages to server
///
/// # Returns
///
/// `io::Result<()>` - Returns error if messages still can't be sent
async fn send_pending_messages(
    pending_messages: &mut Vec<String>,
    writer: &Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
) -> io::Result<()> {
    if !pending_messages.is_empty() {
        println!(
            "📤 Sending {} pending message(s)...",
            pending_messages.len()
        );

        let mut failed_messages = Vec::new();

        for msg in pending_messages.drain(..) {
            let mut w = writer.lock().await;
            if w.write_all(msg.as_bytes()).await.is_err() || w.flush().await.is_err() {
                // Still can't send - save for later
                failed_messages.push(msg);
            }
        }

        // Put back failed messages
        pending_messages.extend(failed_messages);

        if !pending_messages.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "Failed to send pending",
            ));
        } else {
            println!("✅ All pending messages sent!");
        }
    }

    Ok(())
}

/// Runs the main chat loop with concurrent message handling and user input.
///
/// This function spawns tasks for:
/// 1. Reading messages from the server and displaying them
/// 2. Monitoring heartbeat timeouts
/// 3. Processing user input and sending messages
///
/// Uses tokio::select! to handle concurrent operations gracefully.
///
/// # Arguments
///
/// * `reader` - Buffered reader for receiving server messages
/// * `writer` - Shared writer for sending messages to server
/// * `pending_messages` - Queue for storing failed messages
/// * `config` - Client configuration for timeouts and intervals
///
/// # Returns
///
/// `io::Result<()>` - Returns on normal exit or connection errors
async fn run_chat_loop(
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: &Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    pending_messages: &mut Vec<String>,
    config: &ClientConfig,
) -> io::Result<()> {
    println!("\n💬 You can start typing messages. Type Ctrl+C to exit.");

    // Use a channel to signal connection failure
    let (disconnect_tx, mut disconnect_rx) = tokio::sync::mpsc::channel::<String>(1);

    // Start message reading and heartbeat monitoring tasks
    let heartbeat_handle = start_background_tasks(reader, &disconnect_tx, config);

    // Run the input loop
    let result = handle_user_input(writer, pending_messages, &mut disconnect_rx).await;

    // Clean up background tasks
    heartbeat_handle.abort();

    result
}

/// Starts background tasks for message reading and heartbeat monitoring.
///
/// # Arguments
///
/// * `reader` - Buffered reader for receiving server messages (will be moved to task)
/// * `disconnect_tx` - Channel sender for signaling disconnection
/// * `config` - Client configuration for heartbeat settings
///
/// # Returns
///
/// Task handle for the heartbeat monitor (message reader runs independently)
fn start_background_tasks(
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    disconnect_tx: &tokio::sync::mpsc::Sender<String>,
    config: &ClientConfig,
) -> tokio::task::JoinHandle<()> {
    // Start heartbeat monitoring
    let last_ping = Arc::new(Mutex::new(Instant::now()));
    let last_ping_clone = Arc::clone(&last_ping);
    let disconnect_tx_clone = disconnect_tx.clone();

    // Task to read messages from server
    tokio::spawn(async move {
        let mut reader = reader;
        let mut line = String::new();
        loop {
            line.clear();

            match reader.read_line(&mut line).await {
                Ok(0) => {
                    let _ = disconnect_tx_clone
                        .send("Server closed connection".to_string())
                        .await;
                    break;
                }
                Ok(_) => {
                    match line.trim() {
                        "PING" => {
                            *last_ping_clone.lock().await = Instant::now();
                            // No PONG response needed - TCP-level detection
                        }
                        "ACK" => {
                            // Message acknowledged - do nothing (ACKs are unused but server might still send them)
                        }
                        msg => {
                            if msg.contains(": ") {
                                println!("\r[{}]", msg); // Chat message
                            } else {
                                println!("\r* {}", msg); // System message (joins, leaves)
                            }
                            print!("> ");
                            std_io::stdout().flush().unwrap();
                        }
                    }
                }
                Err(_) => {
                    let _ = disconnect_tx_clone
                        .send("Connection error reading from server".to_string())
                        .await;
                    break;
                }
            }
        }
    });

    // Heartbeat checker
    let heartbeat_timeout = config.heartbeat_timeout;
    let heartbeat_check_interval = config.heartbeat_check_interval;
    let disconnect_tx_heartbeat = disconnect_tx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(heartbeat_check_interval);
        loop {
            interval.tick().await;

            let elapsed = last_ping.lock().await.elapsed();
            if elapsed > heartbeat_timeout {
                let _ = disconnect_tx_heartbeat
                    .send("Heartbeat timeout".to_string())
                    .await;
                break;
            }
        }
    })
}

/// Handles user input and sends messages to the server.
///
/// Uses tokio::select! to concurrently handle user input and disconnection signals.
///
/// # Arguments
///
/// * `writer` - Shared writer for sending messages to server
/// * `pending_messages` - Queue for storing failed messages
/// * `disconnect_rx` - Channel receiver for disconnection signals
///
/// # Returns
///
/// `io::Result<()>` - Returns on normal exit or connection errors
async fn handle_user_input(
    writer: &Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    pending_messages: &mut Vec<String>,
    disconnect_rx: &mut tokio::sync::mpsc::Receiver<String>,
) -> io::Result<()> {
    // Simple input loop that also listens for disconnection
    print!("> ");
    std_io::stdout().flush().unwrap();

    let stdin = tokio::io::stdin();
    let mut stdin_reader = BufReader::new(stdin);
    let mut input = String::new();

    loop {
        input.clear();

        // Use select to wait for either user input or disconnection signal
        tokio::select! {
            // Check for disconnection signal
            disconnect_reason = disconnect_rx.recv() => {
                if let Some(reason) = disconnect_reason {
                    println!("\n💔 Connection lost: {}", reason);
                    return Err(io::Error::new(io::ErrorKind::ConnectionAborted, reason));
                }
            }

            // Read user input
            stdin_result = stdin_reader.read_line(&mut input) => {
                match stdin_result {
                    Ok(0) => break, // EOF
                    Ok(_) => {
                        // Send message to server
                        let mut w = writer.lock().await;
                        if w.write_all(input.as_bytes()).await.is_err() || w.flush().await.is_err() {
                            // Connection failed - save message
                            pending_messages.push(input.clone());
                            println!("💾 Message saved for retry after reconnection");
                            return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "Send failed"));
                        }

                        // Show prompt for next message
                        print!("> ");
                        std_io::stdout().flush().unwrap();
                    }
                    Err(_) => {
                        return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "Stdin error"));
                    }
                }
            }
        }
    }

    Ok(())
}
