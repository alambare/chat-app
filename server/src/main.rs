//! # Chat Server
//!
//! Copyright (c) 2025 Aubin Lambaré
//! Licensed under the MIT License
//!
//! A robust, async TCP-based chat server built with Tokio that supports:
//! - Real-time message broadcasting to all connected clients
//! - User join/leave notifications
//! - Heartbeat mechanism for dead connection detection
//! - Graceful connection handling and cleanup
//!
//! ## Protocol
//!
//! The server uses a simple text-based protocol:
//! - Client sends username as first line
//! - Server sends `USERS:user1,user2` with current users (excluding sender)
//! - Server broadcasts `USER_JOINED:username` when users join
//! - Server broadcasts `USER_LEFT:username` when users leave
//! - Server sends periodic `PING` messages for heartbeat
//! - Chat messages are broadcasted as `username: message`
//!
//! ## Configuration
//!
//! The server is configured via environment variables:
//! - `BIND_ADDRESS`: Server bind address (default: "0.0.0.0:8080")
//! - `HEARTBEAT_INTERVAL`: Heartbeat interval in seconds (default: 30)
//!
//! ## Usage
//!
//! ```bash
//! cargo run --bin server
//! ```

mod config;

// Include comprehensive server function tests
#[cfg(test)]
mod server_tests;

use config::ServerConfig;
use log::{debug, error, info, trace};
use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast};

/// Main server entry point.
///
/// Initializes logging, loads configuration, starts the TCP listener,
/// spawns a heartbeat task, and handles incoming client connections.
///
/// # Returns
///
/// `io::Result<()>` - Returns `Ok(())` if the server starts successfully,
/// or an error if binding fails or other I/O errors occur.
#[tokio::main]
async fn main() -> io::Result<()> {
    // Initialize logger with INFO as default level
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let config = ServerConfig::from_env();
    debug!(
        "Heartbeat interval: {}s",
        config.heartbeat_interval.as_secs()
    );

    let listener = TcpListener::bind(&config.bind_address).await?;
    info!("Server running on {}", config.bind_address);

    // Broadcast channel for messages (capacity 100)
    let (tx, _) = broadcast::channel::<String>(100);

    let active_users = Arc::new(Mutex::new(HashSet::<String>::new()));

    // Simple heartbeat task - just broadcasts PING, dead connections detected by write failures
    let tx_heartbeat = tx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(config.heartbeat_interval);
        interval.tick().await; // Skip immediate first tick

        loop {
            interval.tick().await;
            debug!("Broadcasting heartbeat PING");
            let _ = tx_heartbeat.send("PING".to_string());
            // Dead connections will be automatically detected when write fails in broadcast tasks
        }
    });

    loop {
        let (socket, addr) = listener.accept().await?;
        info!("New client connected: {}", addr);

        let tx = tx.clone();
        let users = Arc::clone(&active_users);

        tokio::spawn(async move {
            trace!("Starting client handler task for {}", addr);
            if let Err(e) = handle_client(socket, tx, users).await {
                error!("Client error for {}: {:?}", addr, e);
            }
            trace!("Client handler task ended for {}", addr);
        });
    }
}

/// Handles a single client connection through its entire lifecycle.
///
/// This function orchestrates the four main phases of client handling:
/// 1. User registration and initial setup
/// 2. Starting the message broadcast task
/// 3. Processing incoming messages from the client
/// 4. Cleanup when the client disconnects
///
/// # Arguments
///
/// * `socket` - The TCP stream for this client connection
/// * `tx` - Broadcast sender for distributing messages to all clients
/// * `active_users` - Shared set of currently connected usernames
///
/// # Returns
///
/// `io::Result<()>` - Returns `Ok(())` on successful completion,
/// or an error if I/O operations fail during registration.
///
/// # Error Handling
///
/// Errors during message handling or cleanup are logged but don't propagate,
/// ensuring one client's issues don't affect others.
async fn handle_client(
    socket: TcpStream,
    tx: broadcast::Sender<String>,
    active_users: Arc<Mutex<HashSet<String>>>,
) -> io::Result<()> {
    let (reader, writer) = socket.into_split();
    let writer = Arc::new(Mutex::new(writer));
    let mut reader = BufReader::new(reader);

    let username = register_user(&mut reader, &writer, &active_users, &tx).await?;

    let task_handle = start_broadcast_task(&username, &writer, &tx, &active_users).await;

    handle_client_messages(&mut reader, &username, &tx).await;

    cleanup_client(&username, task_handle, &active_users, &tx).await;

    Ok(())
}

/// Registers a new user and performs initial client setup.
///
/// This function:
/// 1. Reads the username from the client
/// 2. Adds the user to the active users list
/// 3. Sends the current user list to the new client (excluding themselves)
/// 4. Broadcasts a `USER_JOINED` notification to all other clients
///
/// # Arguments
///
/// * `reader` - Buffered reader for the client's incoming data
/// * `writer` - Shared writer for sending data to the client
/// * `active_users` - Shared set of currently connected usernames
/// * `tx` - Broadcast sender for notifications
///
/// # Returns
///
/// `io::Result<String>` - Returns the registered username on success,
/// or an I/O error if reading the username or sending the user list fails.
///
/// # Protocol Details
///
/// Expects the username as the first line from the client.
/// Sends `USERS:user1,user2,...` back to the client with current users.
async fn register_user(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: &Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    active_users: &Arc<Mutex<HashSet<String>>>,
    tx: &broadcast::Sender<String>,
) -> io::Result<String> {
    let mut line = String::new();

    trace!("Waiting for username from client");
    reader.read_line(&mut line).await?;
    let username = line.trim().to_string();
    debug!("User {} is joining the chat", username);

    {
        let mut users = active_users.lock().await;
        users.insert(username.clone());
        debug!("Added user {} to active users list", username);
    }

    {
        let users = active_users.lock().await;
        let mut w = writer.lock().await;

        let user_list = users
            .iter()
            .filter(|u| *u != &username)
            .cloned()
            .collect::<Vec<String>>()
            .join(",");

        w.write_all(format!("USERS:{}\n", user_list).as_bytes())
            .await?;
        debug!("Sent user list to {}: {}", username, user_list);
    }

    trace!(
        "Broadcasting USER_JOINED notification for user {}",
        username
    );
    if tx.send(format!("USER_JOINED:{}", username)).is_err() {
        debug!("No receivers for USER_JOINED notification for {}", username);
    }

    info!("User {} successfully joined the chat", username);
    Ok(username)
}

/// Starts a background task to broadcast messages to a specific client.
///
/// This function creates a long-running task that:
/// 1. Subscribes to the broadcast channel
/// 2. Forwards all messages to the client
/// 3. Detects dead connections through write failures
/// 4. Automatically cleans up and notifies other clients when connection dies
///
/// # Arguments
///
/// * `username` - The username of the client for this broadcast task
/// * `writer` - Shared writer for sending data to the client
/// * `tx` - Broadcast sender for receiving messages to forward
/// * `active_users` - Shared set for removing user on connection failure
///
/// # Returns
///
/// `tokio::task::JoinHandle<()>` - Handle to the spawned broadcast task,
/// used for cancellation when the client disconnects normally.
///
/// # Connection Detection
///
/// Uses TCP write failures to detect dead connections. When any write operation
/// (message, newline, or flush) fails, the connection is considered dead and
/// the task automatically cleans up.
async fn start_broadcast_task(
    username: &str,
    writer: &Arc<Mutex<tokio::net::tcp::OwnedWriteHalf>>,
    tx: &broadcast::Sender<String>,
    active_users: &Arc<Mutex<HashSet<String>>>,
) -> tokio::task::JoinHandle<()> {
    let username_clone = username.to_string();
    let writer_clone = Arc::clone(writer);
    let mut rx_clone = tx.subscribe();
    let active_users_clone = Arc::clone(active_users);
    let tx_for_notification = tx.clone();

    tokio::spawn(async move {
        trace!("Broadcast task started for user {}", username_clone);
        loop {
            match rx_clone.recv().await {
                Ok(msg) => {
                    // Only log non-PING messages to reduce noise
                    if msg.trim() != "PING" {
                        trace!(
                            "Broadcast task for {} received message: {}",
                            username_clone,
                            msg.trim()
                        );
                    }
                    let mut w = writer_clone.lock().await;

                    // TCP-based connection detection: if write fails, connection is dead
                    if w.write_all(msg.as_bytes()).await.is_err()
                        || w.write_all(b"\n").await.is_err()
                        || w.flush().await.is_err()
                    {
                        debug!(
                            "Failed to send message to user {}, connection dead",
                            username_clone
                        );

                        // Remove user from active list
                        {
                            let mut users = active_users_clone.lock().await;
                            users.remove(&username_clone);
                            debug!("Removed disconnected user: {}", username_clone);
                        }

                        // Notify other clients
                        let _ = tx_for_notification.send(format!("USER_LEFT:{}", username_clone));
                        trace!(
                            "Broadcast task ending for {} due to write failure",
                            username_clone
                        );
                        break;
                    }

                    // Only log successful sends for non-PING messages
                    if msg.trim() != "PING" {
                        trace!("Successfully sent message to user {}", username_clone);
                    }
                }
                Err(_) => {
                    trace!("Broadcast channel closed for user {}", username_clone);
                    break;
                }
            }
        }
        debug!("Broadcast task ended for user {}", username_clone);
    })
}

/// Handles incoming chat messages from a client.
///
/// This function runs in a loop, reading messages line by line from the client
/// and broadcasting them to all connected clients via the broadcast channel.
///
/// # Arguments
///
/// * `reader` - Buffered reader for the client's incoming data
/// * `username` - The username of this client (for message formatting)
/// * `tx` - Broadcast sender for distributing messages
///
/// # Behavior
///
/// - Reads messages line by line until EOF or read error
/// - Ignores empty messages
/// - Formats messages as `"username: message"` before broadcasting
/// - Automatically exits the loop when the client disconnects
///
/// # Message Format
///
/// All chat messages are broadcasted in the format: `"{username}: {message}"`
async fn handle_client_messages(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    username: &str,
    tx: &broadcast::Sender<String>,
) {
    let mut line = String::new();

    trace!("Starting message reading loop for user {}", username);
    // Read messages from client
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => break, // EOF
            Ok(_) => {}
            Err(_) => break, // Read error
        }

        let msg = line.trim();
        if msg.is_empty() {
            continue;
        }

        debug!("Broadcasting message from {}: {}", username, msg);

        // Regular chat message - broadcast it
        let _ = tx.send(format!("{}: {}", username, msg));
    }
}

/// Performs cleanup when a client disconnects.
///
/// This function handles the orderly shutdown of client resources:
/// 1. Cancels the broadcast task for this client
/// 2. Removes the user from the active users list
/// 3. Notifies all other clients that this user has left
///
/// # Arguments
///
/// * `username` - The username of the disconnecting client
/// * `task_handle` - Handle to the broadcast task to be cancelled
/// * `active_users` - Shared set to remove the user from
/// * `tx` - Broadcast sender for sending `USER_LEFT` notification
///
/// # Notifications
///
/// Sends a `USER_LEFT:{username}` message to all remaining clients
/// to update their user lists and UI.
async fn cleanup_client(
    username: &str,
    task_handle: tokio::task::JoinHandle<()>,
    active_users: &Arc<Mutex<HashSet<String>>>,
    tx: &broadcast::Sender<String>,
) {
    info!("User {} disconnected", username);

    // Cancel the broadcast task for this user
    task_handle.abort();

    // Remove user from active users list when they disconnect
    {
        let mut users = active_users.lock().await;
        users.remove(username);
    }

    // Notify other clients that this user left
    if tx.send(format!("USER_LEFT:{}", username)).is_err() {
        debug!("No receivers for USER_LEFT notification for {}", username);
    }

    trace!("Cleaned up broadcast task and removed user {}", username);
}
