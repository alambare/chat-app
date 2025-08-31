//! # Chat Server Main Binary
//!
//! Copyright (c) 2025 Aubin Lambaré
//! Licensed under the MIT License
//!
//! Main entry point for the chat server application.
//! The actual server logic is implemented in the library module.

use log::{debug, error, info};
use server::{config::ServerConfig, handle_client};
use std::collections::HashSet;
use std::io;
use std::sync::Arc;
use tokio::net::TcpListener;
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
            log::trace!("Starting client handler task for {}", addr);
            if let Err(e) = handle_client(socket, tx, users).await {
                error!("Client error for {}: {:?}", addr, e);
            }
            log::trace!("Client handler task ended for {}", addr);
        });
    }
}
