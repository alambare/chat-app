# Async Chat Application

A real-time chat application built with Rust and Tokio, featuring automatic reconnection and message persistence.

## Features

- **Real-time messaging** between multiple clients
- **Automatic reconnection** when connection is lost
- **Message persistence** - messages are queued and sent after reconnection
- **User notifications** when people join/leave the chat
- **Configurable** via environment variables

## Quick Start

### Run the Server
```bash
cargo run --bin server
```

### Run a Client
```bash
cargo run --bin client
```

That's it! Start multiple clients in different terminals to chat.

## Configuration

### Server
| Variable | Default | Description |
|----------|---------|-------------|
| `CHAT_BIND_ADDRESS` | `0.0.0.0:8080` | Server address and port |
| `RUST_LOG` | `info` | Log level |

### Client
| Variable | Default | Description |
|----------|---------|-------------|
| `CHAT_SERVER_HOST` | `127.0.0.1` | Server hostname |
| `CHAT_SERVER_PORT` | `8080` | Server port |

### Examples
```bash
# Server on custom port
CHAT_BIND_ADDRESS="0.0.0.0:9000" cargo run --bin server

# Client connecting to remote server
CHAT_SERVER_HOST="example.com" CHAT_SERVER_PORT="9000" cargo run --bin client
```

## Development

### Quick Commands
```bash
# Run all quality checks (format, lint, test, docs)
cargo make verify

# Before committing
cargo make pre-commit

# Run tests
cargo test

# Build everything
cargo build
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, code quality standards, and submission guidelines.

## License

MIT License - see [LICENSE](LICENSE) for details.
