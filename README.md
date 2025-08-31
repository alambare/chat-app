# Async Chat Application

A real-time chat application built with Rust and Tokio, featuring automatic reconnection and message persistence.

## Quick Start

```bash
# Terminal 1: Start server
cargo run --bin server

# Terminal 2: Start client
cargo run --bin client
```

## Configuration

Set environment variables to customize:

| Variable | Default | Description |
|----------|---------|-------------|
| `CHAT_BIND_ADDRESS` | `0.0.0.0:8080` | Server address |
| `CHAT_SERVER_HOST` | `127.0.0.1` | Client server host |
| `CHAT_SERVER_PORT` | `8080` | Client server port |

## Development

```bash
cargo make verify    # Format, lint, test, docs
cargo make pre-commit # Quick checks
cargo test           # Run tests
cargo make cov-fast  # Generate coverage report
```

Current test coverage: **74.74%** (219/293 lines covered) across 44 tests.

## License

MIT License - see [LICENSE](LICENSE) for details.
