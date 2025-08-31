# Contributing to Chat App

## Setup

```bash
git clone <repository-url>
cd chat_app
cargo make verify
```

## Development

```bash
cargo make watch     # Auto-rebuild on changes
cargo make dev-check # Quick validation  
cargo make verify    # Full checks before commit
```

## Testing

The project includes comprehensive test coverage across multiple test types:

- **Unit tests**: Core functionality testing for both client and server components
- **Integration tests**: End-to-end testing of client-server communication
- **Functional tests**: Direct testing of server functions and edge cases

Current coverage: **74.74%** (219/293 lines covered) across 44 tests.

### Test Organization

```bash
# Run all tests
cargo test

# Run specific test suites
cargo test client_tests     # Client component tests
cargo test server_tests     # Server library tests  
cargo test functional_tests # Server function tests
cargo test integration_tests # End-to-end tests

# Coverage reporting
cargo make cov-fast         # Fast coverage report
cargo tarpaulin --out Html  # Detailed HTML report
```

The test suite covers user registration, message broadcasting, connection handling, error conditions, and concurrent scenarios.

## Code Style

- Use Rust 2024 edition features
- Async/await for all I/O operations
- Comprehensive error handling
- Clear documentation for public APIs

## Submitting Changes

1. Run `cargo make verify`
2. Ensure all tests pass
3. Create clear commit messages
4. Submit pull request

See project structure and tests for examples of expected quality.
