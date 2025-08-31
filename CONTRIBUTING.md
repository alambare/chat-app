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

## Quality Standards

- **Zero clippy warnings** (`-D warnings`)
- **All tests pass** (43 tests, 64%+ coverage)
- **Proper formatting** (`cargo fmt`)
- **Security audit** passes

## Testing

```bash
cargo test              # All tests
cargo make cov-fast     # Coverage report
cargo test client_tests # Client tests only
cargo test server_tests # Server tests only
```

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
