# Contributing to Chat App

Thank you for your interest in contributing to the Chat App! This document provides guidelines and information for contributors.

## Table of Contents

- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [Development Workflow](#development-workflow)
- [Code Quality](#code-quality)
- [Testing](#testing)
- [Submitting Changes](#submitting-changes)
- [Project Structure](#project-structure)
- [Best Practices](#best-practices)

## Getting Started

### Prerequisites

- **Rust**: Install the latest stable version from [rustup.rs](https://rustup.rs/)
- **Git**: For version control
- **cargo-make**: For task automation (installed automatically on first use)

### Quick Setup

1. **Clone the repository:**
   ```bash
   git clone <repository-url>
   cd chat_app
   ```

2. **Install development tools:**
   ```bash
   cargo make install-tools
   ```

3. **Run initial verification:**
   ```bash
   cargo make verify
   ```

4. **Set up git hooks (optional but recommended):**
   ```bash
   cp scripts/pre-commit-hook.sh .git/hooks/pre-commit
   chmod +x .git/hooks/pre-commit
   ```

## Development Setup

### VS Code (Recommended)

The project includes VS Code configuration with predefined tasks:

1. **Install recommended extensions** (VS Code will prompt you)
2. **Use built-in tasks:**
   - `Ctrl+Shift+P` → "Tasks: Run Build Task" for full verification
   - `Ctrl+Shift+P` → "Tasks: Run Task" → Select specific tasks

### Command Line

All development tasks are managed through `cargo-make`:

```bash
# Show all available tasks
cargo make --list-all-steps

# Essential tasks
cargo make verify        # Format, lint, test, and generate docs
cargo make pre-commit    # Quick pre-commit checks
cargo make quick-check   # Fast check during development
```

## Development Workflow

### 1. Daily Development

```bash
# Make your changes...

# Quick check while coding
cargo make quick-check

# Full verification before committing
cargo make pre-commit
```

### 2. Running the Application

```bash
# Terminal 1: Start the server
cargo make run-server

# Terminal 2: Start a client
cargo make run-client
```

### 3. Testing Changes

```bash
# Run all tests
cargo make test

# Run tests in watch mode (requires cargo-watch)
cargo make watch-test

# Check code without building
cargo make check
```

## Code Quality

### Automated Checks

The project enforces code quality through:

- **rustfmt**: Code formatting
- **clippy**: Linting and best practices
- **tests**: Comprehensive test suite
- **documentation**: Generated and validated docs

### Running Quality Checks

```bash
# Format code
cargo make format

# Run linter
cargo make lint

# Generate documentation
cargo make doc

# All quality checks at once
cargo make verify
```

### Pre-commit Hooks

If you installed the git hooks, quality checks run automatically before each commit. If checks fail:

1. Fix the reported issues
2. Re-run `cargo make pre-commit` to verify
3. Commit again

## Testing

### Test Organization

- **Unit tests**: In-file tests using `#[cfg(test)]`
- **Integration tests**: Separate files (e.g., `client_tests.rs`, `server_tests.rs`)
- **Config tests**: Dedicated configuration testing

### Writing Tests

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_example() {
        // Test implementation
        assert_eq!(2 + 2, 4);
    }

    #[tokio::test]  // For async tests
    async fn test_async_example() {
        // Async test implementation
    }
}
```

### Test Guidelines

- **Write tests for new features**
- **Update tests when changing behavior**
- **Use descriptive test names**
- **Test both success and error cases**
- **Keep tests focused and independent**

## Submitting Changes

### Before Submitting

1. **Run full verification:**
   ```bash
   cargo make verify
   ```

2. **Ensure tests pass:**
   ```bash
   cargo test
   ```

3. **Check documentation builds:**
   ```bash
   cargo doc --no-deps
   ```

### Pull Request Process

1. **Create a feature branch:**
   ```bash
   git checkout -b feature/your-feature-name
   ```

2. **Make your changes with clear, focused commits**

3. **Push your branch and create a pull request**

4. **Respond to code review feedback**

### Commit Message Guidelines

- Use clear, descriptive commit messages
- Start with a verb in imperative mood
- Keep the first line under 50 characters
- Add detailed explanation if needed

Examples:
```
Add reconnection logic to client

Implement automatic reconnection with exponential backoff
when the server connection is lost. Includes message
queuing during disconnection periods.
```

## Project Structure

```
chat_app/
├── Cargo.toml              # Workspace configuration
├── README.md               # Project documentation
├── CONTRIBUTING.md         # This file
├── Makefile.toml           # Task automation
├── rustfmt.toml           # Code formatting config
├── clippy.toml            # Linting configuration
├── scripts/               # Development scripts
│   └── pre-commit-hook.sh # Git pre-commit hook
├── .vscode/               # VS Code configuration
│   └── tasks.json         # Editor tasks
├── .github/               # GitHub workflows
│   └── workflows/
│       └── ci.yml         # Continuous integration
├── server/                # Chat server
│   ├── Cargo.toml         # Server dependencies
│   └── src/
│       ├── main.rs        # Server entry point
│       ├── config.rs      # Server configuration
│       └── server_tests.rs # Server tests
└── client/                # Chat client
    ├── Cargo.toml         # Client dependencies
    └── src/
        ├── main.rs        # Client entry point
        ├── config.rs      # Client configuration
        └── client_tests.rs # Client tests
```

## Best Practices

### Code Style

- **Follow Rust conventions**: Use `rustfmt` and `clippy`
- **Write clear documentation**: Use `///` for public APIs
- **Handle errors properly**: Use `Result` types, avoid `unwrap()` in production code
- **Use meaningful names**: Variables, functions, and types should be self-documenting

### Architecture

- **Separate concerns**: Keep configuration, networking, and business logic separate
- **Async best practices**: Use `tokio::select!` for concurrent operations
- **Error handling**: Graceful degradation and recovery
- **Resource management**: Proper cleanup of connections and tasks

### Performance

- **Avoid blocking operations**: Use async alternatives
- **Efficient data structures**: Choose appropriate collections
- **Memory management**: Minimize allocations in hot paths
- **Connection handling**: Implement proper timeouts and cleanup

### Security

- **Input validation**: Validate all user input
- **Resource limits**: Prevent resource exhaustion
- **Error information**: Don't leak sensitive information in errors

## Contributor License Agreement

By contributing to this project, you agree that:

1. **Your contributions will be licensed under the MIT License**
2. **You have the right to contribute the code** (it's your original work or you have permission)
3. **You retain copyright to your contributions** while granting the project the right to use them
4. **You understand this is an open source project** and your contributions will be publicly available

See the [LICENSE](LICENSE) file for full license details.

## Getting Help

- **Check existing issues** before creating new ones
- **Read the documentation** in the code and README
- **Run the examples** to understand expected behavior
- **Ask questions** in issues or discussions

## Development Tools

### Recommended Cargo Tools

```bash
# Install useful development tools
cargo install cargo-watch    # Watch for file changes
cargo install cargo-audit    # Security audit
cargo install cargo-outdated # Check for outdated dependencies
```

### IDE Extensions (VS Code)

- **rust-analyzer**: Rust language support
- **CodeLLDB**: Debugging support
- **Better TOML**: TOML file support
- **GitLens**: Enhanced git capabilities

---

Thank you for contributing to the Chat App! Your efforts help make this project better for everyone.
