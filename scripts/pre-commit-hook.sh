#!/bin/bash
# Pre-commit hook to run code quality checks
# Copy this to .git/hooks/pre-commit and make it executable

echo "🔍 Running pre-commit checks..."

# Run cargo make pre-commit task
cargo make pre-commit

# Check exit code
if [ $? -ne 0 ]; then
    echo "❌ Pre-commit checks failed. Please fix the issues before committing."
    exit 1
fi

echo "✅ Pre-commit checks passed!"
exit 0
