#!/usr/bin/env bash
set -euo pipefail

# Cross-compile setu-agent for Linux (runs inside Docker containers).
# On macOS dev machines, this requires the musl target or cross-compilation.
# In CI, build natively on Linux.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(dirname "$SCRIPT_DIR")"
OUT_DIR="${ROOT_DIR}/target/agent"

mkdir -p "$OUT_DIR"

TARGET="${1:-native}"

case "$TARGET" in
  native)
    echo "Building setu-agent (native)..."
    cargo build --release -p setu-agent
    cp "${ROOT_DIR}/target/release/setu-agent" "$OUT_DIR/"
    ;;
  linux-musl)
    echo "Building setu-agent for x86_64-unknown-linux-musl..."
    # Requires: rustup target add x86_64-unknown-linux-musl
    cargo build --release -p setu-agent --target x86_64-unknown-linux-musl
    cp "${ROOT_DIR}/target/x86_64-unknown-linux-musl/release/setu-agent" "$OUT_DIR/"
    ;;
  linux-gnu)
    echo "Building setu-agent for x86_64-unknown-linux-gnu..."
    cargo build --release -p setu-agent --target x86_64-unknown-linux-gnu
    cp "${ROOT_DIR}/target/x86_64-unknown-linux-gnu/release/setu-agent" "$OUT_DIR/"
    ;;
  *)
    echo "Usage: $0 [native|linux-musl|linux-gnu]"
    exit 1
    ;;
esac

echo "Agent binary: $OUT_DIR/setu-agent"
ls -lh "$OUT_DIR/setu-agent"
