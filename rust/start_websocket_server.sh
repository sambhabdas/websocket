#!/bin/bash

echo "==================================="
echo "Starting WebSocket Relay Server (Rust)"
echo "==================================="
echo ""

if ! command -v cargo &> /dev/null; then
    echo "ERROR: cargo is not installed or not in PATH"
    echo "Install from https://rustup.rs/"
    exit 1
fi

cd "$(dirname "$0")"

echo "Starting WebSocket server on port 8080..."
echo ""
echo "Server will be accessible at: ws://localhost:8080"
echo "Press Ctrl+C to stop the server"
echo ""

cargo run --release

echo ""
echo "WebSocket server stopped."
