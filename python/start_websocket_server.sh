#!/bin/bash

echo "==================================="
echo "Starting WebSocket Relay Server (Python)"
echo "==================================="
echo ""

if ! command -v python3 &> /dev/null; then
    echo "ERROR: python3 is not installed or not in PATH"
    exit 1
fi

cd "$(dirname "$0")"

echo "Starting WebSocket server on port 8080..."
echo ""
echo "Server will be accessible at: ws://localhost:8080"
echo "Press Ctrl+C to stop the server"
echo ""

python3 websocket_server.py

echo ""
echo "WebSocket server stopped."
