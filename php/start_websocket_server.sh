#!/bin/bash

echo "==================================="
echo "Starting WebSocket Relay Server"
echo "==================================="
echo ""

# Check if PHP is available
if ! command -v php &> /dev/null; then
    echo "ERROR: PHP is not installed or not in PATH"
    echo "Please install PHP and add it to your system PATH"
    exit 1
fi

echo "Starting WebSocket server on port 8080..."
echo ""
echo "Server will be accessible at: ws://localhost:8080"
echo "Press Ctrl+C to stop the server"
echo ""

cd "$(dirname "$0")"

# Start the WebSocket server
php websocket_server.php

echo ""
echo "WebSocket server stopped."
