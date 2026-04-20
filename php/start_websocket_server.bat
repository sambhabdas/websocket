@echo off
echo ====================================
echo Starting WebSocket Relay Server
echo ====================================
echo.

REM Check if PHP is available
php --version >nul 2>&1
if %errorlevel% neq 0 (
    echo ERROR: PHP is not installed or not in PATH
    echo Please install PHP and add it to your system PATH
    pause
    exit /b 1
)

echo Starting WebSocket server on port 8080...
echo.
echo Server will be accessible at: ws://localhost:8080
echo Press Ctrl+C to stop the server
echo.

cd /d "%~dp0"

REM Start the WebSocket server
php websocket_server.php

echo.
echo WebSocket server stopped.
pause
