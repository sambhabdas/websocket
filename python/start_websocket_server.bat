@echo off
echo ====================================
echo Starting WebSocket Relay Server (Python)
echo ====================================
echo.

python --version >nul 2>&1
if %errorlevel% neq 0 (
    echo ERROR: Python is not installed or not in PATH
    echo Please install Python 3.10+ and add it to your system PATH
    pause
    exit /b 1
)

cd /d "%~dp0"
echo Starting WebSocket server on port 8080...
echo.
echo Server will be accessible at: ws://localhost:8080
echo Press Ctrl+C to stop the server
echo.

python websocket_server.py

echo.
echo WebSocket server stopped.
pause
