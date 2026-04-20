@echo off
echo ====================================
echo Starting WebSocket Relay Server (Rust)
echo ====================================
echo.

where cargo >nul 2>&1
if %errorlevel% neq 0 (
    echo ERROR: Rust toolchain ^(cargo^) is not installed or not in PATH
    echo Install from https://rustup.rs/ and ensure cargo is on PATH
    pause
    exit /b 1
)

cd /d "%~dp0"
echo Starting WebSocket server on port 8080...
echo.
echo Server will be accessible at: ws://localhost:8080
echo Press Ctrl+C to stop the server
echo.

cargo run --release

echo.
echo WebSocket server stopped.
pause
