#!/bin/bash
# GlobalPing Startup Script
echo "╔════════════════════════════════════════╗"
echo "║        GlobalPing v1.0 Starting        ║"
echo "╚════════════════════════════════════════╝"

# Start Redis
echo "[1/3] Starting Redis..."
redis-server --daemonize yes --loglevel warning
sleep 1
redis-cli ping > /dev/null 2>&1 && echo "      Redis: ✓ Running" || echo "      Redis: ✗ Failed"

# Install Python deps
echo "[2/3] Installing dependencies..."
pip install fastapi uvicorn python-socketio aiohttp redis dnspython --break-system-packages -q

# Start backend
echo "[3/3] Starting GlobalPing backend on port 8765..."
echo ""
echo "  Open in browser: http://localhost:8765"
echo ""
cd "$(dirname "$0")"
python3 -c "
import uvicorn
from backend import socket_app
uvicorn.run(socket_app, host='0.0.0.0', port=8765, log_level='warning')
"
