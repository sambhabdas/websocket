#!/usr/bin/env python3
"""
End-to-end two-node WebSocket test (stdlib only).

Expects websocket_server.py already listening on 127.0.0.1:8080.
"""

from __future__ import annotations

import base64
import json
import os
import socket
import struct
import sys
from typing import Any, Dict, Optional


def connect_websocket(host: str, port: int, path: str = "/") -> socket.socket:
    sock = socket.create_connection((host, port), timeout=5)
    sock.settimeout(3.0)
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    headers = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n\r\n"
    )
    sock.sendall(headers.encode("ascii"))
    response = b""
    while b"\r\n\r\n" not in response:
        chunk = sock.recv(4096)
        if not chunk:
            break
        response += chunk
    if b"101 Switching Protocols" not in response:
        raise RuntimeError(f"Handshake failed: {response[:200]!r}")
    return sock


def encode_client_frame(payload: bytes) -> bytes:
    ln = len(payload)
    mask = os.urandom(4)
    header = bytes([0x81])
    if ln <= 125:
        header += bytes([0x80 | ln])
    elif ln <= 65535:
        header += bytes([0x80 | 126]) + struct.pack("!H", ln)
    else:
        header += bytes([0x80 | 127]) + struct.pack("!II", 0, ln)
    masked = bytes(payload[i] ^ mask[i % 4] for i in range(ln))
    return header + mask + masked


def decode_server_frame(sock: socket.socket) -> Optional[str]:
    header = sock.recv(2)
    if len(header) < 2:
        return None
    b1, b2 = header[0], header[1]
    opcode = b1 & 0x0F
    ln = b2 & 0x7F
    if ln == 126:
        ext = sock.recv(2)
        if len(ext) < 2:
            return None
        ln = struct.unpack("!H", ext)[0]
    elif ln == 127:
        ext = sock.recv(8)
        if len(ext) < 8:
            return None
        hi, lo = struct.unpack("!II", ext)
        ln = (hi << 32) + lo

    if (b2 & 0x80) == 0x80:
        mask = sock.recv(4)
        if len(mask) < 4:
            return None

    payload = b""
    while len(payload) < ln:
        chunk = sock.recv(ln - len(payload))
        if not chunk:
            break
        payload += chunk

    if opcode == 0x8:
        return None
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError:
        return None


def send_json(sock: socket.socket, payload: Dict[str, Any]) -> None:
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    sock.sendall(encode_client_frame(raw))


def recv_json(sock: socket.socket) -> Optional[Dict[str, Any]]:
    msg = decode_server_frame(sock)
    if msg is None:
        return None
    try:
        j = json.loads(msg)
    except json.JSONDecodeError:
        return None
    return j if isinstance(j, dict) else None


def main() -> int:
    print("=== WebSocket Two-Node Test ===\n")
    try:
        a = connect_websocket("127.0.0.1", 8080)
        b = connect_websocket("127.0.0.1", 8080)
        print("1) Two clients connected to server: PASS")

        recv_json(a)
        recv_json(b)

        send_json(a, {"type": "join", "node": "node-a", "peer": "node-b"})
        send_json(b, {"type": "join", "node": "node-b", "peer": "node-a"})

        join_a = recv_json(a)
        join_b = recv_json(b)
        if (join_a or {}).get("type") != "joined" or (join_b or {}).get("type") != "joined":
            raise RuntimeError("Join step failed.")
        print("2) Both nodes joined successfully: PASS")

        payload = "hello-from-node-a"
        send_json(
            a,
            {"type": "message", "to": "node-b", "payload": payload},
        )

        received_b = recv_json(b)
        delivery_ack = recv_json(a)

        ok = (
            (received_b or {}).get("type") == "message"
            and (received_b or {}).get("from") == "node-a"
            and (received_b or {}).get("payload") == payload
            and (delivery_ack or {}).get("type") == "delivered"
        )
        if not ok:
            raise RuntimeError("Message delivery verification failed.")

        print("3) Message relayed node-a -> node-b: PASS")
        print("\nSUCCESS: WebSocket server works for two nodes.")

        a.close()
        b.close()
        return 0
    except Exception as e:
        print(f"FAILED: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
