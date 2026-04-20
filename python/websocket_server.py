#!/usr/bin/env python3
"""
Self-contained WebSocket relay server (stdlib only).

Protocol (same as php/websocket_server.php):
- {"type":"join","node":"node-a","peer":"node-b"}  # peer ignored
- {"type":"message","to":"node-b","payload":"hello"}
- {"type":"ping"}
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import os
import re
import struct
import time
from typing import Any, Dict, List, Optional, Tuple

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def decode_frames(buf: bytes) -> Tuple[List[str], bytes]:
    """Parse complete text frames; return (payloads, remainder)."""
    messages: List[str] = []
    offset = 0
    length = len(buf)

    while offset + 2 <= length:
        b1 = buf[offset]
        b2 = buf[offset + 1]
        masked = (b2 & 0x80) == 0x80
        payload_len = b2 & 0x7F
        header_len = 2

        if payload_len == 126:
            if offset + 4 > length:
                break
            payload_len = struct.unpack("!H", buf[offset + 2 : offset + 4])[0]
            header_len = 4
        elif payload_len == 127:
            if offset + 10 > length:
                break
            hi, lo = struct.unpack("!II", buf[offset + 2 : offset + 10])
            payload_len = (hi << 32) + lo
            header_len = 10

        mask_len = 4 if masked else 0
        frame_len = header_len + mask_len + payload_len
        if offset + frame_len > length:
            break

        payload_offset = offset + header_len + mask_len
        payload = buf[payload_offset : payload_offset + payload_len]

        if masked:
            mask = buf[offset + header_len : offset + header_len + 4]
            payload = bytes(payload[i] ^ mask[i % 4] for i in range(len(payload)))

        opcode = b1 & 0x0F
        if opcode == 0x8:
            break
        if opcode == 0x1:
            try:
                messages.append(payload.decode("utf-8"))
            except UnicodeDecodeError:
                pass

        offset += frame_len

    return messages, buf[offset:]


def encode_server_frame(payload: bytes) -> bytes:
    header = bytes([0x81])
    ln = len(payload)
    if ln <= 125:
        header += bytes([ln])
    elif ln <= 65535:
        header += bytes([126]) + struct.pack("!H", ln)
    else:
        header += bytes([127]) + struct.pack("!II", 0, ln)
    return header + payload


class WebSocketRelayServer:
    def __init__(self, host: str = "0.0.0.0", port: int = 8080) -> None:
        self.host = host
        self.port = port
        self.log_file = os.path.join(os.path.dirname(os.path.abspath(__file__)), "websocket_server.log")
        self._next_id = 1
        self.writers: Dict[int, asyncio.StreamWriter] = {}
        self.handshaken: Dict[int, bool] = {}
        self.ws_buffers: Dict[int, bytes] = {}
        self.handshake_buffers: Dict[int, bytes] = {}
        self.node_by_conn: Dict[int, str] = {}
        self.conn_by_node: Dict[str, int] = {}
        self._lock = asyncio.Lock()

    def log(self, message: str) -> None:
        line = f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {message}\n"
        print(line, end="")
        try:
            with open(self.log_file, "a", encoding="utf-8") as f:
                f.write(line)
        except OSError:
            pass

    async def run(self) -> None:
        server = await asyncio.start_server(self._handle_client, self.host, self.port)
        addrs = ", ".join(str(s.getsockname()) for s in server.sockets or [])
        self.log(f"Server started on ws://{self.host}:{self.port} (sockets: {addrs})")
        async with server:
            await server.serve_forever()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        conn_id = self._next_id
        self._next_id += 1
        self.writers[conn_id] = writer
        self.handshaken[conn_id] = False
        self.ws_buffers[conn_id] = b""
        self.handshake_buffers[conn_id] = b""
        self.log(f"Client connected: #{conn_id}")

        try:
            while True:
                data = await reader.read(8192)
                if not data:
                    break

                if not self.handshaken[conn_id]:
                    ok = await self._perform_handshake(conn_id, data, writer)
                    if not ok:
                        break
                    continue

                self.ws_buffers[conn_id] += data
                msgs, rest = decode_frames(self.ws_buffers[conn_id])
                self.ws_buffers[conn_id] = rest
                for msg in msgs:
                    await self._handle_message(conn_id, msg)
        finally:
            await self._disconnect(conn_id, "client disconnected")

    async def _perform_handshake(
        self, conn_id: int, data: bytes, writer: asyncio.StreamWriter
    ) -> bool:
        self.handshake_buffers[conn_id] += data
        if b"\r\n\r\n" not in self.handshake_buffers[conn_id]:
            return True

        raw = self.handshake_buffers[conn_id].decode("latin-1", errors="replace")
        m = re.search(r"Sec-WebSocket-Key:\s*(.+)\r\n", raw, re.IGNORECASE)
        if not m:
            self.log(f"invalid handshake #{conn_id}")
            return False

        client_key = m.group(1).strip()
        accept = base64.b64encode(
            hashlib.sha1((client_key + GUID).encode("ascii")).digest()
        ).decode("ascii")

        response = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        writer.write(response.encode("latin-1"))
        await writer.drain()

        self.handshaken[conn_id] = True
        self.handshake_buffers[conn_id] = b""
        self.log(f"Handshake complete: #{conn_id}")
        await self._send_json(conn_id, {"type": "connected", "socketId": conn_id})
        return True

    async def _handle_message(self, conn_id: int, message: str) -> None:
        try:
            decoded = json.loads(message)
        except json.JSONDecodeError:
            await self._send_json(conn_id, {"type": "error", "message": "Invalid JSON message"})
            return

        if not isinstance(decoded, dict) or "type" not in decoded:
            await self._send_json(conn_id, {"type": "error", "message": "Invalid JSON message"})
            return

        t = str(decoded["type"])

        if t == "join":
            node = str(decoded.get("node") or "")
            if not node:
                await self._send_json(conn_id, {"type": "error", "message": "Missing node"})
                return
            await self._register_node(conn_id, node)
            await self._send_json(conn_id, {"type": "joined", "node": node})
            return

        if t == "message":
            from_node = self.node_by_conn.get(conn_id, "")
            to_node = str(decoded.get("to") or "")
            payload = decoded.get("payload")

            if not from_node:
                await self._send_json(conn_id, {"type": "error", "message": "Join first"})
                return

            if not to_node or to_node not in self.conn_by_node:
                await self._send_json(
                    conn_id, {"type": "error", "message": "Target node not connected"}
                )
                return

            target_id = self.conn_by_node[to_node]
            ts = int(time.time())
            await self._send_json(
                target_id,
                {
                    "type": "message",
                    "from": from_node,
                    "payload": payload,
                    "timestamp": ts,
                },
            )
            await self._send_json(
                conn_id, {"type": "delivered", "to": to_node, "timestamp": ts}
            )
            return

        if t == "ping":
            await self._send_json(conn_id, {"type": "pong", "timestamp": int(time.time())})
            return

        await self._send_json(conn_id, {"type": "error", "message": "Unknown message type"})

    async def _register_node(self, conn_id: int, node: str) -> None:
        old_to_close: Optional[int] = None
        async with self._lock:
            if node in self.conn_by_node:
                old = self.conn_by_node[node]
                if old != conn_id:
                    old_to_close = old
                    del self.conn_by_node[node]
                    self.node_by_conn.pop(old, None)

            if conn_id in self.node_by_conn:
                prev = self.node_by_conn[conn_id]
                self.conn_by_node.pop(prev, None)

            self.node_by_conn[conn_id] = node
            self.conn_by_node[node] = conn_id

        if old_to_close is not None:
            await self._disconnect(old_to_close, f"duplicate node reconnected: {node}")
        self.log(f"Node registered: {node} on #{conn_id}")

    async def _send_json(self, conn_id: int, payload: Dict[str, Any]) -> None:
        writer = self.writers.get(conn_id)
        if not writer:
            return
        raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        frame = encode_server_frame(raw.encode("utf-8"))
        try:
            writer.write(frame)
            await writer.drain()
        except (ConnectionError, OSError):
            pass

    async def _disconnect(self, conn_id: int, reason: str) -> None:
        async with self._lock:
            if conn_id in self.node_by_conn:
                node = self.node_by_conn[conn_id]
                self.conn_by_node.pop(node, None)
                del self.node_by_conn[conn_id]

            writer = self.writers.pop(conn_id, None)
            self.handshaken.pop(conn_id, None)
            self.ws_buffers.pop(conn_id, None)
            self.handshake_buffers.pop(conn_id, None)

        if writer:
            try:
                writer.close()
                await writer.wait_closed()
            except (ConnectionError, OSError):
                pass

        self.log(f"Client #{conn_id} disconnected ({reason})")


def main() -> None:
    parser = argparse.ArgumentParser(description="WebSocket relay server (two-node demo)")
    parser.add_argument("host", nargs="?", default="0.0.0.0")
    parser.add_argument("port", nargs="?", type=int, default=8080)
    args = parser.parse_args()

    srv = WebSocketRelayServer(args.host, args.port)
    try:
        asyncio.run(srv.run())
    except KeyboardInterrupt:
        print()


if __name__ == "__main__":
    main()
