/**
 * WebSocket relay on Express HTTP server (protocol matches php/websocket_server.php).
 *
 * Protocol:
 * - {"type":"join","node":"node-a","peer":"node-b"}
 * - {"type":"message","to":"node-b","payload":"hello"}
 * - {"type":"ping"}
 */

const express = require("express");
const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const LOG_FILE = path.join(__dirname, "websocket_server.log");

let nextId = 1;
/** @type {Map<number, import('ws').WebSocket>} */
const sockets = new Map();
/** @type {Map<number, string>} */
const nodeByConn = new Map();
/** @type {Map<string, number>} */
const connByNode = new Map();

function logStamp() {
  const d = new Date();
  const p = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}

function log(message) {
  const line = `[${logStamp()}] ${message}\n`;
  process.stdout.write(line);
  try {
    fs.appendFileSync(LOG_FILE, line);
  } catch {
    /* ignore */
  }
}

function sendJson(connId, payload) {
  const ws = sockets.get(connId);
  if (!ws || ws.readyState !== 1) return;
  ws.send(JSON.stringify(payload));
}

function disconnect(connId, reason) {
  if (nodeByConn.has(connId)) {
    const node = nodeByConn.get(connId);
    connByNode.delete(node);
    nodeByConn.delete(connId);
  }
  const ws = sockets.get(connId);
  if (ws) {
    sockets.delete(connId);
    try {
      ws.close();
    } catch {
      /* ignore */
    }
  }
  log(`Client #${connId} disconnected (${reason})`);
}

function registerNode(connId, node) {
  if (connByNode.has(node)) {
    const oldId = connByNode.get(node);
    if (oldId !== connId) {
      disconnect(oldId, `duplicate node reconnected: ${node}`);
    }
  }

  if (nodeByConn.has(connId)) {
    const prev = nodeByConn.get(connId);
    connByNode.delete(prev);
  }

  nodeByConn.set(connId, node);
  connByNode.set(node, connId);
  log(`Node registered: ${node} on #${connId}`);
}

function handleMessage(connId, message) {
  let decoded;
  try {
    decoded = JSON.parse(message);
  } catch {
    sendJson(connId, { type: "error", message: "Invalid JSON message" });
    return;
  }

  if (!decoded || typeof decoded !== "object" || decoded.type == null) {
    sendJson(connId, { type: "error", message: "Invalid JSON message" });
    return;
  }

  const type = String(decoded.type);

  if (type === "join") {
    const node = String(decoded.node ?? "");
    if (!node) {
      sendJson(connId, { type: "error", message: "Missing node" });
      return;
    }
    registerNode(connId, node);
    sendJson(connId, { type: "joined", node });
    return;
  }

  if (type === "message") {
    const fromNode = nodeByConn.get(connId) ?? "";
    const toNode = String(decoded.to ?? "");
    const payload = decoded.payload;

    if (!fromNode) {
      sendJson(connId, { type: "error", message: "Join first" });
      return;
    }

    if (!toNode || !connByNode.has(toNode)) {
      sendJson(connId, { type: "error", message: "Target node not connected" });
      return;
    }

    const targetId = connByNode.get(toNode);
    const ts = Math.floor(Date.now() / 1000);
    sendJson(targetId, {
      type: "message",
      from: fromNode,
      payload,
      timestamp: ts,
    });
    sendJson(connId, { type: "delivered", to: toNode, timestamp: ts });
    return;
  }

  if (type === "ping") {
    sendJson(connId, { type: "pong", timestamp: Math.floor(Date.now() / 1000) });
    return;
  }

  sendJson(connId, { type: "error", message: "Unknown message type" });
}

const host = process.argv[2] || "0.0.0.0";
const port = parseInt(process.argv[3] || "8080", 10);

const app = express();
const server = http.createServer(app);

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  const connId = nextId++;
  sockets.set(connId, ws);
  log(`Client connected: #${connId}`);
  log(`Handshake complete: #${connId}`);
  sendJson(connId, { type: "connected", socketId: connId });

  ws.on("message", (data) => {
    const text = data.toString();
    handleMessage(connId, text);
  });

  ws.on("close", () => {
    if (sockets.has(connId)) {
      disconnect(connId, "client disconnected");
    }
  });

  ws.on("error", () => {
    /* close event usually follows */
  });
});

server.listen(port, host, () => {
  log(`Server started on ws://${host}:${port}`);
});

server.on("error", (err) => {
  log(`HTTP server error: ${err.message}`);
  process.exit(1);
});
