# WebSocket relay (named nodes)

This repository is a **small WebSocket “relay” or “router”**: many clients can connect to one server, each client picks a **unique string name** (a “node”), and the server forwards **JSON messages** from one node to another by that name. The same behavior is implemented several times—in **PHP**, **Python**, **Node (Express + `ws`)**, and **Rust**—so you can compare stacks, run the same browser demo against any backend, or use one implementation as a reference for the others.

There is **no database** and **no persistence**: everything lives in memory on the server. When the process stops, all registrations are lost.

---

## What you get (high level)

1. A client opens a WebSocket to the server (default `ws://0.0.0.0:8080` / connect from another machine as `ws://<host>:8080`).
2. After the WebSocket handshake, the server sends a **`connected`** message that includes an internal connection id (`socketId` / `conn_id`—the exact numeric value may differ per implementation).
3. The client sends **`join`** with a node name. The server responds with **`joined`**.
4. The client can send **`message`** with a `to` node name and a `payload`. If that node is connected, the server delivers a **`message`** to the recipient (with `from`, `payload`, `timestamp`) and sends **`delivered`** back to the sender.
5. Optional **`ping`** / **`pong`** for keepalive or latency checks.

The **`client/index.html`** page simulates **two nodes in one browser tab** (Node A and Node B) so you can click through the flow without writing code.

---

## Repository layout

| Path | Purpose |
|------|---------|
| `index.html` | Redirects to `client/index.html` (handy if you open the repo root in a browser). |
| `client/index.html` | Browser UI: two side‑by‑side “nodes”, connect/join/send/ping, logs. |
| `php/` | PHP server (`websocket_server.php`), CLI test client (`test_websocket.php`), starter scripts. |
| `python/` | Python 3 server (`websocket_server.py`, stdlib + asyncio), test script, starters. |
| `express/` | Node server (`websocket_server.js` on HTTP + `ws`), `npm test` harness, starters. |
| `rust/` | Rust + Tokio server (`src/main.rs`), binary test (`src/bin/test_websocket.rs`), starters. |

Each server implementation writes a **`websocket_server.log`** file **next to its main script** (or next to the Rust crate root for `rust/`), appending one line per log event. The same information is also printed to the terminal.

---

## Requirements

| Stack | What you need |
|-------|----------------|
| **PHP** | PHP **7.4+** (8+ recommended). **No Composer**; uses only built‑in `streams` and sockets. Must be run from **CLI** (`php websocket_server.php`). Opening the `.php` file via a web server is blocked on purpose. |
| **Python** | **Python 3.10+** recommended. **No pip packages**—`asyncio`, `json`, `hashlib`, etc. only. |
| **Node** | **Node.js 18+** and **npm**. Run `npm install` once inside `express/`. Dependencies: `express`, `ws`. |
| **Rust** | **Stable Rust** toolchain with **Cargo**. Crates: `tokio`, `serde` / `serde_json`, `sha1`, `base64`, `chrono` (see `rust/Cargo.toml`). |

---

## How to run a server (pick one)

Default listen address is **`0.0.0.0:8080`** (all interfaces, port 8080). You can override host and port with CLI arguments where noted.

### PHP

```bash
cd php
php websocket_server.php
```

Optional: `php websocket_server.php 0.0.0.0 8080`

**Implementation notes:** Uses `stream_socket_server` and `stream_select` in a loop, performs the WebSocket handshake and **manual frame encode/decode** (text frames only). Non‑blocking reads; suitable for understanding the wire format.

### Python

```bash
cd python
python websocket_server.py
```

Optional: `python websocket_server.py 0.0.0.0 8080` (or use `argparse` positional `host` / `port`).

**Implementation notes:** `asyncio.start_server`, same logical protocol as PHP. Incoming bytes are buffered and split into WebSocket text frames in user space.

### Express (Node)

```bash
cd express
npm install
node websocket_server.js
```

Optional: `node websocket_server.js 0.0.0.0 8080`

**Implementation notes:** An `http.Server` is created and passed to `WebSocketServer` from the **`ws`** package. The **`express`** app is attached to the same HTTP server (the relay could be extended to serve static files or HTTP routes on the same port). Handshake and framing are handled by **`ws`**, not manually.

### Rust

```bash
cd rust
cargo run --release
```

Optional: `cargo run --release -- 0.0.0.0 8080` (host then port).

**Implementation notes:** **Tokio** TCP listener, manual handshake and framing (aligned with PHP/Python behavior). Outbound messages per connection go through an **MPSC channel** so reads and writes can be multiplexed cleanly.

### Windows helpers

In **`php/`**, **`python/`**, **`express/`**, and **`rust/`** you can use **`start_websocket_server.bat`** to start the default server without typing `cd` commands each time. Shell equivalents exist as **`start_websocket_server.sh`**.

---

## Automated two-node test

These scripts simulate **two clients**: both connect, both `join` as `node-a` and `node-b`, then `node-a` sends a message to `node-b` and the test asserts the payload arrived. **Start the matching server first** on **`127.0.0.1:8080`** (or set the URL for Node as below).

### PHP (against PHP server—or any implementation on 8080)

```bash
cd php && php test_websocket.php
```

The script connects to **`localhost:8080`** (see top of `test_websocket.php` for constants).

### Python

```bash
cd python && python test_websocket.py
```

Expects **`127.0.0.1:8080`**.

### Express

With the Express server listening on port 8080:

```bash
cd express && npm test
```

This runs `node test_websocket.js`. Override the URL if needed:

```bash
set WS_TEST_URL=ws://127.0.0.1:9000
cd express && npm test
```

(On Unix: `export WS_TEST_URL=ws://127.0.0.1:9000`.)

### Rust

With the Rust (or any compatible) server on **`127.0.0.1:8080`**:

```bash
cd rust
cargo run --bin test_websocket
```

**Cross-testing:** Because the **JSON protocol is shared**, you can run e.g. the **Python server** and the **PHP test client** (or any combination) as long as the address and port match.

---

## Browser demo

1. Start **one** server on **port 8080** (any implementation).
2. Open **`client/index.html`** in a browser, or open the repo root **`index.html`** (it redirects to the client page).
3. Set **WebSocket URL** to `ws://127.0.0.1:8080` (or your machine’s IP if the server runs elsewhere).
4. Click **Connect + Join** on **Node A** and **Node B** (default names `node-a` / `node-b`).
5. Send messages from each side; watch the logs. Use **Ping** to see **`pong`** responses.

The page does not need a separate HTTP server for the HTML itself; **`file://`** is enough for local demos as long as the browser allows WebSocket to your `ws://` URL.

---

## Message protocol (normative)

All application payloads are **JSON text** inside WebSocket **text** frames (opcode `0x1`). Binary frames are not used for the app protocol in these samples.

### Client → server

| `type` | Fields | Meaning |
|--------|--------|--------|
| **`join`** | `node` (string, required) | Register this connection under `node`. Optional field **`peer`** may appear in some docs or older examples; **servers in this repo ignore `peer`**—routing is only by `to` on each `message`. |
| **`message`** | `to` (string), `payload` (any JSON value) | Deliver `payload` to the connection registered as `to`. Sender must have **`join`ed** first. |
| **`ping`** | — | Server replies with **`pong`**. |

Example **join**:

```json
{"type":"join","node":"node-a"}
```

Example **message** (string payload):

```json
{"type":"message","to":"node-b","payload":"hello"}
```

Example **message** (JSON object payload):

```json
{"type":"message","to":"node-b","payload":{"x":1,"y":2}}
```

### Server → client

| `type` | When | Typical fields |
|--------|------|----------------|
| **`connected`** | Right after successful WebSocket handshake | `socketId` (numeric id for this connection in this process). |
| **`joined`** | After successful `join` | `node` (echo of the name registered). |
| **`message`** | Incoming routed message | `from` (sender’s node name), `payload` (echo of what was sent; may be absent in edge cases in Rust if no payload key was sent), `timestamp` (Unix seconds, integer). |
| **`delivered`** | After a `message` was forwarded to an online `to` node | `to`, `timestamp`. |
| **`pong`** | Response to `ping` | `timestamp`. |
| **`error`** | Validation or routing failure | `message` (human-readable string). |

### Server-side rules (behavioral)

- **Join required:** `message` from a connection that never successfully `join`ed gets **`error`** with `"Join first"`.
- **Unknown target:** If `to` is missing, empty, or not registered, the sender gets **`error`** with `"Target node not connected"` (PHP/Python/Node/Rust align on this text).
- **Duplicate node name:** If a new connection **`join`**s with a name already in use, the **older** connection for that name is **disconnected** (`duplicate node reconnected: <name>` appears in logs). The new connection owns the name.
- **Re-join same socket:** Registering again on the same connection updates mappings; previous name used by that socket is released.
- **Invalid JSON** or missing / non-object **`type`**: **`error`** `"Invalid JSON message"` or `"Unknown message type"` as appropriate.

---

## Design comparison (why four servers?)

| Aspect | PHP | Python | Express | Rust |
|--------|-----|--------|---------|------|
| Concurrency | Single-threaded `stream_select` loop | `asyncio` tasks | Node event loop + `ws` | Tokio async tasks |
| WebSocket layer | Manual | Manual | **`ws` library** | Manual |
| Dependencies | None (stdlib) | None (stdlib) | npm packages | Cargo crates |
| Good for | Minimal hosting, learning frames | Quick scripting, asyncio | Ecosystem, production‑grade WS lib | Performance, typed systems |

All variants implement the **same** client-visible JSON protocol so **`client/index.html`** and the **test scripts** stay interchangeable.

---

## Troubleshooting

- **Connection refused:** Server not running, wrong host/port, or firewall blocking **8080**.
- **Handshake errors:** Client must send a valid **HTTP Upgrade** request with **`Sec-WebSocket-Key`** (browser and provided test clients do this).
- **“Target node not connected”:** The recipient has not **`join`ed** yet, typo in `to`, or recipient disconnected.
- **“Join first”:** Send **`join`** (the browser demo sends it automatically on **Connect + Join** after the socket opens).
- **PHP “Run this file from CLI”:** Use `php websocket_server.php` from a terminal, not via Apache/nginx as a document.

---

## Security and scope (read this before production)

These servers are **demos and learning tools**, not hardened production services:

- No **TLS** in the sample servers (use a reverse proxy or terminate WSS elsewhere if needed).
- No **authentication**; anyone who can reach the port can register any node name unless you add a layer on top.
- No rate limiting or message size caps beyond whatever the stack implies; **large payloads** could affect memory.

Use this repo to understand **WebSocket relaying** and **multi-language parity**; add auth, TLS, and operational controls before exposing to untrusted networks.
