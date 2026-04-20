//! Self-contained WebSocket relay server (same protocol as `php/websocket_server.php` and `python/websocket_server.py`).
//!
//! Protocol:
//! - `{"type":"join","node":"node-a","peer":"node-b"}` — peer ignored
//! - `{"type":"message","to":"node-b","payload":"hello"}`
//! - `{"type":"ping"}`

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::Local;
use serde_json::{json, Map, Value};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::io::Write;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

const GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

fn decode_frames(buf: &[u8]) -> (Vec<String>, Vec<u8>) {
    let mut messages = Vec::new();
    let mut offset = 0usize;
    let length = buf.len();

    while offset + 2 <= length {
        let b1 = buf[offset];
        let b2 = buf[offset + 1];
        let masked = (b2 & 0x80) == 0x80;
        let mut payload_len = (b2 & 0x7F) as usize;
        let mut header_len = 2usize;

        if payload_len == 126 {
            if offset + 4 > length {
                break;
            }
            payload_len = u16::from_be_bytes([buf[offset + 2], buf[offset + 3]]) as usize;
            header_len = 4;
        } else if payload_len == 127 {
            if offset + 10 > length {
                break;
            }
            let hi = u32::from_be_bytes([
                buf[offset + 2],
                buf[offset + 3],
                buf[offset + 4],
                buf[offset + 5],
            ]) as u64;
            let lo = u32::from_be_bytes([
                buf[offset + 6],
                buf[offset + 7],
                buf[offset + 8],
                buf[offset + 9],
            ]) as u64;
            payload_len = ((hi << 32) + lo) as usize;
            header_len = 10;
        }

        let mask_len = if masked { 4 } else { 0 };
        let frame_len = header_len + mask_len + payload_len;
        if offset + frame_len > length {
            break;
        }

        let payload_offset = offset + header_len + mask_len;
        let mut payload = buf[payload_offset..payload_offset + payload_len].to_vec();

        if masked {
            let mask = &buf[offset + header_len..offset + header_len + 4];
            for (i, b) in payload.iter_mut().enumerate() {
                *b ^= mask[i % 4];
            }
        }

        let opcode = b1 & 0x0F;
        if opcode == 0x8 {
            break;
        }
        if opcode == 0x1 {
            if let Ok(s) = String::from_utf8(payload) {
                messages.push(s);
            }
        }

        offset += frame_len;
    }

    (messages, buf[offset..].to_vec())
}

fn encode_server_frame(payload: &[u8]) -> Vec<u8> {
    let ln = payload.len();
    let mut header = Vec::with_capacity(10 + ln);
    header.push(0x81);
    if ln <= 125 {
        header.push(ln as u8);
    } else if ln <= 65535 {
        header.push(126);
        header.extend_from_slice(&(ln as u16).to_be_bytes());
    } else {
        header.push(127);
        header.extend_from_slice(&(0u32).to_be_bytes());
        header.extend_from_slice(&(ln as u32).to_be_bytes());
    }
    header.extend_from_slice(payload);
    header
}

fn extract_sec_websocket_key(raw: &str) -> Option<String> {
    for line in raw.split("\r\n") {
        let mut parts = line.splitn(2, ':');
        let name = parts.next()?.trim();
        if name.eq_ignore_ascii_case("sec-websocket-key") {
            return Some(parts.next()?.trim().to_string());
        }
    }
    None
}

fn log_line(log_file: &PathBuf, message: &str) {
    let line = format!("[{}] {}\n", Local::now().format("%Y-%m-%d %H:%M:%S"), message);
    print!("{line}");
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_file)
    {
        let _ = f.write_all(line.as_bytes());
    }
}

struct AppState {
    next_id: AtomicU64,
    /// Registered before the client task is spawned so `connected` can be sent immediately after handshake.
    outbound: Mutex<HashMap<u64, tokio::sync::mpsc::UnboundedSender<Vec<u8>>>>,
    tasks: Mutex<HashMap<u64, JoinHandle<()>>>,
    node_by_conn: Mutex<HashMap<u64, String>>,
    conn_by_node: Mutex<HashMap<String, u64>>,
    log_file: PathBuf,
}

impl AppState {
    fn new(log_file: PathBuf) -> Self {
        Self {
            next_id: AtomicU64::new(1),
            outbound: Mutex::new(HashMap::new()),
            tasks: Mutex::new(HashMap::new()),
            node_by_conn: Mutex::new(HashMap::new()),
            conn_by_node: Mutex::new(HashMap::new()),
            log_file,
        }
    }

    fn log(&self, message: impl AsRef<str>) {
        log_line(&self.log_file, message.as_ref());
    }

    fn alloc_conn_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn send_json(&self, conn_id: u64, payload: &Value) {
        let Ok(raw) = serde_json::to_string(payload) else {
            return;
        };
        let frame = encode_server_frame(raw.as_bytes());
        let guard = self.outbound.lock().await;
        if let Some(tx) = guard.get(&conn_id) {
            let _ = tx.send(frame);
        }
    }

    async fn cleanup_disconnect(&self, conn_id: u64, reason: &str) {
        let mut node_by = self.node_by_conn.lock().await;
        let mut conn_by = self.conn_by_node.lock().await;
        let mut outbound = self.outbound.lock().await;
        let mut tasks = self.tasks.lock().await;

        if let Some(node) = node_by.remove(&conn_id) {
            conn_by.remove(&node);
        }

        outbound.remove(&conn_id);
        tasks.remove(&conn_id);
        self.log(format!("Client #{conn_id} disconnected ({reason})"));
    }

    async fn kill_remote(&self, old_id: u64, reason: &str) {
        let handle = {
            let mut node_by = self.node_by_conn.lock().await;
            let mut conn_by = self.conn_by_node.lock().await;
            let mut outbound = self.outbound.lock().await;
            let mut tasks = self.tasks.lock().await;
            if let Some(node) = node_by.remove(&old_id) {
                conn_by.remove(&node);
            }
            outbound.remove(&old_id);
            tasks.remove(&old_id)
        };

        if let Some(h) = handle {
            h.abort();
        }

        self.log(format!("Client #{old_id} disconnected ({reason})"));
    }

    async fn register_node(&self, conn_id: u64, node: String) {
        let mut old_to_kill: Option<u64> = None;

        {
            let mut conn_by = self.conn_by_node.lock().await;
            let mut node_by = self.node_by_conn.lock().await;

            if let Some(&old) = conn_by.get(&node) {
                if old != conn_id {
                    old_to_kill = Some(old);
                    conn_by.remove(&node);
                    node_by.remove(&old);
                }
            }

            if let Some(prev) = node_by.insert(conn_id, node.clone()) {
                conn_by.remove(&prev);
            }
            conn_by.insert(node.clone(), conn_id);
        }

        if let Some(old_id) = old_to_kill {
            self.kill_remote(old_id, &format!("duplicate node reconnected: {node}"))
                .await;
        }

        self.log(format!("Node registered: {node} on #{conn_id}"));
    }

    async fn handle_message(&self, conn_id: u64, message: &str) {
        let decoded: Value = match serde_json::from_str(message) {
            Ok(v) => v,
            Err(_) => {
                self.send_json(
                    conn_id,
                    &json!({"type":"error","message":"Invalid JSON message"}),
                )
                .await;
                return;
            }
        };

        let Some(obj) = decoded.as_object() else {
            self.send_json(
                conn_id,
                &json!({"type":"error","message":"Invalid JSON message"}),
            )
            .await;
            return;
        };

        let Some(t) = obj.get("type").and_then(|x| x.as_str()) else {
            self.send_json(
                conn_id,
                &json!({"type":"error","message":"Invalid JSON message"}),
            )
            .await;
            return;
        };

        match t {
            "join" => {
                let node = obj
                    .get("node")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if node.is_empty() {
                    self.send_json(conn_id, &json!({"type":"error","message":"Missing node"}))
                        .await;
                    return;
                }
                self.register_node(conn_id, node.clone()).await;
                self.send_json(conn_id, &json!({"type":"joined","node": node}))
                    .await;
            }
            "message" => {
                let from_node = {
                    let g = self.node_by_conn.lock().await;
                    g.get(&conn_id).cloned().unwrap_or_default()
                };

                let to_node = obj
                    .get("to")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let payload = obj.get("payload").cloned();

                if from_node.is_empty() {
                    self.send_json(conn_id, &json!({"type":"error","message":"Join first"}))
                        .await;
                    return;
                }

                let target_id = {
                    let g = self.conn_by_node.lock().await;
                    g.get(&to_node).copied()
                };

                if to_node.is_empty() || target_id.is_none() {
                    self.send_json(
                        conn_id,
                        &json!({"type":"error","message":"Target node not connected"}),
                    )
                    .await;
                    return;
                }

                let target_id = target_id.unwrap();
                let ts = chrono::Utc::now().timestamp();

                let mut out = Map::new();
                out.insert("type".into(), json!("message"));
                out.insert("from".into(), json!(from_node));
                if let Some(p) = payload {
                    out.insert("payload".into(), p);
                }
                out.insert("timestamp".into(), json!(ts));

                self.send_json(target_id, &Value::Object(out)).await;
                self.send_json(conn_id, &json!({"type":"delivered","to": to_node, "timestamp": ts}))
                    .await;
            }
            "ping" => {
                let ts = chrono::Utc::now().timestamp();
                self.send_json(conn_id, &json!({"type":"pong","timestamp": ts}))
                    .await;
            }
            _ => {
                self.send_json(
                    conn_id,
                    &json!({"type":"error","message":"Unknown message type"}),
                )
                .await;
            }
        }
    }
}

/// `Ok(None)` — need more bytes. `Ok(Some(true))` — handshake OK. `Ok(Some(false))` — bad request.
async fn handshake_if_ready(
    stream: &mut TcpStream,
    handshake_buf: &mut Vec<u8>,
) -> std::io::Result<Option<bool>> {
    let Some(pos) = handshake_buf
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
    else {
        return Ok(None);
    };

    let end = pos + 4;
    let raw = String::from_utf8_lossy(&handshake_buf[..end]);
    let Some(client_key) = extract_sec_websocket_key(raw.as_ref()) else {
        return Ok(Some(false));
    };

    let mut hasher = Sha1::new();
    hasher.update(client_key.as_bytes());
    hasher.update(GUID.as_bytes());
    let digest = hasher.finalize();
    let accept = B64.encode(digest);

    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );

    stream.write_all(response.as_bytes()).await?;
    stream.flush().await?;
    handshake_buf.clear();
    Ok(Some(true))
}

async fn connection_loop(
    state: Arc<AppState>,
    mut stream: TcpStream,
    conn_id: u64,
    mut out_rx: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
) {
    let mut handshake_buf: Vec<u8> = Vec::new();
    let mut ws_buf: Vec<u8> = Vec::new();
    let mut handshaken = false;
    let mut read_buf = [0u8; 8192];

    loop {
        tokio::select! {
            biased;
            maybe = out_rx.recv() => {
                let Some(frame) = maybe else { break };
                if stream.write_all(&frame).await.is_err() {
                    break;
                }
                let _ = stream.flush().await;
            }
            r = stream.read(&mut read_buf) => {
                let n = match r {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(_) => break,
                };
                let chunk = &read_buf[..n];

                if !handshaken {
                    handshake_buf.extend_from_slice(chunk);
                    match handshake_if_ready(&mut stream, &mut handshake_buf).await {
                        Ok(None) => continue,
                        Ok(Some(true)) => {
                            handshaken = true;
                            state.log(format!("Handshake complete: #{conn_id}"));
                            state.send_json(conn_id, &json!({"type":"connected","socketId": conn_id})).await;
                        }
                        Ok(Some(false)) => {
                            state.log(format!("invalid handshake #{conn_id}"));
                            break;
                        }
                        Err(_) => break,
                    }
                    continue;
                }

                ws_buf.extend_from_slice(chunk);
                let (msgs, rest) = decode_frames(&ws_buf);
                ws_buf = rest;
                for msg in msgs {
                    state.handle_message(conn_id, &msg).await;
                }
            }
        }
    }

    state.cleanup_disconnect(conn_id, "client disconnected").await;
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let host = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "0.0.0.0".to_string());
    let port: u16 = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(8080);

    let log_file = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("websocket_server.log");
    let state = Arc::new(AppState::new(log_file));

    let bind_addr = format!("{host}:{port}");
    let listener = TcpListener::bind(&bind_addr).await?;

    let addrs: Vec<SocketAddr> = listener.local_addr().map(|a| vec![a]).unwrap_or_default();
    state.log(format!(
        "Server started on ws://{host}:{port} (sockets: {:?})",
        addrs
    ));

    loop {
        let (stream, addr) = listener.accept().await?;
        let state_clone = Arc::clone(&state);
        let conn_id = state_clone.alloc_conn_id();
        state_clone.log(format!("Client connected: #{conn_id} ({addr})"));

        let (out_tx, out_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
        {
            let mut g = state.outbound.lock().await;
            g.insert(conn_id, out_tx);
        }

        let state_clone = Arc::clone(&state);
        let h = tokio::spawn(async move {
            connection_loop(state_clone, stream, conn_id, out_rx).await;
        });

        state.tasks.lock().await.insert(conn_id, h);
    }
}
