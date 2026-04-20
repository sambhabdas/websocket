//! End-to-end two-node WebSocket test (same flow as `python/test_websocket.py`).
//! Expects the relay server on 127.0.0.1:8080.

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

fn connect_websocket(host: &str, port: u16) -> std::io::Result<TcpStream> {
    let mut sock = TcpStream::connect((host, port))?;
    sock.set_read_timeout(Some(Duration::from_secs(3)))?;
    sock.set_write_timeout(Some(Duration::from_secs(3)))?;

    let key = B64.encode(rand_bytes(16));
    let req = format!(
        "GET / HTTP/1.1\r\n\
         Host: {host}:{port}\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: {key}\r\n\
         Sec-WebSocket-Version: 13\r\n\r\n"
    );
    sock.write_all(req.as_bytes())?;

    let mut response = Vec::new();
    let mut buf = [0u8; 1024];
    while !response.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = sock.read(&mut buf)?;
        if n == 0 {
            break;
        }
        response.extend_from_slice(&buf[..n]);
    }
    if !response.windows(2).any(|w| w == b"101") {
        return Err(std::io::Error::new(
            std::io::ErrorKind::Other,
            format!("Handshake failed: {:?}", &response[..response.len().min(200)]),
        ));
    }
    Ok(sock)
}

fn rand_bytes(n: usize) -> Vec<u8> {
    use std::time::{SystemTime, UNIX_EPOCH};
    let seed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut out = Vec::with_capacity(n);
    let mut s = seed;
    for _ in 0..n {
        s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
        out.push((s >> 33) as u8);
    }
    out
}

fn encode_client_frame(payload: &[u8]) -> Vec<u8> {
    let ln = payload.len();
    let mask = rand_bytes(4);
    let mut header = Vec::new();
    header.push(0x81);
    if ln <= 125 {
        header.push(0x80 | ln as u8);
    } else if ln <= 65535 {
        header.push(0x80 | 126);
        header.extend_from_slice(&(ln as u16).to_be_bytes());
    } else {
        header.push(0x80 | 127);
        header.extend_from_slice(&(0u32).to_be_bytes());
        header.extend_from_slice(&(ln as u32).to_be_bytes());
    }
    let masked: Vec<u8> = payload
        .iter()
        .enumerate()
        .map(|(i, b)| b ^ mask[i % 4])
        .collect();
    header.extend_from_slice(&mask);
    header.extend_from_slice(&masked);
    header
}

fn decode_server_frame(sock: &mut TcpStream) -> std::io::Result<Option<String>> {
    let mut header = [0u8; 2];
    if sock.read_exact(&mut header).is_err() {
        return Ok(None);
    }
    let b1 = header[0];
    let b2 = header[1];
    let opcode = b1 & 0x0F;
    let mut ln = (b2 & 0x7F) as usize;
    if ln == 126 {
        let mut ext = [0u8; 2];
        sock.read_exact(&mut ext)?;
        ln = u16::from_be_bytes(ext) as usize;
    } else if ln == 127 {
        let mut ext = [0u8; 8];
        sock.read_exact(&mut ext)?;
        let hi = u32::from_be_bytes([ext[0], ext[1], ext[2], ext[3]]) as u64;
        let lo = u32::from_be_bytes([ext[4], ext[5], ext[6], ext[7]]) as u64;
        ln = ((hi << 32) + lo) as usize;
    }

    if (b2 & 0x80) == 0x80 {
        let mut mask = [0u8; 4];
        sock.read_exact(&mut mask)?;
    }

    let mut payload = vec![0u8; ln];
    sock.read_exact(&mut payload)?;

    if opcode == 0x8 {
        return Ok(None);
    }
    String::from_utf8(payload).map(Some).map_err(|e| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
    })
}

fn send_json(sock: &mut TcpStream, v: &Value) -> std::io::Result<()> {
    let raw = serde_json::to_vec(v).unwrap();
    sock.write_all(&encode_client_frame(&raw))?;
    Ok(())
}

fn recv_json(sock: &mut TcpStream) -> std::io::Result<Option<Value>> {
    let msg = match decode_server_frame(sock)? {
        Some(s) => s,
        None => return Ok(None),
    };
    match serde_json::from_str(&msg) {
        Ok(j) => Ok(Some(j)),
        Err(_) => Ok(None),
    }
}

fn main() -> std::process::ExitCode {
    println!("=== WebSocket Two-Node Test (Rust client) ===\n");
    let run = || -> std::io::Result<()> {
        let mut a = connect_websocket("127.0.0.1", 8080)?;
        let mut b = connect_websocket("127.0.0.1", 8080)?;
        println!("1) Two clients connected to server: PASS");

        let _ = recv_json(&mut a)?;
        let _ = recv_json(&mut b)?;

        send_json(
            &mut a,
            &json!({"type":"join","node":"node-a","peer":"node-b"}),
        )?;
        send_json(
            &mut b,
            &json!({"type":"join","node":"node-b","peer":"node-a"}),
        )?;

        let join_a = recv_json(&mut a)?;
        let join_b = recv_json(&mut b)?;
        if join_a.as_ref().and_then(|v| v.get("type")).and_then(|x| x.as_str()) != Some("joined")
            || join_b.as_ref().and_then(|v| v.get("type")).and_then(|x| x.as_str())
                != Some("joined")
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "Join step failed.",
            ));
        }
        println!("2) Both nodes joined successfully: PASS");

        let payload = "hello-from-node-a";
        send_json(
            &mut a,
            &json!({"type":"message","to":"node-b","payload": payload}),
        )?;

        let received_b = recv_json(&mut b)?;
        let delivery_ack = recv_json(&mut a)?;

        let ok = received_b.as_ref().and_then(|v| v.get("type")).and_then(|x| x.as_str())
            == Some("message")
            && received_b
                .as_ref()
                .and_then(|v| v.get("from"))
                .and_then(|x| x.as_str())
                == Some("node-a")
            && received_b
                .as_ref()
                .and_then(|v| v.get("payload"))
                .and_then(|x| x.as_str())
                == Some(payload)
            && delivery_ack
                .as_ref()
                .and_then(|v| v.get("type"))
                .and_then(|x| x.as_str())
                == Some("delivered");

        if !ok {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Other,
                "Message delivery verification failed.",
            ));
        }

        println!("3) Message relayed node-a -> node-b: PASS");
        println!("\nSUCCESS: WebSocket server works for two nodes.");
        Ok(())
    };

    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("FAILED: {e}");
            std::process::ExitCode::from(1)
        }
    }
}
