//! Cross-platform QR code pairing URI generation and localhost/LAN HTTP knock server.

use std::net::{IpAddr, UdpSocket};
use std::time::Duration;

use anyhow::{Context, Result};
use percent_encoding::{AsciiSet, CONTROLS, utf8_percent_encode};
use qrcodegen::{QrCode, QrCodeEcc};
use serde::Deserialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::crypto;
use crate::protocol::DEFAULT_PORT;

/// Maximum total HTTP request size accepted by the knock server.
const MAX_KNOCK_BYTES: usize = 4096;
/// Timeout for reading one knock HTTP request.
const KNOCK_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Encodes everything outside RFC 3986 unreserved characters (`A-Za-z0-9-._~`).
const QUERY_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'!')
    .add(b'"')
    .add(b'#')
    .add(b'$')
    .add(b'%')
    .add(b'&')
    .add(b'\'')
    .add(b'(')
    .add(b')')
    .add(b'*')
    .add(b'+')
    .add(b',')
    .add(b'/')
    .add(b':')
    .add(b';')
    .add(b'<')
    .add(b'=')
    .add(b'>')
    .add(b'?')
    .add(b'@')
    .add(b'[')
    .add(b'\\')
    .add(b']')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'|')
    .add(b'}');

/// QR pairing payload and rendered module matrix (`matrix[y][x] == true` for dark modules).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairingQr {
    pub uri: String,
    pub host: String,
    pub port: u16,
    pub token: String,
    pub matrix: Vec<Vec<bool>>,
}

/// Incoming pairing knock sent by a phone after scanning the QR code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnockEvent {
    pub host: String,
    pub port: u16,
}

#[derive(Deserialize)]
struct KnockBody {
    token: String,
    #[serde(default)]
    host: Option<String>,
    #[serde(default)]
    port: Option<u16>,
}

/// Detects the machine's preferred outbound LAN IPv4 address using a non-blocking UDP route probe.
/// No packets are transmitted.
pub fn detect_lan_ipv4() -> Option<IpAddr> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    let _ = socket.set_nonblocking(true);
    socket.connect("8.8.8.8:80").ok()?;
    let ip = socket.local_addr().ok()?.ip();
    if ip.is_ipv4() && !ip.is_unspecified() && !ip.is_loopback() {
        Some(ip)
    } else {
        None
    }
}

/// Builds a `bitchord-connect://pair?...` URI and its `QrCodeEcc::Medium` module matrix.
pub fn build_pairing_qr(
    host: impl Into<String>,
    port: u16,
    token: impl Into<String>,
    name: &str,
) -> Result<PairingQr> {
    let host = host.into();
    let token = token.into();
    let uri = format!(
        "bitchord-connect://pair?host={}&port={}&token={}&name={}",
        utf8_percent_encode(&host, QUERY_ENCODE_SET),
        port,
        utf8_percent_encode(&token, QUERY_ENCODE_SET),
        utf8_percent_encode(name, QUERY_ENCODE_SET),
    );
    let qr = QrCode::encode_text(&uri, QrCodeEcc::Medium)
        .context("pairing URI exceeds QR code capacity")?;
    let size = qr.size();
    let mut matrix = Vec::with_capacity(size as usize);
    for y in 0..size {
        let mut row = Vec::with_capacity(size as usize);
        for x in 0..size {
            row.push(qr.get_module(x, y));
        }
        matrix.push(row);
    }
    Ok(PairingQr {
        uri,
        host,
        port,
        token,
        matrix,
    })
}

/// Starts a minimal HTTP knock server on `0.0.0.0:0` accepting `POST /knock` JSON requests
/// bounded to 4 KiB.
pub async fn start_knock_server(
    expected_token: String,
    on_knock: mpsc::UnboundedSender<KnockEvent>,
) -> Result<(u16, JoinHandle<()>)> {
    let listener = TcpListener::bind("0.0.0.0:0")
        .await
        .context("binding BitChord Connect knock server")?;
    let port = listener.local_addr()?.port();

    let handle = tokio::spawn(async move {
        loop {
            let Ok((stream, peer_addr)) = listener.accept().await else {
                break;
            };
            let expected = expected_token.clone();
            let tx = on_knock.clone();
            tokio::spawn(async move {
                let _ = tokio::time::timeout(
                    KNOCK_READ_TIMEOUT,
                    handle_knock_connection(stream, peer_addr.ip(), &expected, &tx),
                )
                .await;
            });
        }
    });

    Ok((port, handle))
}

async fn handle_knock_connection(
    mut stream: TcpStream,
    peer_ip: IpAddr,
    expected_token: &str,
    on_knock: &mpsc::UnboundedSender<KnockEvent>,
) {
    let mut buf = Vec::with_capacity(1024);
    let mut tmp = [0u8; 1024];
    let mut header_end: Option<usize> = None;
    let mut content_length: Option<usize> = None;

    loop {
        if let Some(end) = header_end {
            let body_have = buf.len() - end;
            if let Some(need) = content_length {
                if body_have >= need {
                    break;
                }
            } else if body_have > 0 {
                break;
            }
        }

        if buf.len() >= MAX_KNOCK_BYTES {
            let _ = write_response(&mut stream, "413 Payload Too Large", r#"{"ok":false}"#).await;
            return;
        }

        let remaining = MAX_KNOCK_BYTES - buf.len();
        let read_len = tmp.len().min(remaining);
        let n = match stream.read(&mut tmp[..read_len]).await {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => return,
        };
        buf.extend_from_slice(&tmp[..n]);

        if header_end.is_none()
            && let Some(pos) = find_header_end(&buf)
        {
            header_end = Some(pos);
            match parse_request_headers(&buf[..pos - 4]) {
                HeaderCheck::Ok(len) => {
                    if let Some(l) = len
                        && pos + l > MAX_KNOCK_BYTES
                    {
                        let _ =
                            write_response(&mut stream, "413 Payload Too Large", r#"{"ok":false}"#)
                                .await;
                        return;
                    }
                    content_length = len;
                }
                HeaderCheck::BadRequest => {
                    let _ = write_response(&mut stream, "400 Bad Request", r#"{"ok":false}"#).await;
                    return;
                }
                HeaderCheck::NotFound => {
                    let _ = write_response(&mut stream, "404 Not Found", r#"{"ok":false}"#).await;
                    return;
                }
                HeaderCheck::MethodNotAllowed => {
                    let _ =
                        write_response(&mut stream, "405 Method Not Allowed", r#"{"ok":false}"#)
                            .await;
                    return;
                }
            }
        }
    }

    let Some(end) = header_end else {
        let _ = write_response(&mut stream, "400 Bad Request", r#"{"ok":false}"#).await;
        return;
    };

    let body = match content_length {
        Some(len) if buf.len() >= end + len => &buf[end..end + len],
        Some(_) => {
            let _ = write_response(&mut stream, "400 Bad Request", r#"{"ok":false}"#).await;
            return;
        }
        None => &buf[end..],
    };

    let Ok(parsed) = serde_json::from_slice::<KnockBody>(body) else {
        let _ = write_response(&mut stream, "400 Bad Request", r#"{"ok":false}"#).await;
        return;
    };

    if !crypto::constant_time_eq(parsed.token.as_bytes(), expected_token.as_bytes()) {
        let _ = write_response(&mut stream, "403 Forbidden", r#"{"ok":false}"#).await;
        return;
    }

    let host = match parsed.host {
        Some(h) => {
            let trimmed = h.trim();
            if trimmed.is_empty() || trimmed.chars().any(|c| c.is_control() || c.is_whitespace()) {
                let _ = write_response(&mut stream, "400 Bad Request", r#"{"ok":false}"#).await;
                return;
            }
            trimmed.to_string()
        }
        None => peer_ip.to_string(),
    };

    let port = parsed.port.unwrap_or(DEFAULT_PORT);
    if port == 0 {
        let _ = write_response(&mut stream, "400 Bad Request", r#"{"ok":false}"#).await;
        return;
    }

    let _ = on_knock.send(KnockEvent { host, port });
    let _ = write_response(&mut stream, "200 OK", r#"{"ok":true}"#).await;
}

enum HeaderCheck {
    Ok(Option<usize>),
    BadRequest,
    NotFound,
    MethodNotAllowed,
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

fn parse_request_headers(raw_headers: &[u8]) -> HeaderCheck {
    let Ok(text) = std::str::from_utf8(raw_headers) else {
        return HeaderCheck::BadRequest;
    };
    let mut lines = text.split("\r\n");
    let Some(request_line) = lines.next() else {
        return HeaderCheck::BadRequest;
    };
    let mut parts = request_line.split_whitespace();
    let (Some(method), Some(target), Some(version)) = (parts.next(), parts.next(), parts.next())
    else {
        return HeaderCheck::BadRequest;
    };
    if parts.next().is_some() || !version.starts_with("HTTP/1.") {
        return HeaderCheck::BadRequest;
    }
    let path = target.split('?').next().unwrap_or(target);
    if path != "/knock" {
        return HeaderCheck::NotFound;
    }
    if method != "POST" {
        return HeaderCheck::MethodNotAllowed;
    }

    let mut content_length = None;
    for line in lines {
        let Some((name, value)) = line.split_once(':') else {
            return HeaderCheck::BadRequest;
        };
        if name.trim().eq_ignore_ascii_case("content-length") {
            let Ok(len) = value.trim().parse::<usize>() else {
                return HeaderCheck::BadRequest;
            };
            content_length = Some(len);
        }
    }
    HeaderCheck::Ok(content_length)
}

async fn write_response(stream: &mut TcpStream, status: &str, body: &str) -> Result<()> {
    let resp = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_pairing_qr_uri_and_matrix() {
        let qr = build_pairing_qr("192.168.1.42", 55123, "tok123", "Sonora Desk & Lab").unwrap();
        assert_eq!(
            qr.uri,
            "bitchord-connect://pair?host=192.168.1.42&port=55123&token=tok123&name=Sonora%20Desk%20%26%20Lab"
        );
        assert_eq!(qr.host, "192.168.1.42");
        assert_eq!(qr.port, 55123);
        assert_eq!(qr.token, "tok123");
        assert!(!qr.matrix.is_empty());
        assert_eq!(qr.matrix.len(), qr.matrix[0].len());
    }

    async fn send_raw_http(port: u16, req: &[u8]) -> String {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream.write_all(req).await.unwrap();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).await.unwrap();
        resp
    }

    #[tokio::test]
    async fn knock_server_validates_token_and_emits_event() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (port, handle) = start_knock_server("secret-token".into(), tx).await.unwrap();

        // Wrong token -> 403, no event.
        let bad_body = r#"{"token":"wrong-token!","host":"192.168.1.88","port":47231}"#;
        let bad_req = format!(
            "POST /knock HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{bad_body}",
            bad_body.len()
        );
        let bad_resp = send_raw_http(port, bad_req.as_bytes()).await;
        assert!(bad_resp.starts_with("HTTP/1.1 403 Forbidden"));
        assert!(rx.try_recv().is_err());

        // Oversized request -> 413.
        let big = format!(
            "POST /knock HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Length: 5000\r\n\r\n{}",
            "a".repeat(100)
        );
        let big_resp = send_raw_http(port, big.as_bytes()).await;
        assert!(big_resp.starts_with("HTTP/1.1 413 Payload Too Large"));

        // Valid request -> 200 OK and event emitted.
        let ok_body = r#"{"token":"secret-token","host":"192.168.1.88","port":47231}"#;
        let ok_req = format!(
            "POST /knock HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{ok_body}",
            ok_body.len()
        );
        let ok_resp = send_raw_http(port, ok_req.as_bytes()).await;
        assert!(ok_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(ok_resp.ends_with(r#"{"ok":true}"#));

        let event = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            event,
            KnockEvent {
                host: "192.168.1.88".into(),
                port: 47231,
            }
        );

        handle.abort();
    }
}
