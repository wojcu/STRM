mod hub;
mod protocol;

use std::collections::HashMap;
use std::net::{SocketAddr, TcpListener, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{body::Body, Router};
use bytes::Bytes;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use tokio::time::{interval, MissedTickBehavior};
use tower_http::cors::CorsLayer;

use hub::{Hub, Outbound, Role};

const INDEX_HTML: &str = include_str!("../web/index.html");
const MAX_WS_MESSAGE: usize = 32 * 1024 * 1024;

pub struct AppState {
    pub host_token: String,
    pub viewer_token: String,
    pub hub: Arc<Hub>,
}

#[derive(Parser, Debug)]
#[command(
    name = "strm",
    version,
    about = "Minimal browser-based live streaming server for one host and a few viewers"
)]
struct Cli {
    /// Address to bind
    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    /// TCP port to listen on
    #[arg(long, default_value_t = 8080)]
    port: u16,

    /// Fixed host token (default: random token generated on startup)
    #[arg(long)]
    token: Option<String>,

    /// Require viewers to pass this token as the `viewer_token` query parameter
    /// (default: no viewer token required)
    #[arg(long)]
    viewer_token: Option<String>,

    /// TLS certificate chain in PEM format; enables HTTPS and WSS
    #[arg(long, value_name = "FILE", requires = "tls_key")]
    tls_cert: Option<PathBuf>,

    /// TLS private key in PEM format
    #[arg(long, value_name = "FILE", requires = "tls_cert")]
    tls_key: Option<PathBuf>,

    /// Public base URL of the STRM server printed in host/viewer links
    /// (useful behind a reverse proxy or Tailscale Funnel)
    #[arg(long)]
    public_url: Option<String>,

    /// Public base URL of the static page printed in host/viewer links
    /// (defaults to --public-url)
    #[arg(long)]
    page_url: Option<String>,
}

impl AppState {
    fn new(host_token: String, viewer_token: String) -> Self {
        Self {
            host_token,
            viewer_token,
            hub: Arc::new(Hub::new()),
        }
    }
}

fn tokens_match(a: &str, b: &str) -> bool {
    let a = a.as_bytes();
    let b = b.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn viewer_token_valid(state: &AppState, params: &HashMap<String, String>) -> bool {
    state.viewer_token.is_empty()
        || params
            .get("viewer_token")
            .is_some_and(|token| tokens_match(token, &state.viewer_token))
}

fn sanitize_viewer_key(raw: Option<&String>) -> Option<String> {
    let raw = raw?;
    let sanitized: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(64)
        .collect();
    if sanitized.is_empty() {
        None
    } else {
        Some(sanitized)
    }
}

async fn index() -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        INDEX_HTML,
    )
}

async fn api_status(State(state): State<Arc<AppState>>) -> Response {
    let body = state.hub.status_json();
    let mut response = Response::new(Body::from(body));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn api_viewer_auth(
    State(state): State<Arc<AppState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let mut response = if viewer_token_valid(&state, &params) {
        StatusCode::NO_CONTENT.into_response()
    } else {
        (StatusCode::UNAUTHORIZED, "invalid viewer token").into_response()
    };
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let role = match params.get("token") {
        Some(token) => {
            if !tokens_match(token, &state.host_token) {
                return (StatusCode::UNAUTHORIZED, "invalid host token").into_response();
            }
            Role::Host
        }
        None => {
            if !viewer_token_valid(&state, &params) {
                return (StatusCode::UNAUTHORIZED, "invalid viewer token").into_response();
            }
            Role::Viewer
        }
    };
    let viewer_key = if role == Role::Viewer {
        sanitize_viewer_key(params.get("client"))
    } else {
        None
    };
    ws.max_message_size(MAX_WS_MESSAGE)
        .max_frame_size(MAX_WS_MESSAGE)
        .on_upgrade(move |socket| handle_socket(socket, state, role, viewer_key))
}

fn handle_host_text(state: &AppState, id: u64, text: &str) {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
        return;
    };
    if value.get("type").and_then(|v| v.as_str()) == Some("stop") {
        state.hub.stop_host(id);
    }
}

async fn handle_socket(
    socket: WebSocket,
    state: Arc<AppState>,
    role: Role,
    viewer_key: Option<String>,
) {
    let handle = match role {
        Role::Host => state.hub.join_host(),
        Role::Viewer => state.hub.join_viewer(viewer_key),
    };
    let id = handle.id;
    let mut rx = handle.rx;
    let (mut sender, mut receiver) = socket.split();

    let mut ping = interval(Duration::from_secs(15));
    ping.set_missed_tick_behavior(MissedTickBehavior::Delay);
    ping.tick().await;

    loop {
        tokio::select! {
            outbound = rx.recv() => {
                let Some(outbound) = outbound else { break; };
                let message = match outbound {
                    Outbound::Binary(bytes) => Message::Binary(bytes),
                    Outbound::Text(bytes) => {
                        Message::Text(String::from_utf8_lossy(&bytes).into_owned().into())
                    }
                };
                if sender.send(message).await.is_err() {
                    break;
                }
            }
            incoming = receiver.next() => {
                match incoming {
                    None | Some(Ok(Message::Close(_))) => break,
                    Some(Ok(Message::Ping(payload))) => {
                        if sender.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Pong(_))) => {}
                    Some(Ok(Message::Binary(data))) => {
                        if role == Role::Host {
                            let result = match data.first() {
                                Some(&protocol::MSG_CONFIG) => state.hub.apply_config(id, data),
                                Some(&protocol::MSG_FRAME) => state.hub.publish_frame(id, data),
                                Some(&protocol::MSG_AUDIO_CONFIG) => {
                                    state.hub.apply_audio_config(id, data)
                                }
                                Some(&protocol::MSG_AUDIO) => state.hub.publish_audio(id, data),
                                _ => Err("unknown binary message type"),
                            };
                            if let Err(error) = result {
                                state.hub.notify_client(id, error);
                            }
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        if role == Role::Host {
                            handle_host_text(&state, id, text.as_str());
                        }
                    }
                    Some(Err(_)) => break,
                }
            }
            _ = ping.tick() => {
                if sender.send(Message::Ping(Bytes::new())).await.is_err() {
                    break;
                }
            }
        }
    }

    state.hub.leave(id);
}

fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/index.html", get(index))
        .route("/api/status", get(api_status))
        .route("/api/viewer-auth", get(api_viewer_auth))
        .route("/ws", get(ws_handler))
        .layer(CorsLayer::permissive())
        .with_state(state)
}

fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for byte in input.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn resolve_public_url(cli: &Cli, scheme: &str, bound: SocketAddr) -> String {
    if let Some(url) = &cli.public_url {
        return url.trim().trim_end_matches('/').to_string();
    }
    let host = if bound.ip().is_unspecified() {
        "localhost".to_string()
    } else {
        bound.ip().to_string()
    };
    if scheme == "https" {
        format!("https://{host}:{}", bound.port())
    } else {
        format!("http://{host}:{}", bound.port())
    }
}

fn resolve_page_url(cli: &Cli, public_url: &str) -> String {
    match cli.page_url.as_deref().map(str::trim) {
        Some(url) if !url.is_empty() => url.trim_end_matches('/').to_string(),
        _ => public_url.to_string(),
    }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let scheme = if cli.tls_cert.is_some() {
        "https"
    } else {
        "http"
    };

    let host_token = match cli.token.as_deref() {
        Some(token) if !token.trim().is_empty() => token.trim().to_string(),
        Some(_) => {
            eprintln!("error: --token must not be empty");
            std::process::exit(2);
        }
        None => uuid::Uuid::new_v4().simple().to_string(),
    };
    let viewer_token = match cli.viewer_token.as_deref() {
        Some(token) if !token.trim().is_empty() => token.trim().to_string(),
        Some(_) => {
            eprintln!("error: --viewer-token must not be empty");
            std::process::exit(2);
        }
        None => String::new(),
    };

    let addr = match (cli.host.as_str(), cli.port).to_socket_addrs() {
        Ok(mut addrs) => match addrs.next() {
            Some(addr) => addr,
            None => {
                eprintln!(
                    "error: could not resolve bind address {}:{}",
                    cli.host, cli.port
                );
                std::process::exit(2);
            }
        },
        Err(error) => {
            eprintln!(
                "error: invalid bind address {}:{}: {error}",
                cli.host, cli.port
            );
            std::process::exit(2);
        }
    };

    let listener = match TcpListener::bind(addr) {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("error: failed to bind {addr}: {error}");
            std::process::exit(1);
        }
    };
    if let Err(error) = listener.set_nonblocking(true) {
        eprintln!("error: failed to configure listener: {error}");
        std::process::exit(1);
    }

    let tls_config = match (&cli.tls_cert, &cli.tls_key) {
        (Some(cert), Some(key)) => {
            match axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key).await {
                Ok(config) => Some(config),
                Err(error) => {
                    eprintln!("error: failed to load TLS certificate/key: {error}");
                    std::process::exit(1);
                }
            }
        }
        _ => None,
    };

    let state = Arc::new(AppState::new(host_token, viewer_token));
    let app = build_router(state.clone());

    let public_url = resolve_public_url(&cli, scheme, addr);
    let page_url = resolve_page_url(&cli, &public_url);
    let encoded_server = percent_encode(&public_url);
    let viewer_query = if state.viewer_token.is_empty() {
        String::new()
    } else {
        format!("&viewer_token={}", percent_encode(&state.viewer_token))
    };
    println!("STRM listening on {scheme}://{addr}");
    println!("Host token: {}", state.host_token);
    if !state.viewer_token.is_empty() {
        println!("Viewer token: {}", state.viewer_token);
    }
    println!(
        "Host URL: {page_url}/?server={encoded_server}&token={}{viewer_query}",
        state.host_token
    );
    println!("Viewer URL: {page_url}/?server={encoded_server}{viewer_query}");
    println!(
        "Static page: {page_url}/ (can be hosted externally; pass ?server=<server-url>&token=<host-token> and optionally &viewer_token=<viewer-token>)"
    );

    let handle = axum_server::Handle::new();
    let shutdown_handle = handle.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("\nShutting down...");
            shutdown_handle.graceful_shutdown(Some(Duration::from_secs(2)));
        }
    });

    let serve_result = if let Some(config) = tls_config {
        match axum_server::from_tcp(listener) {
            Ok(server) => {
                let acceptor = axum_server::tls_rustls::RustlsAcceptor::new(config)
                    .acceptor(axum_server::accept::NoDelayAcceptor::new());
                server
                    .acceptor(acceptor)
                    .handle(handle)
                    .serve(app.into_make_service())
                    .await
            }
            Err(error) => Err(error),
        }
    } else {
        match axum_server::from_tcp(listener) {
            Ok(server) => {
                server
                    .acceptor(axum_server::accept::NoDelayAcceptor::new())
                    .handle(handle)
                    .serve(app.into_make_service())
                    .await
            }
            Err(error) => Err(error),
        }
    };

    if let Err(error) = serve_result {
        eprintln!("error: server stopped: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use serde_json::Value;
    use tokio::net::TcpStream as TokioTcpStream;
    use tokio_tungstenite::tungstenite::Message as WsMessage;
    use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

    type TestWs = WebSocketStream<MaybeTlsStream<TokioTcpStream>>;

    async fn start_server(
        token: &str,
        viewer_token: &str,
    ) -> (
        SocketAddr,
        axum_server::Handle<SocketAddr>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let app = build_router(Arc::new(AppState::new(
            token.to_string(),
            viewer_token.to_string(),
        )));
        let handle = axum_server::Handle::<SocketAddr>::new();
        let server = axum_server::from_tcp(listener)
            .unwrap()
            .handle(handle.clone());
        let join = tokio::spawn(async move {
            let _ = server.serve(app.into_make_service()).await;
        });
        (addr, handle, join)
    }

    async fn connect(addr: SocketAddr, path: &str) -> TestWs {
        let (ws, _) = connect_async(format!("ws://{addr}{path}")).await.unwrap();
        ws
    }

    async fn next_msg(ws: &mut TestWs) -> WsMessage {
        let item = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("timed out waiting for ws message");
        item.expect("ws stream ended").expect("ws error")
    }

    async fn next_status(ws: &mut TestWs) -> Value {
        loop {
            if let WsMessage::Text(text) = next_msg(ws).await {
                let value: Value = serde_json::from_str(&text).expect("valid json");
                if value["type"] == "status" {
                    return value;
                }
                if value["type"] == "error" {
                    panic!("unexpected server error: {value}");
                }
            }
        }
    }

    async fn next_binary(ws: &mut TestWs) -> Vec<u8> {
        loop {
            if let WsMessage::Binary(data) = next_msg(ws).await {
                return data.to_vec();
            }
        }
    }

    fn test_config_msg(w: u32, h: u32, fps: u32) -> Bytes {
        let avcc = [
            1, 0x42, 0xe0, 0x2a, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x42, 0xe0, 0x2a, 0x01, 0x00, 0x02,
            0x68, 0xce,
        ];
        let mut b = bytes::BytesMut::new();
        use bytes::BufMut;
        b.put_u8(protocol::MSG_CONFIG);
        b.put_u32(w);
        b.put_u32(h);
        b.put_u32(fps);
        b.put_u32(avcc.len() as u32);
        b.put_slice(&avcc);
        b.freeze()
    }

    fn test_frame_msg(keyframe: bool, timestamp_us: u64, payload: &[u8]) -> Bytes {
        use bytes::BufMut;
        let mut b = bytes::BytesMut::new();
        b.put_u8(protocol::MSG_FRAME);
        b.put_u8(if keyframe { protocol::FLAG_KEYFRAME } else { 0 });
        b.put_u64(timestamp_us);
        b.put_u32(payload.len() as u32);
        b.put_slice(payload);
        b.freeze()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_relays_stream_tracks_viewers_and_handles_auth() {
        let (addr, handle, join) = start_server("secret-token", "").await;

        // HTTP: page and public status are served.
        let http = tokio::task::spawn_blocking(move || {
            fn get(addr: SocketAddr, path: &str) -> (u16, String) {
                use std::io::{Read, Write};
                let mut stream = std::net::TcpStream::connect(addr).unwrap();
                write!(
                    stream,
                    "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                let mut buf = String::new();
                stream.read_to_string(&mut buf).unwrap();
                let status = buf
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|code| code.parse().ok())
                    .unwrap_or(0);
                (status, buf)
            }
            (get(addr, "/"), get(addr, "/api/status"))
        })
        .await
        .unwrap();
        assert_eq!(http.0 .0, 200);
        assert!(http.0 .1.contains("STRM"));
        assert_eq!(http.1 .0, 200);
        assert!(http.1 .1.contains("\"host_connected\":false"));
        assert!(http.1 .1.contains("\"viewer_count\":0"));

        // Invalid host token is rejected before the WebSocket upgrade.
        let error = connect_async(format!("ws://{addr}/ws?token=wrong"))
            .await
            .unwrap_err();
        match error {
            tokio_tungstenite::tungstenite::Error::Http(response) => {
                assert_eq!(response.status(), 401);
            }
            other => panic!("expected HTTP 401, got {other:?}"),
        }

        // Host joins.
        let mut host = connect(addr, "/ws?token=secret-token").await;
        let status = next_status(&mut host).await;
        assert_eq!(status["host_connected"], true);
        assert_eq!(status["viewer_count"], 0);

        // Viewer joins; both sides see the count.
        let mut viewer1 = connect(addr, "/ws?client=tab1").await;
        let status = next_status(&mut viewer1).await;
        assert_eq!(status["viewer_count"], 1);
        assert_eq!(status["live"], false);
        let host_status = next_status(&mut host).await;
        assert_eq!(host_status["viewer_count"], 1);

        // Host publishes config, keyframe, delta.
        let config = test_config_msg(1920, 1080, 60);
        let key = test_frame_msg(true, 100, &[0, 0, 0, 2, 0x65, 0x88]);
        let delta = test_frame_msg(false, 200, &[0, 0, 0, 2, 0x41, 0x9a]);
        host.send(WsMessage::Binary(config.clone())).await.unwrap();
        let status = next_status(&mut viewer1).await;
        assert_eq!(status["live"], true);
        assert_eq!(status["width"], 1920);
        assert_eq!(status["fps"], 60);
        assert_eq!(status["viewer_count"], 1);
        host.send(WsMessage::Binary(key.clone())).await.unwrap();
        host.send(WsMessage::Binary(delta.clone())).await.unwrap();
        assert_eq!(next_binary(&mut viewer1).await, config.to_vec());
        assert_eq!(next_binary(&mut viewer1).await, key.to_vec());
        assert_eq!(next_binary(&mut viewer1).await, delta.to_vec());

        // Late viewer gets config and the full GOP.
        let mut viewer2 = connect(addr, "/ws?client=tab2").await;
        let status = next_status(&mut viewer2).await;
        assert_eq!(status["viewer_count"], 2);
        assert_eq!(next_binary(&mut viewer2).await, config.to_vec());
        assert_eq!(next_binary(&mut viewer2).await, key.to_vec());
        assert_eq!(next_binary(&mut viewer2).await, delta.to_vec());

        // A viewer cannot publish.
        viewer2
            .send(WsMessage::Binary(test_config_msg(10, 10, 10)))
            .await
            .unwrap();

        // Same client id reconnects: old connection is closed and count stays 2.
        let mut viewer1b = connect(addr, "/ws?client=tab1").await;
        let status = next_status(&mut viewer1b).await;
        assert_eq!(status["viewer_count"], 2);
        assert_eq!(next_binary(&mut viewer1b).await, config.to_vec());
        let old_closed = tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match viewer1.next().await {
                    None | Some(Ok(WsMessage::Close(_))) | Some(Err(_)) => break true,
                    Some(Ok(_)) => continue,
                }
            }
        })
        .await
        .unwrap_or(false);
        assert!(old_closed);

        // Host stops capture: stream goes idle, viewers stay connected.
        host.send(WsMessage::Text(r#"{"type":"stop"}"#.into()))
            .await
            .unwrap();
        let mut saw_idle = false;
        for _ in 0..6 {
            let status = next_status(&mut viewer2).await;
            if status["live"] == false {
                saw_idle = true;
                assert_eq!(status["viewer_count"], 2);
                break;
            }
        }
        assert!(saw_idle);

        // Host disconnects: viewers see the host go offline.
        drop(host);
        let mut saw_offline = false;
        for _ in 0..6 {
            let status = next_status(&mut viewer2).await;
            if status["host_connected"] == false {
                saw_offline = true;
                break;
            }
        }
        assert!(saw_offline);

        drop(viewer1b);
        drop(viewer2);
        handle.shutdown();
        let _ = join.await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn viewer_token_is_required_when_configured() {
        let (addr, handle, join) = start_server("host-secret", "viewer-secret").await;

        let auth = tokio::task::spawn_blocking(move || {
            fn get(addr: SocketAddr, path: &str) -> u16 {
                use std::io::{Read, Write};
                let mut stream = std::net::TcpStream::connect(addr).unwrap();
                write!(
                    stream,
                    "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                let mut buf = String::new();
                stream.read_to_string(&mut buf).unwrap();
                buf.lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .and_then(|code| code.parse().ok())
                    .unwrap_or(0)
            }
            (
                get(addr, "/api/viewer-auth"),
                get(addr, "/api/viewer-auth?viewer_token=wrong"),
                get(addr, "/api/viewer-auth?viewer_token=viewer-secret"),
            )
        })
        .await
        .unwrap();
        assert_eq!(auth, (401, 401, 204));

        // Viewers without the correct token are rejected before upgrade.
        for path in [
            "/ws",
            "/ws?client=tab1",
            "/ws?client=tab1&viewer_token=wrong",
        ] {
            let error = connect_async(format!("ws://{addr}{path}"))
                .await
                .unwrap_err();
            match error {
                tokio_tungstenite::tungstenite::Error::Http(response) => {
                    assert_eq!(response.status(), 401, "{path}");
                }
                other => panic!("expected HTTP 401 for {path}, got {other:?}"),
            }
        }

        // Host authentication is independent of the viewer token.
        let mut host = connect(addr, "/ws?token=host-secret").await;
        let status = next_status(&mut host).await;
        assert_eq!(status["host_connected"], true);

        // A viewer with the configured token can connect.
        let mut viewer = connect(addr, "/ws?client=tab1&viewer_token=viewer-secret").await;
        let status = next_status(&mut viewer).await;
        assert_eq!(status["viewer_count"], 1);
        assert_eq!(status["host_connected"], true);

        drop(viewer);
        drop(host);
        handle.shutdown();
        let _ = join.await;
    }
}
