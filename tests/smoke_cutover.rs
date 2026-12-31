#[path = "support/isolated_codex.rs"]
mod isolated_codex;

// End-to-end tests for local server health, Codex routing, Codex HTTP,
// and Codex WebSocket through in-process mock upstreams with isolated auth.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;
use claude_code_proxy::providers::codex::compaction::clear_all_compactions_for_tests;
use claude_code_proxy::providers::codex::continuation::clear_all_continuations_for_tests;
use claude_code_proxy::providers::codex::websocket::clear_codex_websocket_pool_for_tests;
use claude_code_proxy::{
    registry::Registry,
    server::{app, app_with_options},
};
use futures_util::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use tower::util::ServiceExt;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

static ENV_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

/// Serialize all env-var-mutating tests so they never run concurrently.
fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    // Recover from a poisoned mutex so a failing test doesn't cascade
    let m = ENV_LOCK.get_or_init(|| Mutex::new(()));
    match m.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// Write a valid Codex auth fixture under `config_dir`.
fn write_auth(config_dir: &Path) {
    let dir = config_dir.join("codex");
    std::fs::create_dir_all(&dir).unwrap();
    let expires: i64 = 4102444800000;
    let auth = json!({"access":"test-access","refresh":"test-refresh","expires":expires,"account_id":"acct_test"});
    std::fs::write(dir.join("auth.json"), serde_json::to_vec(&auth).unwrap()).unwrap();
}

struct EnvGuard {
    key: &'static str,
    previous: Option<std::ffi::OsString>,
}

impl EnvGuard {
    fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
        let previous = std::env::var_os(key);
        unsafe {
            std::env::set_var(key, value);
        }
        Self { key, previous }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        unsafe {
            match self.previous.take() {
                Some(value) => std::env::set_var(self.key, value),
                None => std::env::remove_var(self.key),
            }
        }
    }
}

fn messages_body(model: &str) -> Value {
    json!({
        "model": model,
        "max_tokens": 64,
        "messages": [{"role":"user","content":"hello"}]
    })
}

/// Send a minimal `POST /v1/messages` through the in-process app.
async fn call_messages(model: &str) -> Response {
    call_messages_body(messages_body(model)).await
}

async fn call_messages_body(body: Value) -> Response {
    call_messages_body_with_registry(Arc::new(Registry::default()), body).await
}

async fn call_messages_body_with_registry(registry: Arc<Registry>, body: Value) -> Response {
    let _no_proxy_env = EnvGuard::set("NO_PROXY", "127.0.0.1,localhost");
    send_json(app(registry), "/v1/messages", body).await
}

async fn send_json(router: axum::Router, path: &str, body: Value) -> Response {
    router
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header("content-type", "application/json")
                .header("x-claude-code-session-id", "smoke-session")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap()
}

fn write_config(config_dir: &Path, config: Value) {
    std::fs::write(config_dir.join("config.json"), config.to_string()).unwrap();
}

fn collect_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(root) else {
        return out;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.extend(collect_files(&path));
        } else {
            out.push(path);
        }
    }
    out
}

fn traffic_files(state_dir: &Path) -> Vec<PathBuf> {
    // Captures are asynchronous; finish accepted writes before inspecting files.
    assert!(claude_code_proxy::logging::flush_diagnostics(
        Duration::from_secs(2)
    ));
    collect_files(
        &state_dir
            .join("claude-code-proxy")
            .join("traffic")
            .join("smoke-session"),
    )
}

fn traffic_file<'a>(files: &'a [PathBuf], suffix: &str) -> &'a Path {
    files
        .iter()
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with(suffix))
        })
        .map(PathBuf::as_path)
        .unwrap_or_else(|| panic!("missing traffic artifact ending in {suffix}; files={files:?}"))
}

fn traffic_json(files: &[PathBuf], suffix: &str) -> Value {
    serde_json::from_slice(&std::fs::read(traffic_file(files, suffix)).unwrap()).unwrap()
}

/// Spawn a mock axum HTTP server that accepts requests at any path, calls
/// `handler(request_json)` and returns the handler's response body as a 200
/// with `content-type: text/event-stream`.
async fn spawn_http_upstream<F>(handler: F) -> String
where
    F: Fn(Value) -> Vec<u8> + Send + Sync + 'static,
{
    spawn_http_upstream_with_content_type("text/event-stream", handler).await
}

async fn spawn_http_upstream_with_content_type<F>(content_type: &'static str, handler: F) -> String
where
    F: Fn(Value) -> Vec<u8> + Send + Sync + 'static,
{
    let handler = Arc::new(handler);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    let app = axum::Router::new().fallback({
        let handler = handler.clone();
        move |body: String| {
            let handler = handler.clone();
            async move {
                let json: Value = serde_json::from_str(&body).unwrap_or_default();
                let response_bytes = handler(json);
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", content_type)
                    .body(Body::from(response_bytes))
                    .unwrap()
            }
        }
    });

    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });

    addr_str
}

async fn spawn_auto_fallback_usage_limit_upstream(
    websocket_attempts: Arc<AtomicUsize>,
    http_attempts: Arc<AtomicUsize>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
        let websocket_attempts = websocket_attempts.clone();
        let http_attempts = http_attempts.clone();
        async move {
            if request.headers().contains_key(http::header::UPGRADE) {
                websocket_attempts.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(StatusCode::BAD_REQUEST)
                    .body(Body::empty())
                    .unwrap()
            } else {
                http_attempts.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "text/event-stream")
                    .header("x-codex-primary-reset-after-seconds", "90")
                    .header("x-codex-primary-reset-at", "1788879437")
                    .header("x-codex-primary-window-minutes", "300")
                    .body(Body::from(codex_header_only_usage_limit_sse()))
                    .unwrap()
            }
        }
    });
    tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    format!("http://{addr}")
}

async fn spawn_truncated_http_upstream(body: &'static [u8]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let mut request = [0_u8; 8192];
        let _ = stream.read(&mut request).await;
        let headers = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len() + 4096
        );
        let _ = stream.write_all(headers.as_bytes()).await;
        let _ = stream.write_all(body).await;
        let _ = stream.shutdown().await;
    });

    format!("http://{addr}")
}

async fn spawn_retrying_http_upstream(
    first_body: Vec<u8>,
    success_body: Vec<u8>,
    truncate_first: bool,
    attempts: Arc<AtomicUsize>,
    websocket_attempts: Option<Arc<AtomicUsize>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut line = String::new();
            reader.read_line(&mut line).await.unwrap();
            let upgrade = line.starts_with("GET ");
            assert!(upgrade || line.starts_with("POST "), "{line:?}");
            loop {
                line.clear();
                assert!(reader.read_line(&mut line).await.unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
            }
            if upgrade {
                websocket_attempts
                    .as_ref()
                    .unwrap()
                    .fetch_add(1, Ordering::SeqCst);
                stream.write_all(b"HTTP/1.1 400 Bad Request\r\ncontent-length: 0\r\nconnection: close\r\n\r\n").await.unwrap();
                continue;
            }
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            let body = if attempt == 0 {
                first_body.as_slice()
            } else {
                success_body.as_slice()
            };
            let content_length = if attempt == 0 && truncate_first {
                body.len() + 4096
            } else {
                body.len()
            };
            let headers = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {content_length}\r\nconnection: close\r\n\r\n"
            );
            let _ = stream.write_all(headers.as_bytes()).await;
            let _ = stream.write_all(body).await;
            let _ = stream.shutdown().await;
        }
    });

    format!("http://{addr}")
}

#[allow(clippy::await_holding_lock)]
async fn assert_codex_http_structural_body_error(first_body: Vec<u8>, tool_committed: bool) {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let success_body = concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_retry\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_retry\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"retry succeeded\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_retry\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
    )
    .as_bytes()
    .to_vec();
    let upstream =
        spawn_retrying_http_upstream(first_body, success_body, true, attempts.clone(), None).await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("retried stream must finish")
    .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        if tool_committed { 1 } else { 2 },
        "stream body: {text}"
    );
    if tool_committed {
        assert!(text.contains("call_structural"), "stream body: {text}");
        assert!(
            text.contains(r#""type":"api_error""#),
            "stream body: {text}"
        );
        assert_eq!(text.matches("event: error").count(), 1);
        assert!(!text.contains("retry succeeded"), "stream body: {text}");
        assert!(!text.contains("event: message_stop"), "stream body: {text}");
    } else {
        assert!(text.contains("retry succeeded"), "stream body: {text}");
        assert!(!text.contains("event: error"), "stream body: {text}");
        assert_eq!(text.matches("event: message_stop").count(), 1);
    }
    assert_eq!(text.matches("event: message_start").count(), 1);
}

#[allow(clippy::await_holding_lock)]
async fn assert_codex_http_presemantic_retry(first_response: Vec<u8>) {
    assert_codex_http_presemantic_retry_with_quota(first_response, None).await;
}

#[allow(clippy::await_holding_lock)]
async fn assert_codex_http_presemantic_retry_with_quota(
    first_response: Vec<u8>,
    failed_attempt_percent: Option<u64>,
) {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let first_response = Arc::new(first_response);
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        let first_response = first_response.clone();
        move |_body: Value| {
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                first_response.as_ref().clone()
            } else {
                concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_retry\"}}\n\n",
                    "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_retry\"}}\n\n",
                    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"retry succeeded\"}\n\n",
                    "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_retry\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
                )
                .as_bytes()
                .to_vec()
            }
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("retried stream must finish")
    .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert_eq!(attempts.load(Ordering::SeqCst), 2, "stream body: {text}");
    assert!(text.contains("retry succeeded"), "stream body: {text}");
    assert!(!text.contains("event: error"), "stream body: {text}");
    assert_eq!(text.matches("event: message_start").count(), 1);
    assert_eq!(text.matches("event: message_stop").count(), 1);
    if let Some(percent) = failed_attempt_percent {
        let global = claude_code_proxy::providers::codex::rate_limits::latest().unwrap();
        assert_eq!(global["rate_limits"]["primary"]["used_percent"], percent);
        assert!(!text.contains("codex_rate_limits"), "stream body: {text}");
    }
}

/// Spawn a mock WebSocket server that accepts one connection, captures the
/// first text message, and responds with Codex WebSocket events that
/// accumulate to `"codex websocket ok"`.
async fn spawn_websocket_upstream(captured: Arc<Mutex<Option<Value>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await
            && let Ok(ws) = tokio_tungstenite::accept_async(stream).await
        {
            let (mut sender, mut receiver) = ws.split();

            // Read the incoming response.create message
            if let Some(Ok(Message::Text(text))) = receiver.next().await
                && let Ok(json) = serde_json::from_str::<Value>(&text)
            {
                let _ = captured.lock().map(|mut g| *g = Some(json));
            }

            // Send Codex Responses events as WebSocket text messages
            let events = [
                r#"{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_up"}}"#,
                r#"{"type":"response.output_text.delta","output_index":0,"delta":"codex websocket ok"}"#,
                r#"{"type":"response.output_item.done","output_index":0,"item":{"type":"message"}}"#,
                r#"{"type":"response.completed","response":{"id":"resp_1","usage":{"input_tokens":5,"output_tokens":2}}}"#,
            ];

            for event in &events {
                let _ = sender.send(Message::Text(event.to_string())).await;
            }
        }
    });

    addr_str
}

async fn spawn_websocket_usage_limit_upstream(attempts: Arc<AtomicUsize>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await
            && let Ok(mut websocket) = tokio_tungstenite::accept_async(stream).await
        {
            let _ = websocket.next().await;
            attempts.fetch_add(1, Ordering::SeqCst);
            let event = codex_usage_limit_event("usage_limit_reached");
            let _ = websocket.send(Message::Text(event.to_string())).await;
        }
    });
    format!("http://{addr}")
}

/// Reproduce the Codex subscription-credit response observed in production:
/// the included window is exhausted, but usable credits remain and the model
/// still completes the response after the rate-limit snapshot.
async fn spawn_websocket_credited_rate_limit_upstream() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await
            && let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await
        {
            let _ = ws.next().await;
            let events = [
                r#"{"type":"codex.rate_limits","rate_limits":{"allowed":false,"limit_reached":true,"primary":{"used_percent":100,"window_minutes":10080,"reset_after_seconds":509821}},"credits":{"has_credits":true,"unlimited":false,"balance":null}}"#,
                r#"{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_up"}}"#,
                r#"{"type":"response.output_text.delta","output_index":0,"delta":"credited codex ok"}"#,
                r#"{"type":"response.output_item.done","output_index":0,"item":{"type":"message"}}"#,
                r#"{"type":"response.completed","response":{"id":"resp_1","usage":{"input_tokens":5,"output_tokens":2}}}"#,
            ];

            for event in &events {
                let _ = ws.send(Message::Text(event.to_string())).await;
            }
        }
    });

    addr_str
}

async fn spawn_websocket_delayed_terminal_upstream() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await
            && let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await
        {
            let _ = ws.next().await;
            let early_events = [
                r#"{"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_up"}}"#,
                r#"{"type":"response.output_text.delta","output_index":0,"delta":"early chunk"}"#,
            ];
            for event in &early_events {
                let _ = ws.send(Message::Text(event.to_string())).await;
            }

            tokio::time::sleep(Duration::from_secs(2)).await;

            let terminal_events = [
                r#"{"type":"response.output_item.done","output_index":0,"item":{"type":"message"}}"#,
                r#"{"type":"response.completed","response":{"id":"resp_1","usage":{"input_tokens":5,"output_tokens":2}}}"#,
            ];
            for event in &terminal_events {
                let _ = ws.send(Message::Text(event.to_string())).await;
            }
        }
    });

    addr_str
}

async fn spawn_websocket_error_upstream(message: &'static str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        if let Ok((stream, _)) = listener.accept().await
            && let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await
        {
            let _ = ws.next().await;
            let event = json!({
                "type": "error",
                "status": 400,
                "error": {
                    "type": "invalid_request_error",
                    "code": "context_length_exceeded",
                    "param": "input",
                    "message": message
                }
            });
            let _ = ws.send(Message::Text(event.to_string())).await;
        }
    });

    addr_str
}

async fn spawn_websocket_sequence_upstream(captured: Arc<Mutex<Vec<Value>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        let texts = ["first", "second", "third"];
        let mut handled = 0usize;
        while handled < texts.len() {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                return;
            };
            let (mut sender, mut receiver) = ws.split();

            while handled < texts.len() {
                let Some(text) = (loop {
                    match receiver.next().await {
                        Some(Ok(Message::Text(text))) => break Some(text),
                        Some(Ok(Message::Ping(data))) => {
                            let _ = sender.send(Message::Pong(data)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break None,
                    }
                }) else {
                    break;
                };
                if let Ok(json) = serde_json::from_str::<Value>(&text) {
                    let _ = captured.lock().map(|mut g| g.push(json));
                }

                let idx = handled;
                let response_text = texts[idx];
                let response_id = format!("resp_{}", idx + 1);
                let events = [
                    json!({
                        "type":"response.output_item.added",
                        "output_index":0,
                        "item":{"type":"message","id":format!("msg_up_{idx}")}
                    }),
                    json!({
                        "type":"response.output_text.delta",
                        "output_index":0,
                        "delta":response_text
                    }),
                    json!({
                        "type":"response.output_item.done",
                        "output_index":0,
                        "item":{"type":"message"}
                    }),
                    json!({
                        "type":"response.completed",
                        "response":{"id":response_id,"usage":{"input_tokens":5,"output_tokens":2}}
                    }),
                ];

                for event in &events {
                    let _ = sender.send(Message::Text(event.to_string())).await;
                }
                handled += 1;
            }
        }
    });

    addr_str
}

async fn spawn_websocket_previous_missing_then_retry_upstream(
    captured: Arc<Mutex<Vec<Value>>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        let mut handled = 0usize;
        while handled < 3 {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                return;
            };
            let (mut sender, mut receiver) = ws.split();

            while handled < 3 {
                let Some(text) = (loop {
                    match receiver.next().await {
                        Some(Ok(Message::Text(text))) => break Some(text),
                        Some(Ok(Message::Ping(data))) => {
                            let _ = sender.send(Message::Pong(data)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break None,
                    }
                }) else {
                    break;
                };
                if let Ok(json) = serde_json::from_str::<Value>(&text) {
                    let _ = captured.lock().map(|mut g| g.push(json));
                }

                if handled == 1 {
                    let rate_limits = json!({
                        "type": "codex.rate_limits",
                        "rate_limits": {"limit_reached": false}
                    });
                    let _ = sender.send(Message::Text(rate_limits.to_string())).await;
                    let event = json!({
                        "type": "error",
                        "error": {
                            "code": "previous_response_not_found",
                            "message": "previous response not found",
                            "status": 400
                        }
                    });
                    let _ = sender.send(Message::Text(event.to_string())).await;
                    handled += 1;
                    break;
                }

                let response_text = if handled == 0 { "first" } else { "retry" };
                let response_id = if handled == 0 { "resp_1" } else { "resp_retry" };
                let events = [
                    json!({
                        "type":"response.output_item.added",
                        "output_index":0,
                        "item":{"type":"message","id":format!("msg_up_{handled}")}
                    }),
                    json!({
                        "type":"response.output_text.delta",
                        "output_index":0,
                        "delta":response_text
                    }),
                    json!({
                        "type":"response.output_item.done",
                        "output_index":0,
                        "item":{"type":"message"}
                    }),
                    json!({
                        "type":"response.completed",
                        "response":{"id":response_id,"usage":{"input_tokens":5,"output_tokens":2}}
                    }),
                ];

                for event in &events {
                    let _ = sender.send(Message::Text(event.to_string())).await;
                }
                handled += 1;
            }
        }
    });

    addr_str
}

async fn spawn_websocket_close_then_retry_upstream(captured: Arc<Mutex<Vec<Value>>>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        let mut handled = 0usize;
        while handled < 3 {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                return;
            };
            let (mut sender, mut receiver) = ws.split();

            while handled < 3 {
                let Some(text) = (loop {
                    match receiver.next().await {
                        Some(Ok(Message::Text(text))) => break Some(text),
                        Some(Ok(Message::Ping(data))) => {
                            let _ = sender.send(Message::Pong(data)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break None,
                    }
                }) else {
                    break;
                };
                if let Ok(json) = serde_json::from_str::<Value>(&text) {
                    let _ = captured.lock().map(|mut g| g.push(json));
                }

                if handled == 1 {
                    for event in [
                        json!({
                            "type": "response.created",
                            "response": {"id": "resp_aborted"}
                        }),
                        json!({
                            "type": "response.output_item.added",
                            "output_index": 0,
                            "item": {
                                "type": "function_call",
                                "call_id": "call_aborted",
                                "name": "Read"
                            }
                        }),
                    ] {
                        let _ = sender.send(Message::Text(event.to_string())).await;
                    }
                    handled += 1;
                    let _ = sender.close().await;
                    break;
                }

                let response_text = if handled == 0 { "first" } else { "retry" };
                let response_id = if handled == 0 { "resp_1" } else { "resp_retry" };
                let events = [
                    json!({
                        "type":"response.output_item.added",
                        "output_index":0,
                        "item":{"type":"message","id":format!("msg_close_{handled}")}
                    }),
                    json!({
                        "type":"response.output_text.delta",
                        "output_index":0,
                        "delta":response_text
                    }),
                    json!({
                        "type":"response.output_item.done",
                        "output_index":0,
                        "item":{"type":"message"}
                    }),
                    json!({
                        "type":"response.completed",
                        "response":{"id":response_id,"usage":{"input_tokens":5,"output_tokens":2}}
                    }),
                ];

                for event in &events {
                    let _ = sender.send(Message::Text(event.to_string())).await;
                }
                handled += 1;
            }
        }
    });

    addr_str
}

async fn spawn_websocket_empty_completion_then_retry_upstream(
    captured: Arc<Mutex<Vec<Value>>>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        let mut handled = 0usize;
        while handled < 3 {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                return;
            };
            let (mut sender, mut receiver) = ws.split();

            while handled < 3 {
                let Some(text) = (loop {
                    match receiver.next().await {
                        Some(Ok(Message::Text(text))) => break Some(text),
                        Some(Ok(Message::Ping(data))) => {
                            let _ = sender.send(Message::Pong(data)).await;
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(_)) => {}
                        Some(Err(_)) | None => break None,
                    }
                }) else {
                    break;
                };
                if let Ok(json) = serde_json::from_str::<Value>(&text) {
                    let _ = captured.lock().map(|mut g| g.push(json));
                }

                if handled == 1 {
                    let event = json!({
                        "type": "response.completed",
                        "response": {
                            "id": "resp_empty",
                            "status": "completed",
                            "incomplete_details": null,
                            "usage": {"input_tokens": 5, "output_tokens": 0}
                        }
                    });
                    let _ = sender.send(Message::Text(event.to_string())).await;
                    handled += 1;
                    continue;
                }

                let response_text = if handled == 0 { "first" } else { "retry" };
                let response_id = if handled == 0 { "resp_1" } else { "resp_retry" };
                let events = [
                    json!({
                        "type":"response.output_item.added",
                        "output_index":0,
                        "item":{"type":"message","id":format!("msg_empty_{handled}")}
                    }),
                    json!({
                        "type":"response.output_text.delta",
                        "output_index":0,
                        "delta":response_text
                    }),
                    json!({
                        "type":"response.output_item.done",
                        "output_index":0,
                        "item":{"type":"message"}
                    }),
                    json!({
                        "type":"response.completed",
                        "response":{"id":response_id,"usage":{"input_tokens":5,"output_tokens":2}}
                    }),
                ];

                for event in &events {
                    let _ = sender.send(Message::Text(event.to_string())).await;
                }
                handled += 1;
            }
        }
    });

    addr_str
}

/// Upstream that answers every request with a terminal-only completion,
/// so the proxy's bounded retry loop always exhausts.
async fn spawn_websocket_always_empty_completion_upstream(
    request_count: Arc<std::sync::atomic::AtomicUsize>,
) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let addr_str = format!("http://{addr}");

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let Ok(ws) = tokio_tungstenite::accept_async(stream).await else {
                return;
            };
            let (mut sender, mut receiver) = ws.split();
            let request_count = request_count.clone();

            tokio::spawn(async move {
                while let Some(message) = receiver.next().await {
                    match message {
                        Ok(Message::Text(_)) => {
                            request_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let event = json!({
                                "type": "response.completed",
                                "response": {
                                    "id": "resp_empty",
                                    "status": "completed",
                                    "incomplete_details": null,
                                    "usage": {"input_tokens": 5, "output_tokens": 0}
                                }
                            });
                            if sender.send(Message::Text(event.to_string())).await.is_err() {
                                return;
                            }
                        }
                        Ok(Message::Ping(data)) => {
                            let _ = sender.send(Message::Pong(data)).await;
                        }
                        Ok(_) => {}
                        Err(_) => return,
                    }
                }
            });
        }
    });

    addr_str
}

// ---------------------------------------------------------------------------
// Health and routing smoke tests (no env var mutation needed)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn smoke_healthz_returns_ok() {
    let app = app(Arc::new(Registry::default()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap();
    assert_eq!(body, json!({"ok": true}));
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn smoke_codex_model_routes_to_real_provider() {
    if isolated_codex::rerun_without_credentials("smoke_codex_model_routes_to_real_provider") {
        return;
    }
    let _guard = env_lock();
    let response = call_messages("gpt-5.5").await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Not authenticated")
    );
}

#[test]
fn smoke_codex_model_is_registered() {
    let _guard = env_lock();
    // Routing must not send inference using credentials from the developer's profile.
    assert!(claude_code_proxy::registry::supports_model("gpt-5.5"));
}

// ---------------------------------------------------------------------------
// Codex HTTP smoke: mock upstream verifies request shape and returns
// Responses SSE events.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn smoke_codex_http_messages_uses_mock_upstream() {
    if isolated_codex::rerun_without_credentials("smoke_codex_http_messages_uses_mock_upstream") {
        return;
    }
    let config = claude_code_proxy::paths::config_dir();

    let captured = Arc::new(Mutex::new(None));
    let upstream = spawn_http_upstream({
        let captured = captured.clone();
        move |body: Value| {
            let _ = captured.lock().map(|mut g| *g = Some(body));
            concat!(
                "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_up\"}}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"codex http ok\"}\n\n",
                "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
            )
            .as_bytes()
            .to_vec()
        }
    })
    .await;

    write_config(
        &config,
        json!({"aliasProvider":"kimi", "codex":{"baseUrl":upstream, "transport":"http"}}),
    );
    write_auth(&config);
    let router = app(Arc::new(Registry::default()));
    for (requested, expected) in [("gpt-5.5", "gpt-5.5"), ("sonnet[1m]", "gpt-5.6-terra")] {
        let response = send_json(router.clone(), "/v1/messages", messages_body(requested)).await;

        assert_eq!(response.status(), StatusCode::OK);
        let value: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(value["content"][0]["text"], "codex http ok");

        let sent = captured.lock().unwrap().take().unwrap();
        assert_eq!(sent["model"], expected);
        assert_eq!(sent["stream"], true);
    }
}

#[tokio::test]
async fn smoke_codex_native_responses_preserves_parallel_tool_calls() {
    if isolated_codex::rerun_without_credentials(
        "smoke_codex_native_responses_preserves_parallel_tool_calls",
    ) {
        return;
    }
    let config = claude_code_proxy::paths::config_dir();

    let captured = Arc::new(Mutex::new(None));
    let upstream = spawn_http_upstream_with_content_type("application/json", {
        let captured = captured.clone();
        move |body: Value| {
            let _ = captured.lock().map(|mut guard| *guard = Some(body));
            br#"{"id":"resp_1","object":"response","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}"#.to_vec()
        }
    })
    .await;

    write_config(&config, json!({"codex":{"baseUrl":upstream}}));
    write_auth(&config);
    let response = send_json(
        app_with_options(Arc::new(Registry::default()), None, true),
        "/v1/responses",
        json!({
            "model":"gpt-5.4",
            "input":"hello",
            "instructions":"You are a helpful AI assistant tasked with summarizing conversations",
            "tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}],
            "tool_choice":"none",
            "parallel_tool_calls":false
        }),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[http::header::CONTENT_TYPE],
        "application/json"
    );
    let body: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["status"], "completed");
    let sent = captured.lock().unwrap().clone().unwrap();
    assert_eq!(sent["parallel_tool_calls"], false);
    assert_eq!(sent["tools"][0]["name"], "lookup");
    assert_eq!(sent["tool_choice"], "none");
}

#[tokio::test]
async fn smoke_native_openai_surfaces_keep_wire_formats_and_chat_lite_lane() {
    use claude_code_proxy::monitor::{EndpointKind, MonitorHandle, RequestStatus};

    const SSE: &str = concat!(
        "data: {\"type\":\"codex.rate_limits\",\"rate_limits\":{\"primary\":{\"used_percent\":17}}}\n\n",
        "event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp_openai\",\"model\":\"gpt-5.6-sol\"}}\n\n",
        "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"sequence_number\":1,\"delta\":\"local wire text\"}\n\n",
        "event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":2,\"response\":{\"id\":\"resp_openai\",\"status\":\"completed\",\"usage\":{\"input_tokens\":2,\"output_tokens\":1}}}\n\n",
    );
    if isolated_codex::rerun_without_credentials(
        "smoke_native_openai_surfaces_keep_wire_formats_and_chat_lite_lane",
    ) {
        return;
    }
    let config = claude_code_proxy::paths::config_dir();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}/responses", upstream.local_addr().unwrap());
    let mock = axum::Router::new().route(
        "/responses",
        axum::routing::post({
            let captured = captured.clone();
            move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                let lite = headers
                    .get("x-openai-internal-codex-responses-lite")
                    .is_some_and(|value| value == "true");
                captured.lock().unwrap().push((lite, body));
                ([("content-type", "text/event-stream")], SSE)
            }
        }),
    );
    tokio::spawn(async move { axum::serve(upstream, mock).await.unwrap() });
    // Chat keeps its model-defined lane even when fullLane is enabled for Responses.
    write_config(
        &config,
        json!({"codex":{"baseUrl":upstream_url, "fullLane":true}}),
    );
    write_auth(&config);
    let monitor = MonitorHandle::new(10);
    let router = app_with_options(Arc::new(Registry::default()), Some(monitor.clone()), true);

    let mut quotas = Vec::new();
    for (path, endpoint, payload) in [
        (
            "/v1/chat/completions",
            EndpointKind::ChatCompletions,
            json!({"model":"gpt-5.6-sol-fast[1m]","messages":[{"role":"user","content":"hello"}],"stream":true,"stream_options":{"include_usage":true}}),
        ),
        (
            "/v1/chat/completions",
            EndpointKind::ChatCompletions,
            json!({"model":"gpt-5.6-sol-fast[1m]","messages":[{"role":"user","content":"hello"}]}),
        ),
        (
            "/v1/responses",
            EndpointKind::Responses,
            json!({"model":"gpt-5.6-sol-fast[1m]","input":"hello","stream":true}),
        ),
    ] {
        // Seed different telemetry each time so every ingress must publish.
        claude_code_proxy::providers::codex::rate_limits::record_event(
            &json!({"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":18}}}),
        );
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(path)
                    .header("content-type", "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        {
            let sent = captured.lock().unwrap();
            let (lite, body) = sent.last().unwrap();
            assert_eq!(body["model"], "gpt-5.6-sol", "{path}");
            assert_eq!(body["service_tier"], "priority", "{path}");
            if endpoint == EndpointKind::Responses {
                assert!(!lite, "Responses honors the fullLane opt-in");
            } else {
                assert!(lite, "Chat retains its model-defined Lite lane");
                assert_eq!(body["parallel_tool_calls"], false);
                assert_eq!(body["stream"], true);
                assert_eq!(body["store"], false);
            }
        }
        let request_id = response.headers()["request-id"]
            .to_str()
            .unwrap()
            .to_string();
        let wire = response.into_body().collect().await.unwrap().to_bytes();
        if endpoint == EndpointKind::Responses {
            assert_eq!(wire.as_ref(), SSE.as_bytes());
        } else if payload["stream"] == true {
            let sse = std::str::from_utf8(&wire).unwrap();
            assert!(sse.contains("chat.completion.chunk"));
            assert!(sse.contains("local wire text"));
            assert!(sse.contains("\"total_tokens\":3"));
            assert!(sse.ends_with("data: [DONE]\n\n"));
        } else {
            let completion: Value = serde_json::from_slice(&wire).unwrap();
            assert_eq!(completion["object"], "chat.completion");
            assert_eq!(
                completion["choices"][0]["message"]["content"],
                "local wire text"
            );
            assert_eq!(completion["usage"]["total_tokens"], 3);
        }
        let telemetry = router
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/usage")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let telemetry: Value =
            serde_json::from_slice(&telemetry.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        quotas.push(telemetry["codex"]["rate_limits"]["primary"]["used_percent"].as_u64());
        let snapshot = monitor.snapshot();
        let recorded = snapshot
            .recent
            .iter()
            .find(|r| r.request_id == request_id)
            .unwrap();
        assert_eq!(recorded.endpoint, endpoint);
        assert_eq!(recorded.status, RequestStatus::Completed);
        assert_eq!(recorded.provider.as_deref(), Some("codex"));
        assert_eq!(
            recorded.model.as_deref(),
            Some("gpt-5.6-sol-fast → gpt-5.6-sol")
        );
        assert!(recorded.delivery.body_finished_at.is_some());
    }
    assert_eq!(captured.lock().unwrap().len(), 3);
    assert_eq!(
        quotas,
        vec![Some(17); 3],
        "streaming Chat, buffered Chat, Native Responses SSE"
    );
}

#[test]
fn smoke_native_openai_surfaces_ignore_parent_upstream_and_proxy() {
    let parent = TempDir::new().unwrap();
    let closed = "http://127.0.0.1:1";
    assert_cmd::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "smoke_native_openai_surfaces_keep_wire_formats_and_chat_lite_lane",
        ])
        .env_clear()
        .env("HOME", parent.path())
        .env("USERPROFILE", parent.path())
        .env("XDG_CONFIG_HOME", parent.path())
        .env("XDG_STATE_HOME", parent.path())
        .env("CCP_CONFIG_DIR", parent.path())
        .env("CCP_CODEX_BASE_URL", closed)
        .env("CCP_CODEX_FULL_LANE", "0")
        .env("HTTP_PROXY", closed)
        .env("HTTPS_PROXY", closed)
        .env("ALL_PROXY", closed)
        .timeout(Duration::from_secs(15))
        .assert()
        .success()
        .stdout(predicates::str::contains("1 passed"));
}

/// Resets the retry-delay override even when the test panics, so later tests
/// in this process keep real backoff behavior.
struct ZeroRetryDelayGuard;

impl ZeroRetryDelayGuard {
    fn enable() -> Self {
        claude_code_proxy::retry::set_zero_retry_delay_for_tests(true);
        ZeroRetryDelayGuard
    }
}

impl Drop for ZeroRetryDelayGuard {
    fn drop(&mut self) {
        claude_code_proxy::retry::set_zero_retry_delay_for_tests(false);
    }
}

fn empty_completion_sse() -> Vec<u8> {
    concat!(
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_empty\",",
        "\"status\":\"completed\",\"incomplete_details\":null,",
        "\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"
    )
    .as_bytes()
    .to_vec()
}

fn empty_message_completion_sse() -> Vec<u8> {
    concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,",
        "\"item\":{\"type\":\"message\",\"id\":\"msg_empty\"}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,",
        "\"item\":{\"type\":\"message\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_empty\",",
        "\"status\":\"completed\",\"incomplete_details\":null,",
        "\"usage\":{\"input_tokens\":5,\"output_tokens\":0}}}\n\n"
    )
    .as_bytes()
    .to_vec()
}

fn codex_usage_limit_event(error_type: &str) -> Value {
    json!({
        "type": "error",
        "status_code": 429,
        "error": {
            "type": error_type,
            "message": "The usage limit has been reached",
            "resets_at": 1788879437u64,
            "resets_in_seconds": 9568
        },
        "headers": {
            "X-Codex-Primary-Window-Minutes": "300",
            "X-Codex-Primary-Reset-After-Seconds": "9569",
            "X-Codex-Secondary-Window-Minutes": "10080",
            "X-Codex-Secondary-Reset-After-Seconds": "596369"
        }
    })
}

fn codex_usage_limit_sse(error_type: &str) -> Vec<u8> {
    format!("data: {}\n\n", codex_usage_limit_event(error_type)).into_bytes()
}

fn codex_header_only_usage_limit_sse() -> Vec<u8> {
    format!(
        "data: {}\n\n",
        json!({
            "type": "error",
            "status_code": 429,
            "error": {
                "type": "usage_limit_reached",
                "message": "The usage limit has been reached",
                "resets_in_seconds": 90
            }
        })
    )
    .into_bytes()
}

async fn assert_usage_limit_response(response: Response) {
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(response.headers()["x-should-retry"], "false");
    assert_eq!(
        response.headers()["anthropic-ratelimit-unified-status"],
        "rejected"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-unified-reset"],
        "1788879437"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-unified-representative-claim"],
        "five_hour"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-unified-5h-status"],
        "rejected"
    );
    assert_eq!(
        response.headers()["anthropic-ratelimit-unified-5h-reset"],
        "1788879437"
    );
    assert!(
        !response
            .headers()
            .contains_key("anthropic-ratelimit-unified-7d-status")
    );
    assert!(!response.headers().contains_key(http::header::RETRY_AFTER));
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["type"], "rate_limit_error");
    assert_eq!(body["error"]["message"], "The usage limit has been reached");
}

fn buffered_success_sse(text: &str) -> Vec<u8> {
    format!(
        concat!(
            "data: {{\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{{\"type\":\"message\",\"id\":\"msg_up\"}}}}\n\n",
            "data: {{\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"{text}\"}}\n\n",
            "data: {{\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{{\"type\":\"message\"}}}}\n\n",
            "data: {{\"type\":\"response.completed\",\"response\":{{\"id\":\"resp_1\",\"usage\":{{\"input_tokens\":5,\"output_tokens\":2}}}}}}\n\n"
        ),
        text = text
    )
    .into_bytes()
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_usage_limit_event_fast_fails_live_request() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            attempts.fetch_add(1, Ordering::SeqCst);
            codex_usage_limit_sse("usage_limit_reached")
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_usage_limit_response(response).await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_header_only_usage_limit_event_fast_fails_live_request() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mock = axum::Router::new().fallback({
        let attempts = attempts.clone();
        move || {
            let attempts = attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "text/event-stream")
                    .header("x-codex-primary-reset-after-seconds", "90")
                    .header("x-codex-primary-reset-at", "1788879437")
                    .header("x-codex-primary-window-minutes", "300")
                    .body(Body::from(codex_header_only_usage_limit_sse()))
                    .unwrap()
            }
        }
    });
    tokio::spawn(async move {
        axum::serve(listener, mock).await.ok();
    });

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", format!("http://{addr}"));
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_usage_limit_response(response).await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_usage_limit_event_fast_fails_buffered_request() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            attempts.fetch_add(1, Ordering::SeqCst);
            codex_usage_limit_sse("usage_limit_reached")
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages("gpt-5.5").await;

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_usage_limit_response(response).await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_empty_completion() {
    let _guard = env_lock();
    let _delay_guard = ZeroRetryDelayGuard::enable();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt == 0 {
                empty_completion_sse()
            } else {
                buffered_success_sse("buffered retry ok")
            }
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");

    let response = call_messages("gpt-5.5").await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_text = String::from_utf8_lossy(&body);

    assert_eq!(status, StatusCode::OK, "body: {body_text}");
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["content"][0]["text"], "buffered retry ok");
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "empty completion must trigger one retry"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_empty_message_completion() {
    let _guard = env_lock();
    let _delay_guard = ZeroRetryDelayGuard::enable();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt == 0 {
                empty_message_completion_sse()
            } else {
                buffered_success_sse("empty message retry ok")
            }
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");

    let response = call_messages("gpt-5.5").await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_text = String::from_utf8_lossy(&body);

    assert_eq!(status, StatusCode::OK, "body: {body_text}");
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["content"][0]["text"], "empty message retry ok");
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_stream_retries_empty_completion() {
    let _guard = env_lock();
    let _delay_guard = ZeroRetryDelayGuard::enable();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            let attempt = attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if attempt == 0 {
                empty_completion_sse()
            } else {
                buffered_success_sse("buffered stream retry ok")
            }
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");

    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"one"}]
    }))
    .await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_text = String::from_utf8_lossy(&body);

    assert_eq!(status, StatusCode::OK, "body: {body_text}");
    assert!(
        body_text.contains("buffered stream retry ok"),
        "expected retried text in SSE body: {body_text}"
    );
    assert!(
        !body_text.contains(r#""input_tokens":0"#),
        "message_start should expose the request token estimate: {body_text}"
    );
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 2);
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_empty_completions_exhaust_to_service_unavailable() {
    let _guard = env_lock();
    let _delay_guard = ZeroRetryDelayGuard::enable();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            empty_completion_sse()
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");

    let response = call_messages("gpt-5.5").await;
    let status = response.status();
    let should_retry = response.headers().get("x-should-retry").cloned();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_text = String::from_utf8_lossy(&body);

    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "exhausted empty completions must surface an explicit error: {body_text}"
    );
    assert_eq!(
        should_retry.as_ref().and_then(|v| v.to_str().ok()),
        Some("false"),
        "the proxy already retried; the client must not multiply it"
    );
    assert!(
        body_text.contains("Codex completed without producing output"),
        "unexpected exhaustion body: {body_text}"
    );
    // Initial attempt plus MAX_EMPTY_COMPLETION_RETRIES retries.
    assert_eq!(
        attempts.load(std::sync::atomic::Ordering::SeqCst),
        11,
        "retry loop must stay bounded"
    );
}

#[tokio::test]
async fn smoke_auto_review_uses_codex_default_and_configured_override() {
    if isolated_codex::rerun_without_credentials(
        "smoke_auto_review_uses_codex_default_and_configured_override",
    ) {
        return;
    }
    let config = claude_code_proxy::paths::config_dir();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = spawn_http_upstream({
        let captured = captured.clone();
        move |body: Value| {
            captured.lock().unwrap().push(body);
            concat!(
                "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_up\"}}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"review ok\"}\n\n",
                "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
            )
            .as_bytes()
            .to_vec()
        }
    })
    .await;

    let configure = |auto_review_model: Option<&str>| {
        write_config(
            &config,
            json!({
                "autoReviewModel":auto_review_model,
                "codex":{"baseUrl":upstream, "transport":"http", "model":"gpt-5.6-sol"}
            }),
        );
    };
    configure(None);
    write_auth(&config);
    let router = app(Arc::new(Registry::default()));
    let classifier_body = || {
        json!({
            "model": "gpt-5.6-sol",
            "max_tokens": 64,
            "stream": false,
            "system": [{
                "type": "text",
                "text": "You are a security monitor for autonomous AI coding agents.\n\n## Context"
            }],
            "messages": [{"role":"user","content":"review this Bash command"}],
            "tools": []
        })
    };

    let classifier = send_json(router.clone(), "/v1/messages", classifier_body()).await;
    assert_eq!(classifier.status(), StatusCode::OK);
    let _ = axum::body::to_bytes(classifier.into_body(), usize::MAX)
        .await
        .unwrap();

    {
        configure(Some("gpt-5.6-terra"));
        let classifier = send_json(router.clone(), "/v1/messages", classifier_body()).await;
        assert_eq!(classifier.status(), StatusCode::OK);
        let _ = axum::body::to_bytes(classifier.into_body(), usize::MAX)
            .await
            .unwrap();
    }

    for unsupported in ["grok-4.7", "unknown-review-model"] {
        configure(Some(unsupported));
        let response = send_json(router.clone(), "/v1/messages", classifier_body()).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(body["error"]["type"], "invalid_request_error");
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .starts_with(&format!("Unknown model \"{unsupported}\"."))
        );
    }

    configure(None);
    let normal = send_json(router, "/v1/messages", messages_body("gpt-5.6-sol")).await;
    assert_eq!(normal.status(), StatusCode::OK);
    let _ = axum::body::to_bytes(normal.into_body(), usize::MAX)
        .await
        .unwrap();

    let sent = captured.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert_eq!(sent[0]["model"], "gpt-6-luna");
    assert_eq!(sent[1]["model"], "gpt-5.6-terra");
    assert_eq!(sent[2]["model"], "gpt-5.6-sol");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_compact_text_fast_fails_usage_limit() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |body: Value| {
            attempts.fetch_add(1, Ordering::SeqCst);
            assert!(!body.to_string().contains("compaction_trigger"));
            codex_usage_limit_sse("usage_limit_reached")
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let _compaction_env = EnvGuard::set("CCP_CODEX_SERVER_COMPACTION", "1");
    let response = call_messages_body(json!({
        "model": "gpt-5.6-sol",
        "max_tokens": 64,
        "system": "You are Claude Code.",
        "messages": [
            {"role":"user","content":"old conversation"},
            {"role":"assistant","content":[
                {"type":"tool_use","id":"tool-1","name":"Read","input":{}}
            ]},
            {"role":"user","content":[
                {"type":"tool_result","tool_use_id":"tool-1","content":"result"},
                {"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nYour task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests."}
            ]}
        ]
    }))
    .await;

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_usage_limit_response(response).await;
}

#[tokio::test]
async fn smoke_codex_standalone_search_is_owned_by_direct_agent() {
    if isolated_codex::rerun_without_credentials(
        "smoke_codex_standalone_search_is_owned_by_direct_agent",
    ) {
        return;
    }
    const FORK_A: &str = "<system-reminder>\nThis is a one-off response - there will be no follow-up turns\n</system-reminder>\nSide question A";
    const FORK_B: &str = "<system-reminder>\nThis is a one-off response - there will be no follow-up turns\n</system-reminder>\nSide question B";
    const AGENT_WITH_MARKER: &str = "<system-reminder>\nThis is a one-off response - there will be no follow-up turns\n</system-reminder>\nAgent question";
    let config = claude_code_proxy::paths::config_dir();
    write_auth(&config);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_url = format!("http://{}/responses", listener.local_addr().unwrap());
    let captured = Arc::new(Mutex::new(Vec::new()));
    let mock = axum::Router::new().route(
        "/alpha/search",
        axum::routing::post({
            let captured = captured.clone();
            move |headers: http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                let captured = captured.clone();
                async move {
                    captured.lock().unwrap().push((headers, body));
                    axum::Json(json!({"output":"served the search","results":[]}))
                }
            }
        }),
    );
    let upstream = tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    write_config(&config, json!({"codex":{"baseUrl":upstream_url}}));
    let proxy = app(Arc::new(Registry::default()));
    let search = |query: &'static str,
                  session: &'static str,
                  agents: &'static [&'static str],
                  parent: Option<&'static str>| {
        let proxy = proxy.clone();
        async move {
            let mut builder = Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .header("content-type", "application/json")
                .header("x-claude-code-session-id", session);
            for agent in agents {
                builder = builder.header("x-claude-code-agent-id", *agent);
            }
            if let Some(parent) = parent {
                builder = builder.header("x-claude-code-parent-agent-id", parent);
            }
            let body = json!({
                "model":"gpt-5.6-sol", "max_tokens":64,
                "messages":[{"role":"user","content":query}],
                "tools":[{"type":"web_search_20250305","name":"web_search"}],
                "tool_choice":{"type":"tool","name":"web_search"}
            });
            let response = proxy
                .oneshot(builder.body(Body::from(body.to_string())).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{query}");
            let body = response.into_body().collect().await.unwrap().to_bytes();
            assert!(String::from_utf8_lossy(&body).contains("served the search"));
        }
    };
    tokio::join!(
        search("first agent", "search-main", &["agent-a"], None),
        search("second agent", "search-main", &["agent-b"], Some("agent-a")),
        search(
            "agent again",
            "search-main",
            &["agent-a"],
            Some("different-parent")
        ),
        search("different session", "search-other", &["agent-a"], None),
        search("main search", "search-main", &[], None),
        search(FORK_A, "search-main", &[], None),
        search(FORK_B, "search-main", &[], None),
        search(AGENT_WITH_MARKER, "search-main", &["agent-a"], None),
        search(
            "ambiguous one",
            "search-main",
            &["agent-a", "agent-b"],
            None
        ),
        search(
            "ambiguous two",
            "search-main",
            &["agent-a", "agent-b"],
            None
        ),
    );
    upstream.abort();
    let captured = captured.lock().unwrap();
    let mut ids = std::collections::BTreeMap::new();
    for (headers, body) in captured.iter() {
        let query = body["commands"]["search_query"][0]["q"].as_str().unwrap();
        let id = body["id"].as_str().unwrap();
        ids.insert(query, id);
        assert_eq!(headers["session_id"], id);
        assert_eq!(headers["session-id"], id);
        assert_eq!(headers["x-client-request-id"], id);
        assert_eq!(
            headers["x-codex-window-id"].to_str().unwrap(),
            format!("{id}:0")
        );
    }
    assert_eq!(ids.len(), 10);
    assert_eq!(ids[FORK_A], ids[FORK_B]);
    assert_ne!(ids[FORK_A], ids["main search"]);
    assert_ne!(ids[FORK_A], ids["first agent"]);
    assert_eq!(ids[AGENT_WITH_MARKER], ids["first agent"]);
    assert_eq!(ids["main search"], "search-main");
    assert_eq!(ids["first agent"], ids["agent again"]);
    assert_ne!(ids["first agent"], ids["second agent"]);
    assert_ne!(ids["first agent"], ids["different session"]);
    assert_ne!(ids["first agent"], ids["main search"]);
    assert_ne!(ids["ambiguous one"], ids["ambiguous two"]);
    assert!(ids["ambiguous one"].starts_with("search-"));
    assert!(ids["ambiguous two"].starts_with("search-"));
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_compact_text_uses_one_generation() {
    let _guard = env_lock();
    let _full_lane_env = EnvGuard::set("CCP_CODEX_FULL_LANE", "0");
    clear_all_compactions_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = spawn_http_upstream({
        let captured = captured.clone();
        move |body: Value| {
            captured.lock().unwrap().push(body);
            concat!(
                "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_up\"}}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"<summary>portable summary</summary>\"}\n\n",
                "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_compact\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
            ).as_bytes().to_vec()
        }
    }).await;
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    for stream in [false, true] {
        for legacy in ["0", "1"] {
            captured.lock().unwrap().clear();
            let _legacy = EnvGuard::set("CCP_CODEX_SERVER_COMPACTION", legacy);
            let response = call_messages_body(json!({
                "model": "gpt-5.6-sol", "max_tokens": 64, "stream": stream,
                "system": "You are Claude Code.",
                "tools": [{"name":"Read","input_schema":{"type":"object"}}, {"type":"web_search_20250305","name":"web_search"}],
                "tool_choice": {"type":"tool","name":"web_search"},
                "messages": [
                    {"role":"user","content":"old conversation"},
                    {"role":"assistant","content":[{"type":"tool_use","id":"tool-1","name":"Read","input":{}}]},
                    {"role":"user","content":[
                        {"type":"tool_result","tool_use_id":"tool-1","content":"historical result"},
                        {"type":"text","text":"CRITICAL: Respond with TEXT ONLY. Do NOT call any tools.\n\nYour task is to create a detailed summary of the conversation so far, paying close attention to the user's explicit requests. Focus on the migration."}
                    ]}
                ]
            })).await;
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            if stream {
                let text = String::from_utf8(bytes.to_vec()).unwrap();
                assert!(text.contains("<summary>portable summary</summary>"));
                assert!(text.contains("event: message_stop"));
            } else {
                let value: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    value["content"][0]["text"],
                    "<summary>portable summary</summary>"
                );
            }
            let requests = captured.lock().unwrap();
            assert_eq!(requests.len(), 1, "stream={stream}, legacy={legacy}");
            let sent = &requests[0];
            assert_eq!(sent["model"], "gpt-5.6-sol");
            assert!(
                sent.get("client_metadata").is_some(),
                "compact stays on Lite"
            );
            assert!(sent.get("tools").is_none());
            assert!(!sent.to_string().contains("additional_tools"));
            assert!(!sent.to_string().contains("compaction_trigger"));
            assert!(sent.to_string().contains("historical result"));
            assert!(sent.to_string().contains("Focus on the migration."));
        }
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_context_window_error_requests_compaction() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let upstream = spawn_http_upstream(|_body: Value| {
        "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"message\":\"input exceeds context window\"}}}\n\n"
            .as_bytes()
            .to_vec()
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages("gpt-5.5").await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["type"], "error");
    assert_eq!(value["error"]["type"], "request_too_large");
    assert!(
        value["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("input exceeds context window")),
        "response body: {}",
        String::from_utf8_lossy(&body)
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_traffic_capture_writes_upstream_artifacts() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    let state = TempDir::new().unwrap();
    write_auth(config.path());

    let upstream = spawn_http_upstream(|_body: Value| {
        concat!(
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_up\"}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"codex http ok\"}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
        )
        .as_bytes()
        .to_vec()
    })
    .await;

    let _traffic_env = EnvGuard::set("CCP_TRAFFIC_LOG", "1");
    let _state_env = EnvGuard::set("XDG_STATE_HOME", state.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages("gpt-5.5").await;

    assert_eq!(response.status(), StatusCode::OK);
    let files = traffic_files(state.path());
    let request = traffic_json(&files, "020-upstream-request.json");
    assert_eq!(request["model"], "gpt-5.5");

    let metadata = traffic_json(&files, "021-upstream-request-metadata.json");
    assert_eq!(metadata["transport"], "http");
    assert!(
        metadata["headers"]["authorization"]
            .as_str()
            .unwrap()
            .contains("redacted")
    );
    assert_eq!(
        traffic_json(&files, "030-upstream-response-headers.json")["status"],
        200
    );
    traffic_file(&files, "032-upstream-response-body.sse");
    traffic_file(&files, "040-upstream-event.json");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_stream_traffic_captures_downstream_events() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    let state = TempDir::new().unwrap();
    write_auth(config.path());

    let upstream = spawn_http_upstream(|_body: Value| {
        concat!(
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_up\"}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"codex stream ok\"}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
        )
        .as_bytes()
        .to_vec()
    })
    .await;

    let _traffic_env = EnvGuard::set("CCP_TRAFFIC_LOG", "1");
    let _state_env = EnvGuard::set("XDG_STATE_HOME", state.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("message_stop"), "stream body: {text}");

    let files = traffic_files(state.path());
    let downstream = traffic_json(&files, "050-downstream-event.json");
    assert!(downstream.get("event").is_some());
    assert!(downstream.get("data").is_some());
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_stream_returns_before_upstream_completion() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let release = Arc::new(tokio::sync::Notify::new());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream = format!("http://{addr}");
    let mock = axum::Router::new().fallback({
        let release = release.clone();
        move |_body: String| {
            let release = release.clone();
            async move {
                let stream = futures_util::stream::unfold(0_u8, move |state| {
                    let release = release.clone();
                    async move {
                        match state {
                            0 => Some((
                                Ok::<_, std::convert::Infallible>(bytes::Bytes::from_static(
                                    concat!(
                                        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_up\"}}\n\n",
                                        "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"incremental ok\"}\n\n"
                                    )
                                    .as_bytes(),
                                )),
                                1,
                            )),
                            1 => {
                                release.notified().await;
                                Some((
                                    Ok(bytes::Bytes::from_static(concat!(
                                        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
                                        "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n"
                                    ).as_bytes())),
                                    2,
                                ))
                            }
                            _ => None,
                        }
                    }
                });
                http::Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }
        }
    });
    tokio::spawn(async move {
        axum::serve(listener, mock).await.ok();
    });

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        call_messages_body(json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role":"user","content":"hello"}]
        })),
    )
    .await
    .expect("CCP must return streaming headers before upstream completion");
    assert_eq!(response.status(), StatusCode::OK);

    let mut body = response.into_body();
    let first = tokio::time::timeout(Duration::from_millis(200), body.frame())
        .await
        .expect("initial Anthropic heartbeat must arrive before upstream completion")
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    let first = String::from_utf8(first.to_vec()).unwrap();
    assert!(first.contains("event: message_start"));
    assert!(first.contains("event: ping"));
    assert!(first.contains("incremental ok"));

    release.notify_one();
    let rest = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    let rest = String::from_utf8(rest.to_vec()).unwrap();
    assert!(rest.contains("event: message_stop"), "stream body: {rest}");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_overload_after_control_events() {
    assert_codex_http_presemantic_retry(
        concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_failed\"}}\n\n",
            "data: {\"type\":\"response.in_progress\",\"response\":{\"id\":\"resp_failed\"}}\n\n",
            "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"type\":\"overloaded_error\",\"message\":\"Our servers are currently overloaded. Please try again later.\",\"retry_after\":0}}}\n\n"
        )
        .as_bytes()
        .to_vec(),
    )
    .await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_rate_limit_after_control_events() {
    assert_codex_http_presemantic_retry_with_quota(
        concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_limited\"}}\n\n",
            "data: {\"type\":\"codex.rate_limits\",\"rate_limits\":{\"limit_reached\":true,\"primary\":{\"reset_after_seconds\":0,\"used_percent\":53}}}\n\n"
        )
        .as_bytes()
        .to_vec(),
        Some(53),
    )
    .await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_transient_rate_limit_with_reset_clock() {
    assert_codex_http_presemantic_retry(codex_usage_limit_sse("rate_limit_exceeded")).await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_transient_failure_after_control_events() {
    assert_codex_http_presemantic_retry(
        concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_transient\"}}\n\n",
            "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"type\":\"server_error\",\"status\":503,\"message\":\"temporarily unavailable\",\"retry_after\":0}}}\n\n"
        )
        .as_bytes()
        .to_vec(),
    )
    .await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_presemantic_eof() {
    assert_codex_http_presemantic_retry(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_truncated\"}}\n\n"
            .as_bytes()
            .to_vec(),
    )
    .await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_retries_body_error_after_structural_message() {
    assert_codex_http_structural_body_error(
        concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_structural\"}}\n\n",
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_structural\"}}\n\n"
        )
        .as_bytes()
        .to_vec(),
        false,
    )
    .await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_body_error_after_committed_tool_never_resends() {
    assert_codex_http_structural_body_error(
        concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_structural\"}}\n\n",
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_structural\",\"name\":\"Read\"}}\n\n"
        )
        .as_bytes()
        .to_vec(),
        true,
    )
    .await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_incomplete_after_text_is_an_error() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let upstream = spawn_http_upstream(|_body: Value| {
        concat!(
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_partial\"}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"partial output\"}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
            "data: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"content_filter\"}}}\n\n"
        )
        .as_bytes()
        .to_vec()
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("partial output"), "stream body: {text}");
    assert!(text.contains("event: error"), "stream body: {text}");
    assert!(text.contains("content_filter"), "stream body: {text}");
    assert!(!text.contains("event: message_stop"), "stream body: {text}");
    assert!(
        !text.contains("\"stop_reason\":\"max_tokens\""),
        "stream body: {text}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_preserves_permanent_policy_failure() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            attempts.fetch_add(1, Ordering::SeqCst);
            "data: {\"type\":\"response.failed\",\"response\":{\"status\":\"failed\",\"error\":{\"code\":\"cyber_policy\",\"message\":\"request rejected by policy\"}}}\n\n"
                .as_bytes()
                .to_vec()
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages("gpt-5.5").await;

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["error"]["type"], "invalid_request_error");
    assert_eq!(value["error"]["message"], "request rejected by policy");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_rate_limit_snapshot_does_not_end_response() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            attempts.fetch_add(1, Ordering::SeqCst);
            concat!(
                "data: {\"type\":\"codex.rate_limits\",\"rate_limits\":{\"limit_reached\":true,\"primary\":{\"reset_after_seconds\":60}}}\n\n",
                "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_after_rate\"}}\n\n",
                "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"completed after telemetry\"}\n\n",
                "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_after_rate\",\"status\":\"completed\"}}\n\n"
            )
            .as_bytes()
            .to_vec()
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "stream body: {text}");
    assert!(
        text.contains("completed after telemetry"),
        "stream body: {text}"
    );
    assert!(
        text.contains(r#""codex_rate_limits":{"limit_reached":true}"#),
        "the winning attempt must retain its snapshot: {text}"
    );
    assert!(text.contains("event: message_stop"), "stream body: {text}");
    assert!(!text.contains("event: error"), "stream body: {text}");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_usage_limit_status_fast_fails_live_request() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream = format!("http://{addr}");
    let mock = axum::Router::new().fallback({
        let attempts = attempts.clone();
        move || {
            let attempts = attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(StatusCode::TOO_MANY_REQUESTS)
                    .header("content-type", "application/json")
                    .header("x-codex-primary-window-minutes", "300")
                    .header("x-codex-primary-reset-after-seconds", "9568")
                    .body(Body::from(
                        json!({
                            "error": {
                                "type": "usage_limit_reached",
                                "message": "The usage limit has been reached",
                                "resets_at": 1788879437u64,
                                "resets_in_seconds": 9568
                            }
                        })
                        .to_string(),
                    ))
                    .unwrap()
            }
        }
    });
    tokio::spawn(async move {
        axum::serve(listener, mock).await.ok();
    });

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_usage_limit_response(response).await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_bounds_initial_status_retries() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let upstream = format!("http://{addr}");
    let mock = axum::Router::new().fallback({
        let attempts = attempts.clone();
        move || {
            let attempts = attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                http::Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .header("retry-after", "0")
                    .body(Body::empty())
                    .unwrap()
            }
        }
    });
    tokio::spawn(async move {
        axum::serve(listener, mock).await.ok();
    });

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(attempts.load(Ordering::SeqCst), 4);
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_live_decode_failure_cannot_prove_precommit() {
    let _guard = env_lock();
    for corrupt in [b"data: not-json\n\n".as_slice(), b"data: \xff\n\n"] {
        let posts = Arc::new(AtomicUsize::new(0));
        let body = [corrupt, BUFFERED_TEXT_DELTA.as_bytes()].concat();
        let upstream = spawn_retrying_http_upstream(
            body,
            buffered_success_sse("unexpected replay"),
            false,
            posts.clone(),
            None,
        )
        .await;
        let (status, wire) = retry_fixture_messages(&upstream, true).await;
        assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{wire}");
        assert!(wire.contains("Codex SSE frame contains invalid"), "{wire}");
    }
}

const BUFFERED_TEXT_DELTA: &str = concat!(
    "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_partial\"}}\n\n",
    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"partial answer\"}\n\n",
);
const BUFFERED_TOOL_START: &str = "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"lookup\"}}\n\n";

async fn retry_fixture_messages(upstream: &str, stream: bool) -> (StatusCode, String) {
    let (status, _, wire) = retry_fixture_messages_with_headers(upstream, stream).await;
    (status, wire)
}

async fn retry_fixture_messages_with_headers(
    upstream: &str,
    stream: bool,
) -> (StatusCode, http::HeaderMap, String) {
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5", "max_tokens": 64, "stream": stream,
        "messages": [{"role":"user","content":"fixture input"}]
    }))
    .await;
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    (
        parts.status,
        parts.headers,
        String::from_utf8(bytes.to_vec()).unwrap(),
    )
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_review_buffered_success_validates_the_entire_tail() {
    let _guard = env_lock();
    let success = buffered_success_sse("fixture original answer");
    let mut outcomes = Vec::new();
    let quota = codex_usage_limit_sse("usage_limit_reached");
    for (tail, expected_status, expected_text) in [
        ("", StatusCode::OK, "fixture original answer"),
        (
            "event: ping\ndata: {\"type\":\"ping\"}\n\ndata: [DONE]\n\n",
            StatusCode::OK,
            "fixture original answer",
        ),
        (
            "data: [\n\n",
            StatusCode::BAD_GATEWAY,
            "malformed Codex event JSON",
        ),
        (
            BUFFERED_TEXT_DELTA,
            StatusCode::BAD_GATEWAY,
            "after the terminal Codex response event",
        ),
        (
            std::str::from_utf8(&quota).unwrap(),
            StatusCode::BAD_GATEWAY,
            "multiple terminal Codex response events",
        ),
    ] {
        let posts = Arc::new(AtomicUsize::new(0));
        let upstream = spawn_retrying_http_upstream(
            [success.as_slice(), tail.as_bytes()].concat(),
            buffered_success_sse("unexpected replay"),
            false,
            posts.clone(),
            None,
        )
        .await;
        let (status, wire) = retry_fixture_messages(&upstream, false).await;
        assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
        outcomes.push((status, wire, expected_status, expected_text));
    }
    let wrong = outcomes
        .iter()
        .filter(|(status, wire, expected_status, expected_text)| {
            status != expected_status || !wire.contains(expected_text)
        })
        .collect::<Vec<_>>();
    assert!(wrong.is_empty(), "unexpected responses: {wrong:?}");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_review_buffered_overload_survives_unfinished_tail_at_eof() {
    let _guard = env_lock();
    // An unfinished trailing frame cannot erase the preceding typed refusal.
    let first_body = b"data: {\"type\":\"response.failed\",\"error\":{\"code\":\"server_is_overloaded\",\"message\":\"fixture overload\",\"retry_after\":120}}\n\ndata: {\"type\":\"ping\"}\n";
    let posts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_retrying_http_upstream(
        first_body.to_vec(),
        buffered_success_sse("unexpected replay"),
        false,
        posts.clone(),
        None,
    )
    .await;
    let (status, headers, wire) = retry_fixture_messages_with_headers(&upstream, false).await;
    assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
    assert_eq!(status.as_u16(), 529, "{wire}");
    assert_eq!(headers[http::header::RETRY_AFTER], "120");
    let body: Value = serde_json::from_str(&wire).unwrap();
    assert_eq!(body["error"]["type"], "overloaded_error");
    assert_eq!(body["error"]["message"], "fixture overload");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_http_date_wins_over_messages_body_delay() {
    let _guard = env_lock();
    for (status, content_type, first_body) in [
        (
            503,
            "application/json",
            r#"{"error":{"type":"server_error","message":"fixture busy","retry_after":0}}"#,
        ),
        (
            200,
            "text/event-stream",
            "data: {\"type\":\"response.failed\",\"error\":{\"type\":\"server_error\",\"message\":\"fixture busy\",\"retry_after\":0}}\n\n",
        ),
    ] {
        for stream in [false, true] {
            let posts = Arc::new(AtomicUsize::new(0));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let upstream = format!("http://{}", listener.local_addr().unwrap());
            let deadline =
                httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(120));
            let app = axum::Router::new().fallback({
                let posts = posts.clone();
                let deadline = deadline.clone();
                move |request: Request<Body>| async move {
                    assert_eq!(request.method(), Method::POST);
                    if posts.fetch_add(1, Ordering::SeqCst) == 0 {
                        Response::builder()
                            .status(status)
                            .header("content-type", content_type)
                            .header("retry-after", deadline)
                            .body(Body::from(first_body))
                            .unwrap()
                    } else {
                        Response::builder()
                            .header("content-type", "text/event-stream")
                            .body(Body::from(buffered_success_sse("unexpected replay")))
                            .unwrap()
                    }
                }
            });
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let (status, wire) = retry_fixture_messages(&upstream, stream).await;
            server.abort();
            assert_eq!(posts.load(Ordering::SeqCst), 1, "stream={stream}: {wire}");
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{wire}");
            let body: Value = serde_json::from_str(&wire).unwrap();
            assert_eq!(body["error"]["message"], "fixture busy");
        }
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_live_preserves_nonretryable_terminal_before_bad_frame() {
    let _guard = env_lock();
    for output in ["", BUFFERED_TEXT_DELTA] {
        let posts = Arc::new(AtomicUsize::new(0));
        let body = format!(
            "{output}data: {{\"type\":\"response.failed\",\"error\":{{\"code\":\"context_length_exceeded\",\"message\":\"fixture context limit\"}}}}\n\ndata: [\n\n"
        );
        let upstream = spawn_retrying_http_upstream(
            body.into_bytes(),
            buffered_success_sse("unexpected replay"),
            false,
            posts.clone(),
            None,
        )
        .await;
        let (status, wire) = retry_fixture_messages(&upstream, true).await;
        assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
        assert!(wire.contains("fixture context limit"), "{wire}");
        if output.is_empty() {
            assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
            let body: Value = serde_json::from_str(&wire).unwrap();
            assert_eq!(body["error"]["type"], "request_too_large");
        } else {
            assert_eq!(status, StatusCode::OK);
            assert!(wire.contains("partial answer"), "{wire}");
            assert_eq!(wire.matches("event: error").count(), 1, "{wire}");
            assert!(!wire.contains("event: message_stop"), "{wire}");
        }
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_buffered_keeps_terminal_across_whitespace_and_body_error() {
    let _guard = env_lock();
    let posts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_retrying_http_upstream(
        b"data:  \t\r\n\r\ndata: {\"type\":\"response.failed\",\"error\":{\"code\":\"invalid_request_error\",\"message\":\"fixture validation failed\"}}\n\ndata: [\n\n".to_vec(),
        buffered_success_sse("unexpected replay"),
        true,
        posts.clone(),
        None,
    )
    .await;
    let (status, wire) = retry_fixture_messages(&upstream, false).await;
    assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
    assert_eq!(status, StatusCode::BAD_REQUEST, "{wire}");
    let body: Value = serde_json::from_str(&wire).unwrap();
    assert_eq!(body["error"]["message"], "fixture validation failed");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_buffered_observation_loss_is_not_precommit() {
    let _guard = env_lock();
    let mut large_comment = vec![b'x'; 8 * 1024 * 1024];
    large_comment[0] = b':';
    large_comment.extend_from_slice(b"\n\n");
    for mut body in [large_comment, b"data: [\n\n".to_vec()] {
        let posts = Arc::new(AtomicUsize::new(0));
        body.extend_from_slice(BUFFERED_TEXT_DELTA.as_bytes());
        let upstream = spawn_retrying_http_upstream(
            body,
            buffered_success_sse("unexpected replay"),
            true,
            posts.clone(),
            None,
        )
        .await;
        let (status, wire) = retry_fixture_messages(&upstream, false).await;
        assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{wire}");
        assert!(
            wire.contains("Transport error reading Codex response body"),
            "{wire}"
        );
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_buffered_requires_framed_completion_after_observation_loss() {
    let _guard = env_lock();
    let mut comment = vec![b'x'; 8 * 1024 * 1024];
    comment[0] = b':';
    comment.extend_from_slice(b"\n\n");
    let completion = buffered_success_sse("fixture original answer");
    let empty = empty_completion_sse();
    // A verified terminal before observation stops remains usable.
    for (body, expected_status) in [
        ([&completion[..], &comment].concat(), StatusCode::OK),
        (
            [&comment[..], &completion[..completion.len() - 1]].concat(),
            StatusCode::BAD_GATEWAY,
        ),
        (
            [&comment[..], &empty[..empty.len() - 1]].concat(),
            StatusCode::BAD_GATEWAY,
        ),
        (
            [&empty[..], b"data: [\n\n"].concat(),
            StatusCode::BAD_GATEWAY,
        ),
    ] {
        let posts = Arc::new(AtomicUsize::new(0));
        let upstream = spawn_retrying_http_upstream(
            body,
            buffered_success_sse("unexpected replay"),
            false,
            posts.clone(),
            None,
        )
        .await;
        let (status, wire) = retry_fixture_messages(&upstream, false).await;
        assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
        assert_eq!(status, expected_status, "{wire}");
        let body: Value = serde_json::from_str(&wire).unwrap();
        if expected_status == StatusCode::OK {
            assert_eq!(body["content"][0]["text"], "fixture original answer");
        } else {
            assert_eq!(body["type"], "error");
        }
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_buffered_keeps_first_terminal() {
    let _guard = env_lock();
    let context = b"data: {\"type\":\"response.failed\",\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"fixture context limit\"}}\n\n";
    let quota = codex_usage_limit_sse("usage_limit_reached");
    let overload = b"data: {\"type\":\"response.failed\",\"error\":{\"code\":\"server_is_overloaded\",\"message\":\"fixture overload\",\"retry_after\":120}}\n\n";
    for (first, second, want_status, want_type, want_message) in [
        (
            context.as_slice(),
            quota.as_slice(),
            413,
            "request_too_large",
            "fixture context limit",
        ),
        (
            context.as_slice(),
            overload.as_slice(),
            413,
            "request_too_large",
            "fixture context limit",
        ),
        (
            quota.as_slice(),
            context.as_slice(),
            429,
            "rate_limit_error",
            "The usage limit has been reached",
        ),
        (
            overload.as_slice(),
            quota.as_slice(),
            529,
            "overloaded_error",
            "fixture overload",
        ),
    ] {
        for tail in [b"".as_slice(), b"data: [\n\n"] {
            let posts = Arc::new(AtomicUsize::new(0));
            let upstream = spawn_retrying_http_upstream(
                [first, second, tail].concat(),
                buffered_success_sse("unexpected replay"),
                false,
                posts.clone(),
                None,
            )
            .await;
            let (status, wire) = retry_fixture_messages(&upstream, false).await;
            assert_eq!(posts.load(Ordering::SeqCst), 1, "{wire}");
            assert_eq!(status.as_u16(), want_status, "{wire}");
            let body: Value = serde_json::from_str(&wire).unwrap();
            assert_eq!(body["error"]["type"], want_type);
            assert_eq!(body["error"]["message"], want_message);
        }
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_messages_429_uses_framed_delay_after_whitespace() {
    let _guard = env_lock();
    let date = httpdate::fmt_http_date(std::time::SystemTime::now() + Duration::from_secs(120));
    for stream in [false, true] {
        for (retry_after, expected_posts) in [(json!(120), 1), (json!(date), 1), (json!(0), 2)] {
            let posts = Arc::new(AtomicUsize::new(0));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let upstream = format!("http://{}", listener.local_addr().unwrap());
            let body = format!(
                "data:  \t\r\n\r\ndata: {}\r\n\r\n",
                json!({
                    "type": "error", "status": 429, "message": "fixture busy", "retry_after": retry_after
                })
            );
            let app = axum::Router::new().fallback({
                let posts = posts.clone();
                move |request: Request<Body>| async move {
                    assert_eq!(request.method(), Method::POST);
                    if posts.fetch_add(1, Ordering::SeqCst) == 0 {
                        Response::builder()
                            .status(429)
                            .header("content-type", "text/event-stream")
                            .body(Body::from(body))
                            .unwrap()
                    } else {
                        Response::builder()
                            .header("content-type", "text/event-stream")
                            .body(Body::from(buffered_success_sse("fixture answer")))
                            .unwrap()
                    }
                }
            });
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let (status, wire) = retry_fixture_messages(&upstream, stream).await;
            server.abort();
            assert_eq!(posts.load(Ordering::SeqCst), expected_posts, "{wire}");
            if expected_posts == 1 {
                assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{wire}");
                let body: Value = serde_json::from_str(&wire).unwrap();
                assert_eq!(body["error"]["type"], "rate_limit_error");
                assert_eq!(body["error"]["message"], "fixture busy");
            } else if stream {
                assert_eq!(status, StatusCode::OK);
                assert_eq!(wire.matches("event: message_stop").count(), 1, "{wire}");
                assert!(wire.contains("fixture answer"), "{wire}");
            } else {
                assert_eq!(status, StatusCode::OK);
                let body: Value = serde_json::from_str(&wire).unwrap();
                assert_eq!(body["content"][0]["text"], "fixture answer");
            }
        }
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_unfinished_terminal_is_not_evidence() {
    let _guard = env_lock();
    let terminals = [
        "data: {\"type\":\"response.failed\",\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"fixture context limit\"}}\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n",
    ];
    let mut unexpected = Vec::new();
    for stream in [false, true] {
        for truncate in [false, true] {
            for terminal in terminals {
                let posts = Arc::new(AtomicUsize::new(0));
                let upstream = spawn_retrying_http_upstream(
                    terminal.as_bytes().to_vec(),
                    buffered_success_sse("unexpected replay"),
                    truncate,
                    posts.clone(),
                    None,
                )
                .await;
                let (status, wire) = retry_fixture_messages(&upstream, stream).await;
                let expected_error = if truncate {
                    "Transport error reading Codex response body"
                } else {
                    "incomplete frame"
                };
                let posts = posts.load(Ordering::SeqCst);
                if posts != 1
                    || status != StatusCode::BAD_GATEWAY
                    || !wire.contains(expected_error)
                    || wire.contains("fixture context limit")
                    || wire.contains("event: message_stop")
                {
                    unexpected.push((stream, truncate, terminal, posts, status, wire));
                }
            }
        }
    }
    assert!(
        unexpected.is_empty(),
        "unexpected responses: {unexpected:?}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_live_hidden_search_does_not_replay_typed_failure() {
    use claude_code_proxy::monitor::{MonitorHandle, RequestStatus};

    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let _traffic_env = EnvGuard::set("CCP_TRAFFIC_LOG", "1");
    let search = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"web_search_call\",\"id\":\"search_fixture\"}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"web_search_call\",\"id\":\"search_fixture\",\"status\":\"completed\",\"action\":{\"query\":\"fixture query\"}}}\n\n",
    );
    let mut unexpected = Vec::new();
    for (status, error_type, quota, header_only) in [
        (429, "rate_limit_error", false, false),
        (529, "overloaded_error", false, false),
        (429, "rate_limit_error", true, false),
        (429, "rate_limit_error", true, true),
    ] {
        let failure = if header_only {
            json!({"type":"error", "status_code":429, "error":{
                "type":"usage_limit_reached", "message":"The usage limit has been reached",
                "resets_in_seconds":9568
            }})
        } else if quota {
            codex_usage_limit_event("usage_limit_reached")
        } else {
            json!({"type":"error", "status":status, "message":"fixture typed refusal", "retry_after":0})
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream = format!("http://{}", listener.local_addr().unwrap());
        let posts = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().fallback({
            let posts = posts.clone();
            move |request: Request<Body>| async move {
                assert_eq!(request.method(), Method::POST);
                assert_eq!(
                    request.headers()[http::header::AUTHORIZATION],
                    "Bearer test-access"
                );
                let body = if posts.fetch_add(1, Ordering::SeqCst) == 0 {
                    format!("{search}data: {failure}\n\ndata: [\n\n").into_bytes()
                } else {
                    buffered_success_sse("unexpected replay")
                };
                let mut response = Response::builder().header("content-type", "text/event-stream");
                if header_only {
                    response = response
                        .header("x-codex-primary-window-minutes", "300")
                        .header("x-codex-primary-reset-after-seconds", "9568")
                        .header("x-codex-primary-reset-at", "1788879437");
                }
                response.body(Body::from(body)).unwrap()
            }
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let state = TempDir::new().unwrap();
        let _state_env = EnvGuard::set("XDG_STATE_HOME", state.path());
        let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
        let monitor = MonitorHandle::default();
        let router = app_with_options(Arc::new(Registry::default()), Some(monitor.clone()), false);
        let response = send_json(
            router,
            "/v1/messages",
            json!({
                "model": "gpt-5.5", "max_tokens": 64, "stream": true,
                "messages": [{"role":"user","content":"fixture input"}]
            }),
        )
        .await;
        let (parts, body) = response.into_parts();
        let wire = String::from_utf8(body.collect().await.unwrap().to_bytes().to_vec()).unwrap();
        server.abort();
        let posts = posts.load(Ordering::SeqCst);
        let expected_message = if quota {
            "The usage limit has been reached"
        } else {
            "fixture typed refusal"
        };
        let expected =
            json!({"type":"error", "error":{"type":error_type, "message":expected_message}});
        if posts != 1
            || parts.status.as_u16() != status
            || serde_json::from_str::<Value>(&wire).ok().as_ref() != Some(&expected)
        {
            unexpected.push((status, quota, posts, parts.status, wire));
            continue;
        }
        let snapshot = monitor.snapshot();
        assert_eq!(snapshot.recent.len(), 1);
        assert_eq!(snapshot.recent[0].status, RequestStatus::Failed);
        assert_eq!(snapshot.recent[0].http_status, Some(status));
        if quota {
            assert_eq!(parts.headers["x-should-retry"], "false");
            assert_eq!(
                parts.headers["anthropic-ratelimit-unified-5h-reset"],
                "1788879437"
            );
            assert!(!parts.headers.contains_key(http::header::RETRY_AFTER));
        } else {
            assert_eq!(parts.headers[http::header::RETRY_AFTER], "0");
            let files = traffic_files(state.path());
            let diagnostics = files
                .iter()
                .filter(|file| {
                    file.to_string_lossy()
                        .ends_with("060-codex-event-error.json")
                })
                .map(|file| serde_json::from_slice::<Value>(&std::fs::read(file).unwrap()).unwrap())
                .find(|diagnostic| diagnostic["source"] == "live_provider")
                .expect("provider failure capture");
            assert_eq!(diagnostics["phase"], "event_failure");
            assert_eq!(diagnostics["client_status"], status);
            assert_eq!(diagnostics["semantic_committed"], false);
        }
    }
    assert!(
        unexpected.is_empty(),
        "unexpected responses: {unexpected:?}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_live_preserves_typed_failure_after_delivered_text() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let mut unexpected = Vec::new();
    for (status, error_type) in [(429, "rate_limit_error"), (529, "overloaded_error")] {
        for (tail, truncate) in [("", false), ("data: [\n\n", false), ("", true)] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let upstream = format!("http://{}", listener.local_addr().unwrap());
            let posts = Arc::new(AtomicUsize::new(0));
            let (release, received_text) = tokio::sync::oneshot::channel();
            let server = tokio::spawn({
                let posts = posts.clone();
                async move {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let mut request = BufReader::new(&mut socket);
                    let mut line = String::new();
                    request.read_line(&mut line).await.unwrap();
                    assert!(line.starts_with("POST "), "{line:?}");
                    loop {
                        line.clear();
                        assert!(request.read_line(&mut line).await.unwrap() > 0);
                        if line == "\r\n" {
                            break;
                        }
                    }
                    posts.fetch_add(1, Ordering::SeqCst);
                    let failure = json!({
                        "type": "error", "status": status,
                        "message": "fixture typed refusal", "retry_after": 0,
                    });
                    let end = format!("data: {failure}\n\n{tail}");
                    let content_length =
                        BUFFERED_TEXT_DELTA.len() + end.len() + usize::from(truncate);
                    let headers = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncontent-length: {content_length}\r\nconnection: close\r\n\r\n"
                    );
                    socket.write_all(headers.as_bytes()).await.unwrap();
                    socket
                        .write_all(BUFFERED_TEXT_DELTA.as_bytes())
                        .await
                        .unwrap();
                    received_text.await.unwrap();
                    socket.write_all(end.as_bytes()).await.unwrap();
                    socket.shutdown().await.unwrap();
                    if listener.accept().await.is_ok() {
                        posts.fetch_add(1, Ordering::SeqCst);
                        panic!("a delivered text delta must close the retry window");
                    }
                }
            });
            let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
            let wire = tokio::time::timeout(Duration::from_secs(5), async {
                let response = call_messages_body(json!({
                    "model": "gpt-5.5", "max_tokens": 64, "stream": true,
                    "messages": [{"role":"user","content":"fixture input"}]
                }))
                .await;
                assert_eq!(response.status(), StatusCode::OK);
                let mut body = response.into_body();
                let mut wire = Vec::new();
                while !String::from_utf8_lossy(&wire).contains("partial answer") {
                    let frame = body.frame().await.expect("text must precede the refusal");
                    wire.extend_from_slice(&frame.unwrap().into_data().unwrap());
                }
                release.send(()).unwrap();
                wire.extend_from_slice(&body.collect().await.unwrap().to_bytes());
                String::from_utf8(wire).unwrap()
            })
            .await
            .expect("committed stream must terminate");
            server.abort();
            let error_events: Vec<Value> = wire
                .split("\n\n")
                .filter_map(|frame| frame.strip_prefix("event: error\ndata: "))
                .map(|data| serde_json::from_str(data).unwrap())
                .collect();
            let posts = posts.load(Ordering::SeqCst);
            if posts != 1
                || error_events.len() != 1
                || error_events[0]["error"]["type"] != error_type
                || error_events[0]["error"]["message"] != "fixture typed refusal"
                || wire.contains("event: message_delta")
                || wire.contains("event: message_stop")
            {
                unexpected.push((status, tail, truncate, posts, wire));
            }
        }
    }
    assert!(
        unexpected.is_empty(),
        "unexpected responses: {unexpected:?}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_retry_evidence_confirmed_precommit_transient_retries() {
    let _guard = env_lock();
    for stream in [false, true] {
        let posts = Arc::new(AtomicUsize::new(0));
        let upstream = spawn_retrying_http_upstream(
            b"data: {\"type\":\"response.failed\",\"error\":{\"type\":\"server_error\",\"message\":\"fixture busy\",\"retry_after\":0}}\n\n".to_vec(),
            buffered_success_sse("fixture success"),
            false,
            posts.clone(),
            None,
        )
        .await;
        let (status, wire) = retry_fixture_messages(&upstream, stream).await;
        assert_eq!(posts.load(Ordering::SeqCst), 2, "{wire}");
        assert_eq!(status, StatusCode::OK, "{wire}");
        assert!(wire.contains("fixture success"), "{wire}");
        if stream {
            assert_eq!(wire.matches("event: message_stop").count(), 1);
        }
    }
}

#[allow(clippy::await_holding_lock)]
async fn assert_buffered_http_does_not_replay(transport: &str, prefix: &str, truncate: bool) {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    let posts = Arc::new(AtomicUsize::new(0));
    let upgrades = Arc::new(AtomicUsize::new(0));
    let mut body = prefix.as_bytes().to_vec();
    if !truncate {
        body.extend_from_slice(b"data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded after output\",\"retry_after\":0}}}\n\n");
    }
    let upstream = spawn_retrying_http_upstream(
        body,
        buffered_success_sse("unexpected replay"),
        truncate,
        posts.clone(),
        Some(upgrades.clone()),
    )
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", transport);
    let response = call_messages("gpt-5.5").await;
    let status = response.status();
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(posts.load(Ordering::SeqCst), 1, "{status}: {body}");
    assert_eq!(
        upgrades.load(Ordering::SeqCst),
        usize::from(transport == "auto")
    );
    if truncate {
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert!(
            body["error"]["message"]
                .as_str()
                .unwrap()
                .contains("Transport error reading Codex response body"),
            "{body}"
        );
    } else {
        assert_eq!(status, StatusCode::from_u16(529).unwrap());
        assert_eq!(body["error"]["message"], "overloaded after output");
    }
}

#[tokio::test]
async fn smoke_buffered_http_text_before_truncation_does_not_replay() {
    assert_buffered_http_does_not_replay("http", BUFFERED_TEXT_DELTA, true).await;
}

#[tokio::test]
async fn smoke_buffered_auto_http_text_before_truncation_does_not_replay() {
    assert_buffered_http_does_not_replay("auto", BUFFERED_TEXT_DELTA, true).await;
}

#[tokio::test]
async fn smoke_buffered_http_tool_start_before_retryable_failure_does_not_replay() {
    assert_buffered_http_does_not_replay("http", BUFFERED_TOOL_START, false).await;
}

#[tokio::test]
async fn smoke_buffered_auto_http_tool_start_before_retryable_failure_does_not_replay() {
    assert_buffered_http_does_not_replay("auto", BUFFERED_TOOL_START, false).await;
}

#[tokio::test]
async fn smoke_buffered_http_text_snapshots_before_truncation_do_not_replay() {
    for prefix in [
        "data: {\"type\":\"response.output_text.done\",\"output_index\":0,\"text\":\"snapshot\"}\n\n",
        "data: {\"type\":\"response.refusal.done\",\"output_index\":0,\"refusal\":\"ordinary refusal\"}\n\n",
        "data: {\"type\":\"response.reasoning_summary_part.done\",\"output_index\":0,\"part\":{\"type\":\"summary_text\",\"text\":\"summary\"}}\n\n",
        "data: {\"type\":\"response.content_part.added\",\"output_index\":0,\"content_index\":0,\"part\":{\"type\":\"output_text\",\"text\":\"snapshot\"}}\n\n",
        "data: {\"type\":\"response.content_part.done\",\"output_index\":0,\"content_index\":0,\"part\":{\"type\":\"output_text\",\"text\":\"snapshot\"}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"snapshot\"}]}}\n\n",
    ] {
        assert_buffered_http_does_not_replay("http", prefix, true).await;
    }
}

#[tokio::test]
async fn smoke_buffered_http_opaque_reasoning_before_truncation_does_not_replay() {
    for prefix in [
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_fixture\",\"summary\":[],\"encrypted_content\":\"opaque-fixture\"}}\n\n",
        concat!(
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_fixture\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"item_id\":\"rs_fixture\",\"item\":{\"type\":\"reasoning\",\"summary\":[],\"encrypted_content\":\"opaque-fixture\"}}\n\n",
        ),
    ] {
        assert_buffered_http_does_not_replay("http", prefix, true).await;
    }
}

const BUFFERED_MESSAGE_START: &str = "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_snapshot\"}}\n\n";

#[tokio::test]
async fn smoke_buffered_http_id_only_snapshots_do_not_replay() {
    for (snapshot, truncate) in [
        (
            r#"{"type":"response.output_text.done","item_id":"msg_snapshot","text":"snapshot"}"#,
            true,
        ),
        (
            r#"{"type":"response.refusal.done","item_id":"msg_snapshot","refusal":"ordinary refusal"}"#,
            false,
        ),
        (
            r#"{"type":"response.content_part.added","item_id":"msg_snapshot","part":{"type":"output_text","text":"snapshot"}}"#,
            true,
        ),
        (
            r#"{"type":"response.content_part.done","item_id":"msg_snapshot","part":{"type":"refusal","refusal":"ordinary refusal"}}"#,
            false,
        ),
    ] {
        let prefix = format!("{BUFFERED_MESSAGE_START}data: {snapshot}\n\n");
        assert_buffered_http_does_not_replay("http", &prefix, truncate).await;
    }
    let prefix = format!(
        "{BUFFERED_MESSAGE_START}{}",
        concat!(
            "data: {\"type\":\"response.content_part.added\",\"item_id\":\"msg_snapshot\",\"part\":{\"type\":\"output_text\"}}\n\n",
            "data: {\"type\":\"response.content_part.done\",\"item_id\":\"msg_snapshot\",\"part\":{\"type\":\"output_text\"}}\n\n",
            "data: {\"type\":\"response.output_text.done\",\"item_id\":\"msg_snapshot\",\"content_index\":1,\"text\":\"next part\"}\n\n",
        ),
    );
    assert_buffered_http_does_not_replay("http", &prefix, true).await;
}

#[tokio::test]
async fn smoke_buffered_http_whitespace_data_before_text_does_not_replay() {
    let prefix = format!("data:  \t\r\n\r\n{BUFFERED_TEXT_DELTA}");
    assert_buffered_http_does_not_replay("http", &prefix, true).await;
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_buffered_http_truncation_retries_before_content() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    let posts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_retrying_http_upstream(
        concat!(
            "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_open\"}}\n\n",
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_empty\"}}\n\n",
            "data: {\"type\":\"response.output_text.done\",\"item_id\":\"msg_empty\",\"text\":\"\"}\n\n",
            "data: {\"type\":\"response.content_part.added\",\"item_id\":\"msg_empty\",\"part\":{\"type\":\"output_text\",\"text\":\"\"}}\n\n",
            "data: {\"type\":\"response.content_part.done\",\"item_id\":\"msg_empty\",\"part\":{\"type\":\"output_text\"}}\n\n",
            "data: {\"type\":\"response.output_text.done\",\"item_id\":\"msg_empty\",\"text\":\"late snapshot for the closed part\"}\n\n",
            "data: {\"type\":\"response.output_text.done\",\"item_id\":\"msg_unregistered\",\"text\":\"snapshot\"}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"reasoning\",\"summary\":[],\"encrypted_content\":\"fixture-without-id\"}}\n\n",
        )
        .as_bytes()
        .to_vec(),
        buffered_success_sse("retry succeeded"),
        true,
        posts.clone(),
        None,
    )
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages("gpt-5.5").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["content"][0]["text"], "retry succeeded");
    assert_eq!(posts.load(Ordering::SeqCst), 2);
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_does_not_retry_overload_after_semantic_output() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_partial\"}}\n\n",
                    "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_partial\"}}\n\n",
                    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"partial output\"}\n\n",
                    "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded after output\",\"retry_after\":0}}}\n\n"
                )
                .as_bytes()
                .to_vec()
            } else {
                panic!("semantic output must close the full-request retry window");
            }
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("failed semantic stream must terminate")
    .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "stream body: {text}");
    assert!(text.contains("partial output"), "stream body: {text}");
    assert!(
        text.contains("overloaded after output"),
        "stream body: {text}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_malformed_after_semantic_output_emits_one_error() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_partial\"}}\n\n",
                    "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_partial\"}}\n\n",
                    "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"partial output\"}\n\n",
                    "data: {malformed\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n"
                )
                .as_bytes()
                .to_vec()
            } else {
                panic!("semantic output must close the full-request retry window");
            }
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("failed semantic stream must terminate")
    .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "stream body: {text}");
    assert!(text.contains("partial output"), "stream body: {text}");
    assert_eq!(
        text.matches("event: error").count(),
        1,
        "stream body: {text}"
    );
    assert!(text.contains("invalid JSON"), "stream body: {text}");
    assert!(
        !text.contains("\"stop_reason\":\"end_turn\""),
        "stream body: {text}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_stops_after_retry_limit() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            attempts.fetch_add(1, Ordering::SeqCst);
            concat!(
                "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_exhausted\"}}\n\n",
                "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"type\":\"overloaded_error\",\"message\":\"overloaded until retry limit\",\"retry_after\":0}}}\n\n"
            )
            .as_bytes()
            .to_vec()
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status().as_u16(), 529);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("exhausted stream must terminate")
    .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert_eq!(attempts.load(Ordering::SeqCst), 4, "stream body: {text}");
    assert!(
        text.contains("overloaded until retry limit"),
        "stream body: {text}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_cancels_retry_backoff_when_request_drops() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_http_upstream({
        let attempts = attempts.clone();
        move |_body: Value| {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            if attempt == 0 {
                concat!(
                    "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_cancel\"}}\n\n",
                    "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"type\":\"overloaded_error\",\"message\":\"cancel during retry backoff\",\"retry_after\":0.1}}}\n\n"
                )
                .as_bytes()
                .to_vec()
            } else {
                panic!("request cancellation must prevent another upstream attempt");
            }
        }
    })
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let request = tokio::spawn(call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    })));
    tokio::time::timeout(Duration::from_secs(5), async {
        while attempts.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first upstream attempt must start");
    request.abort();
    let _ = request.await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_body_error_after_semantic_output_preserves_message() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let upstream = spawn_truncated_http_upstream(concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_partial\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_partial\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"partial before body error\"}\n\n"
    ).as_bytes())
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("failed semantic stream must terminate")
    .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("partial before body error"),
        "stream body: {text}"
    );
    assert!(text.contains("event: error"), "stream body: {text}");
    assert!(
        text.contains("Transport error reading Codex response body"),
        "stream body: {text}"
    );
    assert!(
        !text.contains("\"message\":\"http_response_body\""),
        "stream body: {text}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_body_error_after_closed_tool_is_not_success() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let upstream = spawn_truncated_http_upstream(concat!(
        "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_tool_partial\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_partial\",\"name\":\"Read\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":0,\"delta\":\"{\\\"file_path\\\":\\\"/tmp/example\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_partial\",\"name\":\"Read\",\"arguments\":\"{\\\"file_path\\\":\\\"/tmp/example\\\"}\"}}\n\n"
    ).as_bytes())
    .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"read a file"}]
    }))
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("\"name\":\"Read\""), "stream body: {text}");
    assert!(text.contains("event: error"), "stream body: {text}");
    assert!(
        text.contains("Transport error reading Codex response body"),
        "stream body: {text}"
    );
    assert!(!text.contains("event: message_stop"), "stream body: {text}");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_truncated_upstream_writes_reducer_diagnostic() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    let state = TempDir::new().unwrap();
    write_auth(config.path());

    let upstream = spawn_http_upstream(|_body: Value| {
        concat!(
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\",\"id\":\"msg_up\"}}\n\n",
            "data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"partial\"}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n"
        )
        .as_bytes()
        .to_vec()
    })
    .await;

    let _traffic_env = EnvGuard::set("CCP_TRAFFIC_LOG", "1");
    let _state_env = EnvGuard::set("XDG_STATE_HOME", state.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
    let response = call_messages("gpt-5.5").await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let files = traffic_files(state.path());
    let diagnostic = traffic_json(&files, "060-codex-reducer-error.json");
    assert_eq!(diagnostic["kind"], "Transient");
    assert_eq!(
        diagnostic["diagnostics"]["saw_terminal_event"],
        Value::Bool(false)
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_auto_fallback_usage_limit_fast_fails_live_request() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let websocket_attempts = Arc::new(AtomicUsize::new(0));
    let http_attempts = Arc::new(AtomicUsize::new(0));
    let upstream =
        spawn_auto_fallback_usage_limit_upstream(websocket_attempts.clone(), http_attempts.clone())
            .await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "auto");
    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(websocket_attempts.load(Ordering::SeqCst), 1);
    assert_eq!(http_attempts.load(Ordering::SeqCst), 1);
    assert_usage_limit_response(response).await;
    clear_codex_websocket_pool_for_tests();
}

// ---------------------------------------------------------------------------
// Codex WebSocket smoke: mock upstream verifies request shape and returns
// Responses events over WebSocket.
// ---------------------------------------------------------------------------

// Multi-threaded runtime so the spawned accept task runs independently and
// the listener is registered with the I/O driver before connect_async starts.
// A single-threaded runtime risks the root task (connect_async) outpacing the
// spawned accept task, causing connection-refused races.
#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_messages_uses_mock_upstream() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();

    let captured = Arc::new(Mutex::new(None));
    let upstream = spawn_websocket_upstream(captured.clone()).await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");
    let response = call_messages("gpt-5.5").await;

    let ws_status = response.status();
    let ws_body_bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    if ws_status != StatusCode::OK {
        panic!(
            "WS: expected 200, got {}: {}",
            ws_status,
            String::from_utf8_lossy(&ws_body_bytes)
        );
    }
    let value: Value = serde_json::from_slice(&ws_body_bytes).unwrap();
    assert_eq!(value["content"][0]["text"], "codex websocket ok");

    let guard = captured.lock().unwrap();
    let sent = guard.clone().unwrap_or_else(|| {
        panic!(
            "WS mock did not capture a request. Response body: {}",
            String::from_utf8_lossy(&ws_body_bytes)
        );
    });
    assert_eq!(sent["type"], "response.create");
    assert_eq!(sent["model"], "gpt-5.5");
    assert!(sent.get("max_output_tokens").is_none());
    assert!(sent.get("stream").is_none());
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_usage_limit_fast_fails_request() {
    let _guard = env_lock();
    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
    let config = TempDir::new().unwrap();
    write_auth(config.path());

    let attempts = Arc::new(AtomicUsize::new(0));
    let upstream = spawn_websocket_usage_limit_upstream(attempts.clone()).await;
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");

    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    assert_usage_limit_response(response).await;
    clear_codex_websocket_pool_for_tests();
}

#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_quota_close_with_no_credits_fails_once() {
    if isolated_codex::rerun_without_credentials(
        "smoke_codex_websocket_quota_close_with_no_credits_fails_once",
    ) {
        return;
    }
    let config = claude_code_proxy::paths::config_dir();
    write_auth(&config);
    let _delay = ZeroRetryDelayGuard::enable();
    for (stream, visible, close_frame) in [
        (false, false, true),
        (true, false, true),
        (true, true, true),
        (false, false, false),
        (true, false, false),
        (true, true, false),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let attempts = Arc::new(AtomicUsize::new(0));
        let count = attempts.clone();
        let mock = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let mut ws = tokio_tungstenite::accept_async(socket).await.unwrap();
                assert!(matches!(ws.next().await, Some(Ok(Message::Text(_)))));
                count.fetch_add(1, Ordering::SeqCst);
                let report = json!({"type":"codex.rate_limits","rate_limits":{
                    "allowed":false,"limit_reached":true,"primary":{
                        "used_percent":100,"window_minutes":300,"reset_at":4102444800_u64
                    }},"credits":{"has_credits":false,"unlimited":false,"balance":"0"}});
                ws.send(Message::Text(report.to_string())).await.unwrap();
                if visible {
                    for event in [
                        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","id":"msg_partial"}}),
                        json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"already emitted"}),
                    ] {
                        ws.send(Message::Text(event.to_string())).await.unwrap();
                    }
                }
                if close_frame {
                    ws.send(Message::Close(None)).await.unwrap();
                }
            }
        });
        write_config(
            &config,
            json!({"codex":{
                "baseUrl":address, "transport":"websocket", "websocketReuse":false,
            }}),
        );
        let response = send_json(
            app(Arc::new(Registry::default())),
            "/v1/messages",
            json!({
                "model":"gpt-5.5","max_tokens":64,"stream":stream,
                "messages":[{"role":"user","content":"report quota closure"}]
            }),
        )
        .await;
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let body = String::from_utf8_lossy(&bytes);
        mock.abort();
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "stream={stream}, visible={visible}, close_frame={close_frame}: {status} {body}"
        );
        if visible {
            assert_eq!(status, StatusCode::OK);
            assert!(body.contains("already emitted"));
            assert_eq!(body.matches("event: error").count(), 1);
            assert!(body.contains("rate_limit_error"));
            assert!(!body.contains("event: message_stop"));
        } else {
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
            assert!(body.contains("rate_limit_error"));
            assert_eq!(headers["x-should-retry"], "false");
            assert_eq!(headers["anthropic-ratelimit-unified-reset"], "4102444800");
            assert_eq!(
                headers["anthropic-ratelimit-unified-representative-claim"],
                "five_hour"
            );
            assert!(!headers.contains_key(http::header::RETRY_AFTER));
        }
    }
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_uses_credits_after_included_limit() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();

    let upstream = spawn_websocket_credited_rate_limit_upstream().await;
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");

    let response = call_messages("gpt-5.5").await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    assert_eq!(
        status,
        StatusCode::OK,
        "credited Codex response must not be discarded: {}",
        String::from_utf8_lossy(&body)
    );
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["content"][0]["text"], "credited codex ok");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_stream_uses_credits_after_included_limit() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();

    let upstream = spawn_websocket_credited_rate_limit_upstream().await;
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");

    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    assert_eq!(
        status,
        StatusCode::OK,
        "credited Codex stream must not be discarded: {}",
        String::from_utf8_lossy(&body)
    );
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("credited codex ok"), "stream body: {text}");
    assert!(text.contains("message_stop"), "stream body: {text}");
    assert!(!text.contains("event: error"), "stream body: {text}");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_stream_returns_delta_before_terminal() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();

    let upstream = spawn_websocket_delayed_terminal_upstream().await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");

    let response = tokio::time::timeout(
        Duration::from_millis(1_500),
        call_messages_body(json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role":"user","content":"hello"}]
        })),
    )
    .await
    .expect("streaming response should start before terminal upstream event");
    assert_eq!(response.status(), StatusCode::OK);

    let mut body = response.into_body();
    let mut collected = Vec::new();
    let read = tokio::time::timeout(Duration::from_millis(500), async {
        while !String::from_utf8_lossy(&collected).contains("text_delta") {
            let Some(frame) = body.frame().await else {
                break;
            };
            let frame = frame.unwrap();
            if let Ok(data) = frame.into_data() {
                collected.extend_from_slice(&data);
            }
        }
    })
    .await;
    assert!(read.is_ok(), "stream did not yield an early text delta");
    let text = String::from_utf8_lossy(&collected);
    assert!(text.contains("early chunk"), "stream body: {text}");
    assert!(
        !text.contains(r#""input_tokens":0"#),
        "message_start should expose the request token estimate: {text}"
    );
    assert!(
        !text.contains("message_stop"),
        "stream finished too early: {text}"
    );
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_context_window_error_requests_compaction() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();

    let upstream = spawn_websocket_error_upstream("input exceeds context window").await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");

    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"hello"}]
    }))
    .await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    assert_eq!(
        status,
        StatusCode::PAYLOAD_TOO_LARGE,
        "response body: {}",
        String::from_utf8_lossy(&body)
    );
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["type"], "error");
    assert_eq!(value["error"]["type"], "request_too_large");
    assert_eq!(value["error"]["message"], "input exceeds context window");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_stream_uses_previous_response_id() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();
    clear_all_continuations_for_tests();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = spawn_websocket_sequence_upstream(captured.clone()).await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");
    let _previous_response_env = EnvGuard::set("CCP_CODEX_PREVIOUS_RESPONSE_ID", "1");

    // One running server retains its client compatibility scope across turns.
    let registry = Arc::new(Registry::default());

    let first = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role":"user","content":"one"}]
        }),
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);
    let _ = axum::body::to_bytes(first.into_body(), usize::MAX)
        .await
        .unwrap();

    let second = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [
                {"role":"user","content":"one"},
                {"role":"assistant","content":"first"},
                {"role":"user","content":"two"}
            ]
        }),
    )
    .await;
    assert_eq!(second.status(), StatusCode::OK);
    let second_body = axum::body::to_bytes(second.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&second_body).contains("second"),
        "second response body: {}",
        String::from_utf8_lossy(&second_body)
    );

    let guard = captured.lock().unwrap();
    assert_eq!(guard.len(), 2, "expected two upstream websocket requests");
    assert!(guard[0].get("previous_response_id").is_none());
    assert_eq!(guard[1]["previous_response_id"], "resp_1");
    assert_eq!(
        guard[1]["input"].as_array().map(Vec::len),
        Some(1),
        "second request should send only the appended input delta"
    );
    assert_eq!(guard[1]["input"][0]["role"], "user");
    assert_eq!(guard[1]["input"][0]["content"][0]["text"], "two");

    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_stream_retries_missing_previous_response_id() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();
    clear_all_continuations_for_tests();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = spawn_websocket_previous_missing_then_retry_upstream(captured.clone()).await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");
    let _previous_response_env = EnvGuard::set("CCP_CODEX_PREVIOUS_RESPONSE_ID", "1");

    // One running server retains its client compatibility scope across turns.
    let registry = Arc::new(Registry::default());

    let first = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role":"user","content":"one"}]
        }),
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);
    let _ = axum::body::to_bytes(first.into_body(), usize::MAX)
        .await
        .unwrap();

    let second = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [
                {"role":"user","content":"one"},
                {"role":"assistant","content":"first"},
                {"role":"user","content":"two"}
            ]
        }),
    )
    .await;
    assert_eq!(second.status(), StatusCode::OK);
    let second_body = axum::body::to_bytes(second.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&second_body).contains("retry"),
        "second response body: {}",
        String::from_utf8_lossy(&second_body)
    );
    let guard = captured.lock().unwrap();
    assert_eq!(guard.len(), 3, "expected retry websocket request");
    assert!(guard[0].get("previous_response_id").is_none());
    assert_eq!(guard[1]["previous_response_id"], "resp_1");
    assert!(guard[2].get("previous_response_id").is_none());
    assert_eq!(
        guard[2]["input"].as_array().map(Vec::len),
        Some(3),
        "retry request should send the full input"
    );

    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_close_after_committed_tool_never_resends() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();
    clear_all_continuations_for_tests();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = spawn_websocket_close_then_retry_upstream(captured.clone()).await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");
    let _previous_response_env = EnvGuard::set("CCP_CODEX_PREVIOUS_RESPONSE_ID", "1");

    // One running server retains its client compatibility scope across turns.
    let registry = Arc::new(Registry::default());

    let first = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role":"user","content":"one"}]
        }),
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);
    let _ = axum::body::to_bytes(first.into_body(), usize::MAX)
        .await
        .unwrap();

    let second = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [
                {"role":"user","content":"one"},
                {"role":"assistant","content":"first"},
                {"role":"user","content":"two"}
            ]
        }),
    )
    .await;
    assert_eq!(second.status(), StatusCode::OK);
    let second_body = axum::body::to_bytes(second.into_body(), usize::MAX)
        .await
        .unwrap();
    let second_text = String::from_utf8_lossy(&second_body);
    assert!(
        second_text.contains("call_aborted"),
        "stream body: {second_text}"
    );
    assert!(
        second_text.contains(r#""name":"Read""#),
        "stream body: {second_text}"
    );
    assert!(
        second_text.contains(r#""type":"api_error""#),
        "stream body: {second_text}"
    );
    assert_eq!(second_text.matches("event: error").count(), 1);
    assert_eq!(second_text.matches("event: message_start").count(), 1);
    assert_eq!(second_text.matches("event: content_block_start").count(), 1);
    assert!(
        !second_text.contains("event: message_stop"),
        "stream body: {second_text}"
    );
    assert!(!second_text.contains("retry"), "stream body: {second_text}");

    let guard = captured.lock().unwrap();
    assert_eq!(
        guard.len(),
        2,
        "visible tool start forbids full-context retry"
    );
    assert!(guard[0].get("previous_response_id").is_none());
    assert_eq!(guard[1]["previous_response_id"], "resp_1");
    #[allow(deprecated)]
    let parent = claude_code_proxy::providers::codex::continuation::has_continuation_for_tests(
        "smoke-session",
    );
    assert!(
        !parent,
        "failed tool turn cannot retain a successful parent"
    );

    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_stream_retries_terminal_only_completion_with_full_context() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    let state = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();
    clear_all_continuations_for_tests();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = spawn_websocket_empty_completion_then_retry_upstream(captured.clone()).await;

    let _traffic_env = EnvGuard::set("CCP_TRAFFIC_LOG", "1");
    let _state_env = EnvGuard::set("XDG_STATE_HOME", state.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");
    let _previous_response_env = EnvGuard::set("CCP_CODEX_PREVIOUS_RESPONSE_ID", "1");

    // One running server retains its client compatibility scope across turns.
    let registry = Arc::new(Registry::default());

    let first = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [{"role":"user","content":"one"}]
        }),
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);
    let _ = axum::body::to_bytes(first.into_body(), usize::MAX)
        .await
        .unwrap();

    let second = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "stream": true,
            "messages": [
                {"role":"user","content":"one"},
                {"role":"assistant","content":"first"},
                {"role":"user","content":"two"}
            ]
        }),
    )
    .await;
    assert_eq!(second.status(), StatusCode::OK);
    let second_body = axum::body::to_bytes(second.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&second_body).contains("retry"),
        "second response body: {}",
        String::from_utf8_lossy(&second_body)
    );

    let downstream_end_turns = traffic_files(state.path())
        .into_iter()
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.ends_with("050-downstream-event.json"))
        })
        .filter_map(|path| std::fs::read(path).ok())
        .filter_map(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .filter(|event| event["data"]["delta"]["stop_reason"] == "end_turn")
        .count();
    assert_eq!(
        downstream_end_turns, 2,
        "discarded empty attempts must not be captured as downstream events"
    );

    let guard = captured.lock().unwrap();
    assert_eq!(guard.len(), 3, "expected full-context retry request");
    assert!(guard[0].get("previous_response_id").is_none());
    assert_eq!(guard[1]["previous_response_id"], "resp_1");
    assert!(guard[2].get("previous_response_id").is_none());
    assert_eq!(
        guard[2]["input"].as_array().map(Vec::len),
        Some(3),
        "retry request should send the full input"
    );

    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_empty_completions_exhaust_to_service_unavailable() {
    let _guard = env_lock();
    let _delay_guard = ZeroRetryDelayGuard::enable();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();
    clear_all_continuations_for_tests();

    let request_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let upstream = spawn_websocket_always_empty_completion_upstream(request_count.clone()).await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");

    let response = call_messages_body(json!({
        "model": "gpt-5.5",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role":"user","content":"one"}]
    }))
    .await;
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body_text = String::from_utf8_lossy(&body);

    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "exhausted empty completions must surface an explicit error: {body_text}"
    );
    assert!(
        body_text.contains("Codex completed without producing output"),
        "unexpected exhaustion body: {body_text}"
    );
    // Initial attempt plus MAX_RETRYABLE_LIVE_STREAM_RETRIES full-context retries.
    assert_eq!(
        request_count.load(std::sync::atomic::Ordering::SeqCst),
        11,
        "retry loop must stay bounded"
    );

    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_previous_response_id_sends_delta_on_second_turn() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();
    clear_all_continuations_for_tests();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let upstream = spawn_websocket_sequence_upstream(captured.clone()).await;

    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");
    let _previous_response_env = EnvGuard::set("CCP_CODEX_PREVIOUS_RESPONSE_ID", "1");

    // One running server retains its client compatibility scope across turns.
    let registry = Arc::new(Registry::default());

    let first = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "messages": [{"role":"user","content":"one"}]
        }),
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);

    let second = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "messages": [
                {"role":"user","content":"one"},
                {"role":"assistant","content":"first"},
                {"role":"user","content":"two"}
            ]
        }),
    )
    .await;
    let second_status = second.status();
    let second_body = axum::body::to_bytes(second.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        second_status,
        StatusCode::OK,
        "second response body: {}",
        String::from_utf8_lossy(&second_body)
    );
    let value: Value = serde_json::from_slice(&second_body).unwrap();
    assert_eq!(value["content"][0]["text"], "second");

    let third = call_messages_body_with_registry(
        registry.clone(),
        json!({
            "model": "gpt-5.5",
            "max_tokens": 64,
            "messages": [
                {"role":"user","content":"one"},
                {"role":"assistant","content":"first"},
                {"role":"user","content":"two"},
                {"role":"assistant","content":"second"},
                {"role":"user","content":"three"}
            ]
        }),
    )
    .await;
    let third_status = third.status();
    let third_body = axum::body::to_bytes(third.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        third_status,
        StatusCode::OK,
        "third response body: {}",
        String::from_utf8_lossy(&third_body)
    );
    let value: Value = serde_json::from_slice(&third_body).unwrap();
    assert_eq!(value["content"][0]["text"], "third");

    let guard = captured.lock().unwrap();
    assert_eq!(guard.len(), 3, "expected three upstream websocket requests");
    assert!(guard[0].get("previous_response_id").is_none());
    assert_eq!(guard[1]["previous_response_id"], "resp_1");
    assert_eq!(
        guard[1]["input"].as_array().map(Vec::len),
        Some(1),
        "second request should send only the appended input delta"
    );
    assert_eq!(guard[1]["input"][0]["role"], "user");
    assert_eq!(guard[1]["input"][0]["content"][0]["text"], "two");
    assert_eq!(guard[2]["previous_response_id"], "resp_2");
    assert_eq!(
        guard[2]["input"].as_array().map(Vec::len),
        Some(1),
        "third request should keep reusing the pooled websocket continuation"
    );
    assert_eq!(guard[2]["input"][0]["role"], "user");
    assert_eq!(guard[2]["input"][0]["content"][0]["text"], "three");

    clear_all_continuations_for_tests();
    clear_codex_websocket_pool_for_tests();
}

#[allow(clippy::await_holding_lock)]
#[tokio::test(flavor = "multi_thread")]
async fn smoke_codex_websocket_traffic_capture_writes_upstream_artifacts() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    let state = TempDir::new().unwrap();
    write_auth(config.path());
    clear_codex_websocket_pool_for_tests();

    let captured = Arc::new(Mutex::new(None));
    let upstream = spawn_websocket_upstream(captured.clone()).await;

    let _traffic_env = EnvGuard::set("CCP_TRAFFIC_LOG", "1");
    let _state_env = EnvGuard::set("XDG_STATE_HOME", state.path());
    let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
    let _base_url_env = EnvGuard::set("CCP_CODEX_BASE_URL", &upstream);
    let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "websocket");
    let response = call_messages("gpt-5.5").await;

    assert_eq!(response.status(), StatusCode::OK);
    let files = traffic_files(state.path());
    let request = traffic_json(&files, "020-upstream-request.json");
    assert_eq!(request["type"], "response.create");
    assert!(request.get("stream").is_none());

    let metadata = traffic_json(&files, "021-upstream-request-metadata.json");
    assert_eq!(metadata["transport"], "websocket");
    assert!(
        metadata["headers"]["authorization"]
            .as_str()
            .unwrap()
            .contains("redacted")
    );
    if files.iter().any(|path| {
        path.file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with("022-upstream-websocket-metadata.json"))
    }) {
        let websocket = traffic_json(&files, "022-upstream-websocket-metadata.json");
        assert_eq!(websocket["transport"], "websocket");
    } else {
        let completion = traffic_json(&files, "capture-completion.json");
        assert_eq!(completion["complete"], false);
        assert!(completion["dropped"].as_u64().unwrap() > 0);
        assert_eq!(completion["failed"], 0);
    }
    assert_eq!(
        traffic_json(&files, "030-upstream-response-headers.json")["status"],
        200
    );
    traffic_file(&files, "032-upstream-response-body.sse");
    traffic_file(&files, "040-upstream-event.json");
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn smoke_codex_http_non_success_errors_use_typed_normalization() {
    let _guard = env_lock();
    let config = TempDir::new().unwrap();
    write_auth(config.path());
    for stream in [false, true] {
        for (status, error, want_status, want_type, want_message) in [
            (
                400,
                json!({"error":{"code":"context_length_exceeded","type":"invalid_request_error","message":"input exceeds context window"}}),
                413,
                "request_too_large",
                "input exceeds context window",
            ),
            (
                400,
                json!({"error":{"type":"invalid_request_error","message":"input exceeds context window"}}),
                400,
                "invalid_request_error",
                "input exceeds context window",
            ),
            (
                403,
                json!({"error":{"type":"permission_error","message":"synthetic permission rejection"},"encrypted_content":"must-not-leak"}),
                403,
                "permission_error",
                "synthetic permission rejection",
            ),
            (
                403,
                json!({"detail":"specific synthetic detail","error":{"type":"permission_error","message":"generic synthetic message"}}),
                403,
                "permission_error",
                "specific synthetic detail",
            ),
            (
                500,
                json!({"error":{"code":"invalid_prompt","message":"synthetic permanent rejection"}}),
                500,
                "api_error",
                "synthetic permanent rejection",
            ),
            (
                500,
                json!({"error":{"code":"unknown_native_code","message":"synthetic unknown rejection"}}),
                500,
                "api_error",
                "synthetic unknown rejection",
            ),
            (
                429,
                json!({"error":{"type":"rate_limit_error","message":"synthetic rate rejection"},"encrypted_content":"must-not-leak"}),
                429,
                "rate_limit_error",
                "synthetic rate rejection",
            ),
        ] {
            let attempts = Arc::new(AtomicUsize::new(0));
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let counted = attempts.clone();
            let retry_after = if status == 429 { "120" } else { "0" };
            let app = axum::Router::new().fallback(move || {
                let counted = counted.clone();
                let error = error.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .header("retry-after", retry_after)
                        .body(Body::from(error.to_string()))
                        .unwrap()
                }
            });
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let _config_env = EnvGuard::set("CCP_CONFIG_DIR", config.path());
            let _base_env = EnvGuard::set("CCP_CODEX_BASE_URL", format!("http://{addr}"));
            let _transport_env = EnvGuard::set("CCP_CODEX_TRANSPORT", "http");
            let response =
                call_messages_body(json!({"model":"gpt-5.5","max_tokens":64,"stream":stream,
                "messages":[{"role":"user","content":"synthetic input"}]}))
                .await;
            let status = response.status().as_u16();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let value: Value = serde_json::from_slice(&bytes).unwrap();
            let expected_attempts = if want_message == "synthetic unknown rejection" {
                4
            } else {
                1
            };
            assert_eq!(
                attempts.load(Ordering::SeqCst),
                expected_attempts,
                "known permanent/no-budget errors cannot resend; real unknown-cause5xx retains existing retry budget"
            );
            assert_eq!(status, want_status, "stream={stream}: {value}");
            assert_eq!(value["error"]["type"], want_type);
            assert_eq!(value["error"]["message"], want_message);
            assert!(!value.to_string().contains("must-not-leak"));
        }
    }
}

#[tokio::test]
async fn smoke_codex_buffered_quota_follows_ingress_not_completion_order() {
    if isolated_codex::rerun_without_credentials(
        "smoke_codex_buffered_quota_follows_ingress_not_completion_order",
    ) {
        return;
    }
    assert_buffered_quota_ingress("").await;
}

#[tokio::test]
async fn smoke_wave4b_buffered_empty_sse_data_does_not_hide_quota_ingress() {
    if isolated_codex::rerun_without_credentials(
        "smoke_wave4b_buffered_empty_sse_data_does_not_hide_quota_ingress",
    ) {
        return;
    }
    assert_buffered_quota_ingress("data:\r\n\r\n").await;
}

#[tokio::test]
async fn smoke_buffered_http_whitespace_data_does_not_hide_late_quota_ingress() {
    if isolated_codex::rerun_without_credentials(
        "smoke_buffered_http_whitespace_data_does_not_hide_late_quota_ingress",
    ) {
        return;
    }
    assert_buffered_quota_ingress("data:  \t\r\n\r\n").await;
}

async fn assert_buffered_quota_ingress(first_prefix: &'static str) {
    use claude_code_proxy::providers::codex::rate_limits;
    use tokio::sync::oneshot;

    let attempts = Arc::new(AtomicUsize::new(0));
    let mock_calls = attempts.clone();
    let (release_a, wait_a) = oneshot::channel();
    let wait_a = Arc::new(Mutex::new(Some(wait_a)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}/responses", listener.local_addr().unwrap());
    let mock = axum::Router::new().fallback(axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
        mock_calls.fetch_add(1, Ordering::SeqCst);
        let is_a = body["input"].to_string().contains("answer A");
        let wait = is_a.then(|| wait_a.lock().unwrap().take().unwrap());
        async move {
            let percent = if is_a { 11 } else { 23 };
            let quota = json!({"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":percent}}});
            let tail = buffered_success_sse(if is_a { "answer A" } else { "answer B" });
            let prefix = if is_a { first_prefix } else { "" };
            let stream = futures_util::stream::iter([format!("{prefix}data: {quota}\r\n"), "\r\n".to_string()])
                .map(|part| Ok::<_, std::io::Error>(part.into_bytes()))
                .chain(futures_util::stream::once(async move {
                    if let Some(wait) = wait {
                        wait.await.unwrap();
                    }
                    Ok(tail)
                }));
            ([("content-type", "text/event-stream")], Body::from_stream(stream))
        }
    }));
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });
    let config = claude_code_proxy::paths::config_dir();
    write_config(
        &config,
        json!({"codex":{"baseUrl":address,"transport":"http"}}),
    );
    write_auth(&config);
    let router = app(Arc::new(Registry::default()));
    let messages = |text| json!({"model":"gpt-5.5","max_tokens":64,"messages":[{"role":"user","content":text}]});
    let first = tokio::spawn(send_json(
        router.clone(),
        "/v1/messages",
        messages("answer A"),
    ));
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if rate_limits::latest()
                .is_some_and(|value| value["rate_limits"]["primary"]["used_percent"] == 11)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("A's quota must publish while its HTTP body is still open");
    let second = send_json(router, "/v1/messages", messages("answer B")).await;
    assert_eq!(second.status(), StatusCode::OK);
    let latest = rate_limits::latest().unwrap();
    assert_eq!(latest["rate_limits"]["primary"]["used_percent"], 23);
    assert!(latest["captured_at_unix"].is_u64());
    release_a.send(()).unwrap();
    let first = first.await.unwrap();
    for (response, percent) in [(first, 11.0), (second, 23.0)] {
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(
            body["usage"]["codex_rate_limits"]["primary"]["used_percent"],
            percent
        );
    }
    assert_eq!(
        rate_limits::latest().unwrap(),
        latest,
        "A must not refresh B's snapshot or timestamp"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn smoke_codex_failed_done_without_status_is_quota_before_and_after_commit() {
    if isolated_codex::rerun_without_credentials(
        "smoke_codex_failed_done_without_status_is_quota_before_and_after_commit",
    ) {
        return;
    }
    for (stream, visible) in [(true, true), (true, false), (false, false)] {
        let attempts = Arc::new(AtomicUsize::new(0));
        let mock_calls = attempts.clone();
        let upstream = spawn_http_upstream(move |_| {
            mock_calls.fetch_add(1, Ordering::SeqCst);
            let mut sse = String::new();
            if visible {
                sse.push_str("data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"message\"}}\n\n");
                sse.push_str("data: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"delta\":\"partial text\"}\n\n");
            }
            let done = json!({"type":"response.done","response":{"status":"failed","error":{
                "type":"usage_limit_reached","message":"Weekly limit reached","resets_at":4102444800_u64
            }},"headers":{
                "x-codex-primary-window-minutes":"300","x-codex-primary-reset-at":"4102440000",
                "x-codex-secondary-window-minutes":"10080","x-codex-secondary-reset-at":"4102444800"
            }});
            sse.push_str(&format!("data: {done}\n\n"));
            sse.into_bytes()
        }).await;
        let config = claude_code_proxy::paths::config_dir();
        write_config(
            &config,
            json!({"codex":{"baseUrl":upstream,"transport":"http"}}),
        );
        write_auth(&config);
        // Unrelated successful telemetry and even an old rejection are not evidence for this 429.
        claude_code_proxy::providers::codex::rate_limits::record_event(
            &json!({"type":"codex.rate_limits","rate_limits":{
                "allowed":true,"primary":{"allowed":false},"secondary":{"allowed":true,"reset_at":123}
            }}),
        );
        let response = send_json(app(Arc::new(Registry::default())), "/v1/messages", json!({
            "model":"gpt-5.5","max_tokens":64,"stream":stream,"messages":[{"role":"user","content":"hello"}]
        })).await;
        if visible {
            assert_eq!(response.status(), StatusCode::OK);
            let bytes = response.into_body().collect().await.unwrap().to_bytes();
            let wire = String::from_utf8_lossy(&bytes);
            assert!(wire.contains("partial text"), "{wire}");
            assert_eq!(wire.matches("event: error").count(), 1, "{wire}");
            assert!(wire.contains("rate_limit_error"), "{wire}");
            assert!(wire.contains("Weekly limit reached"), "{wire}");
            assert!(!wire.contains("event: message_stop"), "{wire}");
        } else {
            assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
            let headers = response.headers();
            assert_eq!(headers["x-should-retry"], "false");
            assert_eq!(headers["anthropic-ratelimit-unified-status"], "rejected");
            assert_eq!(headers["anthropic-ratelimit-unified-7d-status"], "rejected");
            assert_eq!(
                headers["anthropic-ratelimit-unified-7d-reset"],
                "4102444800"
            );
            assert_eq!(headers["anthropic-ratelimit-unified-reset"], "4102444800");
            assert_eq!(
                headers["anthropic-ratelimit-unified-representative-claim"],
                "seven_day"
            );
            assert!(!headers.contains_key("anthropic-ratelimit-unified-5h-status"));
            let body: Value =
                serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
            assert_eq!(body["error"]["type"], "rate_limit_error");
            assert_eq!(body["error"]["message"], "Weekly limit reached");
        }
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn smoke_wave4b_complete_quota_frame_survives_incomplete_429_body() {
    if isolated_codex::rerun_without_credentials(
        "smoke_wave4b_complete_quota_frame_survives_incomplete_429_body",
    ) {
        return;
    }
    for (stream, capped) in [(true, false), (false, false), (true, true), (false, true)] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}/responses", listener.local_addr().unwrap());
        let attempts = AtomicUsize::new(0);
        let server = async {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 8192];
                let read = socket.read(&mut request).await.unwrap();
                assert!(request[..read].starts_with(b"POST "));
                attempts.fetch_add(1, Ordering::SeqCst);
                let event =
                    serde_json::to_string_pretty(&codex_usage_limit_event("usage_limit_reached"))
                        .unwrap();
                let mut body = event
                    .lines()
                    .map(|line| format!("data: {line}\r\n"))
                    .collect::<String>()
                    .into_bytes();
                body.extend_from_slice(b"\r\ndata: {\"type\":\"error\",\"status\":503}");
                if capped {
                    body.resize(128 * 1024, b' ');
                }
                let length = body.len() + usize::from(!capped);
                let head = format!(
                    "HTTP/1.1 429 Too Many Requests\r\ncontent-type: text/event-stream\r\ncontent-length: {length}\r\nretry-after: 0\r\nconnection: close\r\n\r\n"
                );
                socket.write_all(head.as_bytes()).await.unwrap();
                if let Err(error) = socket.write_all(&body).await {
                    assert!(capped, "uncapped fixture write failed: {error}");
                }
            }
        };
        let config = claude_code_proxy::paths::config_dir();
        write_config(
            &config,
            json!({"codex":{"baseUrl":address,"transport":"http"}}),
        );
        write_auth(&config);
        let request = send_json(
            app(Arc::new(Registry::default())),
            "/v1/messages",
            json!({
                "model":"gpt-5.5","max_tokens":64,"stream":stream,"messages":[{"role":"user","content":"hello"}]
            }),
        );
        let response = tokio::time::timeout(Duration::from_secs(8), async {
            tokio::select! { response = request => response, () = server => unreachable!() }
        })
        .await
        .unwrap();
        assert_usage_limit_response(response).await;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            1,
            "stream={stream}, capped={capped}"
        );
    }
}

async fn call_wave4b_quota_fixture(stream: bool, event: Value) -> Response {
    let attempts = Arc::new(AtomicUsize::new(0));
    let mock_calls = attempts.clone();
    let upstream = spawn_http_upstream(move |_| {
        if mock_calls.fetch_add(1, Ordering::SeqCst) != 0 {
            return buffered_success_sse("unexpected retry");
        }
        format!("data: {event}\n\n").into_bytes()
    })
    .await;
    let config = claude_code_proxy::paths::config_dir();
    write_config(
        &config,
        json!({"codex":{"baseUrl":upstream,"transport":"http"}}),
    );
    write_auth(&config);
    let response = send_json(app(Arc::new(Registry::default())), "/v1/messages", json!({
        "model":"gpt-5.5","max_tokens":64,"stream":stream,"messages":[{"role":"user","content":"hello"}]
    })).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1, "stream={stream}");
    response
}

#[tokio::test]
async fn smoke_wave4b_incomplete_with_explicit_nested_quota_is_not_replayed() {
    if isolated_codex::rerun_without_credentials(
        "smoke_wave4b_incomplete_with_explicit_nested_quota_is_not_replayed",
    ) {
        return;
    }
    for stream in [false, true] {
        let quota = codex_usage_limit_event("usage_limit_reached");
        let incomplete = json!({"type":"response.incomplete","response":{
            "status":"incomplete","incomplete_details":{"reason":"max_output_tokens"},"error":quota["error"]
        },"headers":quota["headers"]});
        assert_usage_limit_response(call_wave4b_quota_fixture(stream, incomplete).await).await;
    }
}

#[tokio::test]
async fn smoke_wave4b_conflicting_quota_clocks_keep_only_general_reset() {
    if isolated_codex::rerun_without_credentials(
        "smoke_wave4b_conflicting_quota_clocks_keep_only_general_reset",
    ) {
        return;
    }
    for stream in [false, true] {
        let mut event = codex_usage_limit_event("usage_limit_reached");
        // Countdown points to primary; the explicit epoch points to secondary.
        event["headers"]["X-Codex-Primary-Reset-At"] = json!(1788800000_u64);
        event["headers"]["X-Codex-Secondary-Reset-At"] = event["error"]["resets_at"].clone();
        let response = call_wave4b_quota_fixture(stream, event).await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let headers = response.headers();
        assert_eq!(headers["x-should-retry"], "false");
        assert_eq!(headers["anthropic-ratelimit-unified-status"], "rejected");
        assert_eq!(headers["anthropic-ratelimit-unified-reset"], "1788879437");
        for name in [
            "5h-status",
            "5h-reset",
            "7d-status",
            "7d-reset",
            "representative-claim",
        ] {
            assert!(
                !headers.contains_key(format!("anthropic-ratelimit-unified-{name}")),
                "unexpected header: {name}"
            );
        }
        let body: Value =
            serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(body["error"]["type"], "rate_limit_error");
    }
}
