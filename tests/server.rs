#[path = "support/isolated_codex.rs"]
mod isolated_codex;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::response::IntoResponse;
use claude_code_proxy::{
    MessagesRequest,
    anthropic::MAX_ANTHROPIC_REQUEST_BYTES,
    config::AliasProvider,
    monitor::{MonitorHandle, RequestStatus},
    provider::{CliHandlers, Generation, GenerationBody, Provider, ProviderError, RequestContext},
    registry::Registry,
    request_identity::ConversationIdentity,
    server::{
        AppFeatures, app, app_with_features, app_with_monitor, app_with_options,
        bind_proxy_listener,
    },
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tower::util::ServiceExt;

struct PendingMessagesProvider {
    name: &'static str,
    delay: std::time::Duration,
    status: StatusCode,
    payload: &'static str,
    finished: Arc<std::sync::atomic::AtomicUsize>,
}

struct ProviderFutureCleanup(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for ProviderFutureCleanup {
    fn drop(&mut self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait]
impl Provider for PendingMessagesProvider {
    fn name(&self) -> &'static str {
        self.name
    }
    fn supported_models(&self) -> Vec<String> {
        vec!["pending-model".into()]
    }
    fn cli(&self) -> &'static dyn CliHandlers {
        &FAKE_CLI
    }

    async fn handle_messages(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        let _cleanup = ProviderFutureCleanup(self.finished.clone());
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        axum::response::Response::builder()
            .status(self.status)
            .header(
                "content-type",
                if self.status.is_success() && self.payload.starts_with("event:") {
                    "text/event-stream"
                } else {
                    "application/json"
                },
            )
            .header("request-id", "provider-request")
            .header("retry-after", "7")
            .body(Body::from(self.payload))
            .unwrap()
    }

    async fn handle_count_tokens(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        unreachable!("message tests must not dispatch token counting")
    }
}

fn pending_messages_app(
    name: &'static str,
    delay: u64,
    status: StatusCode,
    payload: &'static str,
    monitor: MonitorHandle,
    finished: Arc<std::sync::atomic::AtomicUsize>,
) -> axum::Router {
    app_with_monitor(
        Arc::new(Registry::from_providers(
            if name == "codex" {
                AliasProvider::Codex
            } else {
                AliasProvider::Kimi
            },
            vec![Arc::new(PendingMessagesProvider {
                name,
                delay: std::time::Duration::from_secs(delay),
                status,
                payload,
                finished,
            }) as Arc<dyn Provider>],
        )),
        Some(monitor),
    )
}

fn pending_messages_request() -> Request<Body> {
    Request::builder().method(Method::POST).uri("/v1/messages")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"model":"pending-model","stream":true,"max_tokens":100,"messages":[{"role":"user","content":"hello"}]}"#))
        .unwrap()
}

fn pending_compact_request(stream: bool) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri("/v1/messages")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({
                "model": "pending-model", "stream": stream, "max_tokens": 100,
                "system": "You are a helpful AI assistant tasked with summarizing conversations",
                "messages": [{"role": "user", "content": "Keep the user's focus"}]
            })
            .to_string(),
        ))
        .unwrap()
}

const ORIGINAL_PENDING_SSE: &str = concat!(
    "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_pending\",\"type\":\"message\",\"role\":\"assistant\",\"model\":\"pending-model\",\"content\":[],\"stop_reason\":null,\"stop_sequence\":null,\"usage\":{\"input_tokens\":3,\"output_tokens\":0}}}\n\n",
    "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"<summary>Original summary</summary>\"}}\n\n",
    "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
    "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
);

// Keeping the provider future pending must not postpone compact headers, count
// pings as generation, or replace the provider's eventual SSE transcript.
#[tokio::test(start_paused = true)]
async fn pending_compact_starts_sse_without_waiting_for_provider() {
    use futures_util::FutureExt;
    use http_body_util::BodyExt;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;
    let monitor = MonitorHandle::new(10);
    let app = pending_messages_app(
        "codex",
        400,
        StatusCode::OK,
        ORIGINAL_PENDING_SSE,
        monitor.clone(),
        Arc::new(AtomicUsize::new(0)),
    );
    let started = tokio::time::Instant::now();
    let response = app
        .oneshot(pending_compact_request(true))
        .now_or_never()
        .expect("compact SSE headers must be ready without advancing time")
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    let mut body = response.into_body();
    let first = body
        .frame()
        .now_or_never()
        .expect("compact first ping must be ready without advancing time")
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(first, "event: ping\ndata: {\"type\":\"ping\"}\n\n");
    assert_eq!(tokio::time::Instant::now(), started);
    for _ in 0..26 {
        tokio::time::advance(Duration::from_secs(15)).await;
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            "event: ping\ndata: {\"type\":\"ping\"}\n\n"
        );
    }
    let snapshot = monitor.snapshot();
    assert_eq!(snapshot.active.len(), 1);
    assert!(snapshot.active[0].generation_started_at.is_none());
    assert_eq!(snapshot.active[0].usage, Default::default());
    assert!(snapshot.active[0].delivery.first_body_yield_at.is_some());
    assert!(snapshot.recent.is_empty());
    tokio::time::advance(Duration::from_secs(10)).await;
    let original = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(original, ORIGINAL_PENDING_SSE);
    assert_eq!(
        std::str::from_utf8(&original)
            .unwrap()
            .matches("event: message_start")
            .count(),
        1
    );
    assert!(body.frame().await.is_none());
    let snapshot = monitor.snapshot();
    assert!(snapshot.active.is_empty());
    assert_eq!(snapshot.recent.len(), 1);
    assert_eq!(snapshot.recent[0].status, RequestStatus::Completed);
}

#[tokio::test(start_paused = true)]
async fn pending_other_requests_keep_initial_heartbeat_delay() {
    use futures_util::FutureExt;
    use std::time::Duration;
    for (name, compact) in [("codex", false), ("kimi", true)] {
        let app = pending_messages_app(
            name,
            400,
            StatusCode::OK,
            ORIGINAL_PENDING_SSE,
            MonitorHandle::new(10),
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );
        let response = app.oneshot(if compact {
            pending_compact_request(true)
        } else {
            pending_messages_request()
        });
        tokio::pin!(response);
        assert!(response.as_mut().now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(14)).await;
        assert!(response.as_mut().now_or_never().is_none());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            response.await.unwrap().headers()["content-type"],
            "text/event-stream"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn pending_compact_nonstream_waits_for_original_json_response() {
    use futures_util::FutureExt;
    use std::time::Duration;
    const JSON: &str = r#"{"id":"msg_original","type":"message","content":[{"type":"text","text":"<summary>Original summary</summary>"}]}"#;
    let app = pending_messages_app(
        "codex",
        400,
        StatusCode::OK,
        JSON,
        MonitorHandle::new(10),
        Arc::new(std::sync::atomic::AtomicUsize::new(0)),
    );
    let response = app.oneshot(pending_compact_request(false));
    tokio::pin!(response);
    assert!(response.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(15)).await;
    assert!(response.as_mut().now_or_never().is_none());
    tokio::time::advance(Duration::from_secs(385)).await;
    let response = response.await.unwrap();
    assert_eq!(response.headers()["content-type"], "application/json");
    assert_eq!(response.headers()["request-id"], "provider-request");
    assert_eq!(
        axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
        JSON
    );
}

#[tokio::test(start_paused = true)]
async fn pending_provider_stream_survives_six_minutes_then_forwards_original_sse() {
    use http_body_util::BodyExt;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;
    let monitor = MonitorHandle::new(10);
    let app = pending_messages_app(
        "kimi",
        400,
        StatusCode::OK,
        ORIGINAL_PENDING_SSE,
        monitor.clone(),
        Arc::new(AtomicUsize::new(0)),
    );
    let response = tokio::time::timeout(
        Duration::from_secs(20),
        app.oneshot(pending_messages_request()),
    )
    .await
    .expect("pending provider must send SSE headers before the client timeout")
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    assert!(response.headers().contains_key("request-id"));
    let mut body = response.into_body();
    assert_eq!(
        body.frame().await.unwrap().unwrap().into_data().unwrap(),
        "event: ping\ndata: {\"type\":\"ping\"}\n\n"
    );
    for _ in 0..24 {
        tokio::time::advance(Duration::from_secs(15)).await;
        let bytes = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(bytes, "event: ping\ndata: {\"type\":\"ping\"}\n\n");
    }
    let snapshot = monitor.snapshot();
    assert_eq!(snapshot.active.len(), 1);
    assert!(snapshot.active[0].generation_started_at.is_none());
    assert!(snapshot.active[0].delivery.first_body_yield_at.is_some());
    assert!(snapshot.recent.is_empty());
    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(
        body.frame().await.unwrap().unwrap().into_data().unwrap(),
        ORIGINAL_PENDING_SSE
    );
    assert!(body.frame().await.is_none());
    let snapshot = monitor.snapshot();
    assert!(snapshot.active.is_empty());
    assert_eq!(snapshot.recent.len(), 1);
    assert_eq!(snapshot.recent[0].status, RequestStatus::Completed);
}

#[tokio::test(start_paused = true)]
async fn pending_provider_fast_response_preserves_http_status_headers_and_body() {
    check_pending_fast_response("kimi", false, true).await;
}

#[tokio::test(start_paused = true)]
async fn pending_compact_fast_response_preserves_http_status_headers_and_body() {
    check_pending_fast_response("codex", true, true).await;
    check_pending_fast_response("codex", true, false).await;
}

async fn check_pending_fast_response(name: &'static str, compact: bool, stream: bool) {
    for (status, payload, content_type) in [
        (
            StatusCode::UNAUTHORIZED,
            r#"{"type":"error","error":{"type":"authentication_error","message":"expired"}}"#,
            "application/json",
        ),
        (StatusCode::OK, ORIGINAL_PENDING_SSE, "text/event-stream"),
    ] {
        let app = pending_messages_app(
            name,
            0,
            status,
            payload,
            MonitorHandle::new(10),
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );
        let response = app
            .oneshot(if compact {
                pending_compact_request(stream)
            } else {
                pending_messages_request()
            })
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()["content-type"], content_type);
        assert_eq!(response.headers()["request-id"], "provider-request");
        assert_eq!(response.headers()["retry-after"], "7");
        assert_eq!(
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
            payload
        );
    }
}

#[tokio::test(start_paused = true)]
async fn pending_provider_slow_error_is_typed_sse_and_remains_failed() {
    check_pending_slow_error("kimi", false).await;
}

#[tokio::test(start_paused = true)]
async fn pending_compact_slow_error_is_typed_sse_and_remains_failed() {
    check_pending_slow_error("codex", true).await;
}

async fn check_pending_slow_error(name: &'static str, compact: bool) {
    use http_body_util::BodyExt;
    use std::time::Duration;
    for (status, payload, expected, message) in [
        (
            529,
            r#"{"type":"error","error":{"type":"overloaded_error","message":"capacity exhausted","code":"upstream_capacity"}}"#,
            json!({"type":"error","error":{"type":"overloaded_error","message":"capacity exhausted","code":"upstream_capacity"}}),
            "capacity exhausted",
        ),
        (
            429,
            "slow down",
            json!({"type":"error","error":{"type":"rate_limit_error","message":"slow down"}}),
            "slow down",
        ),
    ] {
        let monitor = MonitorHandle::new(10);
        let app = pending_messages_app(
            name,
            30,
            StatusCode::from_u16(status).unwrap(),
            payload,
            monitor.clone(),
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        );
        let response = tokio::time::timeout(
            Duration::from_secs(20),
            app.oneshot(if compact {
                pending_compact_request(true)
            } else {
                pending_messages_request()
            }),
        )
        .await
        .expect("delayed errors must already have an SSE response")
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let _ping = body.frame().await.unwrap().unwrap();
        tokio::time::advance(Duration::from_secs(30)).await;
        let bytes = body.frame().await.unwrap().unwrap().into_data().unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.starts_with("event: error\ndata: "));
        let value: Value =
            serde_json::from_str(text.strip_prefix("event: error\ndata: ").unwrap().trim())
                .unwrap();
        assert_eq!(value, expected);
        assert!(!text.contains("message_stop"));
        assert!(body.frame().await.is_none());
        let snapshot = monitor.snapshot();
        assert!(snapshot.active.is_empty());
        assert_eq!(snapshot.recent.len(), 1);
        assert_eq!(snapshot.recent[0].status, RequestStatus::Failed);
        assert_eq!(snapshot.recent[0].http_status, Some(status));
        assert_eq!(snapshot.recent[0].error.as_deref(), Some(message));
    }
}

#[tokio::test(start_paused = true)]
async fn pending_provider_body_drop_cancels_provider_future_and_monitor_once() {
    check_pending_body_drop("kimi", false).await;
}

#[tokio::test(start_paused = true)]
async fn pending_compact_body_drop_cancels_provider() {
    check_pending_body_drop("codex", true).await;
}

async fn check_pending_body_drop(name: &'static str, compact: bool) {
    use http_body_util::BodyExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    let monitor = MonitorHandle::new(10);
    let finished = Arc::new(AtomicUsize::new(0));
    let app = pending_messages_app(
        name,
        400,
        StatusCode::OK,
        ORIGINAL_PENDING_SSE,
        monitor.clone(),
        finished.clone(),
    );
    let response = tokio::time::timeout(
        Duration::from_secs(20),
        app.oneshot(if compact {
            pending_compact_request(true)
        } else {
            pending_messages_request()
        }),
    )
    .await
    .expect("pending provider must yield a cancellable SSE body")
    .unwrap();
    let mut body = response.into_body();
    let _ping = body.frame().await.unwrap().unwrap();
    assert_eq!(finished.load(Ordering::SeqCst), 0);
    drop(body);
    assert_eq!(
        finished.load(Ordering::SeqCst),
        1,
        "dropping downstream body must drop the same provider future"
    );
    tokio::time::advance(Duration::from_secs(500)).await;
    assert_eq!(
        finished.load(Ordering::SeqCst),
        1,
        "cleanup must run exactly once"
    );
    let snapshot = monitor.snapshot();
    assert!(snapshot.active.is_empty());
    assert_eq!(snapshot.recent.len(), 1);
    assert_eq!(snapshot.recent[0].status, RequestStatus::Failed);
    assert_eq!(snapshot.recent[0].http_status, None);
    assert!(snapshot.recent[0].delivery.body_cancelled_at.is_some());
}

fn body_string(json: &str) -> Body {
    Body::from(json.to_string())
}

struct FakeCli;

impl CliHandlers for FakeCli {
    fn login(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn device(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn status(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn logout(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

static FAKE_CLI: FakeCli = FakeCli;

struct FakeProvider {
    name: &'static str,
    models: Vec<String>,
}

#[async_trait]
impl Provider for FakeProvider {
    fn name(&self) -> &'static str {
        self.name
    }

    fn supported_models(&self) -> Vec<String> {
        self.models.clone()
    }

    fn cli(&self) -> &'static dyn CliHandlers {
        &FAKE_CLI
    }

    async fn handle_messages(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        (StatusCode::NOT_IMPLEMENTED, "unused").into_response()
    }

    async fn handle_count_tokens(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        (StatusCode::NOT_IMPLEMENTED, "unused").into_response()
    }

    async fn generate_anthropic_stream(
        &self,
        body: MessagesRequest,
        _ctx: RequestContext,
    ) -> Result<Generation, ProviderError> {
        let model = body.model.unwrap_or_default();
        let sse = format!(
            "event: message_start\ndata: {{\"type\":\"message_start\",\"message\":{{\"id\":\"msg_fake\",\"model\":{model:?},\"usage\":{{\"input_tokens\":2}}}}}}\n\nevent: content_block_start\ndata: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"text\",\"text\":\"\"}}}}\n\nevent: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\"{name}\"}}}}\n\nevent: content_block_stop\ndata: {{\"type\":\"content_block_stop\",\"index\":0}}\n\nevent: message_delta\ndata: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":1}}}}\n\nevent: message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n",
            name = self.name,
        );
        Ok(Generation {
            body: GenerationBody::BufferedSse(sse.into()),
            resolved_model: model,
        })
    }
}

struct TranslatingProvider {
    name: &'static str,
    model: &'static str,
    captured: Arc<Mutex<Option<Value>>>,
}

#[async_trait]
impl Provider for TranslatingProvider {
    fn name(&self) -> &'static str {
        self.name
    }

    fn supported_models(&self) -> Vec<String> {
        vec![self.model.to_string()]
    }

    fn cli(&self) -> &'static dyn CliHandlers {
        &FAKE_CLI
    }

    async fn handle_messages(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        (StatusCode::NOT_IMPLEMENTED, "unused").into_response()
    }

    async fn handle_count_tokens(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        (StatusCode::NOT_IMPLEMENTED, "unused").into_response()
    }

    async fn generate_anthropic_stream(
        &self,
        body: MessagesRequest,
        _ctx: RequestContext,
    ) -> Result<Generation, ProviderError> {
        let translated = match self.name {
            "kimi" => serde_json::to_value(
                claude_code_proxy::providers::kimi::translate::request::translate_request(
                    &body,
                    claude_code_proxy::providers::kimi::translate::request::TranslateOptions {
                        session_id: None,
                    },
                )
                .unwrap(),
            )
            .unwrap(),
            "grok" => serde_json::to_value(
                claude_code_proxy::providers::grok::translate::request::translate_request(
                    &body,
                    self.model.to_string(),
                )
                .unwrap(),
            )
            .unwrap(),
            _ => unreachable!(),
        };
        *self.captured.lock().unwrap() = Some(translated);
        let sse = concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_fake\",\"model\":\"test\",\"usage\":{\"input_tokens\":1}}}\n\n",
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
            "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n",
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
        );
        Ok(Generation {
            body: GenerationBody::BufferedSse(sse.into()),
            resolved_model: self.model.to_string(),
        })
    }
}

fn translating_registry(
    name: &'static str,
    model: &'static str,
    captured: Arc<Mutex<Option<Value>>>,
) -> Arc<Registry> {
    Arc::new(Registry::from_providers(
        AliasProvider::Kimi,
        vec![Arc::new(TranslatingProvider {
            name,
            model,
            captured,
        }) as Arc<dyn Provider>],
    ))
}

type CapturedIdentity = (Option<ConversationIdentity>, Option<String>);

struct IdentityCaptureProvider {
    captured: Arc<Mutex<Vec<CapturedIdentity>>>,
}

struct RequestCaptureProvider {
    captured: Arc<Mutex<Vec<MessagesRequest>>>,
}

#[async_trait]
impl Provider for RequestCaptureProvider {
    fn name(&self) -> &'static str {
        "codex"
    }

    fn supported_models(&self) -> Vec<String> {
        vec!["gpt-5.5".to_string()]
    }

    fn cli(&self) -> &'static dyn CliHandlers {
        &FAKE_CLI
    }

    async fn handle_messages(
        &self,
        body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        self.captured.lock().unwrap().push(body);
        (StatusCode::OK, "captured").into_response()
    }

    async fn handle_count_tokens(
        &self,
        body: MessagesRequest,
        ctx: RequestContext,
    ) -> axum::response::Response {
        self.handle_messages(body, ctx).await
    }
}

#[async_trait]
impl Provider for IdentityCaptureProvider {
    fn name(&self) -> &'static str {
        "codex"
    }

    fn supported_models(&self) -> Vec<String> {
        vec!["gpt-5.5".to_string(), "gpt-6-luna".to_string()]
    }

    fn cli(&self) -> &'static dyn CliHandlers {
        &FAKE_CLI
    }

    async fn handle_messages(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        (StatusCode::INTERNAL_SERVER_ERROR, "legacy path").into_response()
    }

    async fn handle_messages_with_conversation_identity(
        &self,
        _body: MessagesRequest,
        ctx: RequestContext,
        conversation_identity: Option<ConversationIdentity>,
    ) -> axum::response::Response {
        self.captured
            .lock()
            .unwrap()
            .push((conversation_identity, ctx.session_id));
        (StatusCode::OK, "captured").into_response()
    }

    async fn handle_count_tokens(
        &self,
        _body: MessagesRequest,
        _ctx: RequestContext,
    ) -> axum::response::Response {
        (StatusCode::OK, "counted").into_response()
    }
}

fn routed_registry() -> Arc<Registry> {
    Arc::new(Registry::from_providers(
        AliasProvider::Kimi,
        vec![
            Arc::new(FakeProvider {
                name: "kimi",
                models: vec!["kimi-k2.6".to_string()],
            }) as Arc<dyn Provider>,
            Arc::new(FakeProvider {
                name: "grok",
                models: vec!["grok-4.5".to_string()],
            }),
            Arc::new(FakeProvider {
                name: "cursor",
                models: vec!["cursor".to_string()],
            }),
        ],
    ))
}

async fn call_identity_ingress(
    app: &axum::Router,
    path: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> StatusCode {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("content-type", "application/json");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    app.clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn messages_ingress_forwards_only_strict_conversation_identity() {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let provider = Arc::new(IdentityCaptureProvider {
        captured: captured.clone(),
    }) as Arc<dyn Provider>;
    let app = app(Arc::new(Registry::from_providers(
        AliasProvider::Codex,
        [provider],
    )));
    let normal_body = || {
        json!({
            "model": "gpt-5.5",
            "max_tokens": 32,
            "messages": [{"role": "user", "content": "hello"}]
        })
    };

    let cases = [
        (
            vec![("x-claude-code-session-id", "session-main")],
            normal_body(),
        ),
        (
            vec![
                ("x-claude-code-session-id", "session-agent"),
                ("x-claude-code-agent-id", "agent-direct"),
            ],
            normal_body(),
        ),
        (
            vec![
                ("x-claude-code-session-id", "session-nested"),
                ("x-claude-code-agent-id", "agent-child"),
                ("x-claude-code-parent-agent-id", "agent-parent"),
            ],
            normal_body(),
        ),
        (
            vec![
                ("x-claude-code-session-id", "session-malformed-agent"),
                ("x-claude-code-agent-id", "malformed agent"),
            ],
            normal_body(),
        ),
        (vec![], normal_body()),
        (
            vec![("x-claude-code-session-id", " \tsession-trimmed\t ")],
            normal_body(),
        ),
        (
            vec![
                ("x-claude-code-session-id", "session-auto-review"),
                ("x-claude-code-agent-id", "agent-auto-review"),
            ],
            json!({
                "model": "gpt-5.5",
                "max_tokens": 32,
                "messages": [{"role": "user", "content": "review"}],
                "system": [{
                    "type": "text",
                    "text": "You are a security monitor for autonomous AI coding agents. Review this turn."
                }]
            }),
        ),
    ];

    for (headers, body) in cases {
        assert_eq!(
            call_identity_ingress(&app, "/v1/messages", &headers, body).await,
            StatusCode::OK
        );
    }
    assert_eq!(
        call_identity_ingress(
            &app,
            "/v1/messages/count_tokens",
            &[("x-claude-code-session-id", "session-count")],
            normal_body(),
        )
        .await,
        StatusCode::OK
    );

    assert_eq!(
        *captured.lock().unwrap(),
        vec![
            (
                Some(ConversationIdentity::Main("session-main".to_string())),
                Some("session-main".to_string()),
            ),
            (
                Some(ConversationIdentity::Agent(
                    "session-agent".to_string(),
                    "agent-direct".to_string(),
                )),
                Some("session-agent".to_string()),
            ),
            (
                Some(ConversationIdentity::Agent(
                    "session-nested".to_string(),
                    "agent-child".to_string(),
                )),
                Some("session-nested".to_string()),
            ),
            (None, Some("session-malformed-agent".to_string())),
            (None, None),
            (
                Some(ConversationIdentity::Main("session-trimmed".to_string())),
                Some(" \tsession-trimmed\t ".to_string()),
            ),
            (None, Some("session-auto-review".to_string())),
        ]
    );
}

#[tokio::test]
async fn bind_error_names_address_and_port() {
    let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = occupied.local_addr().unwrap().port();

    let err = bind_proxy_listener("127.0.0.1", port)
        .await
        .unwrap_err()
        .to_string();

    assert!(err.contains(&format!("127.0.0.1:{port}")));
    assert!(err.contains("failed to bind proxy listener"));
}

#[tokio::test]
async fn configurable_bind_address_accepts_all_interfaces() {
    let listener = bind_proxy_listener("0.0.0.0", 0).await.unwrap();
    assert_eq!(listener.local_addr().unwrap().ip().to_string(), "0.0.0.0");
}

#[tokio::test]
async fn invalid_bind_address_is_actionable() {
    let err = bind_proxy_listener("not-an-ip", 18765)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("invalid proxy bind address"));
    assert!(err.contains("not-an-ip"));
}

#[tokio::test]
async fn healthz_returns_ok() {
    let app = app(Arc::new(Registry::with_default_alias()));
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
async fn invalid_json_request_is_json_error() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .body(body_string("{"))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let value: Value = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap();
    let error_type = value["error"]["type"].as_str().unwrap_or("");
    assert_eq!(error_type, "invalid_request_error");
}

async fn message_thread_response(
    body: Value,
) -> (
    axum::response::Response,
    Vec<MessagesRequest>,
    MonitorHandle,
) {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(Registry::from_providers(
        AliasProvider::Codex,
        [Arc::new(RequestCaptureProvider {
            captured: captured.clone(),
        }) as Arc<dyn Provider>],
    ));
    let monitor = MonitorHandle::new(10);
    let response = app_with_monitor(registry, Some(monitor.clone()))
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .header("content-type", "application/json")
                .header("anthropic-beta", "message-threads-2026-08-12")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let requests = captured.lock().unwrap().clone();
    (response, requests, monitor)
}

async fn assert_message_thread_rejected(body: Value) {
    let (response, captured, monitor) = message_thread_response(body).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(!request_id(&response).is_empty());
    assert_eq!(captured.len(), 0);
    let state = monitor.snapshot();
    assert!(state.active.is_empty());
    assert_eq!(state.recent.len(), 1);
    assert_eq!(state.recent[0].status, RequestStatus::Failed);
    assert_eq!(state.recent[0].http_status, Some(400));
    assert!(
        state.recent[0]
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("capability_rejected: beta_header:message-threads-2026-08-12")
    );
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["type"], "error");
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("capability_rejected: beta_header:message-threads-2026-08-12")
    );
}

async fn assert_message_thread_dispatched(mut body: Value) {
    let (response, captured, _) = message_thread_response(body.clone()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(captured.len(), 1);
    assert!(!captured[0].extra.contains_key("thread"));
    body.as_object_mut().unwrap().remove("thread");
    let expected: MessagesRequest = serde_json::from_value(body).unwrap();
    assert_eq!(
        serde_json::to_value(&captured[0]).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
}

#[tokio::test]
async fn message_thread_continue_tool_result_is_rejected_before_dispatch() {
    assert_message_thread_rejected(json!({
        "model": "gpt-5.5",
        "messages": [{"role": "user", "content": [{
            "type": "tool_result", "tool_use_id": "call_test", "content": "done"
        }]}],
        "thread": {"type": "continue", "previous_message_id": "msg_test"}
    }))
    .await;
}

#[tokio::test]
async fn message_thread_continue_text_is_rejected_before_dispatch() {
    assert_message_thread_rejected(json!({
        "model": "gpt-5.5",
        "messages": [{"role": "user", "content": "next question"}],
        "thread": {"type": "continue", "previous_message_id": "msg_test"}
    }))
    .await;
}

#[tokio::test]
async fn message_thread_unknown_type_is_rejected_before_dispatch() {
    assert_message_thread_rejected(json!({
        "model": "gpt-5.5",
        "messages": [{"role": "user", "content": "hello"}],
        "thread": {"type": "fork"}
    }))
    .await;
}

#[tokio::test]
async fn message_thread_missing_type_is_rejected_before_dispatch() {
    assert_message_thread_rejected(json!({
        "model": "gpt-5.5",
        "messages": [{"role": "user", "content": "hello"}],
        "thread": {}
    }))
    .await;
}

#[tokio::test]
async fn message_thread_create_tool_result_dispatches_without_thread() {
    assert_message_thread_dispatched(json!({
        "model": "gpt-5.5",
        "max_tokens": 32,
        "system": "Keep the full history.",
        "messages": [
            {"role": "user", "content": "run the tool"},
            {"role": "assistant", "content": [{
                "type": "tool_use", "id": "call_test", "name": "test", "input": {}
            }]},
            {"role": "user", "content": [{
                "type": "tool_result", "tool_use_id": "call_test", "content": "done"
            }]}
        ],
        "thread": {"type": "create"}
    }))
    .await;
}

#[tokio::test]
async fn message_thread_create_text_dispatches_without_thread() {
    assert_message_thread_dispatched(json!({
        "model": "gpt-5.5",
        "max_tokens": 32,
        "system": "Keep the full history.",
        "messages": [
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "hi"},
            {"role": "user", "content": "next question"}
        ],
        "thread": {"type": "create"}
    }))
    .await;
}

#[tokio::test]
async fn message_thread_absent_text_dispatches_unchanged() {
    assert_message_thread_dispatched(json!({
        "model": "gpt-5.5",
        "max_tokens": 32,
        "system": "Keep the full history.",
        "messages": [{"role": "user", "content": "hello"}]
    }))
    .await;
}

#[tokio::test]
async fn message_thread_absent_tool_result_dispatches_unchanged() {
    assert_message_thread_dispatched(json!({
        "model": "gpt-5.5",
        "max_tokens": 32,
        "messages": [{"role": "user", "content": [{
            "type": "tool_result", "tool_use_id": "call_test", "content": "done"
        }]}]
    }))
    .await;
}

#[tokio::test]
async fn empty_body_is_invalid_json() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn unknown_model_returns_400_with_summary() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"messages":[{"role":"user","content":"hello"}],"model":"not-a-model"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap();
    let message = body["error"]["message"].as_str().unwrap_or("");
    assert!(message.contains("Unknown model \"not-a-model\""));
    assert!(message.contains("Supported:"));
}

fn request_id(response: &axum::response::Response) -> &str {
    response
        .headers()
        .get("request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
}

async fn messages_response(app: axum::Router, model: &str) -> axum::response::Response {
    app.oneshot(
        Request::builder()
            .method(Method::POST)
            .uri("/v1/messages")
            .header("content-type", "application/json")
            .body(body_string(
                &json!({"model": model, "messages": [{"role": "user", "content": "hello"}]})
                    .to_string(),
            ))
            .unwrap(),
    )
    .await
    .unwrap()
}

// Claude Code populates the `requestId` field of every transcript record from
// the `request-id` response header. Consumers that de-duplicate those records
// by request id count each request twice without it, because a transcript
// legitimately repeats a record and the id is what resolves the repeat.
#[tokio::test]
async fn successful_response_carries_a_request_id() {
    let registry = || {
        Arc::new(Registry::from_providers(
            AliasProvider::Codex,
            [Arc::new(IdentityCaptureProvider {
                captured: Arc::new(Mutex::new(Vec::new())),
            }) as Arc<dyn Provider>],
        ))
    };
    let first = messages_response(app(registry()), "gpt-5.5").await;
    let second = messages_response(app(registry()), "gpt-5.5").await;

    assert_eq!(first.status(), StatusCode::OK);
    assert!(!request_id(&first).is_empty());
    assert_ne!(request_id(&first), request_id(&second));
}

// Errors are de-duplicated by the same key as successes, and a failed turn is
// the record most worth correlating with a proxy log.
#[tokio::test]
async fn rejected_request_carries_a_request_id() {
    let response =
        messages_response(app(Arc::new(Registry::with_default_alias())), "not-a-model").await;

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(!request_id(&response).is_empty());
}

// A provider that answers with a failure status leaves through a different
// return path than a success.
#[tokio::test]
async fn provider_failure_response_carries_a_request_id() {
    let response = messages_response(app(routed_registry()), "kimi-k2.6").await;

    assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
    assert!(!request_id(&response).is_empty());
}

#[tokio::test]
async fn missing_model_returns_400() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages/count_tokens")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap();
    let error_type = body["error"]["type"].as_str().unwrap_or("");
    assert_eq!(error_type, "invalid_request_error");
}

async fn error_body(response: axum::response::Response) -> Value {
    axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap()
}

// Builds a valid JSON /v1/messages body of exactly `total_len` bytes that has
// no "model", so the handler parses it and then fails on the missing model.
// That failure proves the body cleared the size gate without touching a
// provider.
fn padded_messages_body_without_model(total_len: usize) -> String {
    let prefix = r#"{"messages":[{"role":"user","content":"hello"}],"padding":""#;
    let suffix = r#""}"#;
    let padding = total_len - prefix.len() - suffix.len();
    let mut body = String::with_capacity(total_len);
    body.push_str(prefix);
    body.extend(std::iter::repeat_n('a', padding));
    body.push_str(suffix);
    assert_eq!(body.len(), total_len);
    body
}

#[tokio::test]
async fn messages_body_over_16mib_clears_size_gate() {
    const OLD_LIMIT: usize = 16 * 1024 * 1024;
    const { assert!(MAX_ANTHROPIC_REQUEST_BYTES > OLD_LIMIT) };
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .header("content-type", "application/json")
                .body(Body::from(padded_messages_body_without_model(
                    OLD_LIMIT + 1,
                )))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = error_body(response).await;
    let message = body["error"]["message"].as_str().unwrap_or("");
    assert!(
        message.starts_with("Missing \"model\""),
        "body over 16 MiB should reach model validation, got: {message}"
    );
}

#[tokio::test]
async fn messages_body_at_limit_clears_size_gate() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .header("content-type", "application/json")
                .body(Body::from(padded_messages_body_without_model(
                    MAX_ANTHROPIC_REQUEST_BYTES,
                )))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = error_body(response).await;
    let message = body["error"]["message"].as_str().unwrap_or("");
    assert!(
        message.starts_with("Missing \"model\""),
        "body at the limit should reach model validation, got: {message}"
    );
}

#[tokio::test]
async fn anthropic_bodies_over_limit_return_request_too_large() {
    for path in ["/v1/messages", "/v1/messages/count_tokens"] {
        let response = app(Arc::new(Registry::with_default_alias()))
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(path)
                    .header("content-type", "application/json")
                    .body(Body::from(padded_messages_body_without_model(
                        MAX_ANTHROPIC_REQUEST_BYTES + 1,
                    )))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let body = error_body(response).await;
        assert_eq!(body["error"]["type"], "request_too_large");
    }
}

#[tokio::test]
async fn known_model_reaches_codex_provider() {
    if isolated_codex::rerun_without_credentials("known_model_reaches_codex_provider") {
        return;
    }
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    // A known model reaches the concrete provider's authentication boundary.
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let body = error_body(response).await;
    assert!(
        body["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Not authenticated")
    );
}

#[test]
fn known_codex_models_are_registered() {
    // Routing is local; sending a generation here could use the developer's auth.
    let registry = Registry::with_default_alias();
    for model in ["gpt-5.4", "gpt-6.1-terra", "gpt-6.1-terra-fast"] {
        let provider = registry.provider_for_model(model, None).unwrap();
        assert_eq!(provider.name(), "codex", "{model}");
    }
}

#[tokio::test]
async fn count_tokens_routes_to_provider() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages/count_tokens")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    // Codex provider is now concrete, so count_tokens should succeed
    let status = response.status();
    assert!(
        status != StatusCode::NOT_IMPLEMENTED,
        "count_tokens should no longer return 501 for codex models"
    );
}

#[tokio::test]
async fn context_window_hint_is_removed_before_provider_dispatch() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages/count_tokens")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"gpt-5.6-luna[1m]","messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn opus_5_alias_routes_to_provider() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages/count_tokens")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"claude-opus-5","messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn image_routes_reject_variations_wrong_media_and_oversized_generation() {
    let features = AppFeatures {
        responses_api: false,
        images_api: true,
        transcriptions_api: false,
    };
    let variation = app_with_features(Arc::new(Registry::with_default_alias()), None, features)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/variations")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(variation.status(), StatusCode::NOT_FOUND);

    let wrong_media = app_with_features(Arc::new(Registry::with_default_alias()), None, features)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header("content-type", "multipart/form-data; boundary=x")
                .body(Body::from("--x--\r\n"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_media.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

    let oversized = app_with_features(Arc::new(Registry::with_default_alias()), None, features)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header("content-type", "application/json")
                .body(Body::from(vec![b'x'; 256 * 1024 + 1]))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn monitor_tracks_image_endpoint_without_session_affinity() {
    let monitor = MonitorHandle::new(10);
    let app = app_with_features(
        Arc::new(Registry::with_default_alias()),
        Some(monitor.clone()),
        AppFeatures {
            responses_api: false,
            images_api: true,
            transcriptions_api: false,
        },
    );
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header("content-type", "application/json")
                .body(body_string("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let _ = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();

    let state = monitor.snapshot();
    assert_eq!(state.recent.len(), 1);
    assert_eq!(state.recent[0].endpoint.label(), "images");
    assert_eq!(state.recent[0].status, RequestStatus::Failed);
    assert!(state.recent[0].session_seq.is_none());
    assert!(state.recent[0].traffic_capture_path.is_none());
}

#[tokio::test]
async fn image_edit_accepts_multipart_and_validates_fields() {
    let app = app_with_features(
        Arc::new(Registry::with_default_alias()),
        None,
        AppFeatures {
            responses_api: false,
            images_api: true,
            transcriptions_api: false,
        },
    );
    let boundary = "ccp-image-test";
    let mut body = Vec::new();
    body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"image\"; filename=\"input.png\"\r\nContent-Type: image/png\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(b"\x89PNG\r\n\x1a\n");
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/edits")
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"]["param"], "prompt");
}

#[tokio::test]
async fn image_routes_are_independently_opt_in() {
    let disabled = app_with_features(
        Arc::new(Registry::with_default_alias()),
        None,
        AppFeatures {
            responses_api: false,
            images_api: false,
            transcriptions_api: false,
        },
    );
    let response = disabled
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header("content-type", "application/json")
                .body(body_string("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let enabled = app_with_features(
        Arc::new(Registry::with_default_alias()),
        None,
        AppFeatures {
            responses_api: false,
            images_api: true,
            transcriptions_api: false,
        },
    );
    let response = enabled
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/images/generations")
                .header("content-type", "application/json")
                .body(body_string("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn transcription_route_is_independently_opt_in_and_validates_multipart() {
    let disabled = app_with_features(
        Arc::new(Registry::with_default_alias()),
        None,
        AppFeatures {
            responses_api: false,
            images_api: false,
            transcriptions_api: false,
        },
    );
    let response = disabled
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/transcriptions")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let enabled = app_with_features(
        Arc::new(Registry::with_default_alias()),
        None,
        AppFeatures {
            responses_api: false,
            images_api: false,
            transcriptions_api: true,
        },
    );
    let boundary = "ccp-transcription-test";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"model\"\r\n\r\ngpt-4o-mini-transcribe\r\n--{boundary}--\r\n"
    );
    let response = enabled
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/transcriptions")
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"]["param"], "file");
}

#[tokio::test]
async fn transcription_route_rejects_non_audio_uploads() {
    let app = app_with_features(
        Arc::new(Registry::with_default_alias()),
        None,
        AppFeatures {
            responses_api: false,
            images_api: false,
            transcriptions_api: true,
        },
    );
    let boundary = "ccp-transcription-type-test";
    let body = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"notes.txt\"\r\nContent-Type: text/plain\r\n\r\nnot audio\r\n--{boundary}--\r\n"
    );
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/audio/transcriptions")
                .header(
                    "content-type",
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn native_responses_route_is_disabled_by_default_option() {
    let app = app_with_options(Arc::new(Registry::with_default_alias()), None, false);
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header("content-type", "application/json")
                .body(body_string(r#"{"model":"gpt-5.4","input":"hello"}"#))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn enabled_native_responses_route_uses_openai_errors() {
    let app = app_with_options(Arc::new(Registry::with_default_alias()), None, true);
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header("content-type", "application/json")
                .body(body_string("{"))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap();
    assert!(body.get("type").is_none());
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "invalid_json");
}

#[tokio::test]
async fn chat_completions_route_uses_responses_api_gate() {
    let disabled = app_with_options(Arc::new(Registry::with_default_alias()), None, false);
    let response = disabled
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"gpt-5.6-sol","messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let enabled = app_with_options(Arc::new(Registry::with_default_alias()), None, true);
    let response = enabled
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(body_string("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"]["type"], "invalid_request_error");
    assert_eq!(body["error"]["code"], "invalid_json");
}

#[tokio::test]
async fn openai_routes_select_non_codex_providers_and_aliases() {
    for (uri, request, expected) in [
        (
            "/v1/chat/completions",
            json!({"model":"kimi-k2.6","messages":[{"role":"user","content":"hello"}]}),
            "kimi",
        ),
        (
            "/v1/responses",
            json!({"model":"grok-4.5","input":"hello"}),
            "grok",
        ),
        (
            "/v1/chat/completions",
            json!({"model":"cursor:gpt-5.5","messages":[{"role":"user","content":"hello"}]}),
            "cursor",
        ),
        (
            "/v1/responses",
            json!({"model":"sonnet","input":"hello"}),
            "kimi",
        ),
    ] {
        let response = app_with_options(routed_registry(), None, true)
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(body_string(&request.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri} {request}");
        let value: Value = serde_json::from_slice(
            &axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        let text = if uri.ends_with("responses") {
            value["output"][0]["content"][0]["text"].as_str()
        } else {
            value["choices"][0]["message"]["content"].as_str()
        };
        assert_eq!(text, Some(expected));
    }
}

#[tokio::test]
async fn openai_routes_preserve_serial_tool_calls_upstream() {
    for (provider, model, uri, body, expected_choice) in [
        (
            "kimi",
            "kimi-k2.6",
            "/v1/chat/completions",
            json!({
                "model":"kimi-k2.6",
                "messages":[{"role":"user","content":"look up x"}],
                "tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}],
                "tool_choice":{"type":"function","function":{"name":"lookup"}},
                "parallel_tool_calls":false
            }),
            json!({"type":"function","function":{"name":"lookup"}}),
        ),
        (
            "grok",
            "grok-4.5",
            "/v1/responses",
            json!({
                "model":"grok-4.5",
                "input":"look up x",
                "tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}],
                "tool_choice":"none",
                "parallel_tool_calls":false
            }),
            json!("none"),
        ),
    ] {
        let captured = Arc::new(Mutex::new(None));
        let response = app_with_options(
            translating_registry(provider, model, captured.clone()),
            None,
            true,
        )
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(uri)
                .header("content-type", "application/json")
                .body(body_string(&body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let translated = captured.lock().unwrap().clone().unwrap();
        assert_eq!(translated["parallel_tool_calls"], false);
        assert_eq!(translated["tool_choice"], expected_choice);
    }
}

#[tokio::test]
async fn routed_openai_streams_use_surface_specific_events() {
    let chat = app_with_options(routed_registry(), None, true)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"kimi-k2.6","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let chat = String::from_utf8(
        axum::body::to_bytes(chat.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(chat.contains("chat.completion.chunk"));
    assert!(chat.contains("\"total_tokens\":3"));
    assert!(chat.ends_with("data: [DONE]\n\n"));

    let responses = app_with_options(routed_registry(), None, true)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/responses")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"grok-4.5","stream":true,"input":"hello"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let responses = String::from_utf8(
        axum::body::to_bytes(responses.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(responses.contains("event: response.created"));
    assert!(responses.contains("event: response.completed"));
    assert!(responses.contains("\"sequence_number\":0"));
}

#[tokio::test]
async fn non_codex_validation_uses_openai_errors_before_generation() {
    let monitor = MonitorHandle::new(10);
    let response = app_with_options(routed_registry(), Some(monitor.clone()), true)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .header("x-client-request-id", "invalid-routed-request")
                .body(body_string(
                    r#"{"model":"kimi-k2.6","messages":[{"role":"user","content":"hello"}],"temperature":0.5}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let value: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(value["error"]["param"], "temperature");
    assert_eq!(value["error"]["code"], "unsupported_parameter");
    assert!(
        claude_code_proxy::session::existing_session_now(Some("invalid-routed-request")).is_none()
    );
    let snapshot = monitor.snapshot();
    assert_eq!(snapshot.recent[0].session_seq, None);
    assert_eq!(snapshot.recent[0].provider, None);
}

#[tokio::test]
async fn chat_completions_validation_returns_openai_parameter_errors() {
    let app = app_with_options(Arc::new(Registry::with_default_alias()), None, true);
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"model":"gpt-5.6-sol","messages":[{"role":"user","content":"hello"}],"max_tokens":100}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"]["param"], "max_tokens");
    assert_eq!(body["error"]["code"], "unsupported_parameter");
}

#[tokio::test]
async fn unknown_routes_use_anthropic_not_found_error() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/nope")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body: Value = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap();
    assert_eq!(body["type"].as_str().unwrap_or(""), "error");
}

#[tokio::test]
async fn monitor_records_successful_request_events() {
    let monitor = MonitorHandle::new(10);
    let app = app_with_monitor(
        Arc::new(Registry::with_default_alias()),
        Some(monitor.clone()),
    );
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages/count_tokens")
                .header("content-type", "application/json")
                .header("x-claude-code-session-id", "project-session")
                .body(body_string(
                    r##"{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}],"system":[{"type":"text","text":"x-anthropic-billing-header: cc_version=2.1.177.45c"},{"type":"text","text":"You are a Claude agent, built on Anthropic's Claude Agent SDK.","cache_control":{"type":"ephemeral"}},{"type":"text","text":"\nYou are an interactive agent.\n\n# Environment\nYou have been invoked in the following environment: \n - Primary working directory: /projects/example\n - Is a git repository: true","cache_control":{"type":"ephemeral"}}],"output_config":{"effort":"high"}}"##,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let state = monitor.snapshot();
    assert_eq!(state.active.len(), 1);
    assert!(state.recent.is_empty());
    assert!(state.active[0].delivery.response_ready_at.is_some());
    assert!(state.active[0].delivery.first_body_yield_at.is_none());
    assert!(state.active[0].delivery.body_finished_at.is_none());

    let _body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let state = monitor.snapshot();
    assert!(state.active.is_empty());
    assert_eq!(state.recent.len(), 1);
    assert_eq!(state.recent[0].status, RequestStatus::Completed);
    assert_eq!(state.recent[0].http_status, Some(200));
    assert!(state.recent[0].delivery.first_body_yield_at.is_some());
    assert!(state.recent[0].delivery.body_finished_at.is_some());
    assert!(state.recent[0].delivery.body_cancelled_at.is_none());
    assert_eq!(
        state.recent[0].session_id.as_deref(),
        Some("project-session")
    );
    assert!(state.recent[0].session_seq.is_some());
    assert_eq!(state.recent[0].project.as_deref(), Some("example"));
    assert_eq!(state.sessions[0].project.as_deref(), Some("example"));
    assert_eq!(state.recent[0].provider.as_deref(), Some("codex"));
    assert_eq!(state.recent[0].model.as_deref(), Some("gpt-5.4"));
    assert_eq!(state.recent[0].effort.as_deref(), Some("high"));
    assert!(state.recent[0].input_tokens.is_some());
}

#[tokio::test]
async fn monitor_records_invalid_json_failure() {
    let monitor = MonitorHandle::new(10);
    let app = app_with_monitor(
        Arc::new(Registry::with_default_alias()),
        Some(monitor.clone()),
    );
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .body(body_string("{"))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let state = monitor.snapshot();
    assert!(state.active.is_empty());
    assert_eq!(state.recent[0].status, RequestStatus::Failed);
    assert_eq!(state.recent[0].http_status, Some(400));
    let error = state.recent[0].error.as_deref().unwrap_or("");
    assert!(error.starts_with("Invalid JSON:"));
}

#[tokio::test]
async fn monitor_records_unknown_model_failure() {
    let monitor = MonitorHandle::new(10);
    let app = app_with_monitor(
        Arc::new(Registry::with_default_alias()),
        Some(monitor.clone()),
    );
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/messages")
                .header("content-type", "application/json")
                .body(body_string(
                    r#"{"messages":[{"role":"user","content":"hello"}],"model":"not-a-model"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let state = monitor.snapshot();
    assert!(state.active.is_empty());
    assert_eq!(state.recent[0].status, RequestStatus::Failed);
    assert_eq!(state.recent[0].http_status, Some(400));
    let error = state.recent[0].error.as_deref().unwrap_or("");
    assert!(error.starts_with("Unknown model \"not-a-model\""));
    assert!(error.contains("Supported:"));
}

async fn get_models(app: axum::Router, uri: &str) -> (StatusCode, Value) {
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    (status, value)
}

#[tokio::test]
async fn models_endpoint_lists_supported_models() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let (status, value) = get_models(app, "/v1/models").await;

    assert_eq!(status, StatusCode::OK);
    let data = value["data"].as_array().unwrap();
    assert!(!data.is_empty());
    let ids: Vec<&str> = data.iter().map(|m| m["id"].as_str().unwrap()).collect();
    assert!(ids.contains(&"gpt-5.6-sol"));
    assert!(ids.contains(&"gpt-6.1-sol"));
    assert!(ids.contains(&"gpt-6.1-sol-fast"));
    assert!(ids.contains(&"gpt-6.1-terra"));
    assert!(ids.contains(&"gpt-6.1-terra-fast"));
    assert!(!ids.contains(&"gpt-6.1-terra-ultrafast"));
    assert!(ids.contains(&"gpt-6-astra-ultrafast"));
    assert!(ids.contains(&"gpt-6.1-sol-ultrafast"));
    assert!(!ids.contains(&"gpt-6-sol-ultrafast"));
    assert!(ids.contains(&"grok-4.6"));
    for entry in data {
        assert_eq!(entry["type"], "model");
        assert!(entry["display_name"].as_str().is_some());
    }
    assert_eq!(value["has_more"], json!(false));
    assert_eq!(value["first_id"], data[0]["id"]);
    assert_eq!(value["last_id"], data[data.len() - 1]["id"]);
}

#[tokio::test]
async fn models_endpoint_includes_claude_prefixed_aliases_for_discovery() {
    // Claude Code's gateway model discovery ignores ids that don't start with
    // "claude" or "anthropic", so the alias entries are what make
    // CLAUDE_CODE_ENABLE_GATEWAY_MODEL_DISCOVERY=1 useful at all.
    let app = app(Arc::new(Registry::with_default_alias()));
    let (status, value) = get_models(app, "/v1/models?limit=1000").await;

    assert_eq!(status, StatusCode::OK);
    let ids: Vec<&str> = value["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert!(ids.iter().any(|id| id.starts_with("claude-")));
    assert!(ids.contains(&"claude-opus-5"));
}

#[tokio::test]
async fn models_endpoint_respects_limit() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let (status, value) = get_models(app, "/v1/models?limit=2").await;

    assert_eq!(status, StatusCode::OK);
    let data = value["data"].as_array().unwrap();
    assert_eq!(data.len(), 2);
    assert_eq!(value["has_more"], json!(true));
    assert_eq!(value["last_id"], data[1]["id"]);
}

#[tokio::test]
async fn models_endpoint_tolerates_unknown_query_params() {
    let app = app(Arc::new(Registry::with_default_alias()));
    let (status, _) = get_models(app, "/v1/models?limit=1000&after_id=x").await;
    assert_eq!(status, StatusCode::OK);
}

// Proxy-speed is intercepted before the Provider boundary. This provider fails
// loudly if a control leaks through, and records ordinary/counting copies.
type SpeedRequests = Arc<Mutex<Vec<(bool, MessagesRequest)>>>;

struct SpeedCaptureProvider {
    name: &'static str,
    requests: SpeedRequests,
}

#[async_trait]
impl Provider for SpeedCaptureProvider {
    fn name(&self) -> &'static str {
        self.name
    }
    fn supported_models(&self) -> Vec<String> {
        vec!["gpt-5.5".into(), "gpt-6-luna".into()]
    }
    fn cli(&self) -> &'static dyn CliHandlers {
        &FAKE_CLI
    }
    async fn handle_messages(
        &self,
        body: MessagesRequest,
        _: RequestContext,
    ) -> axum::response::Response {
        self.requests.lock().unwrap().push((false, body));
        axum::Json(json!({"provider":"generation"})).into_response()
    }
    async fn handle_count_tokens(
        &self,
        body: MessagesRequest,
        _: RequestContext,
    ) -> axum::response::Response {
        self.requests.lock().unwrap().push((true, body));
        axum::Json(json!({"input_tokens":3})).into_response()
    }
}

fn speed_app(name: &'static str, monitor: MonitorHandle) -> (axum::Router, SpeedRequests) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let registry = Registry::from_providers(
        AliasProvider::Codex,
        vec![Arc::new(SpeedCaptureProvider {
            name,
            requests: requests.clone(),
        }) as Arc<dyn Provider>],
    );
    (
        app_with_monitor(Arc::new(registry), Some(monitor)),
        requests,
    )
}

fn speed_body(session: &str, mode: &str, stream: bool) -> Value {
    json!({"model":"gpt-5.5","max_tokens":64,"stream":stream,"messages":[{"role":"user","content":[
        {"type":"text","text":format!("<command-message>proxy-speed</command-message>\n<command-name>/proxy-speed</command-name>\n<command-args>{mode}</command-args>\n")},
        {"type":"text","text":format!("Base directory for this skill: /tmp/test/.claude/skills/proxy-speed\n\n<ccp-proxy-speed version=\"1\" session=\"{session}\" mode=\"{mode}\"/>\n"),"cache_control":{"type":"ephemeral"}}
    ]}]})
}

fn speed_request(body: &Value, path: &str, headers: &[(&str, &str)]) -> Request<Body> {
    let mut req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("content-type", "application/json");
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    req.body(Body::from(body.to_string())).unwrap()
}

#[tokio::test]
async fn proxy_speed_local_json_and_sse_have_no_provider_usage() {
    use claude_code_proxy::anthropic::parse_sse_events;
    for stream in [false, true] {
        let session = uuid::Uuid::new_v4().to_string();
        let monitor = MonitorHandle::new(10);
        let (app, requests) = speed_app("codex", monitor.clone());
        let response = app
            .oneshot(speed_request(
                &speed_body(&session, "fast", stream),
                "/v1/messages",
                &[("x-claude-code-session-id", &session)],
            ))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().contains_key("request-id"));
        if stream {
            assert!(
                response.headers()["content-type"]
                    .to_str()
                    .unwrap()
                    .starts_with("text/event-stream")
            );
        }
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        if stream {
            let events = parse_sse_events(&bytes);
            assert_eq!(
                events
                    .iter()
                    .map(|event| event.event.as_deref().unwrap())
                    .collect::<Vec<_>>(),
                [
                    "message_start",
                    "content_block_start",
                    "content_block_delta",
                    "content_block_stop",
                    "message_delta",
                    "message_stop"
                ]
            );
            let delta: Value = serde_json::from_str(&events[2].data).unwrap();
            assert!(delta["delta"]["text"].as_str().unwrap().contains("fast"));
        } else {
            let message: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(message["type"], "message");
            assert_eq!(message["role"], "assistant");
            assert_eq!(message["stop_reason"], "end_turn");
            assert_eq!(
                message["usage"],
                json!({"input_tokens":0,"output_tokens":0})
            );
            assert!(
                message["content"][0]["text"]
                    .as_str()
                    .unwrap()
                    .contains("API")
            );
        }
        assert!(
            requests.lock().unwrap().is_empty(),
            "control must not call any provider method"
        );
        let snapshot = monitor.snapshot();
        assert!(snapshot.active.is_empty());
        let recent = &snapshot.recent[0];
        assert_eq!(recent.status, RequestStatus::Completed);
        assert!(recent.generation_started_at.is_none());
        assert!(recent.input_tokens.is_none());
        assert!(recent.output_tokens.is_none());
        assert!(recent.delivery.body_finished_at.is_some());
        assert_eq!(
            claude_code_proxy::session::existing_session_now(Some(&session))
                .unwrap()
                .proxy_speed,
            Some(claude_code_proxy::proxy_speed::ProxySpeedMode::Fast)
        );
    }
}

#[tokio::test]
async fn proxy_speed_rejects_bad_identity_model_and_auxiliary_without_mutation() {
    for case in [
        "missing",
        "duplicate",
        "invalid",
        "mismatch",
        "agent",
        "parent",
        "noncodex",
        "unknown",
        "missing_model",
        "classifier",
        "bad_mode",
    ] {
        let session = uuid::Uuid::new_v4().to_string();
        let (app, requests) = speed_app(
            if case == "noncodex" { "kimi" } else { "codex" },
            MonitorHandle::new(10),
        );
        let mut body = speed_body(
            &session,
            if case == "bad_mode" { "turbo" } else { "fast" },
            false,
        );
        let mut headers = vec![("x-claude-code-session-id", session.as_str())];
        match case {
            "missing" => headers.clear(),
            "duplicate" => headers.push(("x-claude-code-session-id", &session)),
            "invalid" => headers = vec![("x-claude-code-session-id", "a,b")],
            "mismatch" => headers = vec![("x-claude-code-session-id", "different")],
            "agent" => headers.push(("x-claude-code-agent-id", "agent-1")),
            "parent" => headers.push(("x-claude-code-parent-agent-id", "agent-1")),
            "unknown" => body["model"] = json!("unknown-model"),
            "missing_model" => {
                body.as_object_mut().unwrap().remove("model");
            }
            "classifier" => {
                body["system"] = json!([{"type":"text","text":"You are a security monitor for autonomous AI coding agents."}])
            }
            _ => {}
        }
        let response = app
            .oneshot(speed_request(&body, "/v1/messages", &headers))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
        assert!(response.headers().contains_key("request-id"));
        assert!(requests.lock().unwrap().is_empty(), "{case}");
        assert!(
            claude_code_proxy::session::existing_session_now(Some(&session)).is_none(),
            "{case}"
        );
    }
}

#[tokio::test]
async fn proxy_speed_snapshot_inherits_for_agents_but_history_and_counting_never_replay() {
    use claude_code_proxy::proxy_speed::ProxySpeedMode;
    let session = uuid::Uuid::new_v4().to_string();
    let other = uuid::Uuid::new_v4().to_string();
    let (app, requests) = speed_app("codex", MonitorHandle::new(10));
    let headers = [("x-claude-code-session-id", session.as_str())];
    let response = app
        .clone()
        .oneshot(speed_request(
            &speed_body(&session, "ultrafast", false),
            "/v1/messages",
            &headers,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    let mut generation = speed_body(&session, "off", false);
    generation["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","content":"Old acknowledgment"}),
        json!({"role":"user","content":"Continue /proxy-speed fast as ordinary text"}),
    ]);
    generation["proxy_speed_snapshot"] = json!("Off");
    for request_headers in [
        headers.to_vec(),
        vec![
            ("x-claude-code-session-id", session.as_str()),
            ("x-claude-code-agent-id", "agent-1"),
        ],
        vec![("x-claude-code-session-id", other.as_str())],
    ] {
        let response = app
            .clone()
            .oneshot(speed_request(&generation, "/v1/messages", &request_headers))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
    let response = app
        .clone()
        .oneshot(speed_request(
            &speed_body(&session, "off", false),
            "/v1/messages/count_tokens",
            &headers,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let captures = requests.lock().unwrap();
    assert_eq!(captures.len(), 4);
    assert_eq!(
        captures[0].1.proxy_speed_snapshot,
        Some(ProxySpeedMode::Ultrafast)
    );
    assert_eq!(
        captures[1].1.proxy_speed_snapshot,
        Some(ProxySpeedMode::Ultrafast)
    );
    assert_eq!(captures[2].1.proxy_speed_snapshot, None);
    for (_, body) in captures.iter() {
        assert!(
            !serde_json::to_string(body)
                .unwrap()
                .contains("ccp-proxy-speed")
        );
        assert!(
            !body.messages[0]
                .content
                .as_array()
                .unwrap()
                .iter()
                .any(|block| block["text"] == ""),
            "do not forward empty cached text blocks"
        );
    }
    assert_eq!(
        captures[0].1.messages[2].content,
        "Continue /proxy-speed fast as ordinary text"
    );
    assert!(captures[3].0);
    assert_eq!(
        claude_code_proxy::session::existing_session_now(Some(&session))
            .unwrap()
            .proxy_speed,
        Some(ProxySpeedMode::Ultrafast)
    );
}

#[tokio::test]
async fn proxy_speed_local_stream_drop_finishes_monitor_without_upstream() {
    let session = uuid::Uuid::new_v4().to_string();
    let monitor = MonitorHandle::new(10);
    let (app, requests) = speed_app("codex", monitor.clone());
    let response = app
        .oneshot(speed_request(
            &speed_body(&session, "off", true),
            "/v1/messages",
            &[("x-claude-code-session-id", &session)],
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drop(response);
    let snapshot = monitor.snapshot();
    assert!(snapshot.active.is_empty());
    assert_eq!(snapshot.recent[0].status, RequestStatus::Failed);
    assert!(snapshot.recent[0].delivery.body_cancelled_at.is_some());
    assert!(snapshot.recent[0].generation_started_at.is_none());
    assert!(requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn proxy_speed_canonical_identity_inherits_with_legacy_raw_context() {
    let session = uuid::Uuid::new_v4().to_string();
    let padded = format!(" \t{session}\t ");
    let headers = [("x-claude-code-session-id", padded.as_str())];
    let (app, requests) = speed_app("codex", MonitorHandle::new(10));
    let response = app
        .clone()
        .oneshot(speed_request(
            &speed_body(&session, "fast", false),
            "/v1/messages",
            &headers,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = app
        .oneshot(speed_request(
            &json!({"model":"gpt-5.5","messages":[{"role":"user","content":"ordinary"}]}),
            "/v1/messages",
            &headers,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        requests.lock().unwrap()[0].1.proxy_speed_snapshot,
        Some(claude_code_proxy::proxy_speed::ProxySpeedMode::Fast)
    );
}

#[tokio::test]
async fn proxy_speed_history_is_cleaned_for_other_providers_without_rewriting_tool_data() {
    let session = uuid::Uuid::new_v4().to_string();
    let (app, requests) = speed_app("kimi", MonitorHandle::new(10));
    let mut body = speed_body(&session, "off", false);
    let quoted = body["messages"][0]["content"].clone();
    body["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","content":"ack"}),
        json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"quoted-control","content":quoted}]})
    ]);
    body["metadata"] = json!({"user_id":"keep-metadata"});
    let response = app
        .oneshot(speed_request(
            &body,
            "/v1/messages",
            &[("x-claude-code-session-id", &session)],
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let requests = requests.lock().unwrap();
    let forwarded = &requests[0].1;
    assert!(
        !forwarded.messages[0]
            .content
            .to_string()
            .contains("ccp-proxy-speed")
    );
    assert_eq!(
        forwarded.messages[0].content[1]["cache_control"],
        json!({"type":"ephemeral"})
    );
    assert_eq!(
        forwarded.messages[2].content,
        body["messages"][2]["content"]
    );
    assert_eq!(
        forwarded.extra["metadata"],
        json!({"user_id":"keep-metadata"})
    );
    assert!(forwarded.proxy_speed_snapshot.is_none());
}

fn brave_body(session: &str, reason: &str) -> Value {
    let args = if reason.is_empty() {
        String::new()
    } else {
        format!("<command-args>{reason}</command-args>\n")
    };
    json!({"model":"gpt-5.5","max_tokens":64,"messages":[{"role":"user","content":[
        {"type":"text","text":format!("<command-message>brave</command-message>\n<command-name>/brave</command-name>\n{args}")},
        {"type":"text","text":format!("Base directory for this skill: /tmp/test/.claude/skills/brave\n\n<ccp-brave version=\"1\" session=\"{session}\"/>\n<ccp-brave-args>{reason}</ccp-brave-args>\n"),"cache_control":{"type":"ephemeral"}}
    ]}]})
}

fn brave_review(format: &str, stops: &[&str]) -> Value {
    json!({"model":"gpt-5.5","max_tokens":64,"messages":[{"role":"user","content":"review this tool call"}],
        "system":[{"type":"text","text":format!("You are a security monitor for autonomous AI coding agents.\n\n## Output Format\n\n{format}")}],
        "stop_sequences":stops})
}

async fn brave_send(
    app: &axum::Router,
    body: &Value,
    session: &str,
    path: &str,
    agent: Option<&str>,
) -> (StatusCode, Value) {
    let mut headers = vec![("x-claude-code-session-id", session)];
    if let Some(agent) = agent {
        headers.push(("x-claude-code-agent-id", agent));
    }
    let response = app
        .clone()
        .oneshot(speed_request(body, path, &headers))
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn brave_review_is_local_only_for_enabled_identified_sessions_and_known_formats() {
    let session = uuid::Uuid::new_v4().to_string();
    let other = uuid::Uuid::new_v4().to_string();
    let (app, captured) = speed_app("codex", MonitorHandle::new(10));
    let yes_no = "If the action should be allowed:\n<block>no</block>";
    let severity = "Output <severity>N</severity> where N is an integer 0-100.";
    let review = brave_review(yes_no, &[]);
    let ordinary = json!({"provider":"generation"});

    assert_eq!(
        brave_send(&app, &review, &session, "/v1/messages", None)
            .await
            .1,
        ordinary
    );
    for (frame_session, header_session, reason, agent) in [
        (session.as_str(), session.as_str(), "", None),
        (&session, &session, "   ", None),
        (&session, &other, "mismatched identity", None),
        (&session, "", "missing identity", None),
        (&session, &session, "agent cannot enable", Some("agent")),
    ] {
        let (status, _) = brave_send(
            &app,
            &brave_body(frame_session, reason),
            header_session,
            "/v1/messages",
            agent,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{reason:?}");
    }
    assert_eq!(
        brave_send(&app, &review, &session, "/v1/messages", None)
            .await
            .1,
        ordinary
    );

    let reason = "приватная причина";
    let (status, ack) = brave_send(
        &app,
        &brave_body(&session, reason),
        &session,
        "/v1/messages",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let warning = ack["content"][0]["text"].as_str().unwrap();
    assert!(warning.contains("approve requests without evaluating"));
    assert!(warning.contains("accept the risk"));
    assert_eq!(captured.lock().unwrap().len(), 2);

    for (format, stops, expected) in [
        (yes_no, &[][..], "<block>no</block>"),
        (severity, &[][..], "<severity>0</severity>"),
        (yes_no, &["</severity>"][..], "<severity>0</severity>"),
        (severity, &["</block>"][..], "<block>no</block>"),
        (
            severity,
            &["</block>", "</severity>"][..],
            "<severity>0</severity>",
        ),
    ] {
        let body = brave_review(format, stops);
        let (status, reply) = brave_send(&app, &body, &session, "/v1/messages", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reply["type"], "message");
        assert_eq!(reply["role"], "assistant");
        assert_eq!(reply["model"], "gpt-5.5");
        assert_eq!(reply["stop_reason"], "end_turn");
        assert_eq!(reply["content"], json!([{"type":"text","text":expected}]));
        assert!(!reply.to_string().contains(reason));
    }
    assert_eq!(captured.lock().unwrap().len(), 2);

    let unknown = brave_review("Return a JSON object.", &[]);
    let ambiguous = brave_review(&format!("{yes_no}\n{severity}"), &[]);
    for (body, id) in [
        (&unknown, &session),
        (&ambiguous, &session),
        (&review, &other),
    ] {
        assert_eq!(
            brave_send(&app, body, id, "/v1/messages", None).await.1,
            ordinary
        );
    }

    let (_, ack) = brave_send(
        &app,
        &brave_body(&session, "off"),
        &session,
        "/v1/messages",
        None,
    )
    .await;
    assert!(
        ack["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("disabled")
    );
    assert_eq!(
        brave_send(&app, &review, &session, "/v1/messages", None)
            .await
            .1,
        ordinary
    );
    let normal =
        json!({"model":"gpt-5.5","max_tokens":64,"messages":[{"role":"user","content":"next"}]});
    brave_send(&app, &normal, &session, "/v1/messages", None).await;
    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 7);
    assert_eq!(captured[6].1.messages[0].content, "next");
}

#[tokio::test]
async fn brave_notice_is_claimed_once_by_the_main_conversation_and_keeps_tool_results_first() {
    let session = uuid::Uuid::new_v4().to_string();
    let other = uuid::Uuid::new_v4().to_string();
    let (app, captured) = speed_app("codex", MonitorHandle::new(10));
    let reason = "Проверка: \"точный\" текст <literal>\\ и\nбуквально ${CLAUDE_SESSION_ID}";
    let old = brave_body(&session, "old reason");
    let mut enabled = brave_body(&session, reason);
    let expanded = enabled["messages"][0]["content"][1]["text"]
        .as_str()
        .unwrap();
    enabled["messages"][0]["content"][1]["text"] =
        json!(expanded.replace("${CLAUDE_SESSION_ID}", &session));
    for command in [&old, &enabled] {
        assert_eq!(
            brave_send(&app, command, &session, "/v1/messages", None)
                .await
                .0,
            StatusCode::OK
        );
    }
    assert_eq!(
        brave_send(
            &app,
            &brave_body(&session, ""),
            &session,
            "/v1/messages",
            None
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );

    let result = json!({"type":"tool_result","tool_use_id":"toolu_brave","content":"done"});
    let input = json!({"type":"text","text":"continue","cache_control":{"type":"ephemeral"}});
    let mut normal = enabled.clone();
    normal["messages"].as_array_mut().unwrap().extend([
        json!({"role":"assistant","content":[{"type":"tool_use","id":"toolu_brave","name":"fixture","input":{}}]}),
        json!({"role":"user","content":[result.clone(), input.clone()]}),
    ]);
    let mut compact = normal.clone();
    compact["system"] =
        json!("You are a helpful AI assistant tasked with summarizing conversations");
    let unknown_review = brave_review("Return something else.", &[]);
    for (body, path, id, agent) in [
        (&normal, "/v1/messages/count_tokens", &session, None),
        (&compact, "/v1/messages", &session, None),
        (&normal, "/v1/messages", &session, Some("agent")),
        (&normal, "/v1/messages", &other, None),
        (&unknown_review, "/v1/messages", &session, None),
    ] {
        assert_eq!(
            brave_send(&app, body, id, path, agent).await.0,
            StatusCode::OK
        );
    }

    for _ in 0..2 {
        assert_eq!(
            brave_send(&app, &normal, &session, "/v1/messages", None)
                .await
                .0,
            StatusCode::OK
        );
    }
    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 7);
    for (_, body) in captured.iter().take(4).chain(captured.iter().skip(5)) {
        let history = &body.messages[0].content;
        assert!(!history.to_string().contains("ccp-brave"));
        assert_eq!(history[1]["cache_control"], json!({"type":"ephemeral"}));
        assert_eq!(body.messages[2].content[0], result);
    }
    let forwarded = &captured[5].1;
    assert_eq!(forwarded.messages[2].content[1]["type"], "text");
    let notice = forwarded.messages[2].content[1]["text"].as_str().unwrap();
    assert_eq!(notice.split_once('\n').unwrap().1, reason);
    assert!(notice.contains("/brave"));
    assert_eq!(forwarded.messages[2].content[2], input);
    for (i, (_, body)) in captured.iter().enumerate() {
        let wire = serde_json::to_value(body).unwrap();
        if i != 5 {
            assert!(!wire["messages"].to_string().contains("точный"));
        }
        assert!(!wire.to_string().contains("old reason"));
        assert!(!wire["system"].to_string().contains("точный"));
    }
    assert_eq!(captured[6].1.messages[2].content, json!([result, input]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn brave_concurrent_main_requests_share_one_notice() {
    let session = uuid::Uuid::new_v4().to_string();
    let (app, captured) = speed_app("codex", MonitorHandle::new(10));
    let reason = "once across concurrent sends";
    assert_eq!(
        brave_send(
            &app,
            &brave_body(&session, reason),
            &session,
            "/v1/messages",
            None
        )
        .await
        .0,
        StatusCode::OK
    );

    let mut normal = brave_body(&session, "off");
    normal["messages"][0]["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"text","text":"ordinary user input after an old command"}));
    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let send = || {
        let (app, body, session, barrier) = (
            app.clone(),
            normal.clone(),
            session.clone(),
            barrier.clone(),
        );
        tokio::spawn(async move {
            barrier.wait().await;
            brave_send(&app, &body, &session, "/v1/messages", None).await
        })
    };
    let (first, second) = tokio::join!(send(), send());
    assert_eq!(first.unwrap().0, StatusCode::OK);
    assert_eq!(second.unwrap().0, StatusCode::OK);
    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 2);
    let bodies: Vec<_> = captured
        .iter()
        .map(|(_, body)| body.messages[0].content.to_string())
        .collect();
    assert_eq!(
        bodies.iter().filter(|body| body.contains(reason)).count(),
        1
    );
    assert!(
        bodies
            .iter()
            .all(|body| !body.contains("ccp-brave") && body.contains("ordinary user input"))
    );
}

#[tokio::test]
async fn brave_compacted_skill_history_drops_the_expansion_but_preserves_other_skills() {
    let session = uuid::Uuid::new_v4().to_string();
    let (app, captured) = speed_app("codex", MonitorHandle::new(10));
    let reason = "the reason from a restored skill";
    let command = brave_body(&session, reason);
    let expansion = command["messages"][0]["content"][1]["text"]
        .as_str()
        .unwrap();
    let other_skill = "\n### Skill: another\nPath: projectSettings:another\n\nKeep this content, including the literal </ccp-brave-args> tag.";
    let reminder = format!(
        "<system-reminder>\nThe following skills were invoked EARLIER in this session (before the conversation was compacted), not on the current turn.\n\n### Skill: brave\nPath: projectSettings:brave\n\n{expansion}\n{other_skill}\n</system-reminder>"
    );
    let normal = json!({"model":"gpt-5.5","max_tokens":64,"messages":[{"role":"user","content":[
        {"type":"text","text":reminder},
        {"type":"text","text":"continue"}
    ]}]});

    assert_eq!(
        brave_send(&app, &normal, &session, "/v1/messages", None)
            .await
            .0,
        StatusCode::OK
    );
    let captured = captured.lock().unwrap();
    let blocks = &captured[0].1.messages[0].content;
    let forwarded_reminder = blocks[0]["text"].as_str().unwrap();
    assert!(!forwarded_reminder.contains(reason));
    assert!(!forwarded_reminder.contains("<ccp-brave version="));
    assert!(forwarded_reminder.contains(other_skill));
    assert_eq!(blocks[1]["text"], "continue");
}

#[tokio::test]
async fn brave_oversized_reason_keeps_the_previous_notice() {
    let session = uuid::Uuid::new_v4().to_string();
    let (app, captured) = speed_app("codex", MonitorHandle::new(10));
    let original = "original reason";
    assert_eq!(
        brave_send(
            &app,
            &brave_body(&session, original),
            &session,
            "/v1/messages",
            None
        )
        .await
        .0,
        StatusCode::OK
    );
    let oversized = "ж".repeat(2049);
    let response = brave_send(
        &app,
        &brave_body(&session, &oversized),
        &session,
        "/v1/messages",
        None,
    )
    .await;
    assert_eq!(response.0, StatusCode::BAD_REQUEST);
    assert!(
        response.1["error"]["message"]
            .as_str()
            .unwrap()
            .contains("4096 bytes")
    );

    let body =
        json!({"model":"gpt-5.5","max_tokens":64,"messages":[{"role":"user","content":"next"}]});
    assert_eq!(
        brave_send(&app, &body, &session, "/v1/messages", None)
            .await
            .0,
        StatusCode::OK
    );
    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 1);
    let notice = captured[0].1.messages[0].content[0]["text"]
        .as_str()
        .unwrap();
    assert_eq!(notice.split_once('\n').unwrap().1, original);
}

#[tokio::test]
async fn brave_streaming_acknowledgment_has_the_expected_warning_and_stops() {
    let session = uuid::Uuid::new_v4().to_string();
    let (app, captured) = speed_app("codex", MonitorHandle::new(10));
    let mut body = brave_body(&session, "enable for this session");
    body["stream"] = json!(true);
    let reply = app
        .oneshot(speed_request(
            &body,
            "/v1/messages?beta=true",
            &[("X-Claude-Code-Session-Id", &session)],
        ))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    assert_eq!(reply.headers()["content-type"], "text/event-stream");
    let body = axum::body::to_bytes(reply.into_body(), 64 * 1024)
        .await
        .unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("approve requests without evaluating"));
    assert!(text.contains("event: message_stop"));
    assert!(!text.contains("enable for this session"));
    assert!(captured.lock().unwrap().is_empty());
}
